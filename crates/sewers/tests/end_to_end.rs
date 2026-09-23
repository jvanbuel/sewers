//! End-to-end runs through the real runners and the redb store. Run-loop
//! semantics are covered in depth by sewers-scheduler's tests; these check
//! that the pieces are wired together.

// Helpers are shared by feature-gated tests; reduced builds use fewer of them.
#![cfg_attr(not(all(feature = "process", feature = "wasm")), allow(unused))]

use std::path::Path;
use std::sync::Arc;

use sewers::{
    Dag, DefaultRunnerOptions, MetadataStore, RedbStore, RunState, RunnerRegistry, Scheduler,
    TaskInstance, TaskState, default_runners,
};

fn runners() -> Arc<RunnerRegistry> {
    Arc::new(default_runners(DefaultRunnerOptions::default()).unwrap())
}

fn scheduler(dir: &Path) -> Scheduler<RedbStore> {
    Scheduler::new(
        RedbStore::open(dir.join("meta.redb")).unwrap(),
        runners(),
        dir.join("logs"),
    )
}

fn sh(id: &str, deps: &[&str], script: &str) -> String {
    format!(
        "  - {{ id: {id}, depends_on: [{}], run: {{ type: process, cwd: ., command: [sh, -c, {script:?}] }} }}\n",
        deps.join(", ")
    )
}

async fn state_of(store: &RedbStore, run_id: &str, task: &str) -> (TaskState, u32) {
    let ti = &store.task_instances(run_id).await.unwrap()[task];
    (ti.state, ti.try_number)
}

#[cfg(feature = "process")]
#[tokio::test]
async fn real_processes_run_in_order_and_write_logs() {
    let dir = tempfile::tempdir().unwrap();
    let sched = scheduler(dir.path());
    let log = "echo $SEWERS_TASK_ID >> order.txt; echo hello from $SEWERS_TASK_ID";
    let yaml = format!(
        "name: diamond\ntasks:\n{}{}{}{}",
        sh("a", &[], log),
        sh("b", &["a"], log),
        sh("c", &["a"], log),
        sh("d", &["b", "c"], log),
    );
    let dag = Dag::from_yaml_str(&yaml, dir.path(), sched.runners()).unwrap();
    let (run_id, state) = sched.trigger(&dag).await.unwrap();
    assert_eq!(state, RunState::Success);

    let order = std::fs::read_to_string(dir.path().join("order.txt")).unwrap();
    let order: Vec<_> = order.lines().collect();
    assert_eq!((order.len(), order[0], order[3]), (4, "a", "d"));

    let ti = &sched.store().task_instances(&run_id).await.unwrap()["a"];
    let attempt_log = std::fs::read_to_string(ti.log_path.as_ref().unwrap()).unwrap();
    assert_eq!(attempt_log, "hello from a\n");
    assert!(
        ti.log_path
            .as_ref()
            .unwrap()
            .starts_with(dir.path().join("logs").join(&run_id))
    );
}

#[cfg(feature = "process")]
#[tokio::test]
async fn a_run_survives_a_scheduler_restart() {
    let dir = tempfile::tempdir().unwrap();
    let yaml = format!(
        "name: crashy\ndefaults: {{ retries: 1 }}\ntasks:\n{}{}",
        sh("a", &[], "true"),
        sh("b", &["a"], "true"),
    );
    let run_id = {
        let sched = scheduler(dir.path());
        let dag = Dag::from_yaml_str(&yaml, dir.path(), sched.runners()).unwrap();
        let run_id = sched.create_run(&dag).await.unwrap();
        // Crash with `a` persisted as running.
        let mut queued = TaskInstance::new("a");
        queued.state = TaskState::Queued;
        let mut running = queued.clone();
        running.state = TaskState::Running;
        running.try_number = 1;
        let store = sched.store();
        store
            .commit_batch(&run_id, vec![(TaskState::Pending, queued)])
            .await
            .unwrap();
        store
            .commit_batch(&run_id, vec![(TaskState::Queued, running)])
            .await
            .unwrap();
        run_id
    }; // Scheduler and store dropped: the database file is closed.

    let sched = scheduler(dir.path());
    assert_eq!(sched.drive(&run_id).await.unwrap(), RunState::Success);
    assert_eq!(
        state_of(sched.store(), &run_id, "a").await,
        (TaskState::Success, 2)
    );
    assert_eq!(
        state_of(sched.store(), &run_id, "b").await,
        (TaskState::Success, 1)
    );
}

#[cfg(all(feature = "process", feature = "wasm"))]
#[tokio::test]
async fn mixes_process_and_wasm_tasks() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("hello.wat"),
        r#"(module
  (import "wasi_snapshot_preview1" "fd_write"
    (func $fd_write (param i32 i32 i32 i32) (result i32)))
  (memory (export "memory") 1)
  (data (i32.const 8) "hi\n")
  (func (export "_start")
    (i32.store (i32.const 0) (i32.const 8))
    (i32.store (i32.const 4) (i32.const 3))
    (drop (call $fd_write (i32.const 1) (i32.const 0) (i32.const 1) (i32.const 100)))))"#,
    )
    .unwrap();
    std::fs::write(
        dir.path().join("spin.wat"),
        r#"(module (func (export "_start") (loop $l (br $l))))"#,
    )
    .unwrap();
    let yaml = format!(
        r#"name: mixed
tasks:
{}  - {{ id: wasm_ok, depends_on: [prep], run: {{ type: wasm, module: hello.wat, fuel: 1000000, max_memory_mb: 16 }} }}
  - {{ id: wasm_runaway, depends_on: [prep], run: {{ type: wasm, module: spin.wat, fuel: 1000000 }} }}
{}"#,
        sh("prep", &[], "true"),
        sh("report", &["wasm_ok"], "true"),
    );
    let sched = scheduler(dir.path());
    let dag = Dag::from_yaml_str(&yaml, dir.path(), sched.runners()).unwrap();
    let (run_id, state) = sched.trigger(&dag).await.unwrap();
    assert_eq!(state, RunState::Failed);

    let tis = sched.store().task_instances(&run_id).await.unwrap();
    assert_eq!(tis["wasm_ok"].state, TaskState::Success);
    assert_eq!(tis["report"].state, TaskState::Success);
    assert_eq!(tis["wasm_runaway"].state, TaskState::Failed);
    assert!(
        tis["wasm_runaway"]
            .last_error
            .as_deref()
            .unwrap()
            .contains("fuel")
    );
    let log = std::fs::read_to_string(tis["wasm_ok"].log_path.as_ref().unwrap()).unwrap();
    assert_eq!(log, "hi\n");
}

#[cfg(not(feature = "wasm"))]
#[test]
fn builds_without_wasm_reject_wasm_tasks_at_load_time() {
    use sewers::DagError;
    let err = Dag::from_yaml_str(
        "name: w\ntasks:\n  - { id: t, run: { type: wasm, module: m.wasm } }\n",
        Path::new("/"),
        &runners(),
    )
    .unwrap_err();
    assert!(
        matches!(err, DagError::UnknownRunner { ref kind, .. } if kind == "wasm"),
        "{err}"
    );
}
