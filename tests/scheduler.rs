use std::path::Path;
use std::sync::Arc;

use sewers::runner::Runners;
use sewers::{Dag, RunState, Scheduler, Store, TaskState};

struct Env {
    dir: tempfile::TempDir,
    sched: Scheduler,
}

impl Env {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("meta.redb")).unwrap();
        let sched = Scheduler::new(
            store,
            Arc::new(Runners::new().unwrap()),
            dir.path().join("logs"),
        );
        Self { dir, sched }
    }

    fn path(&self) -> &Path {
        self.dir.path()
    }

    /// Parses a DAG whose relative paths (process cwd, wasm modules) resolve
    /// inside the test's temp dir.
    fn dag(&self, yaml: &str) -> Dag {
        Dag::from_yaml_str(yaml, self.path()).unwrap()
    }

    fn states(&self, run_id: &str) -> Vec<(String, TaskState, u32)> {
        self.sched
            .store()
            .task_instances(run_id)
            .unwrap()
            .into_values()
            .map(|ti| (ti.task_id, ti.state, ti.try_number))
            .collect()
    }

    fn state_of(&self, run_id: &str, task: &str) -> (TaskState, u32) {
        let ti = &self.sched.store().task_instances(run_id).unwrap()[task];
        (ti.state, ti.try_number)
    }
}

fn ruled_task(id: &str, deps: &[&str], rule: &str, script: &str) -> String {
    format!(
        "  - id: {id}\n    depends_on: [{}]\n    trigger_rule: {rule}\n    run: {{ type: process, cwd: ., command: [sh, -c, {:?}] }}\n",
        deps.join(", "),
        script
    )
}

fn sh_task(id: &str, deps: &[&str], script: &str) -> String {
    format!(
        "  - id: {id}\n    depends_on: [{}]\n    run: {{ type: process, cwd: ., command: [sh, -c, {:?}] }}\n",
        deps.join(", "),
        script
    )
}

#[tokio::test]
async fn runs_diamond_in_dependency_order() {
    let env = Env::new();
    let log = "echo $SEWERS_TASK_ID >> order.txt";
    let yaml = format!(
        "name: diamond\ntasks:\n{}{}{}{}",
        sh_task("a", &[], log),
        sh_task("b", &["a"], log),
        sh_task("c", &["a"], log),
        sh_task("d", &["b", "c"], log),
    );
    let (run_id, state) = env.sched.trigger(&env.dag(&yaml)).await.unwrap();
    assert_eq!(state, RunState::Success);

    let order = std::fs::read_to_string(env.path().join("order.txt")).unwrap();
    let order: Vec<_> = order.lines().collect();
    assert_eq!(order.len(), 4);
    assert_eq!(order[0], "a");
    assert_eq!(order[3], "d");

    for (_, s, tries) in env.states(&run_id) {
        assert_eq!((s, tries), (TaskState::Success, 1));
    }
    let run = env.sched.store().get_run(&run_id).unwrap().unwrap();
    assert_eq!(run.state, RunState::Success);
    assert!(run.ended_at.is_some());
    // Per-attempt logs are written under logs/<run>/<task>/.
    assert!(
        env.path()
            .join("logs")
            .join(&run_id)
            .join("a/attempt-1.log")
            .exists()
    );
}

#[tokio::test]
async fn failure_propagates_downstream_only() {
    let env = Env::new();
    let yaml = format!(
        "name: failing\ntasks:\n{}{}{}{}{}",
        sh_task("a", &[], "true"),
        sh_task("b", &["a"], "exit 1"),
        sh_task("c", &["a"], "true"),
        sh_task("d", &["b", "c"], "true"),
        sh_task("e", &["d"], "true"),
    );
    let (run_id, state) = env.sched.trigger(&env.dag(&yaml)).await.unwrap();
    assert_eq!(state, RunState::Failed);
    assert_eq!(env.state_of(&run_id, "a").0, TaskState::Success);
    assert_eq!(env.state_of(&run_id, "b").0, TaskState::Failed);
    assert_eq!(env.state_of(&run_id, "c").0, TaskState::Success);
    assert_eq!(env.state_of(&run_id, "d"), (TaskState::UpstreamFailed, 0));
    assert_eq!(env.state_of(&run_id, "e"), (TaskState::UpstreamFailed, 0));

    let ti = &env.sched.store().task_instances(&run_id).unwrap()["b"];
    assert!(ti.last_error.as_deref().unwrap().contains("exit"));
}

#[tokio::test]
async fn retries_until_success() {
    let env = Env::new();
    // Fails on the first two attempts, succeeds on the third.
    let flaky =
        r#"n=$(cat count 2>/dev/null || echo 0); n=$((n+1)); echo $n > count; [ $n -ge 3 ]"#;
    let yaml = format!(
        "name: flaky\ndefaults: {{ retries: 2 }}\ntasks:\n{}{}",
        sh_task("flaky", &[], flaky),
        sh_task("after", &["flaky"], "true"),
    );
    let (run_id, state) = env.sched.trigger(&env.dag(&yaml)).await.unwrap();
    assert_eq!(state, RunState::Success);
    assert_eq!(env.state_of(&run_id, "flaky"), (TaskState::Success, 3));
    assert_eq!(env.state_of(&run_id, "after"), (TaskState::Success, 1));
}

#[tokio::test]
async fn exhausted_retries_fail_the_task() {
    let env = Env::new();
    let yaml = format!(
        "name: hopeless\ntasks:\n  - id: t\n    retries: 1\n    run: {{ type: process, command: [\"false\"] }}\n{}",
        sh_task("after", &["t"], "true"),
    );
    let (run_id, state) = env.sched.trigger(&env.dag(&yaml)).await.unwrap();
    assert_eq!(state, RunState::Failed);
    assert_eq!(env.state_of(&run_id, "t"), (TaskState::Failed, 2));
    assert_eq!(env.state_of(&run_id, "after").0, TaskState::UpstreamFailed);
}

#[tokio::test]
async fn respects_max_active_tasks() {
    let env = Env::new();
    // `mkdir` is atomic: a second concurrent holder of the "slot" fails.
    let exclusive = "mkdir slot && sleep 0.1 && rmdir slot";
    let yaml = format!(
        "name: serial\nmax_active_tasks: 1\ntasks:\n{}{}{}",
        sh_task("a", &[], exclusive),
        sh_task("b", &[], exclusive),
        sh_task("c", &[], exclusive),
    );
    let (_, state) = env.sched.trigger(&env.dag(&yaml)).await.unwrap();
    assert_eq!(state, RunState::Success);
}

#[tokio::test]
async fn runs_independent_tasks_concurrently() {
    let env = Env::new();
    // Each task waits for the other to show up; only passes if both run at once.
    let a = "touch a.up; for i in $(seq 50); do [ -f b.up ] && exit 0; sleep 0.1; done; exit 1";
    let b = "touch b.up; for i in $(seq 50); do [ -f a.up ] && exit 0; sleep 0.1; done; exit 1";
    let yaml = format!(
        "name: parallel\ntasks:\n{}{}",
        sh_task("a", &[], a),
        sh_task("b", &[], b)
    );
    let (_, state) = env.sched.trigger(&env.dag(&yaml)).await.unwrap();
    assert_eq!(state, RunState::Success);
}

#[tokio::test]
async fn recovers_run_interrupted_mid_task() {
    let env = Env::new();
    let yaml = format!(
        "name: crashy\ntasks:\n  - id: a\n    retries: 1\n    run: {{ type: process, command: [\"true\"] }}\n{}{}",
        sh_task("b", &[], "true"),
        sh_task("c", &["a", "b"], "true"),
    );
    let dag = env.dag(&yaml);
    let run_id = env.sched.create_run(&dag).await.unwrap();

    // Simulate a scheduler that died after persisting `a` as running and `b`
    // as queued, without ever observing either outcome.
    let store = env.sched.store();
    store
        .transition(&run_id, "a", TaskState::Queued, |_| {})
        .unwrap();
    store
        .transition(&run_id, "a", TaskState::Running, |ti| ti.try_number = 1)
        .unwrap();
    store
        .transition(&run_id, "b", TaskState::Queued, |_| {})
        .unwrap();

    // A fresh scheduler (no in-memory state) over the same database picks the
    // run back up. The redb file lock stops us reopening it in-process, so share the handle.
    let restarted = Scheduler::new(
        store.clone(),
        Arc::new(Runners::new().unwrap()),
        env.path().join("logs"),
    );
    let state = restarted.drive(&run_id).await.unwrap();
    assert_eq!(state, RunState::Success);
    // The orphaned attempt counted as a failure and was retried.
    assert_eq!(env.state_of(&run_id, "a"), (TaskState::Success, 2));
    assert_eq!(env.state_of(&run_id, "b"), (TaskState::Success, 1));
    assert_eq!(env.state_of(&run_id, "c"), (TaskState::Success, 1));

    // Driving a finished run is a no-op.
    assert_eq!(restarted.drive(&run_id).await.unwrap(), RunState::Success);
}

#[tokio::test]
async fn orphaned_attempt_without_retries_fails() {
    let env = Env::new();
    let yaml = format!(
        "name: crashy\ntasks:\n{}{}",
        sh_task("a", &[], "true"),
        sh_task("b", &["a"], "true"),
    );
    let run_id = env.sched.create_run(&env.dag(&yaml)).await.unwrap();
    let store = env.sched.store();
    store
        .transition(&run_id, "a", TaskState::Queued, |_| {})
        .unwrap();
    store
        .transition(&run_id, "a", TaskState::Running, |ti| ti.try_number = 1)
        .unwrap();

    assert_eq!(env.sched.drive(&run_id).await.unwrap(), RunState::Failed);
    assert_eq!(env.state_of(&run_id, "a"), (TaskState::Failed, 1));
    assert_eq!(env.state_of(&run_id, "b").0, TaskState::UpstreamFailed);
}

#[cfg(feature = "wasm")]
#[tokio::test]
async fn mixes_process_and_wasm_tasks() {
    let env = Env::new();
    std::fs::write(
        env.path().join("hello.wat"),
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
        env.path().join("spin.wat"),
        r#"(module (func (export "_start") (loop $l (br $l))))"#,
    )
    .unwrap();

    let yaml = format!(
        r#"name: mixed
tasks:
{}  - id: wasm_ok
    depends_on: [prep]
    run: {{ type: wasm, module: hello.wat, fuel: 1000000, max_memory_mb: 16 }}
  - id: wasm_runaway
    depends_on: [prep]
    run: {{ type: wasm, module: spin.wat, fuel: 1000000 }}
{}"#,
        sh_task("prep", &[], "true"),
        sh_task("report", &["wasm_ok"], "true"),
    );
    let (run_id, state) = env.sched.trigger(&env.dag(&yaml)).await.unwrap();
    assert_eq!(state, RunState::Failed);
    assert_eq!(env.state_of(&run_id, "wasm_ok").0, TaskState::Success);
    assert_eq!(env.state_of(&run_id, "report").0, TaskState::Success);
    let runaway = &env.sched.store().task_instances(&run_id).unwrap()["wasm_runaway"];
    assert_eq!(runaway.state, TaskState::Failed);
    assert!(runaway.last_error.as_deref().unwrap().contains("fuel"));
    let log = std::fs::read_to_string(
        env.sched.store().task_instances(&run_id).unwrap()["wasm_ok"]
            .log_path
            .as_ref()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(log, "hi\n");
}

#[tokio::test]
async fn cleanup_and_alert_tasks_run_after_failure() {
    let env = Env::new();
    let yaml = format!(
        "name: rules\ntasks:\n{}{}{}{}",
        sh_task("work", &[], "exit 1"),
        sh_task("publish", &["work"], "true"),
        ruled_task("cleanup", &["work"], "all_done", "touch cleaned"),
        ruled_task("alert", &["work"], "one_failed", "touch alerted"),
    );
    let (run_id, state) = env.sched.trigger(&env.dag(&yaml)).await.unwrap();
    assert_eq!(state, RunState::Failed, "the work task still failed");
    assert_eq!(
        env.state_of(&run_id, "publish").0,
        TaskState::UpstreamFailed
    );
    assert_eq!(env.state_of(&run_id, "cleanup").0, TaskState::Success);
    assert_eq!(env.state_of(&run_id, "alert").0, TaskState::Success);
    assert!(env.path().join("cleaned").exists());
    assert!(env.path().join("alerted").exists());
}

#[tokio::test]
async fn unneeded_alert_is_skipped_and_run_succeeds() {
    let env = Env::new();
    let yaml = format!(
        "name: rules\ntasks:\n{}{}{}{}",
        sh_task("work", &[], "true"),
        ruled_task("alert", &["work"], "one_failed", "touch alerted"),
        // Skips propagate through all_success but not through none_failed.
        sh_task("after_alert", &["alert"], "true"),
        ruled_task(
            "report",
            &["alert", "work"],
            "none_failed",
            "touch reported"
        ),
    );
    let (run_id, state) = env.sched.trigger(&env.dag(&yaml)).await.unwrap();
    assert_eq!(state, RunState::Success);
    assert_eq!(env.state_of(&run_id, "alert"), (TaskState::Skipped, 0));
    assert_eq!(
        env.state_of(&run_id, "after_alert"),
        (TaskState::Skipped, 0)
    );
    assert_eq!(env.state_of(&run_id, "report").0, TaskState::Success);
    assert!(!env.path().join("alerted").exists());
    assert!(env.path().join("reported").exists());
}

#[tokio::test]
async fn one_success_fires_without_waiting_for_slow_siblings() {
    let env = Env::new();
    // `fast` succeeds immediately; `slow` waits until `first` has run.
    let yaml = format!(
        "name: race\ntasks:\n{}{}{}",
        sh_task("fast", &[], "true"),
        sh_task(
            "slow",
            &[],
            "for i in $(seq 50); do [ -f first.done ] && exit 0; sleep 0.1; done; exit 1"
        ),
        ruled_task(
            "first",
            &["fast", "slow"],
            "one_success",
            "touch first.done"
        ),
    );
    let (run_id, state) = env.sched.trigger(&env.dag(&yaml)).await.unwrap();
    assert_eq!(state, RunState::Success);
    assert_eq!(env.state_of(&run_id, "first").0, TaskState::Success);
}

// ---- Scaling: the loop's work must stay linear in DAG size. These count
// work instead of timing it, so they are deterministic.

fn empty_task(id: &str, deps: &[String]) -> String {
    format!(
        "  - id: {id}\n    depends_on: [{}]\n    run: {{ type: empty }}\n",
        deps.join(", ")
    )
}

async fn drive_new(env: &Env, yaml: &str) -> sewers::RunReport {
    let dag = env.dag(yaml);
    let run_id = env.sched.create_run(&dag).await.unwrap();
    let report = env.sched.drive_with_stats(&run_id).await.unwrap();
    assert_eq!(report.state, RunState::Success);
    report
}

#[track_caller]
fn assert_linear(report: &sewers::RunReport, tasks: u64, edges: u64) {
    let budget = 3 * (tasks + edges) + 10;
    assert!(
        report.stats.tasks_examined <= budget,
        "examined {} task slots for V={tasks}, E={edges} (budget {budget})",
        report.stats.tasks_examined
    );
    // One commit per loop pass at most: the initial pass, one per task
    // completion, and the final run state.
    assert!(
        report.stats.commits <= tasks + 2,
        "{} commits for {tasks} tasks",
        report.stats.commits
    );
}

#[tokio::test]
async fn long_chain_is_linear() {
    let env = Env::new();
    let n = 1_000;
    let mut yaml = String::from("name: chain\ntasks:\n");
    for i in 0..n {
        let deps = if i == 0 {
            vec![]
        } else {
            vec![format!("t{}", i - 1)]
        };
        yaml += &empty_task(&format!("t{i}"), &deps);
    }
    let report = drive_new(&env, &yaml).await;
    assert_linear(&report, n, n - 1);
}

#[tokio::test]
async fn wide_fan_out_with_limited_slots_is_linear() {
    let env = Env::new();
    let n = 3_000;
    let mut yaml = String::from("name: fan\nmax_active_tasks: 8\ntasks:\n");
    for i in 0..n {
        yaml += &empty_task(&format!("t{i}"), &[]);
    }
    let report = drive_new(&env, &yaml).await;
    assert_linear(&report, n, 0);
}

#[tokio::test]
async fn wide_fan_in_is_linear() {
    let env = Env::new();
    let n = 3_000;
    let mut yaml = String::from("name: join\ntasks:\n");
    let ids: Vec<String> = (0..n).map(|i| format!("t{i}")).collect();
    for id in &ids {
        yaml += &empty_task(id, &[]);
    }
    yaml += &empty_task("join", &ids);
    let report = drive_new(&env, &yaml).await;
    assert_linear(&report, n + 1, n);
}
