//! Shipping attempt logs to a `LogStore`.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{Entry, Env, task};
use sewers_core::{
    AttemptRef, LogFuture, LogStore, MemoryLogs, MetadataStore, RunCommand, RunState,
};
use sewers_scheduler::Scheduler;

struct Logs {
    env: Env,
    logs: Arc<dyn LogStore>,
    sched: Scheduler<sewers_core::MemoryStore>,
    _dir: tempfile::TempDir,
}

impl Logs {
    fn new(logs: Arc<dyn LogStore>, flush: Duration) -> Self {
        let env = Env::new();
        let dir = tempfile::tempdir().unwrap();
        let sched = Scheduler::new(env.store().clone(), env.registry.clone(), dir.path())
            .with_log_store(logs.clone())
            .with_log_flush_interval(flush)
            .with_lease_ttl(Duration::from_millis(300));
        Self {
            env,
            logs,
            sched,
            _dir: dir,
        }
    }

    async fn text(&self, run: &str, task: &str, try_number: u32) -> String {
        let a = AttemptRef::new(run, task, try_number);
        String::from_utf8(self.logs.read(&a, 0, usize::MAX).await.unwrap()).unwrap()
    }
}

#[tokio::test]
async fn ships_each_attempts_log() {
    let l = Logs::new(Arc::new(MemoryLogs::new()), Duration::from_secs(60));
    let dag = l.env.dag(&format!(
        "name: d\ndefaults: {{ retries: 1 }}\ntasks:\n{}",
        task("t", &[], "output: [one, two], fail_times: 1")
    ));
    let (run, state) = l.sched.trigger(&dag).await.unwrap();
    assert_eq!(state, RunState::Success);
    // Shipped at the end of each attempt, even with a long flush interval.
    assert_eq!(l.text(&run, "t", 1).await, "one\ntwo\n");
    assert_eq!(l.text(&run, "t", 2).await, "one\ntwo\n");
    assert_eq!(l.text(&run, "t", 3).await, "");
}

#[tokio::test]
async fn ships_while_the_task_runs() {
    let l = Logs::new(Arc::new(MemoryLogs::new()), Duration::from_millis(50));
    let lines: Vec<String> = (0..10).map(|i| format!("line {i}")).collect();
    let dag = l.env.dag(&format!(
        "name: d\ntasks:\n{}",
        task(
            "t",
            &[],
            &format!("output: [{}], output_every_ms: 100", lines.join(", "))
        )
    ));
    let run_id = l.sched.create_run(&dag).await.unwrap();
    let driving = tokio::spawn({
        let sched = l.sched.clone();
        let run_id = run_id.clone();
        async move { sched.drive(&run_id).await }
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    let partial = l.text(&run_id, "t", 1).await;
    assert!(partial.starts_with("line 0\n"), "{partial:?}");
    assert!(!partial.contains("line 9"), "{partial:?}");
    driving.await.unwrap().unwrap();
    assert_eq!(l.text(&run_id, "t", 1).await, lines.join("\n") + "\n");
}

/// Delays every write, so a log shipped after the task's state was
/// committed would visibly be missing its end.
struct Slow(MemoryLogs);

impl LogStore for Slow {
    fn write<'a>(&'a self, a: &'a AttemptRef, offset: u64, bytes: &'a [u8]) -> LogFuture<'a, ()> {
        Box::pin(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            self.0.write(a, offset, bytes).await
        })
    }
    fn read<'a>(&'a self, a: &'a AttemptRef, offset: u64, max: usize) -> LogFuture<'a, Vec<u8>> {
        self.0.read(a, offset, max)
    }
}

#[tokio::test]
async fn a_finished_tasks_log_is_complete() {
    let l = Logs::new(Arc::new(Slow(MemoryLogs::new())), Duration::from_secs(60));
    let dag = l.env.dag(&format!(
        "name: d\ntasks:\n{}{}",
        task("a", &[], "output: [first, last]"),
        task("b", &["a"], "")
    ));
    let run_id = l.sched.create_run(&dag).await.unwrap();
    let driving = tokio::spawn({
        let sched = l.sched.clone();
        let run_id = run_id.clone();
        async move { sched.drive(&run_id).await }
    });
    // The moment `a` is recorded as succeeded, its log is all there.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let (state, _) = l.env.state_of(&run_id, "a").await;
        if state.is_terminal() {
            assert_eq!(l.text(&run_id, "a", 1).await, "first\nlast\n");
            break;
        }
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    driving.await.unwrap().unwrap();
}

#[tokio::test]
async fn cancelled_attempts_ship_what_they_wrote() {
    let l = Logs::new(Arc::new(MemoryLogs::new()), Duration::from_secs(60));
    let dag = l.env.dag(&format!(
        "name: d\ntasks:\n{}",
        task("t", &[], "output: [before], sleep_ms: 10000")
    ));
    let run_id = l.sched.create_run(&dag).await.unwrap();
    let driving = tokio::spawn({
        let sched = l.sched.clone();
        let run_id = run_id.clone();
        async move { sched.drive(&run_id).await }
    });
    while !l.env.probe.journal().contains(&Entry::Start("t".into())) {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    l.env
        .store()
        .push_command(&run_id, RunCommand::Cancel, "tester")
        .await
        .unwrap();
    assert_eq!(driving.await.unwrap().unwrap(), RunState::Failed);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while l.text(&run_id, "t", 1).await != "before\n" {
        assert!(tokio::time::Instant::now() < deadline, "never shipped");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
