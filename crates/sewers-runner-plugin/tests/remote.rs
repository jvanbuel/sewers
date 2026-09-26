//! Protocol-2 plugins: the plugin submits attempts and answers questions
//! about them; the host does the waiting, for all attempts in one loop.
//! Against `fake-v2.py` (behaviour by `mode`, see its docstring).
#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use sewers_core::{FailureKind, RunConfig, TaskContext, TaskOutcome, TaskRunner};
use sewers_runner_plugin::PluginRunner;

struct Fake {
    dir: tempfile::TempDir,
    plugin: PluginRunner,
}

impl Fake {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let fake = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fake-v2.py");
        let wrapper = dir.path().join("sewers-runner-remote");
        std::fs::write(
            &wrapper,
            format!(
                "#!/bin/sh\nexport FAKE_STATE='{}'\nexec '{}' \"$@\"\n",
                dir.path().join("state").display(),
                fake.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();
        let plugin = loop {
            match PluginRunner::load("remote", &wrapper) {
                // Just written; another test thread forking may hold it.
                Err(e) if e.to_string().contains("Text file busy") => {
                    std::thread::sleep(Duration::from_millis(10))
                }
                other => break other.unwrap(),
            }
        };
        Self { dir, plugin }
    }

    fn ctx(&self, task: &str, timeout: Option<Duration>) -> TaskContext {
        TaskContext {
            run_id: "etl__2026-09-26".into(),
            task_id: task.into(),
            try_number: 1,
            started_at: chrono::Utc::now(),
            logical_time: chrono::Utc::now(),
            timeout,
            log_path: self.dir.path().join(format!("logs/{task}.log")),
            partition: None,
        }
    }

    fn state(&self, file: &str) -> PathBuf {
        self.dir.path().join("state").join(file)
    }

    /// `(call, attempt ids)` for every call made so far.
    fn calls(&self) -> Vec<(String, Vec<String>)> {
        std::fs::read_to_string(self.state("calls.jsonl"))
            .unwrap_or_default()
            .lines()
            .map(|l| {
                let v: serde_json::Value = serde_json::from_str(l).unwrap();
                let ids = v["attempts"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|a| a.as_str().unwrap().to_owned())
                    .collect();
                (v["call"].as_str().unwrap().to_owned(), ids)
            })
            .collect()
    }

    fn created(&self) -> usize {
        std::fs::read_to_string(self.state("created"))
            .unwrap_or_default()
            .lines()
            .count()
    }
}

fn mode(m: &str) -> RunConfig {
    serde_json::from_str(&format!(r#"{{"mode":"{m}"}}"#)).unwrap()
}

fn failure(outcome: TaskOutcome) -> sewers_core::Failure {
    match outcome {
        TaskOutcome::Failed(f) => f,
        other => panic!("expected a failure, got {other:?}"),
    }
}

#[test]
fn version_2_plugins_reattach() {
    let f = Fake::new();
    assert!(f.plugin.reattaches());
}

#[tokio::test]
async fn logs_arrive_while_the_attempt_runs() {
    let f = Fake::new();
    let ctx = f.ctx("t", None);
    let config = mode("slow");
    let run = f.plugin.run(&config, &ctx);
    tokio::pin!(run);
    // Part-way through, the first lines are in the log already.
    let early = tokio::select! {
        _ = &mut run => panic!("finished early"),
        _ = tokio::time::sleep(Duration::from_millis(700)) => {
            std::fs::read_to_string(&ctx.log_path).unwrap_or_default()
        }
    };
    assert!(early.contains("line 1"), "{early:?}");
    assert!(!early.contains("line 10"), "{early:?}");
    assert_eq!(run.await, TaskOutcome::Success);
    let log = std::fs::read_to_string(&ctx.log_path).unwrap();
    let expected: String = (1..=10).map(|i| format!("line {i}\n")).collect();
    assert_eq!(log, expected, "every line once, in order");
}

#[tokio::test]
async fn failures_come_from_submit_status_or_disappearing() {
    let f = Fake::new();
    let outcome = f.plugin.run(&mode("fail"), &f.ctx("a", None)).await;
    assert_eq!(
        outcome,
        TaskOutcome::failed_as(FailureKind::External, "the warehouse said 503")
    );
    let outcome = f.plugin.run(&mode("reject"), &f.ctx("b", None)).await;
    assert_eq!(
        outcome,
        TaskOutcome::failed_as(FailureKind::User, "no such image")
    );

    // Deleted behind sewers' back.
    let ctx = f.ctx("c", None);
    let config = mode("hang");
    let run = f.plugin.run(&config, &ctx);
    tokio::pin!(run);
    tokio::select! {
        _ = &mut run => panic!("hang returned"),
        _ = tokio::time::sleep(Duration::from_millis(300)) => {}
    }
    std::fs::remove_file(f.state(&format!("{}.json", ctx.attempt_id()))).unwrap();
    let f2 = failure(run.await);
    assert_eq!(f2.kind, FailureKind::External, "{f2:?}");
    assert!(f2.reason.contains("disappeared"), "{f2:?}");
}

#[tokio::test]
async fn one_status_call_covers_every_attempt() {
    let f = Fake::new();
    let ctxs: Vec<TaskContext> = (0..5).map(|i| f.ctx(&format!("t{i}"), None)).collect();
    let config = mode("slow");
    let runs = ctxs.iter().map(|c| f.plugin.run(&config, c));
    let outcomes = futures_join(runs).await;
    assert!(
        outcomes.iter().all(|o| *o == TaskOutcome::Success),
        "{outcomes:?}"
    );

    let calls = f.calls();
    let statuses: Vec<&Vec<String>> = calls
        .iter()
        .filter(|(c, _)| c == "status")
        .map(|(_, ids)| ids)
        .collect();
    assert!(
        statuses.iter().any(|ids| ids.len() == 5),
        "all five asked about at once: {statuses:?}"
    );
    // ~1.2 s at 50 ms is ~25 polls, whatever the number of attempts; one
    // call per attempt per poll would be ~125.
    assert!(statuses.len() < 60, "{} status calls", statuses.len());
    let logs = calls.iter().filter(|(c, _)| c == "logs").count();
    assert!(logs < 60, "{logs} logs calls");
}

async fn futures_join<F: std::future::Future>(futs: impl Iterator<Item = F>) -> Vec<F::Output> {
    let handles: Vec<_> = futs.map(Box::pin).collect();
    let mut out = Vec::new();
    // Polled together, as the scheduler's attempts are.
    let mut pending: Vec<_> = handles.into_iter().map(Some).collect();
    let mut results: Vec<Option<F::Output>> = pending.iter().map(|_| None).collect();
    std::future::poll_fn(|cx| {
        let mut done = true;
        for (i, slot) in pending.iter_mut().enumerate() {
            if let Some(fut) = slot {
                match fut.as_mut().poll(cx) {
                    std::task::Poll::Ready(v) => {
                        results[i] = Some(v);
                        *slot = None;
                    }
                    std::task::Poll::Pending => done = false,
                }
            }
        }
        if done {
            std::task::Poll::Ready(())
        } else {
            std::task::Poll::Pending
        }
    })
    .await;
    out.extend(results.into_iter().map(Option::unwrap));
    out
}

#[tokio::test]
async fn running_an_attempt_again_attaches_and_replays_its_log_once() {
    let f = Fake::new();
    let ctx = f.ctx("t", None);
    let config = mode("slow");
    // The watching scheduler goes away...
    let first = tokio::time::timeout(Duration::from_millis(500), f.plugin.run(&config, &ctx)).await;
    assert!(first.is_err(), "still running");
    // ...and the next one attaches.
    assert_eq!(f.plugin.run(&config, &ctx).await, TaskOutcome::Success);
    assert_eq!(f.created(), 1, "submitted once");
    let log = std::fs::read_to_string(&ctx.log_path).unwrap();
    assert!(log.contains("attached"), "{log}");
    for i in 1..=10 {
        assert_eq!(log.matches(&format!("line {i}\n")).count(), 1, "{log}");
    }
    // Dropping didn't cancel.
    assert!(!f.calls().iter().any(|(c, _)| c == "cancel"));
}

#[tokio::test]
async fn a_timeout_cancels_the_attempt() {
    let f = Fake::new();
    let ctx = f.ctx("t", Some(Duration::from_millis(400)));
    let outcome = f.plugin.run(&mode("hang"), &ctx).await;
    assert_eq!(failure(outcome).kind, FailureKind::Timeout);
    assert!(
        f.calls()
            .iter()
            .any(|(c, ids)| c == "cancel" && ids == &[ctx.attempt_id()])
    );
    assert!(!f.state(&format!("{}.json", ctx.attempt_id())).exists());
}

#[test]
fn plugins_lower_the_payloads_they_run() {
    let f = Fake::new();
    assert_eq!(f.plugin.payloads(), ["container"]);
    let payload: RunConfig = serde_json::from_str(r#"{"image":"etl:1"}"#).unwrap();
    let settings: RunConfig = serde_json::from_str(r#"{"where":"eu"}"#).unwrap();
    let lowered = f
        .plugin
        .lower("container", payload, &settings, f.dir.path())
        .unwrap();
    assert_eq!(
        serde_json::Value::Object(lowered),
        serde_json::json!({"mode": "ok", "image": "etl:1", "where": "eu"})
    );
}
