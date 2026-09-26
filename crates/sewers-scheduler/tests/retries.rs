//! When retries start: exponential backoff with jitter, and retry times
//! that survive a scheduler restart instead of all firing at once.

mod common;

use std::time::{Duration, Instant};

use chrono::Utc;
use common::Env;
use sewers_core::{FailureKind, MetadataStore, RunState, TaskInstance, TaskState};

/// The gaps between consecutive attempts' starts of `task`.
fn gaps(env: &Env, task: &str) -> Vec<Duration> {
    let starts: Vec<Instant> = env
        .probe
        .start_times()
        .into_iter()
        .filter(|(t, _, _)| t == task)
        .map(|(_, _, at)| at)
        .collect();
    starts.windows(2).map(|w| w[1] - w[0]).collect()
}

#[tokio::test]
async fn retries_back_off_exponentially() {
    let env = Env::new();
    let dag = env.dag(
        "name: flaky\ndefaults: { retries: 3, retry_delay_secs: 1, retry_exponential_backoff: true }\ntasks:\n  - { id: t, run: { type: fake, fail_times: 3 } }\n",
    );
    let run = env.sched.create_run(&dag).await.unwrap();
    assert_eq!(env.sched.drive(&run).await.unwrap(), RunState::Success);
    let gaps = gaps(&env, "t");
    assert_eq!(gaps.len(), 3, "{gaps:?}");
    // Delays of 1 s, 2 s and 4 s, each waited for between half and all.
    let slack = Duration::from_millis(150);
    for (gap, full) in gaps.iter().zip([1u64, 2, 4]) {
        let full = Duration::from_secs(full);
        assert!(
            full / 2 <= *gap && *gap <= full + slack,
            "{gap:?} outside [{:?}, {full:?}]: {gaps:?}",
            full / 2
        );
    }
}

/// A run whose task `t` failed its first attempt `ago` before a scheduler
/// crashed, and waits to be retried.
async fn waiting_to_retry(env: &Env, yaml: &str, ago: Duration) -> String {
    let dag = env.dag(yaml);
    let run = env.sched.create_run(&dag).await.unwrap();
    let mut ti = TaskInstance::new("t");
    ti.state = TaskState::UpForRetry;
    ti.try_number = 1;
    ti.started_at = Some(Utc::now() - ago);
    ti.ended_at = Some(Utc::now() - chrono::TimeDelta::from_std(ago).unwrap());
    ti.last_error = Some("first attempt failed".into());
    env.store()
        .commit_batch(&run, vec![(TaskState::Pending, ti)])
        .await
        .unwrap();
    run
}

const RETRY_IN_2S: &str =
    "name: r\ntasks:\n  - { id: t, retries: 1, retry_delay_secs: 2, run: { type: fake } }\n";

#[tokio::test]
async fn a_restarted_scheduler_waits_out_retry_delays() {
    // Just failed: the retry is due in 2 s, not when the next scheduler
    // happens to start.
    let env = Env::new();
    let run = waiting_to_retry(&env, RETRY_IN_2S, Duration::ZERO).await;
    let resumed = Instant::now();
    assert_eq!(env.sched.drive(&run).await.unwrap(), RunState::Success);
    let (_, try_number, started) = env.probe.start_times()[0].clone();
    assert_eq!(try_number, 2);
    let waited = started - resumed;
    assert!(
        waited >= Duration::from_millis(1800),
        "retried after {waited:?}"
    );
}

#[tokio::test]
async fn overdue_retries_start_at_once_on_restart() {
    let env = Env::new();
    let run = waiting_to_retry(&env, RETRY_IN_2S, Duration::from_secs(10)).await;
    let resumed = Instant::now();
    assert_eq!(env.sched.drive(&run).await.unwrap(), RunState::Success);
    let waited = env.probe.start_times()[0].2 - resumed;
    assert!(
        waited < Duration::from_millis(500),
        "retried after {waited:?}"
    );
}

#[tokio::test]
async fn user_errors_are_not_retried() {
    // A bad query fails the same way every time: retrying only delays
    // telling someone.
    let env = Env::new();
    let dag = env.dag(
        "name: typo\ntasks:\n  - { id: t, retries: 3, run: { type: fake, fail_times: 9, fail_as: user } }\n",
    );
    let run = env.sched.create_run(&dag).await.unwrap();
    assert_eq!(env.sched.drive(&run).await.unwrap(), RunState::Failed);
    assert_eq!(env.probe.start_times().len(), 1, "retried a user error");
    let ti = &env.store().task_instances(&run).await.unwrap()["t"];
    assert_eq!(
        (ti.state, ti.failure),
        (TaskState::Failed, Some(FailureKind::User))
    );
}

#[tokio::test]
async fn other_failures_are_retried_and_recorded() {
    let env = Env::new();
    let dag = env.dag(
        "name: outage\ntasks:\n  - { id: t, retries: 2, run: { type: fake, fail_times: 9, fail_as: external } }\n",
    );
    let run = env.sched.create_run(&dag).await.unwrap();
    assert_eq!(env.sched.drive(&run).await.unwrap(), RunState::Failed);
    assert_eq!(env.probe.start_times().len(), 3);
    let ti = &env.store().task_instances(&run).await.unwrap()["t"];
    assert_eq!(ti.failure, Some(FailureKind::External));

    // Success clears it, like the error.
    let env = Env::new();
    let dag = env.dag(
        "name: blip\ntasks:\n  - { id: t, retries: 1, run: { type: fake, fail_times: 1, fail_as: external } }\n",
    );
    let run = env.sched.create_run(&dag).await.unwrap();
    assert_eq!(env.sched.drive(&run).await.unwrap(), RunState::Success);
    let ti = &env.store().task_instances(&run).await.unwrap()["t"];
    assert_eq!((ti.failure, ti.last_error.as_deref()), (None, None));
}
