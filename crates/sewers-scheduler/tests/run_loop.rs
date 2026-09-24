mod common;

use std::sync::Arc;

use common::{Entry, Env, empty, logs_dir, ruled, task};
use sewers_core::{
    DagError, MemoryStore, MetadataStore, RunState, RunnerRegistry, TaskInstance, TaskState,
};
use sewers_scheduler::{Scheduler, SchedulerError};

#[tokio::test]
async fn runs_diamond_in_dependency_order() {
    let env = Env::new();
    let yaml = format!(
        "name: diamond\ntasks:\n{}{}{}{}",
        task("a", &[], ""),
        task("b", &["a"], ""),
        task("c", &["a"], ""),
        task("d", &["b", "c"], ""),
    );
    let (run_id, state) = env.sched.trigger(&env.dag(&yaml)).await.unwrap();
    assert_eq!(state, RunState::Success);

    let p = &env.probe;
    assert!(p.position(Entry::End("a".into())) < p.position(Entry::Start("b".into())));
    assert!(p.position(Entry::End("a".into())) < p.position(Entry::Start("c".into())));
    assert!(p.position(Entry::End("b".into())) < p.position(Entry::Start("d".into())));
    assert!(p.position(Entry::End("c".into())) < p.position(Entry::Start("d".into())));

    for t in ["a", "b", "c", "d"] {
        assert_eq!(env.state_of(&run_id, t).await, (TaskState::Success, 1));
    }
    let run = env.store().get_run(&run_id).await.unwrap().unwrap();
    assert_eq!(run.state, RunState::Success);
    assert!(run.ended_at.is_some());
}

#[tokio::test]
async fn hands_runners_a_per_attempt_context() {
    let env = Env::new();
    let yaml = format!("name: ctx\ntasks:\n{}", task("t", &[], "fail_times: 1"));
    let dag = env.dag(&yaml.replace("id: t,", "id: t, retries: 1,"));
    let (run_id, _) = env.sched.trigger(&dag).await.unwrap();
    let ctxs = env.probe.contexts();
    assert_eq!(ctxs.len(), 2);
    for (i, ctx) in ctxs.iter().enumerate() {
        let attempt = i as u32 + 1;
        assert_eq!(
            (ctx.run_id.as_str(), ctx.task_id.as_str()),
            (run_id.as_str(), "t")
        );
        assert_eq!(ctx.try_number, attempt);
        assert_eq!(
            ctx.log_path,
            logs_dir()
                .join(&run_id)
                .join("t")
                .join(format!("attempt-{attempt}.log"))
        );
    }
}

#[tokio::test]
async fn failure_propagates_downstream_only() {
    let env = Env::new();
    let yaml = format!(
        "name: failing\ntasks:\n{}{}{}{}{}",
        task("a", &[], ""),
        task("b", &["a"], "fail_times: 99"),
        task("c", &["a"], ""),
        task("d", &["b", "c"], ""),
        task("e", &["d"], ""),
    );
    let (run_id, state) = env.sched.trigger(&env.dag(&yaml)).await.unwrap();
    assert_eq!(state, RunState::Failed);
    assert_eq!(env.state_of(&run_id, "a").await.0, TaskState::Success);
    assert_eq!(env.state_of(&run_id, "b").await, (TaskState::Failed, 1));
    assert_eq!(env.state_of(&run_id, "c").await.0, TaskState::Success);
    assert_eq!(
        env.state_of(&run_id, "d").await,
        (TaskState::UpstreamFailed, 0)
    );
    assert_eq!(
        env.state_of(&run_id, "e").await,
        (TaskState::UpstreamFailed, 0)
    );
    assert_eq!(
        env.last_error(&run_id, "b").await.as_deref(),
        Some("scripted failure 1")
    );
}

#[tokio::test]
async fn retries_until_success() {
    let env = Env::new();
    let yaml = format!(
        "name: flaky\ndefaults: {{ retries: 2 }}\ntasks:\n{}{}",
        task("flaky", &[], "fail_times: 2"),
        task("after", &["flaky"], ""),
    );
    let (run_id, state) = env.sched.trigger(&env.dag(&yaml)).await.unwrap();
    assert_eq!(state, RunState::Success);
    assert_eq!(
        env.state_of(&run_id, "flaky").await,
        (TaskState::Success, 3)
    );
    assert_eq!(env.last_error(&run_id, "flaky").await, None);
    assert_eq!(
        env.state_of(&run_id, "after").await,
        (TaskState::Success, 1)
    );
}

#[tokio::test]
async fn exhausted_retries_fail_the_task() {
    let env = Env::new();
    let yaml = format!(
        "name: hopeless\ndefaults: {{ retries: 1 }}\ntasks:\n{}{}",
        task("t", &[], "fail_times: 99"),
        task("after", &["t"], ""),
    );
    let (run_id, state) = env.sched.trigger(&env.dag(&yaml)).await.unwrap();
    assert_eq!(state, RunState::Failed);
    assert_eq!(env.state_of(&run_id, "t").await, (TaskState::Failed, 2));
    assert_eq!(
        env.state_of(&run_id, "after").await.0,
        TaskState::UpstreamFailed
    );
}

#[tokio::test]
async fn respects_max_active_tasks() {
    let env = Env::new();
    let yaml = format!(
        "name: serial\nmax_active_tasks: 1\ntasks:\n{}{}{}",
        task("a", &[], "sleep_ms: 30"),
        task("b", &[], "sleep_ms: 30"),
        task("c", &[], "sleep_ms: 30"),
    );
    let (_, state) = env.sched.trigger(&env.dag(&yaml)).await.unwrap();
    assert_eq!(state, RunState::Success);
    assert_eq!(env.probe.peak_concurrency(), 1);
}

#[tokio::test]
async fn runs_independent_tasks_concurrently() {
    let env = Env::new();
    let yaml = format!(
        "name: parallel\ntasks:\n{}{}{}",
        task("a", &[], "sleep_ms: 100"),
        task("b", &[], "sleep_ms: 100"),
        task("c", &[], "sleep_ms: 100"),
    );
    let (_, state) = env.sched.trigger(&env.dag(&yaml)).await.unwrap();
    assert_eq!(state, RunState::Success);
    assert_eq!(env.probe.peak_concurrency(), 3);
}

#[tokio::test]
async fn cleanup_and_alert_tasks_run_after_failure() {
    let env = Env::new();
    let yaml = format!(
        "name: rules\ntasks:\n{}{}{}{}",
        task("work", &[], "fail_times: 99"),
        task("publish", &["work"], ""),
        ruled("cleanup", &["work"], "all_done", ""),
        ruled("alert", &["work"], "one_failed", ""),
    );
    let (run_id, state) = env.sched.trigger(&env.dag(&yaml)).await.unwrap();
    assert_eq!(state, RunState::Failed, "the work task still failed");
    assert_eq!(
        env.state_of(&run_id, "publish").await.0,
        TaskState::UpstreamFailed
    );
    assert_eq!(env.state_of(&run_id, "cleanup").await.0, TaskState::Success);
    assert_eq!(env.state_of(&run_id, "alert").await.0, TaskState::Success);
}

#[tokio::test]
async fn unneeded_alert_is_skipped_and_run_succeeds() {
    let env = Env::new();
    let yaml = format!(
        "name: rules\ntasks:\n{}{}{}{}",
        task("work", &[], ""),
        ruled("alert", &["work"], "one_failed", ""),
        // Skips propagate through all_success but not through none_failed.
        task("after_alert", &["alert"], ""),
        ruled("report", &["alert", "work"], "none_failed", ""),
    );
    let (run_id, state) = env.sched.trigger(&env.dag(&yaml)).await.unwrap();
    assert_eq!(state, RunState::Success);
    assert_eq!(
        env.state_of(&run_id, "alert").await,
        (TaskState::Skipped, 0)
    );
    assert_eq!(
        env.state_of(&run_id, "after_alert").await,
        (TaskState::Skipped, 0)
    );
    assert_eq!(env.state_of(&run_id, "report").await.0, TaskState::Success);
}

#[tokio::test]
async fn one_success_fires_without_waiting_for_slow_siblings() {
    let env = Env::new();
    let yaml = format!(
        "name: race\ntasks:\n{}{}{}",
        task("fast", &[], ""),
        task("slow", &[], "sleep_ms: 300"),
        ruled("first", &["fast", "slow"], "one_success", ""),
    );
    let (run_id, state) = env.sched.trigger(&env.dag(&yaml)).await.unwrap();
    assert_eq!(state, RunState::Success);
    assert_eq!(env.state_of(&run_id, "first").await.0, TaskState::Success);
    let p = &env.probe;
    assert!(p.position(Entry::Start("first".into())) < p.position(Entry::End("slow".into())));
}

/// Seeds a task's persisted state as a crashed scheduler would have left it.
async fn seed(store: &MemoryStore, run_id: &str, task: &str, path: &[TaskState]) {
    let mut from = TaskState::Pending;
    for &to in path {
        let mut ti = TaskInstance::new(task);
        ti.state = to;
        ti.try_number = u32::from(matches!(to, TaskState::Running));
        store.commit_batch(run_id, vec![(from, ti)]).await.unwrap();
        from = to;
    }
}

#[tokio::test]
async fn recovers_run_interrupted_mid_task() {
    let env = Env::new();
    let yaml = format!(
        "name: crashy\ntasks:\n{}{}{}",
        task("a", &[], "").replace("id: a,", "id: a, retries: 1,"),
        task("b", &[], ""),
        task("c", &["a", "b"], ""),
    );
    let run_id = env.sched.create_run(&env.dag(&yaml)).await.unwrap();
    seed(
        env.store(),
        &run_id,
        "a",
        &[TaskState::Queued, TaskState::Running],
    )
    .await;
    seed(env.store(), &run_id, "b", &[TaskState::Queued]).await;

    // A fresh scheduler (no in-memory state) over the same store.
    let restarted = Scheduler::new(env.store().clone(), env.registry.clone(), "/logs");
    assert_eq!(restarted.drive(&run_id).await.unwrap(), RunState::Success);
    // The orphaned attempt counted as a failure and was retried.
    assert_eq!(env.state_of(&run_id, "a").await, (TaskState::Success, 2));
    assert_eq!(env.state_of(&run_id, "b").await, (TaskState::Success, 1));
    assert_eq!(env.state_of(&run_id, "c").await, (TaskState::Success, 1));

    // Driving a finished run is a no-op.
    let report = restarted.drive_with_stats(&run_id).await.unwrap();
    assert_eq!(report.state, RunState::Success);
    assert_eq!(report.stats.commits, 0);
}

#[tokio::test]
async fn orphaned_attempt_without_retries_fails() {
    let env = Env::new();
    let yaml = format!(
        "name: crashy\ntasks:\n{}{}",
        task("a", &[], ""),
        task("b", &["a"], "")
    );
    let run_id = env.sched.create_run(&env.dag(&yaml)).await.unwrap();
    seed(
        env.store(),
        &run_id,
        "a",
        &[TaskState::Queued, TaskState::Running],
    )
    .await;

    assert_eq!(env.sched.drive(&run_id).await.unwrap(), RunState::Failed);
    assert_eq!(env.state_of(&run_id, "a").await, (TaskState::Failed, 1));
    assert_eq!(
        env.state_of(&run_id, "b").await.0,
        TaskState::UpstreamFailed
    );
    assert!(env.probe.journal().is_empty(), "nothing was re-run");
}

#[tokio::test]
async fn unknown_runs_are_reported() {
    let env = Env::new();
    let err = env.sched.drive("nope").await.unwrap_err();
    assert!(
        matches!(err, SchedulerError::UnknownRun(ref id) if id == "nope"),
        "{err}"
    );
}

#[tokio::test]
async fn refuses_runs_whose_runner_is_not_registered() {
    let env = Env::new();
    let yaml = format!("name: needs_fake\ntasks:\n{}", task("t", &[], ""));
    let run_id = env.sched.create_run(&env.dag(&yaml)).await.unwrap();

    // Same store, but a binary built without the `fake` runner.
    let bare = Scheduler::new(
        env.store().clone(),
        Arc::new(RunnerRegistry::new()),
        "/logs",
    );
    let err = bare.drive(&run_id).await.unwrap_err();
    assert!(
        matches!(err, SchedulerError::Dag(DagError::UnknownRunner { ref kind, .. }) if kind == "fake"),
        "{err}"
    );
    assert_eq!(
        env.state_of(&run_id, "t").await,
        (TaskState::Pending, 0),
        "untouched"
    );
}

// ---- Scaling: the loop's work must stay linear in DAG size. These count
// work instead of timing it, so they are deterministic.

async fn drive_new(env: &Env, yaml: &str) -> sewers_scheduler::RunReport {
    let run_id = env.sched.create_run(&env.dag(yaml)).await.unwrap();
    let report = env.sched.drive_with_stats(&run_id).await.unwrap();
    assert_eq!(report.state, RunState::Success);
    report
}

#[track_caller]
fn assert_linear(report: &sewers_scheduler::RunReport, tasks: u64, edges: u64) {
    let budget = 3 * (tasks + edges) + 10;
    assert!(
        report.stats.tasks_examined <= budget,
        "examined {} task slots for V={tasks}, E={edges} (budget {budget})",
        report.stats.tasks_examined
    );
    // At most one commit per loop pass: the initial pass, one per task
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
        yaml += &empty(&format!("t{i}"), &deps);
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
        yaml += &empty(&format!("t{i}"), &[]);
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
        yaml += &empty(id, &[]);
    }
    yaml += &empty("join", &ids);
    let report = drive_new(&env, &yaml).await;
    assert_linear(&report, n + 1, n);
}

#[tokio::test]
async fn a_panicking_runner_fails_the_task_instead_of_hanging_the_run() {
    let env = Env::new();
    let yaml = format!(
        "name: buggy\ntasks:\n{}{}{}",
        task("boom", &[], "panic: true"),
        task("after", &["boom"], ""),
        ruled("cleanup", &["boom"], "all_done", ""),
    );
    let dag = env.dag(&yaml);
    let (run_id, state) =
        tokio::time::timeout(std::time::Duration::from_secs(5), env.sched.trigger(&dag))
            .await
            .expect("run hung after a runner panic")
            .unwrap();
    assert_eq!(state, RunState::Failed);
    assert_eq!(env.state_of(&run_id, "boom").await, (TaskState::Failed, 1));
    let err = env.last_error(&run_id, "boom").await.unwrap();
    assert!(err.contains("panicked"), "{err}");
    assert_eq!(
        env.state_of(&run_id, "after").await.0,
        TaskState::UpstreamFailed
    );
    assert_eq!(env.state_of(&run_id, "cleanup").await.0, TaskState::Success);
}

#[tokio::test]
async fn attempts_see_the_runs_logical_time() {
    let env = Env::new();
    let dag = env.dag(&format!(
        "name: logical\ndefaults: {{ retries: 1 }}\ntasks:\n{}",
        task("t", &[], "fail_times: 1")
    ));
    // Manual run: its creation time, the same on every attempt.
    let (run_id, _) = env.sched.trigger(&dag).await.unwrap();
    let created = env
        .store()
        .get_run(&run_id)
        .await
        .unwrap()
        .unwrap()
        .created_at;
    let ctxs = env.probe.contexts();
    assert_eq!(ctxs.len(), 2);
    assert!(ctxs.iter().all(|c| c.logical_time == created), "{ctxs:?}");

    // Scheduled run: its tick.
    let tick: chrono::DateTime<chrono::Utc> = "2026-09-24T12:00:00Z".parse().unwrap();
    let run_id = env.sched.create_run_at(&dag, tick).await.unwrap();
    env.store()
        .register_dag(dag.spec(), env.sched.owner())
        .await
        .unwrap();
    assert_eq!(
        env.sched.start_queued(dag.name()).await.unwrap(),
        std::slice::from_ref(&run_id)
    );
    env.sched.drive(&run_id).await.unwrap();
    let scheduled: Vec<_> = env
        .probe
        .contexts()
        .into_iter()
        .filter(|c| c.run_id == run_id)
        .collect();
    assert_eq!(scheduled.len(), 2);
    assert!(
        scheduled.iter().all(|c| c.logical_time == tick),
        "{scheduled:?}"
    );
}

#[tokio::test]
async fn scheduled_runs_queue_until_started() {
    let env = Env::new();
    let dag = env.dag(&format!("name: q\ntasks:\n{}", task("t", &[], "")));
    let tick: chrono::DateTime<chrono::Utc> = "2026-09-24T12:00:00Z".parse().unwrap();
    let run_id = env.sched.create_run_at(&dag, tick).await.unwrap();
    let run = env.store().get_run(&run_id).await.unwrap().unwrap();
    assert_eq!(run.state, RunState::Queued);
    assert_eq!(run.trigger, sewers_core::RunTrigger::Schedule);

    // Driving a queued run would bypass max_active_runs.
    let err = env.sched.drive(&run_id).await.unwrap_err();
    assert!(
        matches!(err, SchedulerError::RunQueued(ref id) if *id == run_id),
        "{err}"
    );
    assert!(env.probe.contexts().is_empty());
}
