//! Operator actions: cancelling active runs through commands, and clearing
//! finished runs so they run again.

mod common;

use std::time::Duration;

use common::{Entry, Env, task};
use sewers_core::{MetadataStore, NewRun, RunCommand, RunState, TaskState};
use sewers_scheduler::Daemon;

/// Renewals (and so command checks) every 100ms.
const TTL: Duration = Duration::from_millis(300);

impl Env {
    async fn wait_for_start(&self, task: &str) {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !self.probe.journal().contains(&Entry::Start(task.into())) {
            assert!(std::time::Instant::now() < deadline, "{task} never started");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

#[tokio::test]
async fn cancel_stops_a_running_run() {
    let env = Env::new();
    let dag = env.dag(&format!(
        "name: c\ntasks:\n{}{}",
        task("slow", &[], "sleep_ms: 5000"),
        task("after", &["slow"], "")
    ));
    let sched = env.scheduler("s", TTL);
    let run_id = sched.create_run(&dag).await.unwrap();
    let driving = tokio::spawn({
        let sched = sched.clone();
        let run_id = run_id.clone();
        async move { sched.drive(&run_id).await }
    });
    env.wait_for_start("slow").await;
    let started = std::time::Instant::now();
    env.store()
        .push_command(&run_id, RunCommand::Cancel, "tester")
        .await
        .unwrap();

    let state = tokio::time::timeout(Duration::from_secs(2), driving)
        .await
        .expect("cancelled promptly")
        .unwrap()
        .unwrap();
    assert_eq!(state, RunState::Failed);
    assert!(started.elapsed() < Duration::from_secs(2));
    // The attempt was aborted, not waited for.
    assert!(!env.probe.journal().contains(&Entry::End("slow".into())));
    let tis = env.store().task_instances(&run_id).await.unwrap();
    assert_eq!(tis["slow"].state, TaskState::Failed);
    let error = tis["slow"].last_error.as_deref().unwrap();
    assert!(error.contains("cancelled by tester"), "{error}");
    // Like Airflow's "mark run failed": tasks that never started are
    // skipped (so cleanup and alert tasks don't fire either).
    assert_eq!(tis["after"].state, TaskState::Skipped);
    assert!(
        env.store()
            .pending_commands(&run_id)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn cancelling_tasks_leaves_the_rest_running() {
    let env = Env::new();
    let dag = env.dag(&format!(
        "name: c\ndefaults: {{ retries: 3 }}\ntasks:\n{}{}",
        task("doomed", &[], "sleep_ms: 5000"),
        task("fine", &[], "sleep_ms: 400"),
    ));
    let sched = env.scheduler("s", TTL);
    let run_id = sched.create_run(&dag).await.unwrap();
    let driving = tokio::spawn({
        let sched = sched.clone();
        let run_id = run_id.clone();
        async move { sched.drive(&run_id).await }
    });
    env.wait_for_start("doomed").await;
    env.store()
        .push_command(
            &run_id,
            RunCommand::CancelTasks {
                tasks: vec!["doomed".into()],
            },
            "tester",
        )
        .await
        .unwrap();
    let state = tokio::time::timeout(Duration::from_secs(3), driving)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(state, RunState::Failed);
    // Cancelled tasks aren't retried; the others finish normally.
    assert_eq!(
        env.state_of(&run_id, "doomed").await,
        (TaskState::Failed, 1)
    );
    assert_eq!(env.state_of(&run_id, "fine").await, (TaskState::Success, 1));
}

#[tokio::test]
async fn a_queued_runs_commands_apply_when_it_starts() {
    let env = Env::new();
    let dag = env.dag(&format!("name: q\ntasks:\n{}", task("t", &[], "")));
    env.store().register_dag(dag.spec(), "s").await.unwrap();
    env.store()
        .create_run_with(NewRun::new("q1", dag.spec()).queued())
        .await
        .unwrap();
    env.store()
        .push_command("q1", RunCommand::Cancel, "tester")
        .await
        .unwrap();
    env.sched.start_queued("q").await.unwrap();
    assert_eq!(env.sched.drive("q1").await.unwrap(), RunState::Failed);
    assert!(env.probe.contexts().is_empty(), "no task started");
}

#[tokio::test]
async fn cleared_tasks_run_again_with_higher_attempt_numbers() {
    let env = Env::new();
    let dag = env.dag(&format!(
        "name: again\ntasks:\n{}{}",
        task("a", &[], ""),
        task("b", &["a"], "fail_times: 1")
    ));
    env.store().register_dag(dag.spec(), "s").await.unwrap();
    let (run_id, state) = env.sched.trigger(&dag).await.unwrap();
    assert_eq!(state, RunState::Failed);

    let tasks = dag.with_downstream(["b"]).unwrap();
    env.store().clear_tasks(&run_id, &tasks).await.unwrap();
    assert_eq!(
        env.sched.start_queued("again").await.unwrap(),
        std::slice::from_ref(&run_id)
    );
    assert_eq!(env.sched.drive(&run_id).await.unwrap(), RunState::Success);

    let tries: Vec<_> = env
        .probe
        .contexts()
        .into_iter()
        .map(|c| (c.task_id, c.try_number))
        .collect();
    assert_eq!(
        tries,
        [("a".into(), 1), ("b".into(), 1), ("b".into(), 2)],
        "only b ran again"
    );
}

#[tokio::test]
async fn a_serving_daemon_applies_commands_at_once() {
    let env = Env::new();
    let dag = env.dag(&format!(
        "name: d\ntasks:\n{}",
        task("slow", &[], "sleep_ms: 10000")
    ));
    env.store().register_dag(dag.spec(), "api").await.unwrap();
    env.store()
        .create_run_with(NewRun::new("r1", dag.spec()).queued())
        .await
        .unwrap();
    // The default TTL: renewals alone would take 10s to notice.
    let daemon = Daemon::new(env.scheduler("d", Duration::from_secs(30)), vec![]).unwrap();
    let store = env.store().clone();
    let probe = env.probe.clone();
    let cancel = async {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !probe.journal().contains(&Entry::Start("slow".into())) {
            assert!(std::time::Instant::now() < deadline, "never started");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        store
            .push_command("r1", RunCommand::Cancel, "api")
            .await
            .unwrap();
    };
    let (served, ()) = tokio::join!(
        daemon.run(tokio::time::sleep(Duration::from_millis(1500))),
        cancel
    );
    served.unwrap();
    let run = env.store().get_run("r1").await.unwrap().unwrap();
    assert_eq!(run.state, RunState::Failed);
}

#[tokio::test]
async fn a_serving_daemon_reruns_cleared_runs() {
    let env = Env::new();
    let dag = env.dag(&format!(
        "name: d\ntasks:\n{}",
        task("t", &[], "fail_times: 1")
    ));
    env.store().register_dag(dag.spec(), "api").await.unwrap();
    let (run_id, state) = env.sched.trigger(&dag).await.unwrap();
    assert_eq!(state, RunState::Failed);

    let daemon = Daemon::new(env.scheduler("d", Duration::from_secs(30)), vec![]).unwrap();
    let store = env.store().clone();
    let clear = async {
        tokio::time::sleep(Duration::from_millis(200)).await;
        store.clear_tasks(&run_id, &["t".to_owned()]).await.unwrap();
    };
    let (served, ()) = tokio::join!(
        daemon.run(tokio::time::sleep(Duration::from_millis(1200))),
        clear
    );
    served.unwrap();
    assert_eq!(
        env.store().get_run(&run_id).await.unwrap().unwrap().state,
        RunState::Success
    );
    assert_eq!(env.state_of(&run_id, "t").await, (TaskState::Success, 2));
}

/// Drives `run_id` on `sched` in the background.
fn drive_in_background(
    sched: &sewers_scheduler::Scheduler<sewers_core::MemoryStore>,
    run_id: &str,
) -> tokio::task::JoinHandle<Result<RunState, sewers_scheduler::SchedulerError>> {
    let sched = sched.clone();
    let run_id = run_id.to_owned();
    tokio::spawn(async move { sched.drive(&run_id).await })
}

fn tries(env: &Env, task: &str) -> Vec<u32> {
    env.probe
        .contexts()
        .into_iter()
        .filter(|c| c.task_id == task)
        .map(|c| c.try_number)
        .collect()
}

#[tokio::test]
async fn clearing_a_failed_task_of_a_running_run_runs_it_again() {
    let env = Env::new();
    let dag = env.dag(&format!(
        "name: c\ntasks:\n{}{}{}",
        task("flaky", &[], "fail_times: 1"),
        task("after", &["flaky"], ""),
        task("slow", &[], "sleep_ms: 1500"),
    ));
    let sched = env.scheduler("s", TTL);
    let run_id = sched.create_run(&dag).await.unwrap();
    let driving = drive_in_background(&sched, &run_id);
    // `flaky` fails (no retries) and `after` can't run, while `slow` goes on.
    env.wait_for_start("slow").await;
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let tis = env.store().task_instances(&run_id).await.unwrap();
        if tis["after"].state == TaskState::UpstreamFailed {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "{tis:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    env.store()
        .push_command(
            &run_id,
            RunCommand::Clear {
                tasks: dag.with_downstream(["flaky"]).unwrap(),
            },
            "tester",
        )
        .await
        .unwrap();

    let state = tokio::time::timeout(Duration::from_secs(5), driving)
        .await
        .expect("finished")
        .unwrap()
        .unwrap();
    assert_eq!(state, RunState::Success);
    assert_eq!(tries(&env, "flaky"), [1, 2]);
    assert_eq!(tries(&env, "after"), [1]);
    assert_eq!(tries(&env, "slow"), [1], "the rest of the run went on");
    let tis = env.store().task_instances(&run_id).await.unwrap();
    assert_eq!(tis["flaky"].state, TaskState::Success);
    assert_eq!(tis["flaky"].last_error, None);
}

#[tokio::test]
async fn clearing_a_running_task_starts_it_over() {
    let env = Env::new();
    let dag = env.dag(&format!(
        "name: c\ntasks:\n{}{}",
        task("work", &[], "sleep_ms: 600"),
        task("after", &["work"], ""),
    ));
    let sched = env.scheduler("s", TTL);
    let run_id = sched.create_run(&dag).await.unwrap();
    let driving = drive_in_background(&sched, &run_id);
    env.wait_for_start("work").await;
    env.store()
        .push_command(
            &run_id,
            RunCommand::Clear {
                tasks: vec!["work".into()],
            },
            "tester",
        )
        .await
        .unwrap();
    let state = tokio::time::timeout(Duration::from_secs(5), driving)
        .await
        .expect("finished")
        .unwrap()
        .unwrap();
    assert_eq!(state, RunState::Success);
    assert_eq!(tries(&env, "work"), [1, 2]);
    // The first attempt was stopped, not waited for.
    let ends = env
        .probe
        .journal()
        .iter()
        .filter(|e| **e == Entry::End("work".into()))
        .count();
    assert_eq!(ends, 1);
    assert_eq!(tries(&env, "after"), [1]);
}

#[tokio::test]
async fn marking_tasks_of_a_running_run() {
    let env = Env::new();
    let dag = env.dag(&format!(
        "name: m\ntasks:\n{}{}{}",
        task("stuck", &[], "sleep_ms: 5000"),
        task("next", &["stuck"], ""),
        task("optional", &["stuck"], ""),
    ));
    let sched = env.scheduler("s", TTL);
    let run_id = sched.create_run(&dag).await.unwrap();
    let driving = drive_in_background(&sched, &run_id);
    env.wait_for_start("stuck").await;
    // A pending task can be skipped before it starts...
    env.store()
        .push_command(
            &run_id,
            RunCommand::Mark {
                tasks: vec!["optional".into()],
                state: TaskState::Skipped,
            },
            "tester",
        )
        .await
        .unwrap();
    // ...and a running one declared done, stopping its attempt.
    env.store()
        .push_command(
            &run_id,
            RunCommand::Mark {
                tasks: vec!["stuck".into()],
                state: TaskState::Success,
            },
            "tester",
        )
        .await
        .unwrap();
    let state = tokio::time::timeout(Duration::from_secs(3), driving)
        .await
        .expect("finished promptly")
        .unwrap()
        .unwrap();
    assert_eq!(state, RunState::Success);
    assert!(!env.probe.journal().contains(&Entry::End("stuck".into())));
    assert_eq!(tries(&env, "next"), [1]);
    assert!(tries(&env, "optional").is_empty());
    let tis = env.store().task_instances(&run_id).await.unwrap();
    assert_eq!(tis["stuck"].state, TaskState::Success);
    assert_eq!(tis["optional"].state, TaskState::Skipped);
}

#[tokio::test]
async fn a_command_that_arrives_as_the_run_ends_still_applies() {
    let env = Env::new();
    let dag = env.dag(&format!(
        "name: late\ntasks:\n{}",
        task("a", &[], "sleep_ms: 300")
    ));
    // Renewals (the only other time commands are read) are far off.
    let sched = env.scheduler("s", Duration::from_secs(60));
    let run_id = sched.create_run(&dag).await.unwrap();
    let driving = drive_in_background(&sched, &run_id);
    env.wait_for_start("a").await;
    env.store()
        .push_command(
            &run_id,
            RunCommand::Clear {
                tasks: vec!["a".into()],
            },
            "tester",
        )
        .await
        .unwrap();
    let state = tokio::time::timeout(Duration::from_secs(5), driving)
        .await
        .expect("finished")
        .unwrap()
        .unwrap();
    assert_eq!(state, RunState::Success);
    assert_eq!(tries(&env, "a"), [1, 2]);
    assert!(
        env.store()
            .pending_commands(&run_id)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn a_command_that_arrives_as_the_run_is_finished_applies_to_the_finished_run() {
    let env = Env::new();
    let dag = env.dag(&format!("name: late\ntasks:\n{}", task("a", &[], "")));
    env.store().register_dag(dag.spec(), "s").await.unwrap();
    let store = common::stealable::Stealable::new(env.store().clone());
    let sched = sewers_scheduler::Scheduler::new(store.clone(), env.registry.clone(), "/logs");
    let run_id = sched.create_run(&dag).await.unwrap();
    // Too late for the scheduler to apply, but not refused: the run hadn't
    // finished yet when it was pushed.
    store.push_as_the_run_ends(
        &run_id,
        RunCommand::Clear {
            tasks: vec!["a".into()],
        },
    );
    assert_eq!(sched.drive(&run_id).await.unwrap(), RunState::Success);

    // It applied as to any finished run: queued to run `a` again.
    let run = env.store().get_run(&run_id).await.unwrap().unwrap();
    assert_eq!(run.state, RunState::Queued);
    let tis = env.store().task_instances(&run_id).await.unwrap();
    assert_eq!(tis["a"].state, TaskState::Pending);
    assert!(
        env.store()
            .pending_commands(&run_id)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn an_attempt_that_finishes_as_it_is_cleared_doesnt_end_the_next() {
    let env = Env::new();
    let dag = env.dag(&format!(
        "name: c\ntasks:\n{}{}",
        task("work", &[], "sleep_ms: 1500"),
        task("after", &["work"], ""),
    ));
    env.store().register_dag(dag.spec(), "s").await.unwrap();
    let store = common::stealable::Stealable::new(env.store().clone());
    // Renewals, which read commands, come about every second.
    let sched = sewers_scheduler::Scheduler::new(store.clone(), env.registry.clone(), "/logs")
        .with_lease_ttl(Duration::from_secs(3));
    let run_id = sched.create_run(&dag).await.unwrap();
    let driving = {
        let (sched, run_id) = (sched.clone(), run_id.clone());
        tokio::spawn(async move { sched.drive(&run_id).await })
    };
    env.wait_for_start("work").await;
    // The first attempt finishes while the scheduler applies the clear, so
    // its outcome waits to be handled until the second attempt is running.
    store.slow_commands(Duration::from_millis(800));
    env.store()
        .push_command(
            &run_id,
            RunCommand::Clear {
                tasks: vec!["work".into()],
            },
            "tester",
        )
        .await
        .unwrap();
    let state = tokio::time::timeout(Duration::from_secs(10), driving)
        .await
        .expect("finished")
        .unwrap()
        .unwrap();
    assert_eq!(state, RunState::Success);
    assert_eq!(tries(&env, "work"), [1, 2]);
    // `after` waited for the second attempt, not the first one's outcome.
    let journal = env.probe.journal();
    let second_end = journal
        .iter()
        .enumerate()
        .filter(|(_, e)| **e == Entry::End("work".into()))
        .nth(1)
        .map(|(i, _)| i)
        .expect("the second attempt ended");
    assert!(
        env.probe.position(Entry::Start("after".into())) > second_end,
        "{journal:?}"
    );
}
