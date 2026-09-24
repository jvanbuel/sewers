mod common;

use std::time::Duration;

use common::{Env, task};
use sewers_core::{Dag, MetadataStore, RunRecord, RunState};
use sewers_scheduler::{Daemon, SchedulerError};

const EVERY_SECOND: &str = "* * * * * *";

impl Env {
    fn scheduled(&self, name: &str, schedule: Option<&str>, cfg: &str) -> Dag {
        let schedule = schedule
            .map(|s| format!("schedule: \"{s}\"\n"))
            .unwrap_or_default();
        self.dag(&format!(
            "name: {name}\n{schedule}tasks:\n{}",
            task("t", &[], cfg)
        ))
    }

    /// Runs the daemon for `secs` seconds, then shuts it down.
    async fn serve(&self, dags: Vec<Dag>, secs: f64) {
        Daemon::new(self.sched.clone(), dags)
            .unwrap()
            .run(tokio::time::sleep(Duration::from_secs_f64(secs)))
            .await
            .unwrap();
    }

    async fn runs(&self, dag: &str) -> Vec<RunRecord> {
        self.store()
            .list_runs()
            .await
            .unwrap()
            .into_iter()
            .filter(|r| r.dag_name == dag)
            .collect()
    }
}

#[tokio::test]
async fn fires_runs_on_schedule() {
    let env = Env::new();
    env.serve(vec![env.scheduled("tick", Some(EVERY_SECOND), "")], 2.5)
        .await;
    let runs = env.runs("tick").await;
    assert!((2..=3).contains(&runs.len()), "{} runs", runs.len());
    assert!(runs.iter().filter(|r| r.state == RunState::Success).count() >= 2);
}

#[tokio::test]
async fn skips_ticks_while_previous_run_is_active() {
    let env = Env::new();
    env.serve(
        vec![env.scheduled("slow", Some(EVERY_SECOND), "sleep_ms: 3000")],
        2.5,
    )
    .await;
    assert_eq!(env.runs("slow").await.len(), 1);
}

#[tokio::test]
async fn unscheduled_dags_never_fire() {
    let env = Env::new();
    env.serve(vec![env.scheduled("manual", None, "")], 1.5)
        .await;
    assert!(env.runs("manual").await.is_empty());
}

#[tokio::test]
async fn resumes_unfinished_runs_on_start() {
    let env = Env::new();
    // A run left `running` by a previous process (never driven here).
    let run_id = env
        .sched
        .create_run(&env.scheduled("leftover", None, ""))
        .await
        .unwrap();

    env.serve(vec![], 1.0).await;

    let run = env.store().get_run(&run_id).await.unwrap().unwrap();
    assert_eq!(run.state, RunState::Success);
}

#[tokio::test]
async fn two_daemons_fire_each_tick_once() {
    let env = Env::new();
    let dag = env.scheduled("shared", Some(EVERY_SECOND), "sleep_ms: 50");
    let ttl = Duration::from_secs(30);
    let a = Daemon::new(env.scheduler("a", ttl), vec![dag.clone()]).unwrap();
    let b = Daemon::new(env.scheduler("b", ttl), vec![dag]).unwrap();
    let stop = || tokio::time::sleep(Duration::from_millis(2500));
    let (ra, rb) = tokio::join!(a.run(stop()), b.run(stop()));
    ra.unwrap();
    rb.unwrap();

    let runs = env.runs("shared").await;
    assert!(
        (2..=3).contains(&runs.len()),
        "{} runs: {runs:?}",
        runs.len()
    );
    assert!(runs.iter().filter(|r| r.state == RunState::Success).count() >= 2);
    for (run, starts) in env.starts_per_run() {
        assert_eq!(starts, 1, "run {run} was driven more than once");
    }
}

#[tokio::test]
async fn daemons_share_the_one_active_run_per_dag_rule() {
    let env = Env::new();
    let dag = env.scheduled("slow", Some(EVERY_SECOND), "sleep_ms: 3000");
    let ttl = Duration::from_secs(30);
    let a = Daemon::new(env.scheduler("a", ttl), vec![dag.clone()]).unwrap();
    let b = Daemon::new(env.scheduler("b", ttl), vec![dag]).unwrap();
    let stop = || tokio::time::sleep(Duration::from_millis(2500));
    let (ra, rb) = tokio::join!(a.run(stop()), b.run(stop()));
    ra.unwrap();
    rb.unwrap();
    assert_eq!(env.runs("slow").await.len(), 1);
}

#[tokio::test]
async fn adopts_a_dead_schedulers_run_once_its_lease_expires() {
    let env = Env::new();
    let run_id = env
        .sched
        .create_run(&env.scheduled("orphan", None, ""))
        .await
        .unwrap();
    env.store()
        .acquire_lease(&run_id, "dead", Duration::from_millis(400))
        .await
        .unwrap();

    // Short TTL: the daemon looks for adoptable runs every TTL.
    Daemon::new(env.scheduler("heir", Duration::from_millis(200)), vec![])
        .unwrap()
        .run(tokio::time::sleep(Duration::from_millis(1500)))
        .await
        .unwrap();

    let run = env.store().get_run(&run_id).await.unwrap().unwrap();
    assert_eq!(run.state, RunState::Success);
}

#[tokio::test]
async fn shutdown_leaves_in_flight_runs_resumable() {
    let env = Env::new();
    env.serve(
        vec![env.scheduled("long", Some(EVERY_SECOND), "sleep_ms: 30000")],
        1.5,
    )
    .await;
    let runs = env.runs("long").await;
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].state, RunState::Running);
    // Its lease was handed back, so a restarted daemon (another owner here)
    // can resume it immediately rather than after the TTL.
    env.store()
        .acquire_lease(&runs[0].run_id, "restarted", Duration::from_secs(30))
        .await
        .unwrap();
}

#[tokio::test]
async fn rejects_duplicate_dag_names() {
    let env = Env::new();
    let a = env.scheduled("same", None, "");
    let b = env.scheduled("same", Some(EVERY_SECOND), "");
    let err = Daemon::new(env.sched.clone(), vec![a, b]).err().unwrap();
    assert!(
        matches!(err, SchedulerError::DuplicateDag(ref n) if n == "same"),
        "{err}"
    );
}
