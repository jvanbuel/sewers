mod common;

use std::time::Duration;

use common::{Env, task};
use sewers_core::{Dag, MetadataStore, NewRun, RunRecord, RunState, RunTrigger};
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

#[tokio::test]
async fn registers_the_dags_it_serves() {
    let env = Env::new();
    let dag = env.scheduled("reg", Some(EVERY_SECOND), "");
    let owner = env.sched.owner().to_owned();
    env.serve(vec![dag.clone(), env.scheduled("other", None, "")], 0.3)
        .await;
    let names: Vec<_> = env
        .store()
        .list_dags()
        .await
        .unwrap()
        .into_iter()
        .map(|d| d.name)
        .collect();
    assert_eq!(names, ["other", "reg"]);
    let reg = env.store().get_dag("reg").await.unwrap().unwrap();
    assert_eq!(reg.dag_hash, sewers_core::dag_hash(dag.spec()));
    assert_eq!(reg.registered_by, owner);
}

/// Runs a daemon given `dags` for `secs` seconds while `during` runs.
async fn serve_while<F: std::future::Future>(
    env: &Env,
    dags: Vec<Dag>,
    secs: f64,
    during: F,
) -> F::Output {
    let daemon = Daemon::new(env.sched.clone(), dags).unwrap();
    let (served, out) = tokio::join!(
        daemon.run(tokio::time::sleep(Duration::from_secs_f64(secs))),
        during
    );
    served.unwrap();
    out
}

#[tokio::test]
async fn pushes_its_dags_once_and_keeps_newer_versions() {
    let env = Env::new();
    let v1 = env.scheduled("pushed", None, "");
    let v2 = env.scheduled("pushed", None, "sleep_ms: 1");
    let daemon = Daemon::new(env.scheduler("s", Duration::from_millis(100)), vec![v1]).unwrap();
    let store = env.store().clone();
    let push = async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        store.register_dag(v2.spec(), "alice").await.unwrap();
        // Several lease periods: no heartbeat puts its own version back.
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    let (served, ()) = tokio::join!(
        daemon.run(tokio::time::sleep(Duration::from_millis(700))),
        push
    );
    served.unwrap();
    let record = env.store().get_dag("pushed").await.unwrap().unwrap();
    assert_eq!(record.dag_hash, sewers_core::dag_hash(v2.spec()));
    assert_eq!(record.registered_by, "alice");
}

#[tokio::test]
async fn serves_dags_registered_before_it_started() {
    let env = Env::new();
    let dag = env.scheduled("elsewhere", Some(EVERY_SECOND), "");
    env.store().register_dag(dag.spec(), "alice").await.unwrap();
    env.serve(vec![], 2.5).await;
    assert!(env.runs("elsewhere").await.len() >= 2);
}

#[tokio::test]
async fn serves_dags_pushed_while_it_runs() {
    let env = Env::new();
    let dag = env.scheduled("late", Some(EVERY_SECOND), "");
    let store = env.store().clone();
    serve_while(&env, vec![], 3.0, async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        store.register_dag(dag.spec(), "alice").await.unwrap();
    })
    .await;
    assert!(env.runs("late").await.len() >= 2);
}

#[tokio::test]
async fn follows_new_versions_of_a_dag() {
    let env = Env::new();
    let quiet = env.scheduled("v", None, "");
    let ticking = env.scheduled("v", Some(EVERY_SECOND), "");
    let store = env.store().clone();
    let stopped_at = serve_while(&env, vec![quiet.clone()], 4.5, async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        store.register_dag(ticking.spec(), "alice").await.unwrap();
        tokio::time::sleep(Duration::from_millis(2200)).await;
        // And back: no schedule, no more runs.
        store.register_dag(quiet.spec(), "bob").await.unwrap();
        chrono::Utc::now()
    })
    .await;
    let runs = env.runs("v").await;
    assert!(runs.len() >= 2, "{} runs", runs.len());
    let hash = sewers_core::dag_hash(ticking.spec());
    assert!(runs.iter().all(|r| r.dag_hash == hash), "{runs:?}");
    // A tick just as it was pushed may still fire.
    let late = runs.iter().filter(|r| r.logical_time > stopped_at).count();
    assert!(
        late <= 1,
        "fired {late} times after the schedule was removed"
    );
}

#[tokio::test]
async fn keeps_serving_the_previous_version_if_it_cannot_run_the_new_one() {
    let env = Env::new();
    let good = env.scheduled("g", Some(EVERY_SECOND), "");
    // A runner this scheduler doesn't have (another host's plugin, say).
    let mut other = good.spec().clone();
    other.tasks[0].run.kind = "elsewhere".into();
    let store = env.store().clone();
    serve_while(&env, vec![good.clone()], 3.5, async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        store.register_dag(&other, "alice").await.unwrap();
    })
    .await;
    let runs = env.runs("g").await;
    assert!(runs.len() >= 3, "{} runs", runs.len());
    let hash = sewers_core::dag_hash(good.spec());
    assert!(runs.iter().all(|r| r.dag_hash == hash), "{runs:?}");
}

#[tokio::test]
async fn paused_dags_do_not_fire() {
    let env = Env::new();
    let dag = env.scheduled("paused", Some(EVERY_SECOND), "");
    // Paused before this daemon starts (e.g. from the API).
    env.store().register_dag(dag.spec(), "api").await.unwrap();
    env.store().set_dag_paused("paused", true).await.unwrap();
    env.serve(vec![dag], 2.5).await;
    assert!(env.runs("paused").await.is_empty());
    assert!(env.store().get_dag("paused").await.unwrap().unwrap().paused);
}

#[tokio::test]
async fn unpausing_resumes_firing() {
    let env = Env::new();
    let dag = env.scheduled("later", Some(EVERY_SECOND), "");
    env.store().register_dag(dag.spec(), "api").await.unwrap();
    env.store().set_dag_paused("later", true).await.unwrap();
    let store = env.store().clone();
    let unpause = async {
        tokio::time::sleep(Duration::from_millis(1200)).await;
        store.set_dag_paused("later", false).await.unwrap();
        chrono::Utc::now()
    };
    let ((), unpaused_at) = tokio::join!(env.serve(vec![dag], 3.5), unpause);
    let runs = env.runs("later").await;
    assert!((1..=3).contains(&runs.len()), "{} runs", runs.len());
    assert!(
        runs.iter().all(|r| r.logical_time >= unpaused_at),
        "a tick fired while paused: {runs:?}"
    );
}

#[tokio::test]
async fn max_active_runs_lets_scheduled_runs_overlap() {
    let env = Env::new();
    let dag = env.dag(&format!(
        "name: wide\nschedule: \"{EVERY_SECOND}\"\nmax_active_runs: 2\ntasks:\n{}",
        task("t", &[], "sleep_ms: 3000")
    ));
    env.serve(vec![dag], 2.5).await;
    let runs = env.runs("wide").await;
    assert_eq!(runs.len(), 2, "{runs:?}");
    assert!(runs.iter().all(|r| r.trigger == RunTrigger::Schedule));
    assert!(runs.iter().all(|r| r.started_at.is_some()), "{runs:?}");
}

/// A queued run created by another process (e.g. the API), and the daemon
/// that should start it; the short TTL makes it look for work often.
async fn queue_elsewhere(env: &Env, dag: &Dag, run_id: &str) {
    env.store().register_dag(dag.spec(), "api").await.unwrap();
    env.store()
        .create_run_with(NewRun::new(run_id, dag.spec()).queued())
        .await
        .unwrap();
}

#[tokio::test]
async fn starts_queued_runs_created_elsewhere() {
    let env = Env::new();
    let dag = env.scheduled("queued", None, "");
    queue_elsewhere(&env, &dag, "q1").await;
    Daemon::new(env.scheduler("d", Duration::from_millis(200)), vec![])
        .unwrap()
        .run(tokio::time::sleep(Duration::from_millis(1000)))
        .await
        .unwrap();
    let run = env.store().get_run("q1").await.unwrap().unwrap();
    assert_eq!(run.state, RunState::Success);
}

#[tokio::test]
async fn queued_runs_wait_for_a_free_slot() {
    let env = Env::new();
    let dag = env.scheduled("serial", None, "sleep_ms: 300");
    queue_elsewhere(&env, &dag, "q1").await;
    std::thread::sleep(Duration::from_millis(2));
    queue_elsewhere(&env, &dag, "q2").await;
    Daemon::new(env.scheduler("d", Duration::from_millis(200)), vec![])
        .unwrap()
        .run(tokio::time::sleep(Duration::from_millis(1500)))
        .await
        .unwrap();
    for id in ["q1", "q2"] {
        let run = env.store().get_run(id).await.unwrap().unwrap();
        assert_eq!(run.state, RunState::Success, "{id}");
    }
    assert_eq!(env.probe.peak_concurrency(), 1, "max_active_runs is 1");
    let q1 = env.store().get_run("q1").await.unwrap().unwrap();
    let q2 = env.store().get_run("q2").await.unwrap().unwrap();
    assert!(q2.started_at.unwrap() >= q1.ended_at.unwrap());
}

#[tokio::test]
async fn queued_runs_of_paused_dags_stay_queued() {
    let env = Env::new();
    let dag = env.scheduled("held", None, "");
    queue_elsewhere(&env, &dag, "q1").await;
    env.store().set_dag_paused("held", true).await.unwrap();
    Daemon::new(env.scheduler("d", Duration::from_millis(200)), vec![])
        .unwrap()
        .run(tokio::time::sleep(Duration::from_millis(800)))
        .await
        .unwrap();
    let run = env.store().get_run("q1").await.unwrap().unwrap();
    assert_eq!(run.state, RunState::Queued);
}

#[tokio::test]
async fn starts_runs_queued_elsewhere_without_waiting_for_a_scan() {
    let env = Env::new();
    let dag = env.scheduled("prompt", None, "");
    env.store().register_dag(dag.spec(), "api").await.unwrap();
    // Default 30s TTL: the periodic scan won't come round again in time.
    let daemon = Daemon::new(env.scheduler("d", Duration::from_secs(30)), vec![]).unwrap();
    let store = env.store().clone();
    let queue_later = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        store
            .create_run_with(NewRun::new("q1", dag.spec()).queued())
            .await
            .unwrap();
    };
    let (served, ()) = tokio::join!(
        daemon.run(tokio::time::sleep(Duration::from_millis(1300))),
        queue_later
    );
    served.unwrap();
    let run = env.store().get_run("q1").await.unwrap().unwrap();
    assert_eq!(run.state, RunState::Success);
}

#[tokio::test]
async fn archived_dags_are_not_served_until_restored() {
    let env = Env::new();
    let dag = env.scheduled("arch", Some(EVERY_SECOND), "");
    env.store().register_dag(dag.spec(), "alice").await.unwrap();
    env.store().set_dag_archived("arch", true).await.unwrap();
    let store = env.store().clone();
    let (quiet, archived_again_at) = serve_while(&env, vec![], 5.0, async {
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let quiet = store.list_runs().await.unwrap().is_empty();
        store.set_dag_archived("arch", false).await.unwrap();
        tokio::time::sleep(Duration::from_millis(2200)).await;
        store.set_dag_archived("arch", true).await.unwrap();
        (quiet, chrono::Utc::now())
    })
    .await;
    assert!(quiet, "an archived DAG fired");
    let runs = env.runs("arch").await;
    assert!(runs.len() >= 2, "{} runs after restoring", runs.len());
    let late = runs
        .iter()
        .filter(|r| r.logical_time > archived_again_at)
        .count();
    assert!(late <= 1, "fired {late} times after being archived again");
}

#[tokio::test]
async fn a_store_blip_doesnt_stop_the_daemon() {
    let env = Env::new();
    let dag = env.scheduled("tick", Some(EVERY_SECOND), "");
    let store = common::stealable::Stealable::new(env.store().clone());
    let sched = sewers_scheduler::Scheduler::new(store.clone(), env.registry.clone(), "/logs");
    // Once the daemon is up, a tick's look at the store fails.
    let blip = store.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(500)).await;
        blip.fail_next_get_dag();
    });
    Daemon::new(sched, vec![dag])
        .unwrap()
        .run(tokio::time::sleep(Duration::from_millis(3500)))
        .await
        .expect("kept serving");
    // The ticks after it still fired.
    assert!(env.runs("tick").await.len() >= 2);
}
