use std::sync::Arc;
use std::time::Duration;

use sewers::daemon::Daemon;
use sewers::runner::Runners;
use sewers::store::RunRecord;
use sewers::{Dag, RunState, Scheduler, Store};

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

    fn dag(&self, name: &str, schedule: Option<&str>, script: &str) -> Dag {
        let schedule = schedule
            .map(|s| format!("schedule: \"{s}\"\n"))
            .unwrap_or_default();
        Dag::from_yaml_str(
            &format!(
                "name: {name}\n{schedule}tasks:\n  - id: t\n    run: {{ type: process, cwd: ., command: [sh, -c, {script:?}] }}\n"
            ),
            self.dir.path(),
        )
        .unwrap()
    }

    /// Runs the daemon for `secs` seconds, then shuts it down.
    async fn serve(&self, dags: Vec<Dag>, secs: f64) {
        Daemon::new(self.sched.clone(), dags)
            .unwrap()
            .run(tokio::time::sleep(Duration::from_secs_f64(secs)))
            .await
            .unwrap();
    }

    fn runs(&self, dag: &str) -> Vec<RunRecord> {
        self.sched
            .store()
            .list_runs()
            .unwrap()
            .into_iter()
            .filter(|r| r.dag.name == dag)
            .collect()
    }
}

const EVERY_SECOND: &str = "* * * * * *";

#[tokio::test]
async fn fires_runs_on_schedule() {
    let env = Env::new();
    env.serve(vec![env.dag("tick", Some(EVERY_SECOND), "true")], 2.5)
        .await;
    let runs = env.runs("tick");
    assert!((2..=3).contains(&runs.len()), "{} runs", runs.len());
    assert!(runs.iter().filter(|r| r.state == RunState::Success).count() >= 2);
}

#[tokio::test]
async fn skips_ticks_while_previous_run_is_active() {
    let env = Env::new();
    env.serve(vec![env.dag("slow", Some(EVERY_SECOND), "sleep 3")], 2.5)
        .await;
    assert_eq!(env.runs("slow").len(), 1);
}

#[tokio::test]
async fn unscheduled_dags_never_fire() {
    let env = Env::new();
    env.serve(vec![env.dag("manual", None, "true")], 1.5).await;
    assert!(env.runs("manual").is_empty());
}

#[tokio::test]
async fn resumes_unfinished_runs_on_start() {
    let env = Env::new();
    // A run left `running` by a previous process (never driven here).
    let dag = env.dag("leftover", None, "touch resumed");
    let run_id = env.sched.create_run(&dag).await.unwrap();

    env.serve(vec![], 1.0).await;

    let run = env.sched.store().get_run(&run_id).unwrap().unwrap();
    assert_eq!(run.state, RunState::Success);
    assert!(env.dir.path().join("resumed").exists());
}

#[tokio::test]
async fn shutdown_leaves_in_flight_runs_resumable() {
    let env = Env::new();
    env.serve(vec![env.dag("long", Some(EVERY_SECOND), "sleep 30")], 1.5)
        .await;
    let runs = env.runs("long");
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].state, RunState::Running);
}

#[test]
fn rejects_duplicate_dag_names() {
    let env = Env::new();
    let a = env.dag("same", None, "true");
    let b = env.dag("same", Some(EVERY_SECOND), "true");
    assert!(Daemon::new(env.sched.clone(), vec![a, b]).is_err());
}
