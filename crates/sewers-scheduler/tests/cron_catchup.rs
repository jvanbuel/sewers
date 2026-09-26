//! `catchup: true` on cron schedules: every tick gets a run, including
//! ticks missed while no daemon ran, while the DAG was paused, or while
//! it was busy, back to the latest tick that has its run.

mod common;

use std::collections::BTreeSet;
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use common::{Env, task};
use sewers_core::{Dag, MetadataStore, RunRecord, RunState, RunTrigger};
use sewers_scheduler::{Daemon, MAX_CATCHUP_TICKS};

fn whole_second(t: DateTime<Utc>) -> DateTime<Utc> {
    t - TimeDelta::nanoseconds(i64::from(t.timestamp_subsec_nanos()))
}

impl Env {
    /// A DAG ticking every second.
    fn every_second(&self, name: &str, extra: &str, cfg: &str) -> Dag {
        self.dag(&format!(
            "name: {name}\nschedule: '* * * * * *'\nmax_active_runs: 16\n{extra}tasks:\n{}",
            task("t", &[], cfg)
        ))
    }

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

fn ticks(runs: &[RunRecord]) -> BTreeSet<DateTime<Utc>> {
    runs.iter().map(|r| r.logical_time).collect()
}

/// Every second from `from` to `to`, both included.
fn seconds(from: DateTime<Utc>, to: DateTime<Utc>) -> BTreeSet<DateTime<Utc>> {
    let mut all = BTreeSet::new();
    let mut t = from;
    while t <= to {
        all.insert(t);
        t += TimeDelta::seconds(1);
    }
    all
}

#[tokio::test]
async fn catches_up_on_ticks_missed_while_down() {
    let env = Env::new();
    let dag = env.every_second("late", "catchup: true\n", "");
    // The last tick a daemon fired, before going down for a while.
    let last = whole_second(Utc::now()) - TimeDelta::seconds(5);
    env.sched.create_run_at(&dag, last).await.unwrap();
    env.serve(vec![dag], 1.5).await;

    let runs = env.runs("late").await;
    let got = ticks(&runs);
    let want = seconds(last, whole_second(Utc::now()) - TimeDelta::seconds(1));
    assert!(want.is_subset(&got), "want {want:?}, got {got:?}");
    assert!(runs.iter().all(|r| r.trigger == RunTrigger::Schedule));

    // A restarted daemon doesn't create them again.
    let before = runs.len();
    env.serve(vec![env.every_second("late", "catchup: true\n", "")], 0.2)
        .await;
    let after = env.runs("late").await.len();
    assert!(after <= before + 2, "{before} -> {after}");
}

#[tokio::test]
async fn a_first_start_does_not_catch_up_on_history() {
    // With no scheduled run yet, there is nothing to catch up from.
    let env = Env::new();
    let served_from = whole_second(Utc::now());
    env.serve(vec![env.every_second("fresh", "catchup: true\n", "")], 1.5)
        .await;
    let runs = env.runs("fresh").await;
    assert!((1..=2).contains(&runs.len()), "{runs:?}");
    assert!(
        runs.iter().all(|r| r.logical_time >= served_from),
        "{runs:?}"
    );
}

#[tokio::test]
async fn without_catchup_missed_ticks_stay_missed() {
    let env = Env::new();
    let dag = env.every_second("nocatch", "", "");
    let last = whole_second(Utc::now()) - TimeDelta::seconds(30);
    env.sched.create_run_at(&dag, last).await.unwrap();
    let served_from = whole_second(Utc::now());
    env.serve(vec![dag], 1.5).await;
    let runs = env.runs("nocatch").await;
    assert!((2..=3).contains(&runs.len()), "{runs:?}");
    assert!(
        runs.iter()
            .all(|r| r.logical_time == last || r.logical_time >= served_from),
        "{runs:?}"
    );
}

#[tokio::test]
async fn busy_ticks_queue_instead_of_being_skipped() {
    // Without catch-up a tick is dropped while the DAG has
    // `max_active_runs` unfinished runs; with it, the tick's run waits.
    let env = Env::new();
    let dag = env.dag(&format!(
        "name: busy\nschedule: '* * * * * *'\ncatchup: true\ntasks:\n{}",
        task("t", &[], "sleep_ms: 3000")
    ));
    env.serve(vec![dag], 2.5).await;
    let runs = env.runs("busy").await;
    assert!(runs.len() >= 2, "{runs:?}");
    assert_eq!(
        runs.iter().filter(|r| r.state == RunState::Queued).count(),
        runs.len() - 1,
        "{runs:?}"
    );
    // Consecutive ticks, without gaps.
    let got = ticks(&runs);
    let (first, last) = (*got.first().unwrap(), *got.last().unwrap());
    assert_eq!(got, seconds(first, last));
}

#[tokio::test]
async fn catches_up_on_ticks_missed_while_paused() {
    let env = Env::new();
    let dag = env.every_second("resumed", "catchup: true\n", "");
    env.store().register_dag(dag.spec(), "api").await.unwrap();
    let last = whole_second(Utc::now());
    env.sched.create_run_at(&dag, last).await.unwrap();
    env.store().set_dag_paused("resumed", true).await.unwrap();
    let store = env.store().clone();
    let unpause = async {
        tokio::time::sleep(Duration::from_millis(2200)).await;
        store.set_dag_paused("resumed", false).await.unwrap();
    };
    let ((), ()) = tokio::join!(env.serve(vec![dag], 3.5), unpause);
    let got = ticks(&env.runs("resumed").await);
    // The ticks while paused were filled in afterwards.
    let want = seconds(last, last + TimeDelta::seconds(2));
    assert!(want.is_subset(&got), "want {want:?}, got {got:?}");
}

#[tokio::test]
async fn paused_dags_do_not_catch_up() {
    let env = Env::new();
    let dag = env.every_second("asleep", "catchup: true\n", "");
    env.store().register_dag(dag.spec(), "api").await.unwrap();
    env.store().set_dag_paused("asleep", true).await.unwrap();
    env.sched
        .create_run_at(&dag, whole_second(Utc::now()) - TimeDelta::seconds(5))
        .await
        .unwrap();
    env.serve(vec![dag], 1.5).await;
    assert_eq!(env.runs("asleep").await.len(), 1);
}

#[tokio::test]
async fn catch_up_is_capped_to_the_newest_ticks() {
    let env = Env::new();
    let dag = env.every_second("ancient", "catchup: true\n", "");
    let last = whole_second(Utc::now()) - TimeDelta::hours(2);
    env.sched.create_run_at(&dag, last).await.unwrap();
    let served_from = whole_second(Utc::now());
    env.serve(vec![dag], 0.5).await;
    let mut got = ticks(&env.runs("ancient").await);
    assert!(got.remove(&last));
    // The newest MAX_CATCHUP_TICKS ticks, and maybe one more fired while
    // serving, without gaps; nothing older.
    assert!(
        (MAX_CATCHUP_TICKS..=MAX_CATCHUP_TICKS + 1).contains(&got.len()),
        "{} runs",
        got.len()
    );
    let (first, newest) = (*got.first().unwrap(), *got.last().unwrap());
    assert_eq!(got, seconds(first, newest));
    assert!(newest >= served_from, "{newest} < {served_from}");
}
