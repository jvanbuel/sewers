//! The daemon's partition schedules: `schedule: partitions` (a run per
//! window when it closes), catch-up, and static partitions on a cron
//! schedule (a run per key per tick).

mod common;

use std::collections::BTreeSet;
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use common::{Env, task};
use sewers_core::{Dag, MetadataStore, RunRecord, RunState, RunTrigger};
use sewers_scheduler::Daemon;

/// A key of a seconds-level cron partition (`%Y-%m-%dT%H:%M:%S`).
fn key(t: DateTime<Utc>) -> String {
    t.format("%Y-%m-%dT%H:%M:%S").to_string()
}

fn whole_second(t: DateTime<Utc>) -> DateTime<Utc> {
    t - TimeDelta::nanoseconds(i64::from(t.timestamp_subsec_nanos()))
}

impl Env {
    /// Partitioned by one-second windows from `start`, scheduled per window.
    fn per_second(&self, name: &str, start: DateTime<Utc>, extra: &str, cfg: &str) -> Dag {
        self.dag(&format!(
            "name: {name}\npartitions: {{ cron: {{ schedule: '* * * * * *', start: '{}' }} }}\nschedule: partitions\nmax_active_runs: 16\n{extra}tasks:\n{}",
            key(start),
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

fn partitions(runs: &[RunRecord]) -> BTreeSet<String> {
    runs.iter()
        .map(|r| r.partition.clone().expect("partitioned run"))
        .collect()
}

#[tokio::test]
async fn runs_each_window_when_it_closes() {
    let env = Env::new();
    let start = whole_second(Utc::now()) - TimeDelta::hours(1);
    let served_from = Utc::now();
    env.serve(vec![env.per_second("win", start, "", "")], 2.5)
        .await;
    let runs = env.runs("win").await;
    assert!((2..=3).contains(&runs.len()), "{} runs", runs.len());
    for r in &runs {
        let p = r.partition.as_deref().unwrap();
        assert_eq!(r.run_id, format!("win__{p}"));
        assert_eq!(r.trigger, RunTrigger::Schedule);
        // For the window that just closed, which started a second earlier.
        assert_eq!(key(r.logical_time), p);
        assert!(r.logical_time + TimeDelta::seconds(1) <= r.created_at);
        // No window that closed before the daemon started (no catch-up).
        assert!(
            r.logical_time + TimeDelta::seconds(1) > served_from,
            "{r:?}"
        );
        assert_eq!(r.state, RunState::Success);
    }
}

#[tokio::test]
async fn catches_up_on_windows_missed_while_down() {
    let env = Env::new();
    let start = whole_second(Utc::now()) - TimeDelta::seconds(5);
    let dag = env.per_second("late", start, "catchup: true\n", "");
    env.serve(vec![dag], 1.5).await;
    let runs = env.runs("late").await;
    // Every window from the first to the last closed one, without gaps.
    let got = partitions(&runs);
    let last_closed = whole_second(Utc::now()) - TimeDelta::seconds(1);
    let mut want = BTreeSet::new();
    let mut t = start;
    while t < last_closed {
        want.insert(key(t));
        t += TimeDelta::seconds(1);
    }
    assert!(
        want.is_subset(&got) && got.len() <= want.len() + 1,
        "want {want:?}, got {got:?}"
    );
    assert!(runs.iter().all(|r| r.trigger == RunTrigger::Schedule));

    // A restarted daemon doesn't create them again.
    let before = runs.len();
    env.serve(
        vec![env.per_second("late", start, "catchup: true\n", "")],
        0.2,
    )
    .await;
    let after = env.runs("late").await.len();
    assert!(after <= before + 1, "{before} -> {after}");
}

#[tokio::test]
async fn catches_up_on_windows_missed_while_paused() {
    let env = Env::new();
    // Partitions start now, so everything catch-up creates is from while
    // the DAG was paused.
    let start = whole_second(Utc::now());
    let dag = env.per_second("resumed", start, "catchup: true\n", "");
    env.store().register_dag(dag.spec(), "api").await.unwrap();
    env.store().set_dag_paused("resumed", true).await.unwrap();
    let store = env.store().clone();
    let unpause = async {
        tokio::time::sleep(Duration::from_millis(2200)).await;
        store.set_dag_paused("resumed", false).await.unwrap();
    };
    let ((), ()) = tokio::join!(env.serve(vec![dag], 3.5), unpause);
    let got = partitions(&env.runs("resumed").await);
    // The windows that closed while paused were filled in afterwards.
    assert!(got.contains(&key(start)), "{got:?}");
    assert!(got.contains(&key(start + TimeDelta::seconds(1))), "{got:?}");
}

#[tokio::test]
async fn without_catchup_missed_windows_stay_missed() {
    let env = Env::new();
    let start = whole_second(Utc::now()) - TimeDelta::seconds(30);
    let served_from = Utc::now();
    env.serve(vec![env.per_second("nocatch", start, "", "")], 1.5)
        .await;
    let runs = env.runs("nocatch").await;
    assert!((1..=2).contains(&runs.len()), "{runs:?}");
    assert!(
        runs.iter()
            .all(|r| r.logical_time + TimeDelta::seconds(1) > served_from)
    );
}

#[tokio::test]
async fn busy_partitions_queue_instead_of_skipping() {
    // Unlike cron ticks, a partition's window is never dropped because the
    // DAG is busy: its run waits for a slot.
    let env = Env::new();
    let start = whole_second(Utc::now()) - TimeDelta::hours(1);
    let dag = env.dag(&format!(
        "name: busy\npartitions: {{ cron: {{ schedule: '* * * * * *', start: '{}' }} }}\nschedule: partitions\ntasks:\n{}",
        key(start),
        task("t", &[], "sleep_ms: 3000")
    ));
    env.serve(vec![dag], 2.5).await;
    let runs = env.runs("busy").await;
    assert!(runs.len() >= 2, "{runs:?}");
    assert_eq!(
        runs.iter().filter(|r| r.state == RunState::Queued).count(),
        runs.len() - 1
    );
}

#[tokio::test]
async fn two_daemons_create_each_partition_run_once() {
    let env = Env::new();
    let start = whole_second(Utc::now()) - TimeDelta::hours(1);
    let dag = env.per_second("shared", start, "", "sleep_ms: 50");
    let ttl = Duration::from_secs(30);
    let a = Daemon::new(env.scheduler("a", ttl), vec![dag.clone()]).unwrap();
    let b = Daemon::new(env.scheduler("b", ttl), vec![dag]).unwrap();
    let stop = || tokio::time::sleep(Duration::from_millis(2500));
    let (ra, rb) = tokio::join!(a.run(stop()), b.run(stop()));
    ra.unwrap();
    rb.unwrap();
    let runs = env.runs("shared").await;
    assert!((2..=3).contains(&runs.len()), "{runs:?}");
    for (run, starts) in env.starts_per_run() {
        assert_eq!(starts, 1, "run {run} was driven more than once");
    }
}

#[tokio::test]
async fn static_partitions_get_a_run_per_key_per_tick() {
    let env = Env::new();
    let dag = env.dag(&format!(
        "name: regions\npartitions: {{ static: [eu, us] }}\nschedule: '* * * * * *'\nmax_active_runs: 8\ntasks:\n{}",
        task("t", &[], "")
    ));
    env.serve(vec![dag], 2.5).await;
    let runs = env.runs("regions").await;
    assert!((4..=6).contains(&runs.len()), "{runs:?}");
    let mut per_tick: std::collections::BTreeMap<DateTime<Utc>, BTreeSet<String>> =
        Default::default();
    for r in &runs {
        per_tick
            .entry(r.logical_time)
            .or_default()
            .insert(r.partition.clone().unwrap());
        assert_eq!(r.trigger, RunTrigger::Schedule);
    }
    for keys in per_tick.values() {
        assert_eq!(keys.iter().collect::<Vec<_>>(), ["eu", "us"]);
    }
}

#[tokio::test]
async fn dags_writing_another_dags_assets_are_not_served() {
    let env = Env::new();
    let owner = env.dag(&format!(
        "name: owner\ntasks:\n  - {{ id: t, outputs: [lake/x], run: {{ type: fake }} }}\n{}",
        task("u", &[], "")
    ));
    env.store()
        .register_dag(owner.spec(), "other")
        .await
        .unwrap();
    let intruder = env.dag(
        "name: intruder\nschedule: '* * * * * *'\ntasks:\n  - { id: t, outputs: [lake/x], run: { type: fake } }\n",
    );
    let fine = env.dag(&format!(
        "name: fine\nschedule: '* * * * * *'\ntasks:\n{}",
        task("t", &[], "")
    ));
    // The daemon keeps serving the others.
    env.serve(vec![intruder, fine], 1.5).await;
    assert!(env.runs("intruder").await.is_empty());
    assert!(!env.runs("fine").await.is_empty());
    assert_eq!(env.store().get_dag("intruder").await.unwrap(), None);
}

#[tokio::test]
async fn paused_dags_do_not_catch_up() {
    let env = Env::new();
    let start = whole_second(Utc::now()) - TimeDelta::seconds(5);
    let dag = env.per_second("asleep", start, "catchup: true\n", "");
    env.store().register_dag(dag.spec(), "api").await.unwrap();
    env.store().set_dag_paused("asleep", true).await.unwrap();
    env.serve(vec![dag], 1.5).await;
    assert!(env.runs("asleep").await.is_empty());
}
