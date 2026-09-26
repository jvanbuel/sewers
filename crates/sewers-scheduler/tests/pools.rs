//! Pools in the run loop: tasks with `pool:` wait for a slot of their pool,
//! shared by every run (and scheduler), handed out by priority and then
//! first come, first served.

mod common;

use std::time::{Duration, Instant};

use common::{Entry, Env};
use sewers_core::{BreakerSettings, BreakerState, MetadataStore, Pool, RunState, TaskState};

impl Env {
    async fn pool(&self, name: &str, slots: u32) {
        self.store()
            .set_pool(&Pool {
                name: name.into(),
                slots,
                description: None,
                breaker: None,
            })
            .await
            .unwrap();
    }

    /// Creates `n` runs of `yaml` and drives them all at once.
    async fn drive_runs(&self, yaml: &str, n: usize) -> Vec<RunState> {
        let dag = self.dag(yaml);
        let mut ids = Vec::new();
        for _ in 0..n {
            ids.push(self.sched.create_run(&dag).await.unwrap());
        }
        let drives = ids.iter().map(|id| self.sched.drive(id));
        futures_util::future::join_all(drives)
            .await
            .into_iter()
            .map(Result::unwrap)
            .collect()
    }
}

/// A DAG of `n` independent fake tasks `t0`… in `pool`, each sleeping `ms`.
fn pooled(name: &str, n: usize, pool: &str, ms: u64, extra: &str) -> String {
    let mut yaml = format!("name: {name}\n{extra}tasks:\n");
    for i in 0..n {
        yaml +=
            &format!("  - {{ id: t{i}, pool: {pool}, run: {{ type: fake, sleep_ms: {ms} }} }}\n");
    }
    yaml
}

#[tokio::test]
async fn a_pool_limits_tasks_across_runs() {
    let env = Env::new();
    env.pool("warehouse", 2).await;
    let states = env
        .drive_runs(&pooled("load", 4, "warehouse", 100, ""), 3)
        .await;
    assert!(states.iter().all(|s| *s == RunState::Success), "{states:?}");
    // 12 tasks, each run allowing 16 at once, but the pool only 2.
    assert_eq!(env.probe.peak_concurrency(), 2);
    let pool = &env.store().pools().await.unwrap()[0];
    assert_eq!((pool.running, pool.waiting), (0, 0), "all slots returned");
}

#[tokio::test]
async fn a_freed_slot_is_taken_at_once() {
    // The runs are driven separately, so the second learns that the slot
    // is free from the store, not from the first run's driver.
    let env = Env::new();
    env.pool("p", 1).await;
    let started = Instant::now();
    let states = env.drive_runs(&pooled("one", 1, "p", 300, ""), 3).await;
    assert!(states.iter().all(|s| *s == RunState::Success));
    let took = started.elapsed();
    assert!(
        took < Duration::from_millis(1500),
        "3 x 300 ms one after another took {took:?}"
    );
    assert_eq!(env.probe.peak_concurrency(), 1);
}

#[tokio::test]
async fn higher_priority_work_goes_ahead_of_a_backlog() {
    // Question 8: a backfill fills the pool's line; an urgent job arriving
    // later gets the next free slot instead of waiting behind it.
    let env = Env::new();
    env.pool("warehouse", 1).await;
    let backfill = env.dag(
        "name: backfill\ntasks:\n  - { id: bulk, pool: warehouse, run: { type: fake, sleep_ms: 100 } }\n",
    );
    let finance = env.dag(
        "name: finance\npriority: 10\ntasks:\n  - { id: report, pool: warehouse, run: { type: fake, sleep_ms: 10 } }\n",
    );
    let mut ids = Vec::new();
    for _ in 0..6 {
        ids.push(env.sched.create_run(&backfill).await.unwrap());
    }
    let bulk = futures_util::future::join_all(ids.iter().map(|id| env.sched.drive(id)));
    let urgent = async {
        tokio::time::sleep(Duration::from_millis(150)).await;
        let id = env.sched.create_run(&finance).await.unwrap();
        env.sched.drive(&id).await.unwrap()
    };
    let (bulk, urgent) = tokio::join!(bulk, urgent);
    assert!(bulk.into_iter().all(|s| s.unwrap() == RunState::Success));
    assert_eq!(urgent, RunState::Success);
    let journal = env.probe.journal();
    let report = env.probe.position(Entry::Start("report".into()));
    let bulk_before = journal[..report]
        .iter()
        .filter(|e| **e == Entry::Start("bulk".into()))
        .count();
    // The one or two backfill tasks started before it arrived, then it.
    assert!(bulk_before <= 3, "{journal:?}");
}

#[tokio::test]
async fn equal_priorities_are_first_come_first_served() {
    let env = Env::new();
    env.pool("p", 1).await;
    let dag = |name: &str| {
        env.dag(&format!(
            "name: {name}\ntasks:\n  - {{ id: {name}, pool: p, run: {{ type: fake, sleep_ms: 50 }} }}\n"
        ))
    };
    let (first, second, third) = (dag("first"), dag("second"), dag("third"));
    let a = env.sched.create_run(&first).await.unwrap();
    let b = env.sched.create_run(&second).await.unwrap();
    let c = env.sched.create_run(&third).await.unwrap();
    let staggered = |id: String, ms: u64| {
        let sched = env.sched.clone();
        async move {
            tokio::time::sleep(Duration::from_millis(ms)).await;
            sched.drive(&id).await.unwrap()
        }
    };
    tokio::join!(staggered(a, 0), staggered(b, 10), staggered(c, 20));
    let starts: Vec<_> = env
        .probe
        .journal()
        .into_iter()
        .filter_map(|e| match e {
            Entry::Start(t) => Some(t),
            Entry::End(_) => None,
        })
        .collect();
    assert_eq!(starts, ["first", "second", "third"]);
}

#[tokio::test]
async fn a_run_asks_only_for_slots_it_can_use() {
    // With max_active_tasks: 1, taking more slots would leave them idle
    // while other runs wait.
    let env = Env::new();
    env.pool("p", 5).await;
    let store = env.store().clone();
    let yaml = pooled("narrow", 4, "p", 80, "max_active_tasks: 1\n");
    let run = env.drive_runs(&yaml, 1);
    let watch = async {
        let mut most = 0;
        let deadline = Instant::now() + Duration::from_millis(250);
        while Instant::now() < deadline {
            let p = &store.pools().await.unwrap()[0];
            most = most.max(p.running + p.waiting);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        most
    };
    let (states, most) = tokio::join!(run, watch);
    assert_eq!(states, [RunState::Success]);
    assert_eq!(most, 1);
}

#[tokio::test]
async fn a_task_in_an_unknown_pool_fails() {
    let env = Env::new();
    let states = env
        .drive_runs(&pooled("lost", 1, "nowhere", 10, ""), 1)
        .await;
    assert_eq!(states, [RunState::Failed]);
    let run = &env.store().list_runs().await.unwrap()[0].run_id;
    assert_eq!(env.state_of(run, "t0").await, (TaskState::Failed, 0));
    let error = env.last_error(run, "t0").await.unwrap();
    assert!(error.contains("pool `nowhere`"), "{error}");
    assert!(env.probe.journal().is_empty());
}

#[tokio::test]
async fn a_closed_pool_holds_tasks_until_it_opens() {
    // Waiting for a slot isn't a stalled run.
    let env = Env::new();
    env.pool("p", 0).await;
    let yaml = pooled("held", 1, "p", 10, "");
    let run = env.drive_runs(&yaml, 1);
    let open = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(env.probe.journal().is_empty(), "started in a closed pool");
        env.pool("p", 1).await;
    };
    let (states, ()) = tokio::join!(run, open);
    assert_eq!(states, [RunState::Success]);
}

impl Env {
    /// A pool of 5 slots whose breaker trips after 2 failures and cools
    /// down for a second.
    async fn guarded_pool(&self, name: &str) {
        self.store()
            .set_pool(&Pool {
                name: name.into(),
                slots: 5,
                description: None,
                breaker: Some(BreakerSettings {
                    failures: 2,
                    window_secs: 60,
                    cooldown_secs: 1,
                    probe_timeout_secs: 30,
                }),
            })
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn a_tripped_breaker_holds_tasks_back_until_a_probe_succeeds() {
    let env = Env::new();
    env.guarded_pool("p").await;
    // Both fail once with an outage, which trips the breaker; their
    // retries wait out the cooldown, then go one at a time: the probe,
    // then the other once the probe has closed the breaker.
    let yaml = "name: flaky\ntasks:\n\
        - { id: a, pool: p, retries: 1, retry_delay_secs: 0, run: { type: fake, sleep_ms: 200, fail_times: 1, fail_as: external } }\n\
        - { id: b, pool: p, retries: 1, retry_delay_secs: 0, run: { type: fake, sleep_ms: 200, fail_times: 1, fail_as: external } }\n";
    let started = Instant::now();
    let states = tokio::time::timeout(Duration::from_secs(10), env.drive_runs(yaml, 1))
        .await
        .expect("the run waits out the cooldown, not forever");
    assert_eq!(states, [RunState::Success]);
    let retries: Vec<Instant> = env
        .probe
        .start_times()
        .into_iter()
        .filter(|(_, try_number, _)| *try_number == 2)
        .map(|(_, _, at)| at)
        .collect();
    assert_eq!(retries.len(), 2);
    let (probe, other) = (retries[0].min(retries[1]), retries[0].max(retries[1]));
    assert!(
        probe - started >= Duration::from_millis(1000),
        "the probe waited for the cooldown"
    );
    assert!(
        other - probe >= Duration::from_millis(200),
        "the other waited for the probe to succeed"
    );
    let pool = &env.store().pools().await.unwrap()[0];
    assert_eq!(pool.breaker, BreakerState::Closed);
}

#[tokio::test]
async fn the_probe_is_the_task_that_usually_finishes_soonest() {
    let env = Env::new();
    env.guarded_pool("p").await;
    let slow = "name: slow\ntasks:\n  - { id: t, pool: p, run: { type: fake, sleep_ms: 1100 } }\n";
    let quick = "name: quick\ntasks:\n  - { id: t, pool: p, run: { type: fake, sleep_ms: 10 } }\n";
    // Their history: slow takes a second, quick next to nothing.
    env.drive_runs(slow, 1).await;
    env.drive_runs(quick, 1).await;
    // Trip the breaker.
    let trip = "name: trip\ntasks:\n\
        - { id: a, pool: p, run: { type: fake, fail_times: 1, fail_as: external } }\n\
        - { id: b, pool: p, run: { type: fake, fail_times: 1, fail_as: external } }\n";
    assert_eq!(env.drive_runs(trip, 1).await, [RunState::Failed]);
    assert!(matches!(
        env.store().pools().await.unwrap()[0].breaker,
        BreakerState::Open { .. }
    ));

    // Slow gets in line first; quick still probes.
    let first = env.drive_runs(slow, 1);
    let second = async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        env.drive_runs(quick, 1).await
    };
    let (a, b) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(first, second)
    })
    .await
    .unwrap();
    assert_eq!((a, b), (vec![RunState::Success], vec![RunState::Success]));
    let starts = env.probe.contexts();
    let mut last_two = Vec::new();
    for c in &starts[starts.len() - 2..] {
        let run = env.store().get_run(&c.run_id).await.unwrap().unwrap();
        last_two.push(run.dag_name);
    }
    assert_eq!(last_two, ["quick", "slow"]);
}
