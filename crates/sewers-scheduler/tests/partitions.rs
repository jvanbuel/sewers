//! Partitioned runs: what tasks see, what they materialise, and backfills.

mod common;

use common::{Env, task};
use sewers_core::{Dag, MaterializationQuery, MetadataStore, NewRun, RunState, RunTrigger};
use sewers_scheduler::{BackfillRequest, BackfillSkip, SchedulerError};

fn utc(s: &str) -> chrono::DateTime<chrono::Utc> {
    s.parse().unwrap()
}

impl Env {
    /// `extract` -> `load` (writes `lake/orders`), partitioned daily.
    fn daily(&self, name: &str, load_cfg: &str) -> Dag {
        self.dag(&format!(
            "name: {name}\npartitions: {{ daily: {{ start: 2026-01-01 }} }}\nmax_active_runs: 2\ntasks:\n{}  - {{ id: load, depends_on: [extract], outputs: [lake/{name}], run: {{ type: fake{} }} }}\n",
            task("extract", &[], ""),
            if load_cfg.is_empty() { String::new() } else { format!(", {load_cfg}") },
        ))
    }

    async fn materialized(&self, asset: &str) -> Vec<(Option<String>, String, u32)> {
        self.store()
            .materializations(MaterializationQuery::asset(asset))
            .await
            .unwrap()
            .into_iter()
            .rev()
            .map(|m| {
                let t = m.task().expect("written by a task").clone();
                (m.partition, t.task_id, t.try_number)
            })
            .collect()
    }
}

#[tokio::test]
async fn partitioned_runs_tell_tasks_their_window() {
    let env = Env::new();
    let dag = env.daily("orders", "");
    let (run_id, state) = env
        .sched
        .trigger_partition(&dag, "2026-09-23")
        .await
        .unwrap();
    assert_eq!(state, RunState::Success);
    let run = env.store().get_run(&run_id).await.unwrap().unwrap();
    assert_eq!(run.partition.as_deref(), Some("2026-09-23"));
    assert_eq!(run.trigger, RunTrigger::Manual);
    // The logical time is the window's start.
    assert_eq!(run.logical_time, utc("2026-09-23T00:00:00Z"));

    let ctx = &env.probe.contexts()[0];
    let p = ctx.partition.as_ref().expect("partition in context");
    assert_eq!(p.key, "2026-09-23");
    let w = p.window.unwrap();
    assert_eq!(w.start, utc("2026-09-23T00:00:00Z"));
    assert_eq!(w.end, utc("2026-09-24T00:00:00Z"));
    assert_eq!(ctx.logical_time, w.start);
}

#[tokio::test]
async fn successful_tasks_materialise_their_outputs() {
    let env = Env::new();
    let dag = env.daily("orders", "fail_times: 1");
    let dag = {
        // One retry, so `load` succeeds on its second attempt.
        let mut spec = dag.spec().clone();
        spec.defaults.retries = Some(1);
        Dag::from_spec(spec).unwrap()
    };
    env.sched
        .trigger_partition(&dag, "2026-09-23")
        .await
        .unwrap();
    assert_eq!(
        env.materialized("lake/orders").await,
        [(Some("2026-09-23".into()), "load".into(), 2)]
    );
}

#[tokio::test]
async fn failed_tasks_materialise_nothing() {
    let env = Env::new();
    let dag = env.daily("orders", "fail_times: 1");
    let (_, state) = env
        .sched
        .trigger_partition(&dag, "2026-09-23")
        .await
        .unwrap();
    assert_eq!(state, RunState::Failed);
    assert!(env.materialized("lake/orders").await.is_empty());
}

#[tokio::test]
async fn unpartitioned_runs_materialise_the_whole_asset() {
    let env = Env::new();
    let dag = env.dag(&format!(
        "name: report\ntasks:\n{}  - {{ id: publish, depends_on: [build], outputs: [marts/report], run: {{ type: fake }} }}\n",
        task("build", &[], "")
    ));
    env.sched.trigger(&dag).await.unwrap();
    assert_eq!(
        env.materialized("marts/report").await,
        [(None, "publish".into(), 1)]
    );
    assert_eq!(env.probe.contexts()[0].partition, None);
}

#[tokio::test]
async fn partition_keys_are_checked() {
    let env = Env::new();
    let dag = env.daily("orders", "");
    for bad in ["2025-12-31", "2026-9-23", "eu"] {
        let err = env.sched.trigger_partition(&dag, bad).await.unwrap_err();
        assert!(matches!(err, SchedulerError::Partition(_)), "{bad}: {err}");
    }
    let plain = env.dag(&format!("name: plain\ntasks:\n{}", task("t", &[], "")));
    assert!(matches!(
        env.sched.trigger_partition(&plain, "2026-09-23").await,
        Err(SchedulerError::NotPartitioned(_))
    ));
    // A partitioned DAG's runs need a partition.
    assert!(matches!(
        env.sched.trigger(&dag).await,
        Err(SchedulerError::PartitionRequired(_))
    ));
    assert!(env.store().list_runs().await.unwrap().is_empty());
}

fn req(from: Option<&str>, to: Option<&str>, missing_only: bool) -> BackfillRequest {
    BackfillRequest {
        from: from.map(Into::into),
        to: to.map(Into::into),
        missing_only,
        by: "tester".into(),
        ..BackfillRequest::default()
    }
}

#[tokio::test]
async fn backfills_queue_a_run_per_partition() {
    let env = Env::new();
    let dag = env.daily("orders", "");
    env.store().register_dag(dag.spec(), "test").await.unwrap();
    let bf = env
        .sched
        .backfill(&dag, &req(Some("2026-09-01"), Some("2026-09-04"), false))
        .await
        .unwrap();
    assert!(bf.skipped.is_empty());
    // What it did is on record.
    assert_eq!(
        env.store().get_backfill(&bf.id).await.unwrap(),
        Some(bf.clone())
    );
    assert_eq!(
        (
            bf.dag.as_str(),
            bf.from.as_deref(),
            bf.to.as_deref(),
            bf.by.as_str()
        ),
        ("orders", Some("2026-09-01"), Some("2026-09-04"), "tester")
    );
    let runs: Vec<_> = {
        let mut runs = Vec::new();
        for id in &bf.queued {
            runs.push(env.store().get_run(id).await.unwrap().unwrap());
        }
        runs
    };
    assert_eq!(
        runs.iter()
            .map(|r| r.partition.as_deref().unwrap())
            .collect::<Vec<_>>(),
        ["2026-09-01", "2026-09-02", "2026-09-03", "2026-09-04"]
    );
    for r in &runs {
        assert_eq!(r.state, RunState::Queued);
        assert_eq!(r.trigger, RunTrigger::Backfill { id: bf.id.clone() });
        assert_eq!(
            r.logical_time,
            utc(&format!("{}T00:00:00Z", r.partition.as_deref().unwrap()))
        );
    }
    // `max_active_runs: 2` throttles them.
    assert_eq!(env.sched.start_queued("orders").await.unwrap().len(), 2);
}

#[tokio::test]
async fn backfills_skip_partitions_with_active_runs() {
    let env = Env::new();
    let dag = env.daily("orders", "");
    env.store().register_dag(dag.spec(), "test").await.unwrap();
    env.store()
        .create_run_with(
            NewRun::new("busy", dag.spec())
                .partition("2026-09-02")
                .queued(),
        )
        .await
        .unwrap();
    let bf = env
        .sched
        .backfill(&dag, &req(Some("2026-09-01"), Some("2026-09-03"), false))
        .await
        .unwrap();
    assert_eq!(bf.queued.len(), 2);
    assert_eq!(
        bf.skipped,
        [("2026-09-02".to_owned(), BackfillSkip::Active("busy".into()))]
    );
}

#[tokio::test]
async fn backfills_can_skip_materialised_partitions() {
    let env = Env::new();
    let dag = env.daily("orders", "");
    env.store().register_dag(dag.spec(), "test").await.unwrap();
    env.sched
        .trigger_partition(&dag, "2026-09-02")
        .await
        .unwrap();
    let bf = env
        .sched
        .backfill(&dag, &req(Some("2026-09-01"), Some("2026-09-03"), true))
        .await
        .unwrap();
    assert_eq!(bf.queued.len(), 2);
    assert_eq!(
        bf.skipped,
        [("2026-09-02".to_owned(), BackfillSkip::Materialized)]
    );
    // Without outputs there is nothing to check.
    let plain = env.dag(&format!(
        "name: plain\npartitions: {{ static: [eu, us] }}\ntasks:\n{}",
        task("t", &[], "")
    ));
    assert!(matches!(
        env.sched.backfill(&plain, &req(None, None, true)).await,
        Err(SchedulerError::NoOutputs(_))
    ));
}

#[tokio::test]
async fn backfills_of_static_partitions_default_to_every_key() {
    let env = Env::new();
    let dag = env.dag(&format!(
        "name: regions\npartitions: {{ static: [eu, us, apac] }}\ntasks:\n{}",
        task("t", &[], "")
    ));
    let bf = env
        .sched
        .backfill(&dag, &req(None, None, false))
        .await
        .unwrap();
    let mut keys = Vec::new();
    for id in &bf.queued {
        keys.push(
            env.store()
                .get_run(id)
                .await
                .unwrap()
                .unwrap()
                .partition
                .unwrap(),
        );
    }
    assert_eq!(keys, ["eu", "us", "apac"]);
    // Time partitions need a range.
    let daily = env.daily("orders", "");
    assert!(matches!(
        env.sched
            .backfill(&daily, &req(None, Some("2026-09-01"), false))
            .await,
        Err(SchedulerError::Partition(_))
    ));
}

#[tokio::test]
async fn a_backfill_that_fails_part_way_is_on_record() {
    let env = Env::new();
    let dag = env.daily("orders", "");
    env.store().register_dag(dag.spec(), "test").await.unwrap();
    let store = common::stealable::Stealable::new(env.store().clone());
    let sched = sewers_scheduler::Scheduler::new(store.clone(), env.registry.clone(), "/logs");
    // The database goes away after two of four runs.
    store.fail_after_creating(2);
    assert!(
        sched
            .backfill(&dag, &req(Some("2026-09-01"), Some("2026-09-04"), false))
            .await
            .is_err()
    );
    // The runs it made belong to a backfill on record: they can be found
    // (and cancelled) together.
    let backfills = env
        .store()
        .list_backfills(Some("orders"), 10)
        .await
        .unwrap();
    assert_eq!(backfills.len(), 1, "{backfills:?}");
    let made = env
        .store()
        .query_runs(sewers_core::RunQuery {
            backfill: Some(backfills[0].id.clone()),
            limit: 10,
            ..Default::default()
        })
        .await
        .unwrap()
        .runs;
    assert_eq!(made.len(), 2);
}
