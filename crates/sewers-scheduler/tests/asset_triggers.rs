//! Asset-triggered runs: when a consumer DAG is due, which partitions a
//! materialization affects, and staleness.

mod common;

use common::Env;
use sewers_core::{
    AssetDef, AssetLocation, ConsumedInput, Dag, MetadataStore, PartitionsDef, RunState, RunTrigger,
};
use sewers_scheduler::{Evaluation, PartitionStatus};

impl Env {
    /// A daily-partitioned producer of `asset` (one task, `t`).
    fn producer(&self, name: &str, asset: &str) -> Dag {
        self.dag(&format!(
            "name: {name}\npartitions: {{ daily: {{ start: 2026-01-01 }} }}\ntasks:\n  - {{ id: t, outputs: [{asset}], run: {{ type: fake }} }}\n"
        ))
    }

    fn consumer(&self, name: &str, partitions: &str, schedule: &str, output: &str) -> Dag {
        self.dag(&format!(
            "name: {name}\n{partitions}schedule: {schedule}\nmax_active_runs: 8\ntasks:\n  - {{ id: t, outputs: [{output}], run: {{ type: fake }} }}\n"
        ))
    }

    fn revenue(&self) -> Dag {
        self.consumer(
            "revenue",
            "partitions: { daily: { start: 2026-01-01 } }\n",
            "{ assets: [lake/orders, lake/fx] }",
            "marts/revenue",
        )
    }

    async fn register(&self, dags: &[&Dag]) {
        for dag in dags {
            self.store().register_dag(dag.spec(), "test").await.unwrap();
        }
    }

    /// Runs partition `key` of `dag` to completion; returns the run id.
    async fn build(&self, dag: &Dag, key: &str) -> String {
        let (run, state) = self.sched.trigger_partition(dag, key).await.unwrap();
        assert_eq!(state, RunState::Success);
        run
    }

    async fn latest_id(&self, asset: &str, key: &str) -> u64 {
        self.store()
            .latest_materializations(asset, &[key.into()])
            .await
            .unwrap()[key]
            .id
    }
}

fn queued(e: Evaluation) -> String {
    match e {
        Evaluation::Queued(id) => id,
        other => panic!("expected a queued run, got {other:?}"),
    }
}

#[tokio::test]
async fn waits_for_every_input_then_queues_one_run() {
    let env = Env::new();
    let (orders, fx, revenue) = (
        env.producer("orders", "lake/orders"),
        env.producer("fx", "lake/fx"),
        env.revenue(),
    );
    env.register(&[&orders, &fx, &revenue]).await;

    env.build(&orders, "2026-09-23").await;
    match env
        .sched
        .evaluate_asset_trigger(&revenue, Some("2026-09-23"))
        .await
        .unwrap()
    {
        Evaluation::Waiting { missing } => {
            assert_eq!(
                missing,
                [("lake/fx".to_owned(), Some("2026-09-23".to_owned()))]
            );
        }
        other => panic!("expected to wait for lake/fx, got {other:?}"),
    }

    env.build(&fx, "2026-09-23").await;
    let run_id = queued(
        env.sched
            .evaluate_asset_trigger(&revenue, Some("2026-09-23"))
            .await
            .unwrap(),
    );
    let run = env.store().get_run(&run_id).await.unwrap().unwrap();
    assert!(run_id.starts_with("revenue__2026-09-23__"), "{run_id}");
    assert_eq!(run.trigger, RunTrigger::Asset);
    assert_eq!(run.state, RunState::Queued);
    assert_eq!(run.partition.as_deref(), Some("2026-09-23"));
    assert_eq!(
        run.logical_time,
        "2026-09-23T00:00:00Z"
            .parse::<chrono::DateTime<chrono::Utc>>()
            .unwrap()
    );
    let mut inputs = run.inputs.clone();
    inputs.sort();
    assert_eq!(
        inputs,
        [
            ConsumedInput {
                asset: "lake/fx".into(),
                partition: Some("2026-09-23".into()),
                materialization: env.latest_id("lake/fx", "2026-09-23").await,
            },
            ConsumedInput {
                asset: "lake/orders".into(),
                partition: Some("2026-09-23".into()),
                materialization: env.latest_id("lake/orders", "2026-09-23").await,
            },
        ]
    );

    // The same state names the same run: evaluating again creates nothing.
    assert_eq!(
        env.sched
            .evaluate_asset_trigger(&revenue, Some("2026-09-23"))
            .await
            .unwrap(),
        Evaluation::AlreadyQueued(run_id.clone())
    );
    // A new materialization of one input is a new run.
    env.build(&orders, "2026-09-23").await;
    let again = queued(
        env.sched
            .evaluate_asset_trigger(&revenue, Some("2026-09-23"))
            .await
            .unwrap(),
    );
    assert_ne!(again, run_id);
    // Other partitions are unaffected.
    assert!(matches!(
        env.sched
            .evaluate_asset_trigger(&revenue, Some("2026-09-24"))
            .await
            .unwrap(),
        Evaluation::Waiting { .. }
    ));
}

#[tokio::test]
async fn maps_materializations_to_the_partitions_they_affect() {
    let env = Env::new();
    let events = env.dag(
        "name: events\npartitions: { hourly: { start: 2026-01-01T00 } }\ntasks:\n  - { id: t, outputs: [raw/events], run: { type: fake } }\n",
    );
    let daily = env.consumer(
        "daily",
        "partitions: { daily: { start: 2026-01-01 } }\n",
        "{ assets: [raw/events], mapping: window }",
        "marts/daily",
    );
    let (orders, fx, revenue) = (
        env.producer("orders", "lake/orders"),
        env.producer("fx", "lake/fx"),
        env.revenue(),
    );
    let totals = env.consumer("totals", "", "{ assets: [lake/orders] }", "marts/totals");
    // Producers first: a DAG can only be scheduled on assets that are known.
    env.register(&[&events, &daily, &orders, &fx, &revenue, &totals])
        .await;

    let affected = |dag: &Dag, asset: &str, key: Option<&str>| {
        let (sched, dag, asset, key) = (
            env.sched.clone(),
            dag.clone(),
            asset.to_owned(),
            key.map(ToOwned::to_owned),
        );
        async move {
            sched
                .affected_partitions(&dag, &asset, key.as_deref())
                .await
                .unwrap()
        }
    };
    assert_eq!(
        affected(&revenue, "lake/orders", Some("2026-09-23")).await,
        [Some("2026-09-23".to_owned())]
    );
    assert_eq!(
        affected(&daily, "raw/events", Some("2026-09-23T17")).await,
        [Some("2026-09-23".to_owned())]
    );
    assert_eq!(
        affected(&totals, "lake/orders", Some("2026-09-23")).await,
        [None]
    );
    // Keys that aren't partitions of the consumer affect nothing.
    assert!(
        affected(&revenue, "lake/orders", Some("eu"))
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn window_mapping_waits_for_every_input_partition_in_the_window() {
    let env = Env::new();
    let events = env.dag(
        "name: events\npartitions: { hourly: { start: 2026-01-01T00 } }\ntasks:\n  - { id: t, outputs: [raw/events], run: { type: fake } }\n",
    );
    let daily = env.consumer(
        "daily",
        "partitions: { daily: { start: 2026-01-01 } }\n",
        "{ assets: [raw/events], mapping: window }",
        "marts/daily",
    );
    env.register(&[&events, &daily]).await;
    for hour in 0..23 {
        env.build(&events, &format!("2026-09-23T{hour:02}")).await;
    }
    match env
        .sched
        .evaluate_asset_trigger(&daily, Some("2026-09-23"))
        .await
        .unwrap()
    {
        Evaluation::Waiting { missing } => {
            assert_eq!(
                missing,
                [("raw/events".to_owned(), Some("2026-09-23T23".to_owned()))]
            );
        }
        other => panic!("expected to wait for the last hour, got {other:?}"),
    }
    env.build(&events, "2026-09-23T23").await;
    let run_id = queued(
        env.sched
            .evaluate_asset_trigger(&daily, Some("2026-09-23"))
            .await
            .unwrap(),
    );
    let run = env.store().get_run(&run_id).await.unwrap().unwrap();
    assert_eq!(run.inputs.len(), 24);
}

#[tokio::test]
async fn incompatible_partitions_never_trigger() {
    let env = Env::new();
    let events = env.dag(
        "name: events\npartitions: { hourly: { start: 2026-01-01T00 } }\ntasks:\n  - { id: t, outputs: [raw/events], run: { type: fake } }\n",
    );
    let dim =
        env.dag("name: dim\ntasks:\n  - { id: t, outputs: [ref/dim], run: { type: fake } }\n");
    // Identity needs the same partitions; a partitioned consumer can't map
    // an unpartitioned input.
    let identity = env.consumer(
        "identity",
        "partitions: { daily: { start: 2026-01-01 } }\n",
        "{ assets: [raw/events] }",
        "x/a",
    );
    let from_dim = env.consumer(
        "from_dim",
        "partitions: { daily: { start: 2026-01-01 } }\n",
        "{ assets: [ref/dim] }",
        "x/b",
    );
    env.register(&[&events, &dim, &identity, &from_dim]).await;
    env.build(&events, "2026-09-23T00").await;
    env.sched.trigger(&dim).await.unwrap();
    for dag in [&identity, &from_dim] {
        assert!(
            matches!(
                env.sched
                    .evaluate_asset_trigger(dag, Some("2026-09-23"))
                    .await
                    .unwrap(),
                Evaluation::Incompatible(_)
            ),
            "{}",
            dag.name()
        );
    }
}

#[tokio::test]
async fn unpartitioned_consumers_take_the_latest_of_each_input() {
    let env = Env::new();
    let (orders, dim) = (
        env.producer("orders", "lake/orders"),
        env.dag("name: dim\ntasks:\n  - { id: t, outputs: [ref/dim], run: { type: fake } }\n"),
    );
    let report = env.consumer(
        "report",
        "",
        "{ assets: [lake/orders, ref/dim] }",
        "marts/report",
    );
    env.register(&[&orders, &dim, &report]).await;
    env.build(&orders, "2026-09-22").await;
    assert!(matches!(
        env.sched
            .evaluate_asset_trigger(&report, None)
            .await
            .unwrap(),
        Evaluation::Waiting { .. }
    ));
    env.sched.trigger(&dim).await.unwrap();
    let first = queued(
        env.sched
            .evaluate_asset_trigger(&report, None)
            .await
            .unwrap(),
    );
    let run = env.store().get_run(&first).await.unwrap().unwrap();
    assert_eq!(run.partition, None);
    assert!(first.starts_with("report__"));
    // Any new partition of an input is something new.
    env.build(&orders, "2026-09-23").await;
    let second = queued(
        env.sched
            .evaluate_asset_trigger(&report, None)
            .await
            .unwrap(),
    );
    assert_ne!(first, second);
}

#[tokio::test]
async fn external_materializations_count_as_inputs() {
    let env = Env::new();
    let orders = env.producer("orders", "lake/orders");
    let revenue = env.revenue();
    env.store()
        .register_external_assets(&[AssetDef {
            key: "lake/fx".into(),
            partitions: Some(PartitionsDef::Daily {
                start: "2026-01-01".into(),
            }),
            description: None,
            location: None,
        }])
        .await
        .unwrap();
    env.register(&[&orders, &revenue]).await;
    env.build(&orders, "2026-09-23").await;
    env.store()
        .record_external_materialization("lake/fx", Some("2026-09-23"), "treasury")
        .await
        .unwrap();
    queued(
        env.sched
            .evaluate_asset_trigger(&revenue, Some("2026-09-23"))
            .await
            .unwrap(),
    );
}

#[tokio::test]
async fn partitions_go_stale_when_their_inputs_change() {
    let env = Env::new();
    let (orders, fx, revenue) = (
        env.producer("orders", "lake/orders"),
        env.producer("fx", "lake/fx"),
        env.revenue(),
    );
    env.register(&[&orders, &fx, &revenue]).await;
    let status = |key: &str| {
        let (sched, key) = (env.sched.clone(), key.to_owned());
        async move {
            sched
                .partition_status("marts/revenue", Some(&key))
                .await
                .unwrap()
        }
    };
    assert_eq!(status("2026-09-23").await, PartitionStatus::Missing);

    env.build(&orders, "2026-09-23").await;
    env.build(&fx, "2026-09-23").await;
    let run_id = queued(
        env.sched
            .evaluate_asset_trigger(&revenue, Some("2026-09-23"))
            .await
            .unwrap(),
    );
    env.store().start_queued_runs("revenue").await.unwrap();
    env.sched.drive(&run_id).await.unwrap();
    assert!(matches!(
        status("2026-09-23").await,
        PartitionStatus::Materialized { .. }
    ));

    // New orders for that day: the revenue built from the old ones is stale.
    env.build(&orders, "2026-09-23").await;
    match status("2026-09-23").await {
        PartitionStatus::Stale { changed, .. } => assert_eq!(changed, ["lake/orders"]),
        other => panic!("expected stale, got {other:?}"),
    }
    assert_eq!(status("2026-09-24").await, PartitionStatus::Missing);
    // A partition built by hand (no recorded inputs) is never stale.
    env.sched
        .trigger_partition(&revenue, "2026-09-25")
        .await
        .unwrap();
    assert!(matches!(
        status("2026-09-25").await,
        PartitionStatus::Materialized { .. }
    ));
}

#[tokio::test]
async fn reconciling_catches_up_on_materializations_since_the_last_run() {
    let env = Env::new();
    let (orders, fx, revenue) = (
        env.producer("orders", "lake/orders"),
        env.producer("fx", "lake/fx"),
        env.revenue(),
    );
    env.register(&[&orders, &fx]).await;
    // Materializations from before the consumer was defined don't count...
    env.build(&orders, "2026-09-21").await;
    env.build(&fx, "2026-09-21").await;
    std::thread::sleep(std::time::Duration::from_millis(5));
    env.register(&[&revenue]).await;
    assert!(
        env.sched
            .reconcile_asset_triggers(&revenue)
            .await
            .unwrap()
            .is_empty()
    );
    // ...those since do, even before it has ever run.
    env.build(&orders, "2026-09-22").await;
    env.build(&fx, "2026-09-22").await;
    let first = env.sched.reconcile_asset_triggers(&revenue).await.unwrap();
    assert_eq!(first.len(), 1, "{first:?}");
    assert!(first[0].starts_with("revenue__2026-09-22__"));

    // Materializations nobody evaluated (e.g. while no daemon ran, or the
    // consumer was paused): three of the same day, one of another.
    for _ in 0..3 {
        env.build(&orders, "2026-09-23").await;
    }
    env.build(&fx, "2026-09-23").await;
    env.build(&orders, "2026-09-22").await;
    let mut queued = env.sched.reconcile_asset_triggers(&revenue).await.unwrap();
    queued.sort();
    assert_eq!(queued.len(), 2, "{queued:?}");
    assert!(queued[0].starts_with("revenue__2026-09-22__"));
    assert!(queued[1].starts_with("revenue__2026-09-23__"));
    // Nothing more to do.
    assert!(
        env.sched
            .reconcile_asset_triggers(&revenue)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn a_task_learns_where_its_inputs_and_outputs_live() {
    let env = Env::new();
    let located = |name: &str, asset: &str, location: &str| {
        env.dag(&format!(
            "name: {name}\npartitions: {{ daily: {{ start: 2026-01-01 }} }}\ntasks:\n  - {{ id: t, outputs: [{{ key: {asset}, location: \"{location}\" }}], run: {{ type: fake }} }}\n"
        ))
    };
    let orders = located("orders", "lake/orders", "s3://lake/orders/dt={partition}/");
    // `fx` says nowhere: its input comes without a location.
    let fx = env.producer("fx", "lake/fx");
    let revenue = env.dag(
        "name: revenue\npartitions: { daily: { start: 2026-01-01 } }\nschedule: { assets: [lake/orders, lake/fx] }\ntasks:\n  - { id: t, outputs: [{ key: marts/revenue, location: \"s3://marts/revenue/{partition}/\" }], run: { type: fake } }\n",
    );
    env.register(&[&orders, &fx, &revenue]).await;
    env.build(&orders, "2026-09-23").await;
    env.build(&fx, "2026-09-23").await;
    let run_id = queued(
        env.sched
            .evaluate_asset_trigger(&revenue, Some("2026-09-23"))
            .await
            .unwrap(),
    );
    env.store().start_queued_runs("revenue").await.unwrap();
    env.sched.drive(&run_id).await.unwrap();

    let ctx = env
        .probe
        .contexts()
        .into_iter()
        .find(|c| c.run_id == run_id)
        .expect("the revenue task ran");
    let day = Some("2026-09-23".to_owned());
    assert_eq!(
        ctx.assets.outputs,
        [AssetLocation {
            key: "marts/revenue".into(),
            partition: day.clone(),
            location: Some("s3://marts/revenue/2026-09-23/".into()),
        }]
    );
    let mut inputs = ctx.assets.inputs.clone();
    inputs.sort_by(|a, b| a.key.cmp(&b.key));
    assert_eq!(
        inputs,
        [
            AssetLocation {
                key: "lake/fx".into(),
                partition: day.clone(),
                location: None,
            },
            AssetLocation {
                key: "lake/orders".into(),
                partition: day,
                location: Some("s3://lake/orders/dt=2026-09-23/".into()),
            },
        ]
    );
}
