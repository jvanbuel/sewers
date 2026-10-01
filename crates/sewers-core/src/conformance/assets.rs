//! Conformance cases for materializations and asset producers.

use std::path::Path;
use std::time::Duration;

use crate::asset::{AssetDef, ConsumedInput};
use crate::dag::{Dag, DagSpec};
use crate::partition::PartitionsDef;
use crate::runner::RunnerRegistry;
use crate::state::TaskState;
use crate::store::{
    AssetRecord, ChangeKind, MaterializationQuery, MetadataStore, NewMaterialization, NewRun,
    Producer, RunQuery, RunTrigger, StoreError,
};

use super::{LONG, all_changes, kinds, with_state};

/// Runs every asset case, each against a fresh store from `fresh`.
pub async fn run_all<S, F, Fut>(mut fresh: F)
where
    S: MetadataStore,
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = S>,
{
    records_materializations_with_successful_commits(fresh().await).await;
    materializations_need_a_task_succeeding_in_the_batch(fresh().await).await;
    materializations_are_fenced(fresh().await).await;
    unpartitioned_runs_materialize_without_a_partition(fresh().await).await;
    queries_materializations_newest_first(fresh().await).await;
    finds_the_latest_materialization_per_partition(fresh().await).await;
    an_asset_has_one_producing_dag(fresh().await).await;
    records_the_inputs_runs_consumed(fresh().await).await;
    registers_what_dags_write(fresh().await).await;
    registers_external_assets(fresh().await).await;
    refuses_dags_scheduled_on_assets_nobody_declares(fresh().await).await;
    asset_locations_are_claims(fresh().await).await;
    records_external_materializations(fresh().await).await;
}

/// DAG `name` with tasks `a` -> `b`, where `b` writes `outputs`, partitioned
/// daily when `partitioned`.
pub fn dag_with_outputs(name: &str, partitioned: bool, outputs: &[&str]) -> DagSpec {
    let partitions = if partitioned {
        "partitions: { daily: { start: 2026-01-01 } }\n"
    } else {
        ""
    };
    let yaml = format!(
        "name: {name}\n{partitions}tasks:\n  - {{ id: a, run: {{ type: empty }} }}\n  - {{ id: b, depends_on: [a], outputs: [{}], run: {{ type: empty }} }}\n",
        outputs.join(", ")
    );
    Dag::from_yaml_str(&yaml, Path::new("/"), &RunnerRegistry::new())
        .expect("valid DAG")
        .spec()
        .clone()
}

fn made(task: &str, asset: &str) -> NewMaterialization {
    NewMaterialization {
        task_id: task.into(),
        asset: asset.into(),
    }
}

/// Creates a run of `dag` for `partition` and moves `b` to success (after
/// `try_number` attempts), recording it wrote `assets`.
async fn materialize(
    store: &impl MetadataStore,
    dag: &DagSpec,
    run_id: &str,
    partition: Option<&str>,
    assets: &[&str],
) {
    let mut new = NewRun::new(run_id, dag);
    if let Some(p) = partition {
        new = new.partition(p);
    }
    store.create_run_with(new).await.unwrap();
    store
        .commit_tasks(
            run_id,
            None,
            vec![(TaskState::Pending, with_state("b", TaskState::Success, 1))],
            assets.iter().map(|a| made("b", a)).collect(),
        )
        .await
        .unwrap();
}

async fn records_materializations_with_successful_commits(store: impl MetadataStore) {
    let dag = dag_with_outputs("orders", true, &["lake/orders", "lake/lines"]);
    store
        .create_run_with(NewRun::new("r1", &dag).partition("2026-09-23"))
        .await
        .unwrap();
    let head = store.change_head().await.unwrap();
    let before = chrono::Utc::now() - chrono::Duration::seconds(1);
    store
        .commit_tasks(
            "r1",
            None,
            vec![
                (TaskState::Pending, with_state("a", TaskState::Success, 1)),
                (TaskState::Pending, with_state("b", TaskState::Success, 2)),
            ],
            vec![made("b", "lake/orders"), made("b", "lake/lines")],
        )
        .await
        .unwrap();
    let after = chrono::Utc::now() + chrono::Duration::seconds(1);

    let orders = store
        .materializations(MaterializationQuery::asset("lake/orders"))
        .await
        .unwrap();
    assert_eq!(orders.len(), 1);
    let m = &orders[0];
    assert_eq!(m.asset, "lake/orders");
    assert_eq!(m.partition.as_deref(), Some("2026-09-23"));
    let t = m.task().expect("written by a task");
    assert_eq!(t.dag, "orders");
    assert_eq!(t.run_id, "r1");
    assert_eq!(t.task_id, "b");
    assert_eq!(t.try_number, 2);
    assert!(before <= m.at && m.at <= after, "{}", m.at);
    let lines = store
        .materializations(MaterializationQuery::asset("lake/lines"))
        .await
        .unwrap();
    // Ids increase in the order they were recorded.
    assert!(lines[0].id > m.id);

    // The feed has them after the task changes of the same commit.
    let changes = kinds(&all_changes(&store, head.as_ref()).await);
    let materialized: Vec<_> = changes
        .iter()
        .filter_map(|k| match k {
            ChangeKind::Materialized {
                asset,
                partition,
                dag,
                id,
            } => Some((asset.as_str(), partition.as_deref(), dag.as_deref(), *id)),
            _ => None,
        })
        .collect();
    assert_eq!(
        materialized,
        [
            ("lake/orders", Some("2026-09-23"), Some("orders"), m.id),
            (
                "lake/lines",
                Some("2026-09-23"),
                Some("orders"),
                lines[0].id
            ),
        ]
    );
    assert!(matches!(changes[0], ChangeKind::TaskState { .. }));
    assert!(matches!(changes[1], ChangeKind::TaskState { .. }));
}

async fn materializations_need_a_task_succeeding_in_the_batch(store: impl MetadataStore) {
    let dag = dag_with_outputs("orders", true, &["lake/orders"]);
    store
        .create_run_with(NewRun::new("r1", &dag).partition("2026-09-23"))
        .await
        .unwrap();
    let head = store.change_head().await.unwrap();
    let bad = [
        // `b` isn't written by the batch.
        (
            vec![(TaskState::Pending, with_state("a", TaskState::Success, 1))],
            made("b", "lake/orders"),
        ),
        // `b` doesn't succeed.
        (
            vec![(TaskState::Pending, with_state("b", TaskState::Failed, 1))],
            made("b", "lake/orders"),
        ),
        // No such task.
        (
            vec![(TaskState::Pending, with_state("a", TaskState::Success, 1))],
            made("nope", "lake/orders"),
        ),
    ];
    for (writes, m) in bad {
        let err = store
            .commit_tasks("r1", None, writes, vec![m])
            .await
            .unwrap_err();
        assert!(matches!(err, StoreError::Invalid(_)), "{err}");
    }
    // Nothing was written.
    let tis = store.task_instances("r1").await.unwrap();
    assert!(tis.values().all(|ti| ti.state == TaskState::Pending));
    assert!(
        store
            .materializations(MaterializationQuery::default().limit(10))
            .await
            .unwrap()
            .is_empty()
    );
    assert!(all_changes(&store, head.as_ref()).await.is_empty());
}

async fn materializations_are_fenced(store: impl MetadataStore) {
    let dag = dag_with_outputs("orders", true, &["lake/orders"]);
    store
        .create_run_with(NewRun::new("r1", &dag).partition("2026-09-23"))
        .await
        .unwrap();
    let a = store
        .acquire_lease("r1", "a", Duration::from_millis(1))
        .await
        .unwrap();
    std::thread::sleep(Duration::from_millis(20));
    store.acquire_lease("r1", "b", LONG).await.unwrap();
    let err = store
        .commit_tasks(
            "r1",
            Some(&a.fence()),
            vec![(TaskState::Pending, with_state("b", TaskState::Success, 1))],
            vec![made("b", "lake/orders")],
        )
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::StaleLease { .. }), "{err}");
    assert!(
        store
            .materializations(MaterializationQuery::asset("lake/orders"))
            .await
            .unwrap()
            .is_empty()
    );
}

async fn unpartitioned_runs_materialize_without_a_partition(store: impl MetadataStore) {
    let dag = dag_with_outputs("report", false, &["marts/report"]);
    materialize(&store, &dag, "r1", None, &["marts/report"]).await;
    let ms = store
        .materializations(MaterializationQuery::asset("marts/report"))
        .await
        .unwrap();
    assert_eq!(ms.len(), 1);
    assert_eq!(ms[0].partition, None);
}

async fn queries_materializations_newest_first(store: impl MetadataStore) {
    let orders = dag_with_outputs("orders", true, &["lake/orders"]);
    let fx = dag_with_outputs("fx", true, &["lake/fx"]);
    materialize(&store, &orders, "o1", Some("2026-09-01"), &["lake/orders"]).await;
    materialize(&store, &fx, "f1", Some("2026-09-01"), &["lake/fx"]).await;
    materialize(&store, &orders, "o2", Some("2026-09-02"), &["lake/orders"]).await;
    materialize(&store, &orders, "o3", Some("2026-09-01"), &["lake/orders"]).await;

    let runs = |ms: Vec<crate::store::Materialization>| {
        ms.into_iter()
            .map(|m| m.task().unwrap().run_id.clone())
            .collect::<Vec<_>>()
    };
    let all = store
        .materializations(MaterializationQuery::default().limit(10))
        .await
        .unwrap();
    assert_eq!(runs(all.clone()), ["o3", "o2", "f1", "o1"]);
    assert_eq!(
        runs(
            store
                .materializations(MaterializationQuery::asset("lake/orders"))
                .await
                .unwrap()
        ),
        ["o3", "o2", "o1"]
    );
    let mut q = MaterializationQuery::asset("lake/orders");
    q.partition = Some("2026-09-01".into());
    assert_eq!(runs(store.materializations(q).await.unwrap()), ["o3", "o1"]);

    // Pages: `before` continues after the last id of the previous page.
    let mut q = MaterializationQuery::default().limit(2);
    let first = store.materializations(q.clone()).await.unwrap();
    assert_eq!(runs(first.clone()), ["o3", "o2"]);
    q.before = Some(first[1].id);
    assert_eq!(runs(store.materializations(q).await.unwrap()), ["f1", "o1"]);
    assert!(
        store
            .materializations(MaterializationQuery::default())
            .await
            .unwrap()
            .is_empty(),
        "limit 0 returns nothing"
    );
}

async fn finds_the_latest_materialization_per_partition(store: impl MetadataStore) {
    let orders = dag_with_outputs("orders", true, &["lake/orders"]);
    materialize(&store, &orders, "o1", Some("2026-09-01"), &["lake/orders"]).await;
    materialize(&store, &orders, "o2", Some("2026-09-02"), &["lake/orders"]).await;
    materialize(&store, &orders, "o3", Some("2026-09-01"), &["lake/orders"]).await;
    let latest = store
        .latest_materializations(
            "lake/orders",
            &[
                "2026-09-01".into(),
                "2026-09-02".into(),
                "2026-09-03".into(),
            ],
        )
        .await
        .unwrap();
    assert_eq!(
        latest
            .iter()
            .map(|(p, m)| (p.as_str(), m.task().unwrap().run_id.as_str()))
            .collect::<Vec<_>>(),
        [("2026-09-01", "o3"), ("2026-09-02", "o2")]
    );
    assert!(
        store
            .latest_materializations("lake/other", &["2026-09-01".into()])
            .await
            .unwrap()
            .is_empty()
    );
}

async fn an_asset_has_one_producing_dag(store: impl MetadataStore) {
    let a = dag_with_outputs("a", false, &["lake/x", "lake/y"]);
    let b = dag_with_outputs("b", false, &["lake/y"]);
    store.register_dag(&a, "s").await.unwrap();
    // Re-registering the producer is fine.
    store.register_dag(&a, "s").await.unwrap();

    let head = store.change_head().await.unwrap();
    let err = store.register_dag(&b, "s").await.unwrap_err();
    match err {
        StoreError::AssetProducedElsewhere { asset, dag } => {
            assert_eq!((asset.as_str(), dag.as_str()), ("lake/y", "a"));
        }
        other => panic!("expected AssetProducedElsewhere, got {other}"),
    }
    assert_eq!(store.get_dag("b").await.unwrap(), None);
    assert!(all_changes(&store, head.as_ref()).await.is_empty());

    // Once `a` no longer writes `lake/y`, `b` may.
    let a2 = dag_with_outputs("a", false, &["lake/x"]);
    store.register_dag(&a2, "s").await.unwrap();
    store.register_dag(&b, "s").await.unwrap();
    // And now `a` can't take it back.
    assert!(matches!(
        store.register_dag(&a, "s").await,
        Err(StoreError::AssetProducedElsewhere { .. })
    ));
}

fn consumed(asset: &str, partition: Option<&str>, id: u64) -> ConsumedInput {
    ConsumedInput {
        asset: asset.into(),
        partition: partition.map(Into::into),
        materialization: id,
    }
}

async fn records_the_inputs_runs_consumed(store: impl MetadataStore) {
    let dag = dag_with_outputs("revenue", true, &["marts/revenue"]);
    let inputs = vec![
        consumed("lake/orders", Some("2026-09-23"), 7),
        consumed("lake/fx", Some("2026-09-23"), 9),
    ];
    let created = store
        .create_run_with(
            NewRun::new("r1", &dag)
                .partition("2026-09-23")
                .trigger(RunTrigger::Asset)
                .inputs(inputs.clone())
                .queued(),
        )
        .await
        .unwrap();
    assert_eq!(created.inputs, inputs);
    assert_eq!(created.trigger, RunTrigger::Asset);
    assert_eq!(store.get_run("r1").await.unwrap().unwrap(), created);
    let page = store
        .query_runs(RunQuery {
            dag: Some("revenue".into()),
            limit: 10,
            ..RunQuery::default()
        })
        .await
        .unwrap();
    assert_eq!(page.runs[0].inputs, inputs);
    // Other runs consumed nothing.
    store.create_run("r2", &dag).await.unwrap();
    assert!(
        store
            .get_run("r2")
            .await
            .unwrap()
            .unwrap()
            .inputs
            .is_empty()
    );
}

fn daily() -> PartitionsDef {
    PartitionsDef::Daily {
        start: "2026-01-01".into(),
    }
}

async fn registers_what_dags_write(store: impl MetadataStore) {
    let orders = dag_with_outputs("orders", true, &["lake/orders", "lake/lines"]);
    store.register_dag(&orders, "s").await.unwrap();
    let got = store
        .assets(&["lake/orders".into(), "lake/unknown".into()])
        .await
        .unwrap();
    assert_eq!(
        got,
        [AssetRecord {
            key: "lake/orders".into(),
            producer: Some("orders".into()),
            partitions: Some(daily()),
            description: None,
            location: None,
        }]
    );
    assert_eq!(
        store
            .list_assets()
            .await
            .unwrap()
            .iter()
            .map(|a| a.key.as_str())
            .collect::<Vec<_>>(),
        ["lake/lines", "lake/orders"]
    );
    // A new definition updates them (here: no longer partitioned).
    let unpartitioned = dag_with_outputs("orders", false, &["lake/orders"]);
    store.register_dag(&unpartitioned, "s").await.unwrap();
    let all = store.list_assets().await.unwrap();
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].partitions, None);
}

fn external(key: &str, description: &str) -> AssetDef {
    AssetDef {
        key: key.into(),
        partitions: Some(daily()),
        description: Some(description.into()),
        location: None,
    }
}

async fn refuses_dags_scheduled_on_assets_nobody_declares(store: impl MetadataStore) {
    let consumer = |name: &str, inputs: &str| {
        Dag::from_yaml_str(
            &format!(
                "name: {name}\nschedule: {{ assets: [{inputs}] }}\ntasks:\n  - {{ id: r, run: {{ type: empty }} }}\n"
            ),
            Path::new("/"),
            &RunnerRegistry::new(),
        )
        .expect("valid DAG")
        .spec()
        .clone()
    };
    let report = consumer("report", "lake/orders, lake/fx");
    // The first undeclared input, by name; nothing is registered.
    assert!(matches!(
        store.register_dag(&report, "s").await,
        Err(StoreError::UnknownInput(ref a)) if a == "lake/fx"
    ));
    assert!(store.get_dag("report").await.unwrap().is_none());
    // Written outside sewers: declared by an asset file.
    store
        .register_external_assets(&[external("lake/fx", "treasury")])
        .await
        .unwrap();
    assert!(matches!(
        store.register_dag(&report, "s").await,
        Err(StoreError::UnknownInput(ref a)) if a == "lake/orders"
    ));
    // Written by a registered DAG.
    store
        .register_dag(&dag_with_outputs("orders", false, &["lake/orders"]), "s")
        .await
        .unwrap();
    store.register_dag(&report, "s").await.unwrap();
}

async fn asset_locations_are_claims(store: impl MetadataStore) {
    let writes = |name: &str, key: &str, location: &str| {
        Dag::from_yaml_str(
            &format!(
                "name: {name}\npartitions: {{ daily: {{ start: 2026-01-01 }} }}\ntasks:\n  - {{ id: t, outputs: [{{ key: {key}, location: \"{location}\" }}], run: {{ type: empty }} }}\n"
            ),
            Path::new("/"),
            &RunnerRegistry::new(),
        )
        .expect("valid DAG")
        .spec()
        .clone()
    };
    let orders = writes("orders", "lake/orders", "s3://lake/orders/{partition}/");
    store.register_dag(&orders, "s").await.unwrap();
    assert_eq!(
        store.assets(&["lake/orders".into()]).await.unwrap()[0]
            .location
            .as_deref(),
        Some("s3://lake/orders/{partition}/")
    );
    // Registering it again keeps its own claim.
    store.register_dag(&orders, "s").await.unwrap();

    // Another asset can't claim data inside it; nothing is registered.
    let daily = writes("daily", "lake/orders_daily", "s3://lake/orders/daily/");
    match store.register_dag(&daily, "s").await {
        Err(StoreError::LocationTaken {
            asset,
            location,
            other,
        }) => {
            assert_eq!(
                (asset.as_str(), location.as_str(), other.as_str()),
                (
                    "lake/orders_daily",
                    "s3://lake/orders/daily/",
                    "lake/orders"
                )
            );
        }
        other => panic!("expected LocationTaken, got {other:?}"),
    }
    assert!(store.get_dag("daily").await.unwrap().is_none());
    assert!(
        store
            .assets(&["lake/orders_daily".into()])
            .await
            .unwrap()
            .is_empty()
    );

    // Once `orders` moves, the location is free.
    let moved = writes("orders", "lake/orders", "s3://lake/orders_v2/{partition}/");
    store.register_dag(&moved, "s").await.unwrap();
    store.register_dag(&daily, "s").await.unwrap();

    // Asset files claim too, against DAGs and each other.
    let mut fx = external("lake/fx", "treasury");
    fx.location = Some("s3://lake/orders/daily/fx/".into());
    assert!(matches!(
        store.register_external_assets(&[fx.clone()]).await,
        Err(StoreError::LocationTaken { ref other, .. }) if other == "lake/orders_daily"
    ));
    fx.location = Some("s3://treasury/fx/{partition}/".into());
    store.register_external_assets(&[fx.clone()]).await.unwrap();
    store.register_external_assets(&[fx]).await.unwrap();
    let rates = writes("rates", "lake/rates", "s3://treasury/");
    assert!(matches!(
        store.register_dag(&rates, "s").await,
        Err(StoreError::LocationTaken { ref other, .. }) if other == "lake/fx"
    ));
}

async fn registers_external_assets(store: impl MetadataStore) {
    store
        .register_external_assets(&[external("lake/fx", "treasury")])
        .await
        .unwrap();
    // Re-registering updates the definition.
    store
        .register_external_assets(&[external("lake/fx", "treasury v2")])
        .await
        .unwrap();
    assert_eq!(
        store.assets(&["lake/fx".into()]).await.unwrap(),
        [AssetRecord {
            key: "lake/fx".into(),
            producer: None,
            partitions: Some(daily()),
            description: Some("treasury v2".into()),
            location: None,
        }]
    );

    // A DAG can't write an external asset, nor the other way round.
    let head = store.change_head().await.unwrap();
    let fx_writer = dag_with_outputs("fx_job", true, &["lake/fx"]);
    assert!(matches!(
        store.register_dag(&fx_writer, "s").await,
        Err(StoreError::ExternalAsset(ref a)) if a == "lake/fx"
    ));
    assert_eq!(store.get_dag("fx_job").await.unwrap(), None);
    assert!(all_changes(&store, head.as_ref()).await.is_empty());
    let orders = dag_with_outputs("orders", true, &["lake/orders"]);
    store.register_dag(&orders, "s").await.unwrap();
    let err = store
        .register_external_assets(&[external("lake/new", "x"), external("lake/orders", "x")])
        .await
        .unwrap_err();
    assert!(
        matches!(err, StoreError::AssetProducedElsewhere { ref asset, ref dag } if asset == "lake/orders" && dag == "orders"),
        "{err}"
    );
    // All or nothing.
    assert!(store.assets(&["lake/new".into()]).await.unwrap().is_empty());
}

async fn records_external_materializations(store: impl MetadataStore) {
    store
        .register_external_assets(&[external("lake/fx", "treasury")])
        .await
        .unwrap();
    let head = store.change_head().await.unwrap();
    let m = store
        .record_external_materialization("lake/fx", Some("2026-09-23"), "treasury-export")
        .await
        .unwrap();
    assert_eq!(m.asset, "lake/fx");
    assert_eq!(m.partition.as_deref(), Some("2026-09-23"));
    assert_eq!(
        m.producer,
        Producer::External {
            by: "treasury-export".into()
        }
    );
    assert_eq!(m.task(), None);
    assert_eq!(
        kinds(&all_changes(&store, head.as_ref()).await),
        [ChangeKind::Materialized {
            asset: "lake/fx".into(),
            partition: Some("2026-09-23".into()),
            dag: None,
            id: m.id,
        }]
    );
    let latest = store
        .latest_materializations("lake/fx", &["2026-09-23".into()])
        .await
        .unwrap();
    assert_eq!(latest["2026-09-23"], m);
    assert_eq!(
        store
            .materializations(MaterializationQuery::asset("lake/fx"))
            .await
            .unwrap(),
        std::slice::from_ref(&m)
    );

    // Only for registered external assets.
    assert!(matches!(
        store
            .record_external_materialization("lake/nope", None, "x")
            .await,
        Err(StoreError::UnknownAsset(_))
    ));
    let orders = dag_with_outputs("orders", true, &["lake/orders"]);
    store.register_dag(&orders, "s").await.unwrap();
    assert!(matches!(
        store
            .record_external_materialization("lake/orders", Some("2026-09-23"), "x")
            .await,
        Err(StoreError::Invalid(_))
    ));
}
