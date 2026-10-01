//! The daemon runs asset-scheduled DAGs when their inputs materialize.

mod common;

use std::time::Duration;

use common::Env;
use sewers_core::{Dag, MetadataStore, RunRecord, RunState, RunTrigger};
use sewers_scheduler::{Daemon, Evaluation};

impl Env {
    fn producer(&self, name: &str, asset: &str) -> Dag {
        self.dag(&format!(
            "name: {name}\npartitions: {{ daily: {{ start: 2026-01-01 }} }}\nmax_active_runs: 8\ntasks:\n  - {{ id: t, outputs: [{asset}], run: {{ type: fake }} }}\n"
        ))
    }

    fn revenue(&self) -> Dag {
        self.dag(
            "name: revenue\npartitions: { daily: { start: 2026-01-01 } }\nschedule: { assets: [lake/orders, lake/fx] }\nmax_active_runs: 8\ntasks:\n  - { id: t, outputs: [marts/revenue], run: { type: fake } }\n",
        )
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

    async fn build(&self, dag: &Dag, key: &str) {
        let (_, state) = self.sched.trigger_partition(dag, key).await.unwrap();
        assert_eq!(state, RunState::Success);
    }

    /// Registers the DAGs and gives `revenue` a finished run on 2026-09-22,
    /// so it has consumed something before the test starts.
    async fn with_history(&self, orders: &Dag, fx: &Dag, revenue: &Dag) {
        for dag in [orders, fx, revenue] {
            self.store().register_dag(dag.spec(), "test").await.unwrap();
        }
        self.build(orders, "2026-09-22").await;
        self.build(fx, "2026-09-22").await;
        let Evaluation::Queued(run) = self
            .sched
            .evaluate_asset_trigger(revenue, Some("2026-09-22"))
            .await
            .unwrap()
        else {
            panic!("expected a run");
        };
        self.store().start_queued_runs("revenue").await.unwrap();
        self.sched.drive(&run).await.unwrap();
    }
}

#[tokio::test]
async fn runs_consumers_when_their_inputs_materialize() {
    let env = Env::new();
    let (orders, fx, revenue) = (
        env.producer("orders", "lake/orders"),
        env.producer("fx", "lake/fx"),
        env.revenue(),
    );
    let upstream = async {
        tokio::time::sleep(Duration::from_millis(200)).await;
        env.build(&orders, "2026-09-23").await;
        env.build(&fx, "2026-09-23").await;
    };
    let ((), ()) = tokio::join!(
        env.serve(vec![orders.clone(), fx.clone(), revenue.clone()], 1.5),
        upstream
    );
    let runs = env.runs("revenue").await;
    assert_eq!(runs.len(), 1, "{runs:?}");
    assert_eq!(runs[0].trigger, RunTrigger::Asset);
    assert_eq!(runs[0].partition.as_deref(), Some("2026-09-23"));
    assert_eq!(runs[0].state, RunState::Success);
}

#[tokio::test]
async fn two_daemons_create_each_asset_run_once() {
    let env = Env::new();
    let (orders, fx, revenue) = (
        env.producer("orders", "lake/orders"),
        env.producer("fx", "lake/fx"),
        env.revenue(),
    );
    // The producers are registered before the daemons register
    // `revenue`: a DAG can only be scheduled on assets that are known.
    for dag in [&orders, &fx] {
        env.store().register_dag(dag.spec(), "test").await.unwrap();
    }
    let ttl = Duration::from_secs(30);
    let a = Daemon::new(env.scheduler("a", ttl), vec![revenue.clone()]).unwrap();
    let b = Daemon::new(env.scheduler("b", ttl), vec![revenue.clone()]).unwrap();
    let stop = || tokio::time::sleep(Duration::from_millis(1500));
    let upstream = async {
        tokio::time::sleep(Duration::from_millis(200)).await;
        env.build(&orders, "2026-09-23").await;
        env.build(&fx, "2026-09-23").await;
    };
    let (ra, rb, ()) = tokio::join!(a.run(stop()), b.run(stop()), upstream);
    ra.unwrap();
    rb.unwrap();
    let runs = env.runs("revenue").await;
    assert_eq!(runs.len(), 1, "{runs:?}");
    for (run, starts) in env.starts_per_run() {
        assert_eq!(starts, 1, "run {run} was driven more than once");
    }
}

#[tokio::test]
async fn materializations_while_paused_coalesce_into_one_run() {
    let env = Env::new();
    let (orders, fx, revenue) = (
        env.producer("orders", "lake/orders"),
        env.producer("fx", "lake/fx"),
        env.revenue(),
    );
    env.with_history(&orders, &fx, &revenue).await;
    env.store().set_dag_paused("revenue", true).await.unwrap();
    let store = env.store().clone();
    let upstream = async {
        tokio::time::sleep(Duration::from_millis(200)).await;
        env.build(&fx, "2026-09-23").await;
        for _ in 0..5 {
            env.build(&orders, "2026-09-23").await;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(env.runs("revenue").await.len(), 1, "a run while paused");
        store.set_dag_paused("revenue", false).await.unwrap();
    };
    let ((), ()) = tokio::join!(env.serve(vec![revenue.clone()], 2.0), upstream);
    let runs: Vec<_> = env
        .runs("revenue")
        .await
        .into_iter()
        .filter(|r| r.partition.as_deref() == Some("2026-09-23"))
        .collect();
    assert_eq!(runs.len(), 1, "{runs:?}");
    assert_eq!(runs[0].state, RunState::Success);
}

#[tokio::test]
async fn catches_up_on_materializations_made_while_down() {
    let env = Env::new();
    let (orders, fx, revenue) = (
        env.producer("orders", "lake/orders"),
        env.producer("fx", "lake/fx"),
        env.revenue(),
    );
    env.with_history(&orders, &fx, &revenue).await;
    // No daemon is running.
    env.build(&orders, "2026-09-23").await;
    env.build(&fx, "2026-09-23").await;
    env.serve(vec![revenue.clone()], 1.0).await;
    let runs: Vec<_> = env
        .runs("revenue")
        .await
        .into_iter()
        .filter(|r| r.partition.as_deref() == Some("2026-09-23"))
        .collect();
    assert_eq!(runs.len(), 1, "{runs:?}");
    assert_eq!(runs[0].state, RunState::Success);
}

#[tokio::test]
async fn external_materializations_trigger_consumers() {
    let env = Env::new();
    let report = env.dag(
        "name: report\nschedule: { assets: [lake/fx] }\ntasks:\n  - { id: t, run: { type: fake } }\n",
    );
    env.store()
        .register_external_assets(&[sewers_core::AssetDef {
            key: "lake/fx".into(),
            partitions: None,
            description: None,
            location: None,
        }])
        .await
        .unwrap();
    let store = env.store().clone();
    let upstream = async {
        tokio::time::sleep(Duration::from_millis(200)).await;
        store
            .record_external_materialization("lake/fx", None, "treasury")
            .await
            .unwrap();
    };
    let ((), ()) = tokio::join!(env.serve(vec![report], 1.0), upstream);
    let runs = env.runs("report").await;
    assert_eq!(runs.len(), 1, "{runs:?}");
    assert_eq!(runs[0].state, RunState::Success);
}

#[tokio::test]
async fn a_daemon_registers_producers_before_their_consumers() {
    let env = Env::new();
    let dags = vec![
        env.revenue(),
        env.producer("orders", "lake/orders"),
        env.producer("fx", "lake/fx"),
    ];
    env.serve(dags, 0.2).await;
    for name in ["revenue", "orders", "fx"] {
        assert!(env.store().get_dag(name).await.unwrap().is_some(), "{name}");
    }
}

#[tokio::test]
async fn a_dag_the_store_refuses_is_skipped_and_the_others_are_served() {
    let env = Env::new();
    let dags = vec![
        env.dag("name: pooled\ntasks:\n  - { id: t, pool: nowhere, run: { type: fake } }\n"),
        env.dag("name: waiting\nschedule: { assets: [lake/nobody] }\ntasks:\n  - { id: t, run: { type: fake } }\n"),
        env.producer("orders", "lake/orders"),
    ];
    env.serve(dags, 0.2).await;
    assert!(env.store().get_dag("pooled").await.unwrap().is_none());
    assert!(env.store().get_dag("waiting").await.unwrap().is_none());
    assert!(env.store().get_dag("orders").await.unwrap().is_some());
}
