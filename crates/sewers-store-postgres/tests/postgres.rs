//! Runs against a real server named by `SEWERS_TEST_POSTGRES_URL`, e.g.
//! `postgresql://postgres@127.0.0.1:5432/sewers_test`. Every store gets its
//! own schema, dropped at the end of the test. Without the variable the
//! tests print a notice and pass, so `cargo test --workspace` works offline;
//! CI sets it.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use sewers_core::conformance::{self, two_task_dag};
use sewers_core::{
    ChangeKind, Dag, MetadataStore, RunState, RunnerRegistry, StoreError, TaskInstance, TaskState,
};
use sewers_store_postgres::PgStore;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{AssertSqlSafe, PgPool};

static NEXT_DB: AtomicUsize = AtomicUsize::new(0);

/// Hands out stores in fresh schemas and drops them all on `cleanup`.
struct TestDb {
    admin: PgPool,
    base: PgConnectOptions,
    prefix: String,
    next: AtomicUsize,
}

impl TestDb {
    async fn new() -> Option<Self> {
        let Ok(url) = std::env::var("SEWERS_TEST_POSTGRES_URL") else {
            eprintln!("skipping: SEWERS_TEST_POSTGRES_URL is not set");
            return None;
        };
        let base: PgConnectOptions = url.parse().expect("valid SEWERS_TEST_POSTGRES_URL");
        let admin = PgPoolOptions::new()
            .max_connections(2)
            .connect_with(base.clone())
            .await
            .expect("cannot connect to SEWERS_TEST_POSTGRES_URL");
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        Some(Self {
            admin,
            base,
            // The counter keeps tests started in the same nanosecond apart.
            prefix: format!(
                "sewers_t{}_{nanos}_{}",
                std::process::id(),
                NEXT_DB.fetch_add(1, Ordering::Relaxed)
            ),
            next: AtomicUsize::new(0),
        })
    }

    /// A new, empty schema.
    async fn schema(&self) -> String {
        let schema = format!(
            "{}_{}",
            self.prefix,
            self.next.fetch_add(1, Ordering::Relaxed)
        );
        sqlx::query(AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&self.admin)
            .await
            .unwrap();
        schema
    }

    /// A pool whose connections use `schema`.
    async fn pool(&self, schema: &str) -> PgPool {
        PgPoolOptions::new()
            .max_connections(4)
            .connect_with(self.base.clone().options([("search_path", schema)]))
            .await
            .unwrap()
    }

    async fn store(&self) -> PgStore {
        let schema = self.schema().await;
        PgStore::from_pool(self.pool(&schema).await).await.unwrap()
    }

    async fn cleanup(self) {
        let schemas: Vec<String> =
            sqlx::query_scalar("SELECT nspname FROM pg_namespace WHERE starts_with(nspname, $1)")
                // Schemas are `<prefix>_<n>`; the `_` keeps `…_1` from
                // matching another test's `…_10`.
                .bind(format!("{}_", self.prefix))
                .fetch_all(&self.admin)
                .await
                .unwrap();
        for schema in schemas {
            sqlx::query(AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
                .execute(&self.admin)
                .await
                .unwrap();
        }
    }
}

fn with_state(task: &str, state: TaskState, try_number: u32) -> TaskInstance {
    let mut ti = TaskInstance::new(task);
    ti.state = state;
    ti.try_number = try_number;
    ti
}

#[tokio::test]
async fn passes_the_store_conformance_suite() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    conformance::run_all(|| db.store()).await;
    db.cleanup().await;
}

#[tokio::test]
async fn migrations_are_idempotent_and_data_survives_reconnect() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let schema = db.schema().await;
    let run = {
        let store = PgStore::from_pool(db.pool(&schema).await).await.unwrap();
        let run = store.create_run("r1", &two_task_dag("one")).await.unwrap();
        let mut a = with_state("a", TaskState::Running, 1);
        a.started_at = Some(chrono::Utc::now());
        a.log_path = Some("/logs/r1/a/attempt-1.log".into());
        a.last_error = Some("previous attempt failed".into());
        store
            .commit_batch("r1", vec![(TaskState::Pending, a)])
            .await
            .unwrap();
        store.pool().close().await;
        run
    };

    // A second "process": new pool, migrations run again (no-op).
    let store = PgStore::from_pool(db.pool(&schema).await).await.unwrap();
    assert_eq!(store.get_run("r1").await.unwrap(), Some(run.clone()));
    let a = &store.task_instances("r1").await.unwrap()["a"];
    assert_eq!((a.state, a.try_number), (TaskState::Running, 1));
    assert!(a.started_at.is_some());
    assert_eq!(
        a.log_path.as_deref(),
        Some("/logs/r1/a/attempt-1.log".as_ref())
    );
    assert_eq!(a.last_error.as_deref(), Some("previous attempt failed"));
    assert_eq!(
        store.dag_snapshot(&run.dag_hash).await.unwrap(),
        Some(two_task_dag("one"))
    );
    db.cleanup().await;
}

#[tokio::test]
async fn concurrent_writers_conflict_instead_of_overwriting() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let schema = db.schema().await;
    // Two independent handles, as two scheduler processes would have.
    let first = PgStore::from_pool(db.pool(&schema).await).await.unwrap();
    let second = PgStore::from_pool(db.pool(&schema).await).await.unwrap();
    first.create_run("r1", &two_task_dag("one")).await.unwrap();

    for round in 0..20u32 {
        // Both believe `b` is where the last round left it and try to start it.
        let expected = if round == 0 {
            TaskState::Pending
        } else {
            TaskState::Queued
        };
        let (x, y) = tokio::join!(
            first.commit_batch(
                "r1",
                vec![(expected, with_state("b", TaskState::Running, 1))]
            ),
            second.commit_batch(
                "r1",
                vec![(expected, with_state("b", TaskState::Running, 2))]
            ),
        );
        let winners = [&x, &y].iter().filter(|r| r.is_ok()).count();
        assert_eq!(winners, 1, "round {round}: {x:?} / {y:?}");
        let loser = if x.is_ok() { y } else { x };
        assert!(
            matches!(
                loser,
                Err(StoreError::Conflict {
                    actual: TaskState::Running,
                    ..
                })
            ),
            "round {round}: {loser:?}"
        );
        // Reset for the next round.
        first
            .commit_batch(
                "r1",
                vec![(TaskState::Running, with_state("b", TaskState::Queued, 0))],
            )
            .await
            .unwrap();
    }
    db.cleanup().await;
}

#[tokio::test]
async fn creates_large_runs_in_bulk() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = db.store().await;
    let mut yaml = String::from("name: big\ntasks:\n");
    for i in 0..5_000 {
        yaml += &format!("  - {{ id: t{i}, run: {{ type: empty }} }}\n");
    }
    let big = Dag::from_yaml_str(&yaml, std::path::Path::new("/"), &RunnerRegistry::new())
        .unwrap()
        .spec()
        .clone();
    store.create_run("big", &big).await.unwrap();
    let tis = store.task_instances("big").await.unwrap();
    assert_eq!(tis.len(), 5_000);
    assert!(tis.values().all(|ti| ti.state == TaskState::Pending));

    // And a 5,000-row batch is one statement, all-or-nothing.
    let writes: Vec<_> = (0..5_000)
        .map(|i| {
            (
                TaskState::Pending,
                with_state(&format!("t{i}"), TaskState::Queued, 0),
            )
        })
        .collect();
    store.commit_batch("big", writes).await.unwrap();
    let tis = store.task_instances("big").await.unwrap();
    assert!(tis.values().all(|ti| ti.state == TaskState::Queued));
    assert_eq!(store.active_runs().await.unwrap().len(), 1);
    store.set_run_state("big", RunState::Success).await.unwrap();
    assert!(store.active_runs().await.unwrap().is_empty());
    db.cleanup().await;
}

#[tokio::test]
async fn racing_schedulers_get_one_lease() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let schema = db.schema().await;
    let first = PgStore::from_pool(db.pool(&schema).await).await.unwrap();
    let second = PgStore::from_pool(db.pool(&schema).await).await.unwrap();
    let ttl = std::time::Duration::from_secs(60);
    for round in 0..20 {
        let run_id = format!("r{round}");
        first
            .create_run(&run_id, &two_task_dag("one"))
            .await
            .unwrap();
        let (x, y) = tokio::join!(
            first.acquire_lease(&run_id, "scheduler-1", ttl),
            second.acquire_lease(&run_id, "scheduler-2", ttl),
        );
        let winner = match (&x, &y) {
            (Ok(l), Err(StoreError::LeaseHeld { owner, .. }))
            | (Err(StoreError::LeaseHeld { owner, .. }), Ok(l)) => {
                assert_eq!(&l.owner, owner, "round {round}: loser names the winner");
                l.owner.clone()
            }
            other => panic!("round {round}: expected exactly one winner, got {other:?}"),
        };
        // The loser still can't take it; the winner can renew.
        let loser = if winner == "scheduler-1" {
            "scheduler-2"
        } else {
            "scheduler-1"
        };
        assert!(first.acquire_lease(&run_id, loser, ttl).await.is_err());
        second.acquire_lease(&run_id, &winner, ttl).await.unwrap();
    }
    db.cleanup().await;
}

#[tokio::test]
async fn concurrent_promoters_never_exceed_max_active_runs() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let schema = db.schema().await;
    // Separate pools, as separate scheduler processes would have.
    let mut stores = Vec::new();
    for _ in 0..4 {
        stores.push(PgStore::from_pool(db.pool(&schema).await).await.unwrap());
    }
    let dag = conformance::dag_with_max_active_runs("lim", 3);
    stores[0].register_dag(&dag, "s").await.unwrap();
    for i in 0..20 {
        stores[0]
            .create_run_with(sewers_core::NewRun::new(&format!("r{i:02}"), &dag).queued())
            .await
            .unwrap();
    }
    let (a, b, c, d) = tokio::join!(
        stores[0].start_queued_runs("lim"),
        stores[1].start_queued_runs("lim"),
        stores[2].start_queued_runs("lim"),
        stores[3].start_queued_runs("lim"),
    );
    let total: usize = [a, b, c, d].into_iter().map(|r| r.unwrap().len()).sum();
    assert_eq!(total, 3);
    let running = stores[0]
        .active_runs()
        .await
        .unwrap()
        .into_iter()
        .filter(|r| r.state == RunState::Running)
        .count();
    assert_eq!(running, 3);
    db.cleanup().await;
}

#[tokio::test]
async fn racing_claims_never_overfill_a_pool() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let schema = db.schema().await;
    // One store per scheduler process, each claiming for its own runs.
    let mut stores = Vec::new();
    for _ in 0..8 {
        stores.push(PgStore::from_pool(db.pool(&schema).await).await.unwrap());
    }
    stores[0]
        .set_pool(&sewers_core::Pool {
            name: "p".into(),
            slots: 3,
            description: None,
            breaker: None,
        })
        .await
        .unwrap();
    let dag = two_task_dag("d");
    for (i, store) in stores.iter().enumerate() {
        let run = format!("r{i}");
        store.create_run(&run, &dag).await.unwrap();
        store
            .acquire_lease(&run, &run, std::time::Duration::from_secs(60))
            .await
            .unwrap();
        let mut ti = TaskInstance::new("a");
        ti.state = TaskState::Queued;
        store
            .commit_batch(&run, vec![(TaskState::Pending, ti)])
            .await
            .unwrap();
    }
    let runs: Vec<String> = (0..stores.len()).map(|i| format!("r{i}")).collect();
    let claims = stores.iter().zip(&runs).map(|(store, run)| {
        store.claim_pool_slots(
            run,
            None,
            vec![sewers_core::SlotRequest {
                task_id: "a".into(),
                pool: "p".into(),
                priority: 0,
                expected_secs: None,
            }],
        )
    });
    let granted = futures_util::future::join_all(claims)
        .await
        .into_iter()
        .filter(|g| g.as_ref().unwrap()["a"] == sewers_core::SlotGrant::Granted)
        .count();
    assert_eq!(granted, 3);
    let status = &stores[0].pools().await.unwrap()[0];
    assert_eq!((status.running, status.waiting), (3, 5));
    db.cleanup().await;
}

#[tokio::test]
async fn racing_registrations_give_an_asset_one_producer() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let schema = db.schema().await;
    let mut stores = Vec::new();
    for _ in 0..4 {
        stores.push(PgStore::from_pool(db.pool(&schema).await).await.unwrap());
    }
    let dags: Vec<_> = (0..4)
        .map(|i| conformance::assets::dag_with_outputs(&format!("d{i}"), false, &["lake/x"]))
        .collect();
    let (a, b, c, d) = tokio::join!(
        stores[0].register_dag(&dags[0], "s"),
        stores[1].register_dag(&dags[1], "s"),
        stores[2].register_dag(&dags[2], "s"),
        stores[3].register_dag(&dags[3], "s"),
    );
    let results = [a, b, c, d];
    let won = results.iter().filter(|r| r.is_ok()).count();
    assert_eq!(won, 1, "{results:?}");
    for r in results.iter().filter_map(|r| r.as_ref().err()) {
        assert!(
            matches!(r, StoreError::AssetProducedElsewhere { .. }),
            "{r}"
        );
    }
    assert_eq!(stores[0].list_dags().await.unwrap().len(), 1);
    db.cleanup().await;
}

#[tokio::test]
async fn waiters_wake_on_writes_from_other_processes() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let schema = db.schema().await;
    let watcher = PgStore::from_pool(db.pool(&schema).await).await.unwrap();
    let writer = PgStore::from_pool(db.pool(&schema).await).await.unwrap();
    writer.create_run("r0", &two_task_dag("d")).await.unwrap();
    let head = watcher.change_head().await.unwrap();
    let waiter = {
        let watcher = watcher.clone();
        tokio::spawn(async move { watcher.wait_for_changes(head.as_ref()).await })
    };
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(!waiter.is_finished(), "woke without a change");
    writer.create_run("r1", &two_task_dag("d")).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), waiter)
        .await
        .expect("woken by the other process's write")
        .unwrap()
        .unwrap();
    db.cleanup().await;
}

/// Readers follow the feed by sequence number, so a transaction must never
/// commit a change with a smaller number after a reader has seen a larger
/// one. Recording changes serialises writers from that point to commit.
#[tokio::test]
async fn readers_never_skip_changes_committed_late() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let schema = db.schema().await;
    let store = PgStore::from_pool(db.pool(&schema).await).await.unwrap();
    let pool = db.pool(&schema).await;
    store.create_run("r0", &two_task_dag("d")).await.unwrap();
    let r0 = store.change_head().await.unwrap();

    // A slow writer records a change (taking the next number) but hasn't
    // committed yet...
    let mut slow = pool.begin().await.unwrap();
    sqlx::query(
        "INSERT INTO changes (at, kind) VALUES (now(), '{\"type\": \"dag_paused\", \"dag\": \"slow\", \"paused\": true}')",
    )
    .execute(&mut *slow)
    .await
    .unwrap();
    // ...so a fast writer can't commit a later-numbered change past it.
    let fast = {
        let store = store.clone();
        tokio::spawn(async move { store.create_run("fast", &two_task_dag("d")).await })
    };
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(!fast.is_finished(), "the fast writer overtook the slow one");
    assert!(
        store
            .changes_since(r0.as_ref(), 100)
            .await
            .unwrap()
            .is_empty()
    );

    slow.commit().await.unwrap();
    fast.await.unwrap().unwrap();
    let label = |c: &sewers_core::Change| match &c.kind {
        ChangeKind::RunCreated { run_id, .. } => run_id.clone(),
        ChangeKind::DagPaused { dag, .. } => dag.clone(),
        other => panic!("unexpected {other:?}"),
    };
    let after: Vec<_> = store
        .changes_since(r0.as_ref(), 100)
        .await
        .unwrap()
        .iter()
        .map(label)
        .collect();
    assert_eq!(after, ["slow", "fast"]);
    db.cleanup().await;
}

#[tokio::test]
async fn racing_pushes_and_purges_of_a_dag_dont_deadlock() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let schema = db.schema().await;
    let mut stores = Vec::new();
    for _ in 0..6 {
        stores.push(PgStore::from_pool(db.pool(&schema).await).await.unwrap());
    }
    // Versions of one DAG swapping which assets it writes, pushed at once,
    // while it is archived and purged: every call ends in an answer, not
    // in a deadlock (which Postgres reports as an error).
    let version = |i: usize| {
        let outputs: &[&str] = if i.is_multiple_of(2) {
            &["lake/x", "lake/y"]
        } else {
            &["lake/y", "lake/z"]
        };
        conformance::assets::dag_with_outputs("swap", false, outputs)
    };
    for round in 0..15 {
        let mut calls = tokio::task::JoinSet::new();
        for (i, store) in stores.iter().enumerate() {
            let store = store.clone();
            let dag = version(round + i);
            calls.spawn(async move {
                if i == 0 {
                    let _ = store.set_dag_archived("swap", true).await;
                    match store.purge_dag("swap").await {
                        Ok(_) | Err(StoreError::NotArchived(_) | StoreError::UnknownDag(_)) => {
                            Ok(())
                        }
                        Err(e) => Err(e),
                    }
                } else {
                    store.register_dag(&dag, "s").await.map(|_| ())
                }
            });
        }
        while let Some(done) = calls.join_next().await {
            if let Err(e) = done.unwrap() {
                panic!("round {round}: {e}");
            }
        }
    }
    db.cleanup().await;
}

#[tokio::test]
async fn filtered_queries_use_their_indexes_under_a_generic_plan() {
    use sewers_core::{MaterializationQuery, RunQuery};
    use sewers_store_postgres::sql;
    use sqlx::Row;

    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = db.store().await;
    let mut conn = store.pool().acquire().await.unwrap();
    // An empty table is scanned whatever the indexes; this shows which
    // ones the plan can use.
    sqlx::query("SET enable_seqscan = off")
        .execute(&mut *conn)
        .await
        .unwrap();
    let runs = |f: fn(&mut RunQuery)| {
        let mut q = RunQuery {
            limit: 50,
            ..Default::default()
        };
        f(&mut q);
        sql::runs(&q)
    };
    let cases = [
        (
            "runs of a DAG",
            runs(|q| q.dag = Some("etl".into())),
            "dag_name",
        ),
        (
            "runs of a backfill",
            runs(|q| q.backfill = Some("b1".into())),
            "trigger",
        ),
        (
            "materializations of an asset",
            sql::materializations(&MaterializationQuery::asset("orders")),
            "asset",
        ),
        (
            "backfills of a DAG",
            sql::backfills(Some("etl")),
            "dag_name",
        ),
    ];
    for (what, query, column) in cases {
        // How Postgres plans a statement it has cached: for any values.
        // (The simple protocol: nothing to bind.)
        let plan: Vec<String> =
            sqlx::raw_sql(AssertSqlSafe(format!("EXPLAIN (GENERIC_PLAN) {query}")))
                .fetch_all(&mut *conn)
                .await
                .unwrap()
                .iter()
                .map(|row| row.get(0))
                .collect();
        assert!(
            plan.iter()
                .any(|l| l.contains("Index Cond") && l.contains(column)),
            "{what}:\n{}",
            plan.join("\n")
        );
    }
    drop(conn);
    db.cleanup().await;
}
