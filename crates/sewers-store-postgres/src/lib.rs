//! PostgreSQL [`MetadataStore`] for sewers, on sqlx.
//!
//! The schema is created and upgraded by embedded migrations when the store
//! is opened. `commit_batch` is a single statement that only updates rows
//! still in their expected state, so concurrent writers to the same run
//! get [`StoreError::Conflict`] instead of silently overwriting each other.
//!
//! Timestamps are stored with microsecond precision.

use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};

use chrono::{DateTime, SubsecRound, Utc};
use serde::Serialize;
use serde::de::DeserializeOwned;
use sewers_core::breaker;
use sewers_core::{
    AssetDef, AssetRecord, BackfillRecord, Breaker, BreakerSettings, BreakerState, Change,
    ChangeCursor, ChangeKind, CommandRecord, ConsumedInput, DagRecord, DagSpec, DagVersion, Fence,
    Lease, Materialization, MaterializationQuery, MetadataStore, NewMaterialization, NewRun,
    PartitionsDef, PolicyRule, Pool, PoolStatus, Producer, PurgeReport, RunCommand, RunPage,
    RunQuery, RunRecord, RunState, RunTrigger, SlotGrant, SlotRequest, StoreError, TaskInstance,
    TaskProducer, TaskState, User, check_location_claims, check_materializations, dag_inputs,
    dag_locations, dag_outputs, dag_pools,
};
use sqlx::postgres::{PgPoolOptions, PgRow};
use sqlx::types::Json;
use sqlx::{PgPool, Postgres, QueryBuilder, Row};
use tokio::sync::watch;

static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");

const DAG_COLUMNS: &str =
    "name, dag_hash, paused, archived, max_active_runs, registered_by, registered_at, last_seen_at";

const RUN_COLUMNS: &str = "run_id, dag_name, dag_hash, state, trigger, partition_key, \
     inputs, params, logical_time, created_at, started_at, ended_at";

fn backend(e: impl std::error::Error + Send + Sync + 'static) -> StoreError {
    StoreError::backend(e)
}

/// Postgres keeps microseconds; truncate up front so what we return is
/// exactly what a later read returns.
fn micros(t: DateTime<Utc>) -> DateTime<Utc> {
    t.trunc_subsecs(6)
}

/// Enum -> its serde name (`"up_for_retry"`), the form stored in the tables.
fn enum_name(value: impl Serialize) -> String {
    match serde_json::to_value(value) {
        Ok(serde_json::Value::String(s)) => s,
        other => unreachable!("state enums serialise to strings, got {other:?}"),
    }
}

fn parse_enum<T: DeserializeOwned>(name: String) -> Result<T, StoreError> {
    serde_json::from_value(serde_json::Value::String(name))
        .map_err(|e| StoreError::Corrupt(e.to_string()))
}

fn run_from_row(row: PgRow) -> Result<RunRecord, StoreError> {
    Ok(RunRecord {
        run_id: row.try_get("run_id").map_err(backend)?,
        dag_name: row.try_get("dag_name").map_err(backend)?,
        dag_hash: row.try_get("dag_hash").map_err(backend)?,
        state: parse_enum(row.try_get("state").map_err(backend)?)?,
        trigger: row
            .try_get::<Json<RunTrigger>, _>("trigger")
            .map_err(backend)?
            .0,
        partition: row.try_get("partition_key").map_err(backend)?,
        inputs: row
            .try_get::<Json<Vec<ConsumedInput>>, _>("inputs")
            .map_err(backend)?
            .0,
        params: row
            .try_get::<Json<BTreeMap<String, String>>, _>("params")
            .map_err(backend)?
            .0,
        created_at: row.try_get("created_at").map_err(backend)?,
        logical_time: row.try_get("logical_time").map_err(backend)?,
        started_at: row.try_get("started_at").map_err(backend)?,
        ended_at: row.try_get("ended_at").map_err(backend)?,
    })
}

fn dag_from_row(row: PgRow) -> Result<DagRecord, StoreError> {
    let max_active_runs: i32 = row.try_get("max_active_runs").map_err(backend)?;
    Ok(DagRecord {
        name: row.try_get("name").map_err(backend)?,
        dag_hash: row.try_get("dag_hash").map_err(backend)?,
        paused: row.try_get("paused").map_err(backend)?,
        archived: row.try_get("archived").map_err(backend)?,
        max_active_runs: u32::try_from(max_active_runs)
            .map_err(|e| StoreError::Corrupt(e.to_string()))?,
        registered_by: row.try_get("registered_by").map_err(backend)?,
        registered_at: row.try_get("registered_at").map_err(backend)?,
        last_seen_at: row.try_get("last_seen_at").map_err(backend)?,
    })
}

fn task_from_row(row: PgRow) -> Result<TaskInstance, StoreError> {
    let try_number: i32 = row.try_get("try_number").map_err(backend)?;
    Ok(TaskInstance {
        task_id: row.try_get("task_id").map_err(backend)?,
        state: parse_enum(row.try_get("state").map_err(backend)?)?,
        try_number: u32::try_from(try_number).map_err(|e| StoreError::Corrupt(e.to_string()))?,
        started_at: row.try_get("started_at").map_err(backend)?,
        ended_at: row.try_get("ended_at").map_err(backend)?,
        last_error: row.try_get("last_error").map_err(backend)?,
        failure: row
            .try_get::<Option<String>, _>("failure")
            .map_err(backend)?
            .map(parse_enum)
            .transpose()?,
        log_path: row
            .try_get::<Option<String>, _>("log_path")
            .map_err(backend)?
            .map(Into::into),
        dispatched_with: row
            .try_get::<Option<Json<serde_json::Value>>, _>("dispatched_with")
            .map_err(backend)?
            .map(|j| j.0),
    })
}

fn token_from_db(token: i64) -> Result<u64, StoreError> {
    u64::try_from(token).map_err(|e| StoreError::Corrupt(e.to_string()))
}

/// Fails unless `fence` names the run's current lease holder and token.
fn check_fence(
    run_id: &str,
    fence: Option<&Fence>,
    lease_owner: Option<&str>,
    lease_token: i64,
) -> Result<(), StoreError> {
    let Some(fence) = fence else { return Ok(()) };
    if lease_owner == Some(fence.owner.as_str()) && token_from_db(lease_token)? == fence.token {
        Ok(())
    } else {
        Err(StoreError::StaleLease {
            run: run_id.to_owned(),
            owner: fence.owner.clone(),
            token: fence.token,
        })
    }
}

/// Follows `NOTIFY sewers_changes` on a dedicated connection, bumping `tx`
/// for each notification. Reconnects after errors, and bumps on every
/// (re)connect too, since notifications may have been missed meanwhile.
async fn listen(pool: PgPool, tx: watch::Sender<u64>) {
    let bump = |tx: &watch::Sender<u64>| tx.send_modify(|n| *n = n.wrapping_add(1));
    loop {
        let connected = async {
            let mut listener = sqlx::postgres::PgListener::connect_with(&pool).await?;
            listener.listen(CHANGES_CHANNEL).await?;
            Ok::<_, sqlx::Error>(listener)
        };
        let mut listener = tokio::select! {
            () = tx.closed() => return,
            connected = connected => match connected {
                Ok(listener) => listener,
                Err(e) => {
                    tracing::warn!("change-feed listener cannot connect, retrying: {e}");
                    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                    continue;
                }
            },
        };
        bump(&tx);
        loop {
            tokio::select! {
                () = tx.closed() => return,
                received = listener.recv() => match received {
                    Ok(_) => bump(&tx),
                    Err(e) => {
                        tracing::warn!("change-feed listener lost its connection: {e}");
                        break;
                    }
                },
            }
        }
    }
}

const CHANGES_CHANNEL: &str = "sewers_changes";

/// Appends `kinds` to the change feed within `tx`, in order.
async fn record(tx: &mut sqlx::PgConnection, kinds: &[ChangeKind]) -> Result<(), StoreError> {
    if kinds.is_empty() {
        return Ok(());
    }
    let kinds: Vec<serde_json::Value> = kinds
        .iter()
        .map(|k| serde_json::to_value(k).map_err(|e| StoreError::Corrupt(e.to_string())))
        .collect::<Result<_, _>>()?;
    sqlx::query(
        "INSERT INTO changes (at, kind)
         SELECT $1, k FROM unnest($2::jsonb[]) WITH ORDINALITY AS u(k, i) ORDER BY i",
    )
    .bind(micros(Utc::now()))
    .bind(&kinds)
    .execute(tx)
    .await
    .map_err(backend)?;
    Ok(())
}

/// Releases what tasks of `run_id` give up by being written in these
/// states (see [`MetadataStore::claim_pool_slots`]): a slot unless still
/// `queued` or `running`, a place in line unless still `queued`. Returns
/// a [`ChangeKind::PoolChanged`] per pool affected.
async fn release_tasks(
    tx: &mut sqlx::PgConnection,
    run_id: &str,
    writes: &[(TaskState, TaskInstance)],
) -> Result<Vec<ChangeKind>, StoreError> {
    let not_running: Vec<&str> = writes
        .iter()
        .filter(|(_, ti)| !matches!(ti.state, TaskState::Queued | TaskState::Running))
        .map(|(_, ti)| ti.task_id.as_str())
        .collect();
    let not_queued: Vec<&str> = writes
        .iter()
        .filter(|(_, ti)| ti.state != TaskState::Queued)
        .map(|(_, ti)| ti.task_id.as_str())
        .collect();
    let mut released: Vec<(String, String)> = sqlx::query_as(
        "DELETE FROM pool_slots WHERE run_id = $1 AND task_id = ANY($2) RETURNING task_id, pool",
    )
    .bind(run_id)
    .bind(&not_running)
    .fetch_all(&mut *tx)
    .await
    .map_err(backend)?;
    released.extend(
        sqlx::query_as::<_, (String, String)>(
            "DELETE FROM pool_waiters WHERE run_id = $1 AND task_id = ANY($2)
             RETURNING task_id, pool",
        )
        .bind(run_id)
        .bind(&not_queued)
        .fetch_all(&mut *tx)
        .await
        .map_err(backend)?,
    );
    if !released.is_empty() {
        let tasks: Vec<&str> = released.iter().map(|(t, _)| t.as_str()).collect();
        release_probes(tx, run_id, Some(&tasks)).await?;
    }
    Ok(pool_changes(released.into_iter().map(|(_, p)| p).collect()))
}

/// Tells breakers probing with a task of `run_id` that gave up its slot
/// or place in line (`tasks`, or all of the run's) to choose another probe.
async fn release_probes(
    tx: &mut sqlx::PgConnection,
    run_id: &str,
    tasks: Option<&[&str]>,
) -> Result<(), StoreError> {
    let probing: Vec<(String, String)> = sqlx::query_as(
        "SELECT name, breaker_state->'state'->>'probe_task' FROM pools
         WHERE breaker_state->'state'->>'probe_run' = $1 ORDER BY name FOR UPDATE",
    )
    .bind(run_id)
    .fetch_all(&mut *tx)
    .await
    .map_err(backend)?;
    let now = db_now(tx).await?;
    for (pool, task) in probing {
        if tasks.is_none_or(|t| t.contains(&task.as_str())) {
            update_breaker(tx, &pool, |_, b| b.on_release(run_id, &task, now)).await?;
        }
    }
    Ok(())
}

/// The database's clock, for breaker times: schedulers' clocks may
/// disagree, and one breaker is shared by all of them.
async fn db_now(tx: &mut sqlx::PgConnection) -> Result<chrono::DateTime<Utc>, StoreError> {
    sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)
}

/// Locks, in name order (as claims do), every pool a commit of `writes`
/// to `run_id` may change: those its tasks hold slots or places in line
/// of, and those one of the run's tasks is probing. Taking them in one
/// ordered pass, before any is changed, keeps commits and claims from
/// deadlocking.
async fn lock_pools_of(
    tx: &mut sqlx::PgConnection,
    run_id: &str,
    writes: &[(TaskState, TaskInstance)],
) -> Result<(), StoreError> {
    let tasks: Vec<&str> = writes.iter().map(|(_, ti)| ti.task_id.as_str()).collect();
    sqlx::query(
        "SELECT name FROM pools
         WHERE name IN (SELECT pool FROM pool_slots WHERE run_id = $1 AND task_id = ANY($2)
                        UNION SELECT pool FROM pool_waiters WHERE run_id = $1 AND task_id = ANY($2))
            OR breaker_state->'state'->>'probe_run' = $1
         ORDER BY name FOR UPDATE",
    )
    .bind(run_id)
    .bind(&tasks)
    .execute(&mut *tx)
    .await
    .map_err(backend)?;
    Ok(())
}

/// Serialises writes to DAG `name`'s registration (its row and its
/// assets) for the rest of the transaction, whether or not it exists yet.
async fn lock_dag(tx: &mut sqlx::PgConnection, name: &str) -> Result<(), StoreError> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext('sewers-dag:' || $1))")
        .bind(name)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
    Ok(())
}

/// The breaker of `pool`, if it has one: its settings and state.
async fn load_breaker(
    tx: &mut sqlx::PgConnection,
    pool: &str,
) -> Result<Option<(BreakerSettings, Breaker)>, StoreError> {
    type Row = (Option<Json<BreakerSettings>>, Option<Json<Breaker>>);
    let row: Option<Row> =
        sqlx::query_as("SELECT breaker, breaker_state FROM pools WHERE name = $1")
            .bind(pool)
            .fetch_optional(&mut *tx)
            .await
            .map_err(backend)?;
    Ok(match row {
        Some((Some(Json(settings)), state)) => {
            Some((settings, state.map(|Json(b)| b).unwrap_or_default()))
        }
        _ => None,
    })
}

/// Applies `f` to `pool`'s breaker, if it has one, and saves it; the
/// caller holds the pool row's lock. Returns what `f` does: whether the
/// breaker's state changed.
async fn update_breaker(
    tx: &mut sqlx::PgConnection,
    pool: &str,
    f: impl FnOnce(&BreakerSettings, &mut Breaker) -> bool,
) -> Result<bool, StoreError> {
    let Some((settings, mut breaker)) = load_breaker(tx, pool).await? else {
        return Ok(false);
    };
    let before = breaker.clone();
    let changed = f(&settings, &mut breaker);
    if breaker != before {
        sqlx::query("UPDATE pools SET breaker_state = $2 WHERE name = $1")
            .bind(pool)
            .bind(Json(&breaker))
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
    }
    Ok(changed)
}

/// Tells the breakers of the pools that tasks finishing an attempt hold
/// slots of how it went. Returns a [`ChangeKind::PoolChanged`] per breaker
/// that changed state.
async fn attempts_ended(
    tx: &mut sqlx::PgConnection,
    run_id: &str,
    dag: &str,
    writes: &[(TaskState, TaskInstance)],
) -> Result<Vec<ChangeKind>, StoreError> {
    let ended: Vec<&str> = writes
        .iter()
        .filter(|(expected, ti)| {
            *expected == TaskState::Running
                && matches!(
                    ti.state,
                    TaskState::Success | TaskState::UpForRetry | TaskState::Failed
                )
        })
        .map(|(_, ti)| ti.task_id.as_str())
        .collect();
    if ended.is_empty() {
        return Ok(Vec::new());
    }
    // Only pools with a breaker, locked in name order like claims do.
    let held: Vec<(String, String)> = sqlx::query_as(
        "SELECT s.task_id, p.name FROM pool_slots s JOIN pools p ON p.name = s.pool
         WHERE s.run_id = $1 AND s.task_id = ANY($2) AND p.breaker IS NOT NULL
         ORDER BY p.name FOR UPDATE OF p",
    )
    .bind(run_id)
    .bind(&ended)
    .fetch_all(&mut *tx)
    .await
    .map_err(backend)?;
    let now = db_now(tx).await?;
    let mut changed = Vec::new();
    for (task, pool) in held {
        let Some((_, ti)) = writes.iter().find(|(_, ti)| ti.task_id == task) else {
            continue;
        };
        let did = update_breaker(tx, &pool, |settings, b| match (ti.state, ti.failure) {
            (TaskState::Success, _) => b.on_success(settings, run_id, &task, now),
            (_, Some(kind)) => b.on_failure(settings, run_id, &task, dag, kind, now),
            _ => false,
        })
        .await?;
        if did {
            changed.push(pool);
        }
    }
    Ok(pool_changes(changed))
}

/// Releases every slot and place in line of a finished run.
async fn release_run(
    tx: &mut sqlx::PgConnection,
    run_id: &str,
) -> Result<Vec<ChangeKind>, StoreError> {
    let mut pools: Vec<String> =
        sqlx::query_scalar("DELETE FROM pool_slots WHERE run_id = $1 RETURNING pool")
            .bind(run_id)
            .fetch_all(&mut *tx)
            .await
            .map_err(backend)?;
    pools.extend(
        sqlx::query_scalar::<_, String>(
            "DELETE FROM pool_waiters WHERE run_id = $1 RETURNING pool",
        )
        .bind(run_id)
        .fetch_all(&mut *tx)
        .await
        .map_err(backend)?,
    );
    release_probes(tx, run_id, None).await?;
    Ok(pool_changes(pools))
}

fn pool_changes(pools: Vec<String>) -> Vec<ChangeKind> {
    pools
        .into_iter()
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .map(|pool| ChangeKind::PoolChanged { pool })
        .collect()
}

fn slots_from_db(slots: i32) -> Result<u32, StoreError> {
    u32::try_from(slots).map_err(|e| StoreError::Corrupt(e.to_string()))
}

const MATERIALIZATION_COLUMNS: &str =
    "id, asset, partition_key, dag_name, run_id, task_id, try_number, external_by, at";

fn materialization_from_row(row: PgRow) -> Result<Materialization, StoreError> {
    let id: i64 = row.try_get("id").map_err(backend)?;
    let external_by: Option<String> = row.try_get("external_by").map_err(backend)?;
    let producer = match external_by {
        Some(by) => Producer::External { by },
        None => {
            let try_number: i32 = row.try_get("try_number").map_err(backend)?;
            let text = |col: &str| -> Result<String, StoreError> {
                row.try_get::<Option<String>, _>(col)
                    .map_err(backend)?
                    .ok_or_else(|| {
                        StoreError::Corrupt(format!("materialization {id} has no {col}"))
                    })
            };
            Producer::Task(TaskProducer {
                dag: text("dag_name")?,
                run_id: text("run_id")?,
                task_id: text("task_id")?,
                try_number: u32::try_from(try_number)
                    .map_err(|e| StoreError::Corrupt(e.to_string()))?,
            })
        }
    };
    Ok(Materialization {
        id: u64::try_from(id).map_err(|e| StoreError::Corrupt(e.to_string()))?,
        asset: row.try_get("asset").map_err(backend)?,
        partition: row.try_get("partition_key").map_err(backend)?,
        producer,
        at: row.try_get("at").map_err(backend)?,
    })
}

const ASSET_COLUMNS: &str = "asset, dag_name, partitions, description, location";

fn asset_from_row(row: PgRow) -> Result<AssetRecord, StoreError> {
    Ok(AssetRecord {
        key: row.try_get("asset").map_err(backend)?,
        producer: row.try_get("dag_name").map_err(backend)?,
        partitions: row
            .try_get::<Option<Json<PartitionsDef>>, _>("partitions")
            .map_err(backend)?
            .map(|j| j.0),
        description: row.try_get("description").map_err(backend)?,
        location: row.try_get("location").map_err(backend)?,
    })
}

/// Checks `claims` against the locations of the assets `others` selects
/// (a `WHERE` condition on `assets`, with `$1` bound to `param`), under a
/// lock every claiming registration takes, so two can't claim overlapping
/// locations at once. Nothing to do without claims.
async fn check_claims(
    tx: &mut sqlx::PgConnection,
    claims: &[(&str, &str)],
    others: &str,
    param: Vec<String>,
) -> Result<(), StoreError> {
    if claims.is_empty() {
        return Ok(());
    }
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext('sewers-locations'))")
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
    let taken: Vec<(String, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT asset, location FROM assets WHERE location IS NOT NULL AND {others}"
    )))
    .bind(param)
    .fetch_all(&mut *tx)
    .await
    .map_err(backend)?;
    check_location_claims(claims, &taken)
}

fn change_from_row(row: PgRow) -> Result<Change, StoreError> {
    let seq: i64 = row.try_get("seq").map_err(backend)?;
    Ok(Change {
        cursor: ChangeCursor {
            seq: u64::try_from(seq).map_err(|e| StoreError::Corrupt(e.to_string()))?,
        },
        at: row.try_get("at").map_err(backend)?,
        kind: row
            .try_get::<Json<ChangeKind>, _>("kind")
            .map_err(backend)?
            .0,
    })
}

fn after_seq(after: Option<&ChangeCursor>) -> Result<i64, StoreError> {
    after.map_or(Ok(0), |a| {
        i64::try_from(a.seq).map_err(|e| StoreError::Corrupt(e.to_string()))
    })
}

/// Cheaply cloneable handle to a Postgres-backed metadata store.
#[derive(Clone)]
pub struct PgStore {
    pool: PgPool,
    listener: Arc<OnceLock<watch::Receiver<u64>>>,
}

/// The SQL of the filtered queries, for tests of their plans.
#[doc(hidden)]
pub mod sql {
    use sewers_core::{MaterializationQuery, RunQuery};

    pub fn runs(query: &RunQuery) -> String {
        super::runs_query(query).into_string()
    }

    pub fn materializations(query: &MaterializationQuery) -> String {
        super::materializations_query(query).into_string()
    }

    pub fn backfills(dag: Option<&str>) -> String {
        super::backfills_query(dag, 50).into_string()
    }
}

// The filtered queries hold only the predicates they need: a catch-all
// (`$1 IS NULL OR dag_name = $1`) gets one generic plan for every shape
// of filter once Postgres caches it, and that plan can't use the indexes.

/// `query_runs`. `COLLATE "C"` orders run ids bytewise, like the other
/// stores.
fn runs_query(query: &RunQuery) -> QueryBuilder<Postgres> {
    let mut q = QueryBuilder::new(format!("SELECT {RUN_COLUMNS} FROM runs WHERE TRUE"));
    if let Some(dag) = &query.dag {
        q.push(" AND dag_name = ").push_bind(dag.clone());
    }
    if !query.states.is_empty() {
        let states: Vec<String> = query.states.iter().map(|s| enum_name(*s)).collect();
        q.push(" AND state = ANY(").push_bind(states).push(")");
    }
    if let Some(partition) = &query.partition {
        q.push(" AND partition_key = ").push_bind(partition.clone());
    }
    if let Some(c) = &query.after {
        q.push(" AND (created_at, run_id COLLATE \"C\") < (")
            .push_bind(c.created_at)
            .push(", ")
            .push_bind(c.run_id.clone())
            .push("::text COLLATE \"C\")");
    }
    if let Some(failure) = query.failure {
        q.push(
            " AND EXISTS (SELECT 1 FROM task_instances t
               WHERE t.run_id = runs.run_id AND t.failure = ",
        )
        .push_bind(enum_name(failure))
        .push(")");
    }
    if let Some(backfill) = &query.backfill {
        // As the index `runs_by_backfill` has it.
        q.push(" AND trigger->>'kind' = 'backfill' AND trigger->>'id' = ")
            .push_bind(backfill.clone());
    }
    q.push(" ORDER BY created_at DESC, run_id COLLATE \"C\" DESC LIMIT ")
        .push_bind(i64::try_from(query.limit.saturating_add(1)).unwrap_or(i64::MAX));
    q
}

fn materializations_query(query: &MaterializationQuery) -> QueryBuilder<Postgres> {
    let mut q = QueryBuilder::new(format!(
        "SELECT {MATERIALIZATION_COLUMNS} FROM materializations WHERE TRUE"
    ));
    if let Some(asset) = &query.asset {
        q.push(" AND asset = ").push_bind(asset.clone());
    }
    if let Some(partition) = &query.partition {
        q.push(" AND partition_key = ").push_bind(partition.clone());
    }
    if let Some(before) = query.before {
        q.push(" AND id < ")
            .push_bind(i64::try_from(before).unwrap_or(i64::MAX));
    }
    q.push(" ORDER BY id DESC LIMIT ")
        .push_bind(i64::try_from(query.limit).unwrap_or(i64::MAX));
    q
}

fn backfills_query(dag: Option<&str>, limit: usize) -> QueryBuilder<Postgres> {
    let mut q = QueryBuilder::new("SELECT record FROM backfills WHERE TRUE");
    if let Some(dag) = dag {
        q.push(" AND dag_name = ").push_bind(dag.to_owned());
    }
    q.push(" ORDER BY created_at DESC, id COLLATE \"C\" DESC LIMIT ")
        .push_bind(i64::try_from(limit).unwrap_or(i64::MAX));
    q
}

impl PgStore {
    /// Connects to `url` and applies pending migrations.
    pub async fn connect(url: &str) -> Result<Self, StoreError> {
        let pool = PgPoolOptions::new().connect(url).await.map_err(backend)?;
        Self::from_pool(pool).await
    }

    /// Uses an existing pool (e.g. with custom options) and applies pending
    /// migrations. Concurrent callers are serialised by sqlx's migration lock.
    pub async fn from_pool(pool: PgPool) -> Result<Self, StoreError> {
        MIGRATOR.run(&pool).await.map_err(backend)?;
        Ok(Self {
            pool,
            listener: Arc::default(),
        })
    }

    /// A receiver whose value changes whenever a transaction that recorded
    /// changes commits (in any process), or the listener (re)connects. The
    /// listener task starts on first use and stops when every clone of this
    /// store is gone.
    fn notifications(&self) -> watch::Receiver<u64> {
        self.listener
            .get_or_init(|| {
                let (tx, rx) = watch::channel(0);
                tokio::spawn(listen(self.pool.clone(), tx));
                rx
            })
            .clone()
    }

    /// Clears (`mark: None`) or marks `tasks` of a finished run.
    async fn operate(
        &self,
        run_id: &str,
        tasks: &[String],
        mark: Option<TaskState>,
    ) -> Result<RunRecord, StoreError> {
        let mut tasks = tasks.to_vec();
        tasks.sort();
        tasks.dedup();
        let now = micros(Utc::now());
        let mut tx = self.pool.begin().await.map_err(backend)?;
        let run: Option<String> =
            sqlx::query_scalar("SELECT state FROM runs WHERE run_id = $1 FOR UPDATE")
                .bind(run_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(backend)?;
        let Some(state) = run else {
            return Err(StoreError::UnknownRun(run_id.to_owned()));
        };
        if !parse_enum::<RunState>(state)?.is_terminal() {
            return Err(StoreError::RunActive(run_id.to_owned()));
        }
        let updated: Vec<(String, String, i32)> = match mark {
            Some(state) => sqlx::query_as(
                "UPDATE task_instances SET state = $3, ended_at = COALESCE(ended_at, $4)
                 WHERE run_id = $1 AND task_id = ANY($2)
                 RETURNING task_id, state, try_number",
            )
            .bind(run_id)
            .bind(&tasks)
            .bind(enum_name(state))
            .bind(now),
            None => sqlx::query_as(
                "UPDATE task_instances
                 SET state = 'pending', started_at = NULL, ended_at = NULL, last_error = NULL,
                     failure = NULL, dispatched_with = NULL
                 WHERE run_id = $1 AND task_id = ANY($2)
                 RETURNING task_id, state, try_number",
            )
            .bind(run_id)
            .bind(&tasks),
        }
        .fetch_all(&mut *tx)
        .await
        .map_err(backend)?;
        if updated.len() != tasks.len() {
            // Rolled back when `tx` drops.
            let missing = tasks
                .iter()
                .find(|t| !updated.iter().any(|(id, _, _)| id == *t))
                .expect("fewer rows updated than asked for");
            return Err(StoreError::UnknownTask {
                run: run_id.to_owned(),
                task: missing.clone(),
            });
        }
        let run_row = match mark {
            Some(_) => {
                let states: Vec<String> =
                    sqlx::query_scalar("SELECT state FROM task_instances WHERE run_id = $1")
                        .bind(run_id)
                        .fetch_all(&mut *tx)
                        .await
                        .map_err(backend)?;
                let states = states
                    .into_iter()
                    .map(parse_enum::<TaskState>)
                    .collect::<Result<Vec<_>, _>>()?;
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "UPDATE runs SET state = $2, ended_at = $3 WHERE run_id = $1
                     RETURNING {RUN_COLUMNS}"
                )))
                .bind(run_id)
                .bind(enum_name(RunState::of_tasks(states)))
                .bind(now)
            }
            None => sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE runs SET state = 'queued', started_at = NULL, ended_at = NULL
                 WHERE run_id = $1 RETURNING {RUN_COLUMNS}"
            )))
            .bind(run_id),
        }
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        let run = run_from_row(run_row)?;
        let mut changes = Vec::with_capacity(updated.len() + 1);
        for (task_id, state, try_number) in updated {
            changes.push(ChangeKind::TaskState {
                run_id: run_id.to_owned(),
                dag: run.dag_name.clone(),
                task_id,
                state: parse_enum(state)?,
                try_number: u32::try_from(try_number)
                    .map_err(|e| StoreError::Corrupt(e.to_string()))?,
            });
        }
        changes.push(ChangeKind::RunState {
            run_id: run_id.to_owned(),
            dag: run.dag_name.clone(),
            state: run.state,
        });
        record(&mut tx, &changes).await?;
        tx.commit().await.map_err(backend)?;
        Ok(run)
    }

    /// Whether the feed has changes after `after` that readers may see.
    async fn has_changes_after(&self, after: Option<&ChangeCursor>) -> Result<bool, StoreError> {
        let head = self.change_head().await?;
        Ok(match (head, after) {
            (Some(head), Some(after)) => head > *after,
            (Some(_), None) => true,
            (None, _) => false,
        })
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }
}

impl MetadataStore for PgStore {
    async fn create_run_with(&self, new: NewRun<'_>) -> Result<RunRecord, StoreError> {
        let (run_id, dag) = (new.run_id, new.dag);
        let run = RunRecord::new(&new, micros(Utc::now()));
        let run = RunRecord {
            logical_time: micros(run.logical_time),
            ..run
        };
        let task_ids: Vec<&str> = dag.tasks.iter().map(|t| t.id.as_str()).collect();

        let mut tx = self.pool.begin().await.map_err(backend)?;
        let inserted = sqlx::query(
            "INSERT INTO runs (run_id, dag_name, dag_hash, state, trigger, partition_key,
                               logical_time, created_at, started_at, inputs, params)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11) ON CONFLICT (run_id) DO NOTHING",
        )
        .bind(&run.run_id)
        .bind(&run.dag_name)
        .bind(&run.dag_hash)
        .bind(enum_name(run.state))
        .bind(Json(&run.trigger))
        .bind(&run.partition)
        .bind(run.logical_time)
        .bind(run.created_at)
        .bind(run.started_at)
        .bind(Json(&run.inputs))
        .bind(Json(&run.params))
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        if inserted.rows_affected() == 0 {
            return Err(StoreError::DuplicateRun(run_id.to_owned()));
        }
        sqlx::query(
            "INSERT INTO dag_snapshots (hash, spec) VALUES ($1, $2) ON CONFLICT (hash) DO NOTHING",
        )
        .bind(&run.dag_hash)
        .bind(Json(dag))
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        sqlx::query(
            "INSERT INTO task_instances (run_id, task_id, state, try_number)
             SELECT $1, t, $3, 0 FROM unnest($2::text[]) AS t",
        )
        .bind(run_id)
        .bind(&task_ids)
        .bind(enum_name(TaskState::Pending))
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        let created = ChangeKind::RunCreated {
            run_id: run.run_id.clone(),
            dag: run.dag_name.clone(),
            state: run.state,
        };
        record(&mut tx, &[created]).await?;
        tx.commit().await.map_err(backend)?;
        Ok(run)
    }

    async fn get_run(&self, run_id: &str) -> Result<Option<RunRecord>, StoreError> {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {RUN_COLUMNS} FROM runs WHERE run_id = $1"
        )))
        .bind(run_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(backend)?
        .map(run_from_row)
        .transpose()
    }

    async fn list_runs(&self) -> Result<Vec<RunRecord>, StoreError> {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {RUN_COLUMNS} FROM runs ORDER BY created_at, run_id"
        )))
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?
        .into_iter()
        .map(run_from_row)
        .collect()
    }

    async fn active_runs(&self) -> Result<Vec<RunRecord>, StoreError> {
        // Matches the partial index `runs_active_idx`.
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {RUN_COLUMNS} FROM runs WHERE state IN ('queued', 'running')
             ORDER BY created_at, run_id"
        )))
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?
        .into_iter()
        .map(run_from_row)
        .collect()
    }

    async fn dag_snapshot(&self, hash: &str) -> Result<Option<DagSpec>, StoreError> {
        let spec: Option<Json<DagSpec>> =
            sqlx::query_scalar("SELECT spec FROM dag_snapshots WHERE hash = $1")
                .bind(hash)
                .fetch_optional(&self.pool)
                .await
                .map_err(backend)?;
        Ok(spec.map(|Json(spec)| spec))
    }

    async fn task_instances(
        &self,
        run_id: &str,
    ) -> Result<BTreeMap<String, TaskInstance>, StoreError> {
        sqlx::query(
            "SELECT task_id, state, try_number, started_at, ended_at, last_error, failure, log_path,
                    dispatched_with
             FROM task_instances WHERE run_id = $1",
        )
        .bind(run_id)
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?
        .into_iter()
        .map(|row| task_from_row(row).map(|ti| (ti.task_id.clone(), ti)))
        .collect()
    }

    async fn commit_tasks(
        &self,
        run_id: &str,
        fence: Option<&Fence>,
        writes: Vec<(TaskState, TaskInstance)>,
        materialized: Vec<NewMaterialization>,
    ) -> Result<(), StoreError> {
        let made_tries = check_materializations(&writes, &materialized)?;
        let mut tx = self.pool.begin().await.map_err(backend)?;
        // Locking the run row serialises this write against a concurrent
        // lease takeover, so the fence check holds until commit.
        let lease: Option<(Option<String>, i64, String, Option<String>)> = sqlx::query_as(
            "SELECT lease_owner, lease_token, dag_name, partition_key
             FROM runs WHERE run_id = $1 FOR UPDATE",
        )
        .bind(run_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
        let Some((lease_owner, lease_token, dag, partition)) = lease else {
            return Err(StoreError::UnknownRun(run_id.to_owned()));
        };
        check_fence(run_id, fence, lease_owner.as_deref(), lease_token)?;
        if writes.is_empty() {
            return Ok(());
        }

        let n = writes.len();
        let (mut ids, mut expected, mut states, mut tries) = (
            Vec::with_capacity(n),
            Vec::with_capacity(n),
            Vec::with_capacity(n),
            Vec::with_capacity(n),
        );
        let (mut started, mut ended, mut errors, mut logs) = (
            Vec::with_capacity(n),
            Vec::with_capacity(n),
            Vec::with_capacity(n),
            Vec::with_capacity(n),
        );
        let mut failures: Vec<Option<String>> = Vec::with_capacity(n);
        let mut dispatched: Vec<Option<String>> = Vec::with_capacity(n);
        for (exp, ti) in &writes {
            ids.push(ti.task_id.as_str());
            expected.push(enum_name(exp));
            states.push(enum_name(ti.state));
            tries.push(
                i32::try_from(ti.try_number).map_err(|e| StoreError::Corrupt(e.to_string()))?,
            );
            started.push(ti.started_at);
            ended.push(ti.ended_at);
            errors.push(ti.last_error.as_deref());
            failures.push(ti.failure.map(enum_name));
            dispatched.push(ti.dispatched_with.as_ref().map(|v| v.to_string()));
            logs.push(
                ti.log_path
                    .as_ref()
                    .map(|p| p.to_string_lossy().into_owned()),
            );
        }

        // One statement: only rows still in their expected state change. Under
        // READ COMMITTED a concurrent writer blocks on the row lock, then
        // re-checks `state` and updates nothing.
        let updated: Vec<String> = sqlx::query_scalar(
            "UPDATE task_instances AS t
             SET state = w.state, try_number = w.try_number, started_at = w.started_at,
                 ended_at = w.ended_at, last_error = w.last_error, log_path = w.log_path,
                 failure = w.failure, dispatched_with = w.dispatched_with::jsonb
             FROM unnest($2::text[], $3::text[], $4::text[], $5::int4[],
                         $6::timestamptz[], $7::timestamptz[], $8::text[], $9::text[], $10::text[],
                         $11::text[])
                  AS w(task_id, expected, state, try_number, started_at, ended_at, last_error, log_path,
                       failure, dispatched_with)
             WHERE t.run_id = $1 AND t.task_id = w.task_id AND t.state = w.expected
             RETURNING t.task_id",
        )
        .bind(run_id)
        .bind(&ids)
        .bind(&expected)
        .bind(&states)
        .bind(&tries)
        .bind(&started)
        .bind(&ended)
        .bind(&errors)
        .bind(&logs)
        .bind(&failures)
        .bind(&dispatched)
        .fetch_all(&mut *tx)
        .await
        .map_err(backend)?;

        if updated.len() != n {
            // Name the first write that didn't apply; the transaction is
            // rolled back when `tx` drops.
            let (exp, ti) = writes
                .iter()
                .find(|(_, ti)| !updated.contains(&ti.task_id))
                .expect("fewer rows updated than written");
            let actual: Option<String> = sqlx::query_scalar(
                "SELECT state FROM task_instances WHERE run_id = $1 AND task_id = $2",
            )
            .bind(run_id)
            .bind(&ti.task_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(backend)?;
            return Err(match actual {
                None => StoreError::UnknownTask {
                    run: run_id.to_owned(),
                    task: ti.task_id.clone(),
                },
                Some(actual) => StoreError::Conflict {
                    run: run_id.to_owned(),
                    task: ti.task_id.clone(),
                    expected: *exp,
                    actual: parse_enum(actual)?,
                },
            });
        }
        let mut changes: Vec<ChangeKind> = writes
            .iter()
            .map(|(_, ti)| ChangeKind::TaskState {
                run_id: run_id.to_owned(),
                dag: dag.clone(),
                task_id: ti.task_id.clone(),
                state: ti.state,
                try_number: ti.try_number,
            })
            .collect();
        lock_pools_of(&mut tx, run_id, &writes).await?;
        changes.extend(attempts_ended(&mut tx, run_id, &dag, &writes).await?);
        changes.extend(release_tasks(&mut tx, run_id, &writes).await?);
        if !materialized.is_empty() {
            let assets: Vec<&str> = materialized.iter().map(|m| m.asset.as_str()).collect();
            let tasks: Vec<&str> = materialized.iter().map(|m| m.task_id.as_str()).collect();
            let tries = made_tries
                .iter()
                .map(|&n| i32::try_from(n).map_err(|e| StoreError::Corrupt(e.to_string())))
                .collect::<Result<Vec<_>, _>>()?;
            // Ids come from a sequence, so they increase in insertion order
            // within this transaction (not necessarily across concurrent
            // ones; the change feed is what's in commit order).
            let ids: Vec<(i64, String)> = sqlx::query_as(
                "INSERT INTO materializations
                     (asset, partition_key, dag_name, run_id, task_id, try_number, at)
                 SELECT a, $2, $3, $4, t, n, $5
                 FROM unnest($1::text[], $6::text[], $7::int4[]) WITH ORDINALITY AS u(a, t, n, i)
                 ORDER BY i
                 RETURNING id, asset",
            )
            .bind(&assets)
            .bind(&partition)
            .bind(&dag)
            .bind(run_id)
            .bind(micros(Utc::now()))
            .bind(&tasks)
            .bind(&tries)
            .fetch_all(&mut *tx)
            .await
            .map_err(backend)?;
            let mut ids: BTreeMap<String, i64> = ids.into_iter().map(|(id, a)| (a, id)).collect();
            let mut made = Vec::with_capacity(materialized.len());
            for m in &materialized {
                let id = ids.remove(&m.asset).ok_or_else(|| {
                    StoreError::Invalid(format!("`{}` is materialized twice", m.asset))
                })?;
                made.push((id, m.asset.clone()));
            }
            made.sort();
            for (id, asset) in made {
                changes.push(ChangeKind::Materialized {
                    asset,
                    partition: partition.clone(),
                    dag: Some(dag.clone()),
                    id: u64::try_from(id).map_err(|e| StoreError::Corrupt(e.to_string()))?,
                });
            }
        }
        record(&mut tx, &changes).await?;
        tx.commit().await.map_err(backend)
    }

    async fn set_run_state_fenced(
        &self,
        run_id: &str,
        fence: Option<&Fence>,
        state: RunState,
    ) -> Result<RunRecord, StoreError> {
        let ended_at = state.is_terminal().then(|| micros(Utc::now()));
        let mut tx = self.pool.begin().await.map_err(backend)?;
        let lease: Option<(Option<String>, i64)> = sqlx::query_as(
            "SELECT lease_owner, lease_token FROM runs WHERE run_id = $1 FOR UPDATE",
        )
        .bind(run_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
        let Some((lease_owner, lease_token)) = lease else {
            return Err(StoreError::UnknownRun(run_id.to_owned()));
        };
        check_fence(run_id, fence, lease_owner.as_deref(), lease_token)?;
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE runs SET state = $2, ended_at = $3 WHERE run_id = $1 RETURNING {RUN_COLUMNS}"
        )))
        .bind(run_id)
        .bind(enum_name(state))
        .bind(ended_at)
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        let run = run_from_row(row)?;
        let mut changes = vec![ChangeKind::RunState {
            run_id: run.run_id.clone(),
            dag: run.dag_name.clone(),
            state,
        }];
        if state.is_terminal() {
            changes.extend(release_run(&mut tx, run_id).await?);
        }
        record(&mut tx, &changes).await?;
        tx.commit().await.map_err(backend)?;
        Ok(run)
    }
    async fn acquire_lease(
        &self,
        run_id: &str,
        owner: &str,
        ttl: std::time::Duration,
    ) -> Result<Lease, StoreError> {
        let ttl_micros = i64::try_from(ttl.as_micros()).unwrap_or(i64::MAX);
        // A lease released or expiring between the two statements below
        // makes the diagnosis ambiguous; a couple of retries settle it.
        for _ in 0..3 {
            // Expiry is computed and compared with the server's clock, so
            // the schedulers' own clocks never have to agree.
            // Renewal (same owner) keeps the token; any other acquisition,
            // including after a release, bumps it. SET sees the old row.
            let acquired: Option<(i64, DateTime<Utc>)> = sqlx::query_as(
                "UPDATE runs
                 SET lease_token = CASE WHEN lease_owner = $2 THEN lease_token
                                        ELSE lease_token + 1 END,
                     lease_owner = $2,
                     lease_expires_at = now() + $3::bigint * interval '1 microsecond'
                 WHERE run_id = $1
                   AND (lease_owner IS NULL OR lease_owner = $2 OR lease_expires_at <= now())
                 RETURNING lease_token, lease_expires_at",
            )
            .bind(run_id)
            .bind(owner)
            .bind(ttl_micros)
            .fetch_optional(&self.pool)
            .await
            .map_err(backend)?;
            if let Some((token, expires_at)) = acquired {
                return Ok(Lease {
                    run_id: run_id.to_owned(),
                    owner: owner.to_owned(),
                    token: token_from_db(token)?,
                    expires_at,
                });
            }
            // Nothing updated: either no such run, or someone else holds it.
            let holder: Option<(Option<String>, Option<DateTime<Utc>>)> =
                sqlx::query_as("SELECT lease_owner, lease_expires_at FROM runs WHERE run_id = $1")
                    .bind(run_id)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(backend)?;
            match holder {
                None => return Err(StoreError::UnknownRun(run_id.to_owned())),
                Some((Some(holder), Some(expires_at))) => {
                    return Err(StoreError::LeaseHeld {
                        run: run_id.to_owned(),
                        owner: holder,
                        expires_at,
                    });
                }
                Some(_) => continue,
            }
        }
        Err(StoreError::Corrupt(format!(
            "lease on run `{run_id}` kept changing while acquiring it"
        )))
    }

    async fn release_lease(&self, run_id: &str, owner: &str) -> Result<(), StoreError> {
        sqlx::query(
            "UPDATE runs SET lease_owner = NULL, lease_expires_at = NULL
             WHERE run_id = $1 AND lease_owner = $2",
        )
        .bind(run_id)
        .bind(owner)
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        Ok(())
    }

    async fn record_backfill(&self, backfill: &BackfillRecord) -> Result<(), StoreError> {
        let inserted = sqlx::query(
            "INSERT INTO backfills (id, dag_name, created_at, record) VALUES ($1, $2, $3, $4)
             ON CONFLICT (id) DO NOTHING",
        )
        .bind(&backfill.id)
        .bind(&backfill.dag)
        .bind(backfill.created_at)
        .bind(Json(backfill))
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        if inserted.rows_affected() == 0 {
            return Err(StoreError::DuplicateBackfill(backfill.id.clone()));
        }
        Ok(())
    }
    async fn get_backfill(&self, id: &str) -> Result<Option<BackfillRecord>, StoreError> {
        let record: Option<Json<BackfillRecord>> =
            sqlx::query_scalar("SELECT record FROM backfills WHERE id = $1")
                .bind(id)
                .fetch_optional(&self.pool)
                .await
                .map_err(backend)?;
        Ok(record.map(|r| r.0))
    }
    async fn list_backfills(
        &self,
        dag: Option<&str>,
        limit: usize,
    ) -> Result<Vec<BackfillRecord>, StoreError> {
        let records: Vec<Json<BackfillRecord>> = backfills_query(dag, limit)
            .build_query_scalar()
            .fetch_all(&self.pool)
            .await
            .map_err(backend)?;
        Ok(records.into_iter().map(|r| r.0).collect())
    }
    async fn query_runs(&self, query: RunQuery) -> Result<RunPage, StoreError> {
        if query.limit == 0 {
            return Ok(query.page(Vec::new()));
        }
        let runs = runs_query(&query)
            .build()
            .fetch_all(&self.pool)
            .await
            .map_err(backend)?
            .into_iter()
            .map(run_from_row)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(query.page(runs))
    }

    async fn task_instances_for(
        &self,
        run_ids: &[String],
    ) -> Result<BTreeMap<String, BTreeMap<String, TaskInstance>>, StoreError> {
        let rows = sqlx::query(
            "SELECT run_id, task_id, state, try_number, started_at, ended_at, last_error, failure, log_path,
                    dispatched_with
             FROM task_instances WHERE run_id = ANY($1)",
        )
        .bind(run_ids)
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        let mut out: BTreeMap<String, BTreeMap<String, TaskInstance>> = BTreeMap::new();
        for row in rows {
            let run_id: String = row.try_get("run_id").map_err(backend)?;
            let ti = task_from_row(row)?;
            out.entry(run_id)
                .or_default()
                .insert(ti.task_id.clone(), ti);
        }
        Ok(out)
    }

    async fn start_queued_runs(&self, name: &str) -> Result<Vec<RunRecord>, StoreError> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        // The DAG's registry row lock serialises promoters, so the count
        // below stays true until commit and the limit is never exceeded.
        let dag: Option<(bool, bool, i32)> = sqlx::query_as(
            "SELECT paused, archived, max_active_runs FROM dags WHERE name = $1 FOR UPDATE",
        )
        .bind(name)
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
        let Some((paused, archived, max_active_runs)) = dag else {
            return Err(StoreError::UnknownDag(name.to_owned()));
        };
        if paused || archived {
            return Ok(Vec::new());
        }
        let running: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM runs WHERE dag_name = $1 AND state = 'running'",
        )
        .bind(name)
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        let free = (i64::from(max_active_runs) - running).max(0);
        if free == 0 {
            return Ok(Vec::new());
        }
        let mut started = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE runs SET state = 'running', started_at = $3
             WHERE run_id IN (
                 SELECT run_id FROM runs WHERE dag_name = $1 AND state = 'queued'
                 ORDER BY created_at, run_id COLLATE \"C\" LIMIT $2)
             RETURNING {RUN_COLUMNS}"
        )))
        .bind(name)
        .bind(free)
        .bind(micros(Utc::now()))
        .fetch_all(&mut *tx)
        .await
        .map_err(backend)?
        .into_iter()
        .map(run_from_row)
        .collect::<Result<Vec<_>, _>>()?;
        started.sort_by(|a, b| (a.created_at, &a.run_id).cmp(&(b.created_at, &b.run_id)));
        let changes: Vec<ChangeKind> = started
            .iter()
            .map(|run| ChangeKind::RunState {
                run_id: run.run_id.clone(),
                dag: run.dag_name.clone(),
                state: run.state,
            })
            .collect();
        record(&mut tx, &changes).await?;
        tx.commit().await.map_err(backend)?;
        Ok(started)
    }

    async fn clear_tasks(&self, run_id: &str, tasks: &[String]) -> Result<RunRecord, StoreError> {
        self.operate(run_id, tasks, None).await
    }

    async fn mark_tasks(
        &self,
        run_id: &str,
        tasks: &[String],
        state: TaskState,
    ) -> Result<RunRecord, StoreError> {
        if !state.is_terminal() {
            return Err(StoreError::Invalid(format!(
                "tasks can only be marked with a terminal state, not {state}"
            )));
        }
        self.operate(run_id, tasks, Some(state)).await
    }

    async fn push_command(
        &self,
        run_id: &str,
        command: RunCommand,
        by: &str,
    ) -> Result<CommandRecord, StoreError> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        // Locked against the run finishing meanwhile.
        let run: Option<(String, String)> =
            sqlx::query_as("SELECT state, dag_name FROM runs WHERE run_id = $1 FOR UPDATE")
                .bind(run_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(backend)?;
        let Some((state, dag)) = run else {
            return Err(StoreError::UnknownRun(run_id.to_owned()));
        };
        if parse_enum::<RunState>(state)?.is_terminal() {
            return Err(StoreError::RunFinished(run_id.to_owned()));
        }
        let at = micros(Utc::now());
        let id: i64 = sqlx::query_scalar(
            "INSERT INTO commands (run_id, command, by_whom, at) VALUES ($1, $2, $3, $4)
             RETURNING id",
        )
        .bind(run_id)
        .bind(Json(&command))
        .bind(by)
        .bind(at)
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        let id = u64::try_from(id).map_err(|e| StoreError::Corrupt(e.to_string()))?;
        let change = ChangeKind::Command {
            run_id: run_id.to_owned(),
            dag,
            id,
        };
        record(&mut tx, &[change]).await?;
        tx.commit().await.map_err(backend)?;
        Ok(CommandRecord {
            id,
            run_id: run_id.to_owned(),
            command,
            by: by.to_owned(),
            at,
        })
    }

    async fn pending_commands(&self, run_id: &str) -> Result<Vec<CommandRecord>, StoreError> {
        let rows: Vec<(i64, Json<RunCommand>, String, DateTime<Utc>)> = sqlx::query_as(
            "SELECT id, command, by_whom, at FROM commands WHERE run_id = $1 ORDER BY id",
        )
        .bind(run_id)
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        rows.into_iter()
            .map(|(id, Json(command), by, at)| {
                Ok(CommandRecord {
                    id: u64::try_from(id).map_err(|e| StoreError::Corrupt(e.to_string()))?,
                    run_id: run_id.to_owned(),
                    command,
                    by,
                    at,
                })
            })
            .collect()
    }

    async fn ack_commands(
        &self,
        run_id: &str,
        fence: Option<&Fence>,
        ids: &[u64],
    ) -> Result<(), StoreError> {
        let ids: Vec<i64> = ids
            .iter()
            .filter_map(|&id| i64::try_from(id).ok())
            .collect();
        let mut tx = self.pool.begin().await.map_err(backend)?;
        let lease: Option<(Option<String>, i64)> = sqlx::query_as(
            "SELECT lease_owner, lease_token FROM runs WHERE run_id = $1 FOR UPDATE",
        )
        .bind(run_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
        let Some((lease_owner, lease_token)) = lease else {
            return Err(StoreError::UnknownRun(run_id.to_owned()));
        };
        check_fence(run_id, fence, lease_owner.as_deref(), lease_token)?;
        sqlx::query("DELETE FROM commands WHERE run_id = $1 AND id = ANY($2)")
            .bind(run_id)
            .bind(&ids)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        tx.commit().await.map_err(backend)
    }

    async fn changes_since(
        &self,
        after: Option<&ChangeCursor>,
        limit: usize,
    ) -> Result<Vec<Change>, StoreError> {
        // Safe to follow by `seq` alone: see migration 0008.
        sqlx::query("SELECT seq, at, kind FROM changes WHERE seq > $1 ORDER BY seq LIMIT $2")
            .bind(after_seq(after)?)
            .bind(i64::try_from(limit).unwrap_or(i64::MAX))
            .fetch_all(&self.pool)
            .await
            .map_err(backend)?
            .into_iter()
            .map(change_from_row)
            .collect()
    }

    async fn change_head(&self) -> Result<Option<ChangeCursor>, StoreError> {
        let seq: Option<i64> = sqlx::query_scalar("SELECT max(seq) FROM changes")
            .fetch_one(&self.pool)
            .await
            .map_err(backend)?;
        seq.map(|seq| {
            Ok(ChangeCursor {
                seq: u64::try_from(seq).map_err(|e| StoreError::Corrupt(e.to_string()))?,
            })
        })
        .transpose()
    }

    async fn wait_for_changes(&self, after: Option<&ChangeCursor>) -> Result<(), StoreError> {
        let mut notified = self.notifications();
        loop {
            // Mark what we've seen before checking, so a notification that
            // lands after the check still wakes us.
            notified.borrow_and_update();
            if self.has_changes_after(after).await? {
                return Ok(());
            }
            if notified.changed().await.is_err() {
                // The listener is gone (runtime shutting down); let the
                // caller re-read rather than wait forever.
                return Ok(());
            }
        }
    }

    async fn prune_changes(&self, before: DateTime<Utc>) -> Result<u64, StoreError> {
        // The newest change stays, so the head survives.
        let deleted = sqlx::query(
            "DELETE FROM changes WHERE at < $1 AND seq < (SELECT max(seq) FROM changes)",
        )
        .bind(before)
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        Ok(deleted.rows_affected())
    }

    async fn register_dag(&self, dag: &DagSpec, owner: &str) -> Result<DagRecord, StoreError> {
        let hash = sewers_core::dag_hash(dag);
        let now = micros(Utc::now());
        let max_active_runs =
            i32::try_from(dag.max_active_runs).map_err(|e| StoreError::Corrupt(e.to_string()))?;
        let mut tx = self.pool.begin().await.map_err(backend)?;
        lock_dag(&mut tx, &dag.name).await?;
        // Names are checked here, once: every pool exists, and every input
        // is written by a DAG or declared by an asset file.
        let missing_pool: Option<String> = sqlx::query_scalar(
            "SELECT p FROM unnest($1::text[]) AS p
             WHERE NOT EXISTS (SELECT 1 FROM pools WHERE pools.name = p)
             ORDER BY p COLLATE \"C\" LIMIT 1",
        )
        .bind(dag_pools(dag))
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
        if let Some(pool) = missing_pool {
            return Err(StoreError::UnknownPool(pool));
        }
        let missing_input: Option<String> = sqlx::query_scalar(
            "SELECT a FROM unnest($1::text[]) AS a
             WHERE NOT EXISTS (SELECT 1 FROM assets WHERE assets.asset = a)
             ORDER BY a COLLATE \"C\" LIMIT 1",
        )
        .bind(dag_inputs(dag))
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
        if let Some(input) = missing_input {
            return Err(StoreError::UnknownInput(input));
        }
        // Claim the outputs: release the ones the previous definition had,
        // insert (or update) the new ones, waiting on a concurrent claim of
        // the same asset, then look for any held by another DAG or
        // declared external.
        let outputs = dag_outputs(dag);
        let claims = dag_locations(dag);
        // Its claims, against every asset it doesn't write.
        check_claims(
            &mut tx,
            &claims,
            "dag_name IS DISTINCT FROM ($1::text[])[1]",
            vec![dag.name.clone()],
        )
        .await?;
        let locations: Vec<Option<&str>> = outputs
            .iter()
            .map(|a| claims.iter().find(|(k, _)| k == a).map(|(_, l)| *l))
            .collect();
        sqlx::query("DELETE FROM assets WHERE dag_name = $1 AND asset <> ALL($2)")
            .bind(&dag.name)
            .bind(&outputs)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        sqlx::query(
            "INSERT INTO assets (asset, dag_name, partitions, location)
             SELECT a, $1, $3, l FROM unnest($2::text[], $4::text[]) AS u(a, l)
             ON CONFLICT (asset) DO UPDATE
                 SET partitions = EXCLUDED.partitions, location = EXCLUDED.location
             WHERE assets.dag_name = EXCLUDED.dag_name",
        )
        .bind(&dag.name)
        .bind(&outputs)
        .bind(dag.partitions.as_ref().map(Json))
        .bind(&locations)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        let taken: Option<(String, Option<String>)> = sqlx::query_as(
            "SELECT asset, dag_name FROM assets
             WHERE asset = ANY($2) AND dag_name IS DISTINCT FROM $1
             ORDER BY asset COLLATE \"C\" LIMIT 1",
        )
        .bind(&dag.name)
        .bind(&outputs)
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
        match taken {
            Some((asset, Some(other))) => {
                return Err(StoreError::AssetProducedElsewhere { asset, dag: other });
            }
            Some((asset, None)) => return Err(StoreError::ExternalAsset(asset)),
            None => {}
        }
        sqlx::query(
            "INSERT INTO dag_snapshots (hash, spec) VALUES ($1, $2) ON CONFLICT (hash) DO NOTHING",
        )
        .bind(&hash)
        .bind(Json(dag))
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        let was_archived: bool =
            sqlx::query_scalar("SELECT archived FROM dags WHERE name = $1 FOR UPDATE")
                .bind(&dag.name)
                .fetch_optional(&mut *tx)
                .await
                .map_err(backend)?
                .unwrap_or(false);
        // One statement, so concurrent first registrations can't both insert.
        // Same rules as `DagRecord::registered`.
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO dags AS d ({DAG_COLUMNS}) VALUES ($1, $2, FALSE, FALSE, $3, $4, $5, $5)
             ON CONFLICT (name) DO UPDATE SET
                 dag_hash = EXCLUDED.dag_hash,
                 archived = FALSE,
                 max_active_runs = EXCLUDED.max_active_runs,
                 registered_by = EXCLUDED.registered_by,
                 registered_at = CASE WHEN d.dag_hash = EXCLUDED.dag_hash
                                      THEN d.registered_at ELSE EXCLUDED.registered_at END,
                 last_seen_at = EXCLUDED.last_seen_at
             RETURNING {DAG_COLUMNS}"
        )))
        .bind(&dag.name)
        .bind(&hash)
        .bind(max_active_runs)
        .bind(owner)
        .bind(now)
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        let dag = dag_from_row(row)?;
        // `registered_at` only takes this call's time for a new definition.
        if dag.registered_at == now {
            let change = ChangeKind::DagRegistered {
                dag: dag.name.clone(),
                dag_hash: dag.dag_hash.clone(),
            };
            sqlx::query(
                "INSERT INTO dag_versions (dag_name, dag_hash, registered_at, registered_by)
                 VALUES ($1, $2, $3, $4)",
            )
            .bind(&dag.name)
            .bind(&dag.dag_hash)
            .bind(dag.registered_at)
            .bind(&dag.registered_by)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
            record(&mut tx, &[change]).await?;
        }
        if was_archived {
            let change = ChangeKind::DagArchived {
                dag: dag.name.clone(),
                archived: false,
            };
            record(&mut tx, &[change]).await?;
        }
        tx.commit().await.map_err(backend)?;
        Ok(dag)
    }

    async fn get_dag(&self, name: &str) -> Result<Option<DagRecord>, StoreError> {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {DAG_COLUMNS} FROM dags WHERE name = $1"
        )))
        .bind(name)
        .fetch_optional(&self.pool)
        .await
        .map_err(backend)?
        .map(dag_from_row)
        .transpose()
    }

    async fn materializations(
        &self,
        query: MaterializationQuery,
    ) -> Result<Vec<Materialization>, StoreError> {
        if query.limit == 0 {
            return Ok(Vec::new());
        }
        materializations_query(&query)
            .build()
            .fetch_all(&self.pool)
            .await
            .map_err(backend)?
            .into_iter()
            .map(materialization_from_row)
            .collect()
    }

    async fn latest_materializations(
        &self,
        asset: &str,
        partitions: &[String],
    ) -> Result<BTreeMap<String, Materialization>, StoreError> {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT DISTINCT ON (partition_key) {MATERIALIZATION_COLUMNS} FROM materializations
             WHERE asset = $1 AND partition_key = ANY($2)
             ORDER BY partition_key, id DESC"
        )))
        .bind(asset)
        .bind(partitions)
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        rows.into_iter()
            .map(|row| {
                let m = materialization_from_row(row)?;
                let key = m.partition.clone().unwrap_or_default();
                Ok((key, m))
            })
            .collect()
    }

    async fn register_external_assets(&self, defs: &[AssetDef]) -> Result<(), StoreError> {
        let keys: Vec<&str> = defs.iter().map(|d| d.key.as_str()).collect();
        let partitions: Vec<Option<Json<&PartitionsDef>>> = defs
            .iter()
            .map(|d| d.partitions.as_ref().map(Json))
            .collect();
        let descriptions: Vec<Option<&str>> =
            defs.iter().map(|d| d.description.as_deref()).collect();
        let locations: Vec<Option<&str>> = defs.iter().map(|d| d.location.as_deref()).collect();
        let claims: Vec<(&str, &str)> = defs
            .iter()
            .filter_map(|d| Some((d.key.as_str(), d.location.as_deref()?)))
            .collect();
        let mut tx = self.pool.begin().await.map_err(backend)?;
        check_claims(
            &mut tx,
            &claims,
            "asset <> ALL($1::text[])",
            keys.iter().map(|k| (*k).to_owned()).collect(),
        )
        .await?;
        sqlx::query(
            "INSERT INTO assets (asset, dag_name, partitions, description, location)
             SELECT a, NULL, p, d, l
             FROM unnest($1::text[], $2::jsonb[], $3::text[], $4::text[]) AS u(a, p, d, l)
             ON CONFLICT (asset) DO UPDATE
                 SET partitions = EXCLUDED.partitions, description = EXCLUDED.description,
                     location = EXCLUDED.location
                 WHERE assets.dag_name IS NULL",
        )
        .bind(&keys)
        .bind(&partitions)
        .bind(&descriptions)
        .bind(&locations)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        let taken: Option<(String, String)> = sqlx::query_as(
            "SELECT asset, dag_name FROM assets WHERE asset = ANY($1) AND dag_name IS NOT NULL
             ORDER BY asset COLLATE \"C\" LIMIT 1",
        )
        .bind(&keys)
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
        if let Some((asset, dag)) = taken {
            return Err(StoreError::AssetProducedElsewhere { asset, dag });
        }
        tx.commit().await.map_err(backend)
    }

    async fn assets(&self, keys: &[String]) -> Result<Vec<AssetRecord>, StoreError> {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {ASSET_COLUMNS} FROM assets WHERE asset = ANY($1)"
        )))
        .bind(keys)
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?
        .into_iter()
        .map(asset_from_row)
        .collect()
    }

    async fn list_assets(&self) -> Result<Vec<AssetRecord>, StoreError> {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {ASSET_COLUMNS} FROM assets ORDER BY asset COLLATE \"C\""
        )))
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?
        .into_iter()
        .map(asset_from_row)
        .collect()
    }

    async fn record_external_materialization(
        &self,
        asset: &str,
        partition: Option<&str>,
        by: &str,
    ) -> Result<Materialization, StoreError> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        // Locks the asset row, so a DAG can't claim it meanwhile.
        let producer: Option<(Option<String>,)> =
            sqlx::query_as("SELECT dag_name FROM assets WHERE asset = $1 FOR SHARE")
                .bind(asset)
                .fetch_optional(&mut *tx)
                .await
                .map_err(backend)?;
        match producer {
            None => return Err(StoreError::UnknownAsset(asset.to_owned())),
            Some((Some(dag),)) => {
                return Err(StoreError::Invalid(format!(
                    "asset `{asset}` is written by DAG `{dag}`, not an external system"
                )));
            }
            Some((None,)) => {}
        }
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO materializations (asset, partition_key, external_by, at)
             VALUES ($1, $2, $3, $4) RETURNING {MATERIALIZATION_COLUMNS}"
        )))
        .bind(asset)
        .bind(partition)
        .bind(by)
        .bind(micros(Utc::now()))
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        let m = materialization_from_row(row)?;
        let change = ChangeKind::Materialized {
            asset: asset.to_owned(),
            partition: m.partition.clone(),
            dag: None,
            id: m.id,
        };
        record(&mut tx, &[change]).await?;
        tx.commit().await.map_err(backend)?;
        Ok(m)
    }

    async fn set_pool(&self, pool: &Pool) -> Result<(), StoreError> {
        sewers_core::check_pool(pool)?;
        let slots = i32::try_from(pool.slots)
            .map_err(|_| StoreError::Invalid(format!("{} slots is too many", pool.slots)))?;
        let mut tx = self.pool.begin().await.map_err(backend)?;
        sqlx::query(
            "INSERT INTO pools (name, slots, description, breaker) VALUES ($1, $2, $3, $4)
             ON CONFLICT (name) DO UPDATE SET slots = $2, description = $3, breaker = $4,
                 breaker_state = CASE WHEN $4 IS NULL THEN NULL ELSE pools.breaker_state END",
        )
        .bind(&pool.name)
        .bind(slots)
        .bind(&pool.description)
        .bind(pool.breaker.map(Json))
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        let change = ChangeKind::PoolChanged {
            pool: pool.name.clone(),
        };
        record(&mut tx, &[change]).await?;
        tx.commit().await.map_err(backend)
    }

    async fn delete_pool(&self, name: &str) -> Result<bool, StoreError> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        let deleted = sqlx::query("DELETE FROM pools WHERE name = $1")
            .bind(name)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        if deleted.rows_affected() == 0 {
            return Ok(false);
        }
        sqlx::query("DELETE FROM pool_waiters WHERE pool = $1")
            .bind(name)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        let change = ChangeKind::PoolChanged {
            pool: name.to_owned(),
        };
        record(&mut tx, &[change]).await?;
        tx.commit().await.map_err(backend)?;
        Ok(true)
    }

    async fn pools(&self) -> Result<Vec<PoolStatus>, StoreError> {
        type Row = (
            String,
            i32,
            Option<String>,
            Option<Json<BreakerSettings>>,
            Option<Json<Breaker>>,
            i64,
            i64,
        );
        let rows: Vec<Row> = sqlx::query_as(
            "SELECT p.name, p.slots, p.description, p.breaker, p.breaker_state,
                    (SELECT count(*) FROM pool_slots s WHERE s.pool = p.name),
                    (SELECT count(*) FROM pool_waiters w JOIN runs r ON r.run_id = w.run_id
                     WHERE w.pool = p.name AND r.lease_owner IS NOT NULL
                       AND r.lease_expires_at > now())
             FROM pools p ORDER BY p.name",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        rows.into_iter()
            .map(
                |(name, slots, description, settings, state, running, waiting)| {
                    let count =
                        |n: i64| u32::try_from(n).map_err(|e| StoreError::Corrupt(e.to_string()));
                    Ok(PoolStatus {
                        pool: Pool {
                            name,
                            slots: slots_from_db(slots)?,
                            description,
                            breaker: settings.map(|Json(s)| s),
                        },
                        running: count(running)?,
                        breaker: state.map(|Json(b)| b.state).unwrap_or_default(),
                        waiting: count(waiting)?,
                    })
                },
            )
            .collect()
    }

    async fn claim_pool_slots(
        &self,
        run_id: &str,
        fence: Option<&Fence>,
        requests: Vec<SlotRequest>,
    ) -> Result<BTreeMap<String, SlotGrant>, StoreError> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        let lease: Option<(Option<String>, i64)> = sqlx::query_as(
            "SELECT lease_owner, lease_token FROM runs WHERE run_id = $1 FOR UPDATE",
        )
        .bind(run_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
        let Some((lease_owner, lease_token)) = lease else {
            return Err(StoreError::UnknownRun(run_id.to_owned()));
        };
        check_fence(run_id, fence, lease_owner.as_deref(), lease_token)?;
        let ids: Vec<&str> = requests.iter().map(|r| r.task_id.as_str()).collect();
        let states: BTreeMap<String, String> = sqlx::query_as(
            "SELECT task_id, state FROM task_instances WHERE run_id = $1 AND task_id = ANY($2)",
        )
        .bind(run_id)
        .bind(&ids)
        .fetch_all(&mut *tx)
        .await
        .map_err(backend)?
        .into_iter()
        .collect();
        for r in &requests {
            let Some(state) = states.get(&r.task_id) else {
                return Err(StoreError::UnknownTask {
                    run: run_id.to_owned(),
                    task: r.task_id.clone(),
                });
            };
            let actual: TaskState = parse_enum(state.clone())?;
            if actual != TaskState::Queued {
                return Err(StoreError::Conflict {
                    run: run_id.to_owned(),
                    task: r.task_id.clone(),
                    expected: TaskState::Queued,
                    actual,
                });
            }
        }
        // Locking the pools serialises claims on them, so two schedulers
        // can't both take the last slot. In name order, against deadlocks.
        let mut names: Vec<&str> = requests.iter().map(|r| r.pool.as_str()).collect();
        names.sort_unstable();
        names.dedup();
        let sizes: BTreeMap<String, i32> = sqlx::query_as(
            "SELECT name, slots FROM pools WHERE name = ANY($1) ORDER BY name FOR UPDATE",
        )
        .bind(&names)
        .fetch_all(&mut *tx)
        .await
        .map_err(backend)?
        .into_iter()
        .collect();
        let held: Vec<String> = sqlx::query_scalar(
            "SELECT task_id FROM pool_slots WHERE run_id = $1 AND task_id = ANY($2)",
        )
        .bind(run_id)
        .bind(&ids)
        .fetch_all(&mut *tx)
        .await
        .map_err(backend)?;

        let mut grants = BTreeMap::new();
        let mut asked = std::collections::BTreeSet::new();
        for r in &requests {
            if held.contains(&r.task_id) {
                grants.insert(r.task_id.clone(), SlotGrant::Granted);
                continue;
            }
            if !sizes.contains_key(&r.pool) {
                sqlx::query("DELETE FROM pool_waiters WHERE run_id = $1 AND task_id = $2")
                    .bind(run_id)
                    .bind(&r.task_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(backend)?;
                grants.insert(r.task_id.clone(), SlotGrant::NoSuchPool);
                continue;
            }
            // A task that asked before keeps its place in line.
            sqlx::query(
                "INSERT INTO pool_waiters (run_id, task_id, pool, priority, expected_secs)
                 VALUES ($1, $2, $3, $4, $5)
                 ON CONFLICT (run_id, task_id) DO UPDATE
                 SET priority = EXCLUDED.priority, pool = EXCLUDED.pool,
                     expected_secs = EXCLUDED.expected_secs,
                     seq = CASE WHEN pool_waiters.pool = EXCLUDED.pool
                                THEN pool_waiters.seq ELSE EXCLUDED.seq END",
            )
            .bind(run_id)
            .bind(&r.task_id)
            .bind(&r.pool)
            .bind(r.priority)
            .bind(
                r.expected_secs
                    .map(|s| i64::try_from(s).unwrap_or(i64::MAX)),
            )
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
            grants.insert(r.task_id.clone(), SlotGrant::Waiting);
            asked.insert(r.pool.clone());
        }
        let now = db_now(&mut tx).await?;
        let mut changes = Vec::new();
        for pool in asked {
            // The breaker (the pool row is locked): time may have ended
            // its cooldown or its probe's chance.
            let mut admitted: Option<Breaker> = None;
            if let Some((settings, mut b)) = load_breaker(&mut tx, &pool).await? {
                let before = b.clone();
                b.tick(&settings, now);
                if b.wants_probe(now) {
                    let line: Vec<(String, String, Option<i64>, i32, i64)> = sqlx::query_as(
                        "SELECT w.run_id, w.task_id, w.expected_secs, w.priority, w.seq
                         FROM pool_waiters w JOIN runs r ON r.run_id = w.run_id
                         WHERE w.pool = $1
                           AND (w.run_id = $2
                                OR (r.lease_owner IS NOT NULL AND r.lease_expires_at > now()))",
                    )
                    .bind(&pool)
                    .bind(run_id)
                    .fetch_all(&mut *tx)
                    .await
                    .map_err(backend)?;
                    if let Some((run, task, ..)) = line.iter().min_by_key(|(_, _, e, p, seq)| {
                        breaker::probe_order(e.map(|e| e.max(0) as u64), *p, *seq as u64)
                    }) {
                        b.start_probe(&settings, run, task, now);
                    }
                }
                if b != before {
                    sqlx::query("UPDATE pools SET breaker_state = $2 WHERE name = $1")
                        .bind(&pool)
                        .bind(Json(&b))
                        .execute(&mut *tx)
                        .await
                        .map_err(backend)?;
                }
                if b.state != before.state {
                    changes.push(pool.clone());
                }
                admitted = Some(b);
            }
            let used: i64 = sqlx::query_scalar("SELECT count(*) FROM pool_slots WHERE pool = $1")
                .bind(&pool)
                .fetch_one(&mut *tx)
                .await
                .map_err(backend)?;
            let free = i64::from(sizes[&pool]).saturating_sub(used).max(0);
            // The first `free` tasks in line, counting only runs whose
            // scheduler is alive (and this one).
            let first: Vec<(String, String)> = sqlx::query_as(
                "SELECT w.run_id, w.task_id FROM pool_waiters w
                 JOIN runs r ON r.run_id = w.run_id
                 WHERE w.pool = $1
                   AND (w.run_id = $2
                        OR (r.lease_owner IS NOT NULL AND r.lease_expires_at > now()))
                 ORDER BY w.priority DESC, w.seq
                 LIMIT $3",
            )
            .bind(&pool)
            .bind(run_id)
            .bind(free)
            .fetch_all(&mut *tx)
            .await
            .map_err(backend)?;
            let first: Vec<(String, String)> = match &admitted {
                // While the breaker isn't closed, the line doesn't matter:
                // at most the probe goes.
                Some(b) if b.state != BreakerState::Closed => {
                    let BreakerState::HalfOpen {
                        probe_run,
                        probe_task,
                        ..
                    } = &b.state
                    else {
                        continue;
                    };
                    if free > 0 && probe_run == run_id {
                        vec![(probe_run.clone(), probe_task.clone())]
                    } else {
                        Vec::new()
                    }
                }
                _ => first,
            };
            for (run, task) in first {
                if run == run_id && grants.get(&task) == Some(&SlotGrant::Waiting) {
                    sqlx::query("DELETE FROM pool_waiters WHERE run_id = $1 AND task_id = $2")
                        .bind(run_id)
                        .bind(&task)
                        .execute(&mut *tx)
                        .await
                        .map_err(backend)?;
                    sqlx::query(
                        "INSERT INTO pool_slots (run_id, task_id, pool) VALUES ($1, $2, $3)",
                    )
                    .bind(run_id)
                    .bind(&task)
                    .bind(&pool)
                    .execute(&mut *tx)
                    .await
                    .map_err(backend)?;
                    grants.insert(task, SlotGrant::Granted);
                }
            }
        }
        record(&mut tx, &pool_changes(changes)).await?;
        tx.commit().await.map_err(backend)?;
        Ok(grants)
    }

    async fn create_user(&self, user: &User) -> Result<(), StoreError> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        let taken: Option<(String,)> =
            sqlx::query_as("SELECT name FROM users WHERE name = $1 OR token_hash = $2 LIMIT 1")
                .bind(&user.name)
                .bind(&user.token_hash)
                .fetch_optional(&mut *tx)
                .await
                .map_err(backend)?;
        if let Some((name,)) = taken {
            return Err(if name == user.name {
                StoreError::DuplicateUser(name)
            } else {
                StoreError::Invalid("that token is in use".into())
            });
        }
        let inserted = sqlx::query(
            "INSERT INTO users (name, token_hash, created_at) VALUES ($1, $2, $3)
             ON CONFLICT DO NOTHING",
        )
        .bind(&user.name)
        .bind(&user.token_hash)
        .bind(micros(user.created_at))
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        if inserted.rows_affected() == 0 {
            // Created concurrently between the check and the insert.
            return Err(StoreError::DuplicateUser(user.name.clone()));
        }
        record(&mut tx, &[ChangeKind::AccessChanged]).await?;
        tx.commit().await.map_err(backend)
    }

    async fn delete_user(&self, name: &str) -> Result<bool, StoreError> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        let deleted = sqlx::query("DELETE FROM users WHERE name = $1")
            .bind(name)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        if deleted.rows_affected() == 0 {
            return Ok(false);
        }
        sqlx::query("DELETE FROM policy_rules WHERE v0 = $1")
            .bind(name)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        record(&mut tx, &[ChangeKind::AccessChanged]).await?;
        tx.commit().await.map_err(backend)?;
        Ok(true)
    }

    async fn list_users(&self) -> Result<Vec<User>, StoreError> {
        let rows: Vec<(String, String, DateTime<Utc>)> = sqlx::query_as(
            "SELECT name, token_hash, created_at FROM users ORDER BY name COLLATE \"C\"",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        Ok(rows
            .into_iter()
            .map(|(name, token_hash, created_at)| User {
                name,
                token_hash,
                created_at,
            })
            .collect())
    }

    async fn user_by_token_hash(&self, token_hash: &str) -> Result<Option<User>, StoreError> {
        let row: Option<(String, String, DateTime<Utc>)> =
            sqlx::query_as("SELECT name, token_hash, created_at FROM users WHERE token_hash = $1")
                .bind(token_hash)
                .fetch_optional(&self.pool)
                .await
                .map_err(backend)?;
        Ok(row.map(|(name, token_hash, created_at)| User {
            name,
            token_hash,
            created_at,
        }))
    }

    async fn policy_rules(&self) -> Result<Vec<PolicyRule>, StoreError> {
        let rows: Vec<(String, String, String, String)> = sqlx::query_as(
            "SELECT ptype, v0, v1, v2 FROM policy_rules
             ORDER BY ptype COLLATE \"C\", v0 COLLATE \"C\", v1 COLLATE \"C\", v2 COLLATE \"C\"",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        Ok(rows
            .into_iter()
            .map(|(ptype, v0, v1, v2)| {
                let mut values = vec![v0, v1];
                if ptype != "g" {
                    values.push(v2);
                }
                PolicyRule { ptype, values }
            })
            .collect())
    }

    async fn add_policy_rule(&self, rule: &PolicyRule) -> Result<bool, StoreError> {
        rule.check()?;
        let mut tx = self.pool.begin().await.map_err(backend)?;
        let v = |i: usize| rule.values.get(i).map(String::as_str).unwrap_or("");
        let inserted = sqlx::query(
            "INSERT INTO policy_rules (ptype, v0, v1, v2) VALUES ($1, $2, $3, $4)
             ON CONFLICT DO NOTHING",
        )
        .bind(&rule.ptype)
        .bind(v(0))
        .bind(v(1))
        .bind(v(2))
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        if inserted.rows_affected() == 0 {
            return Ok(false);
        }
        record(&mut tx, &[ChangeKind::AccessChanged]).await?;
        tx.commit().await.map_err(backend)?;
        Ok(true)
    }

    async fn remove_policy_rule(&self, rule: &PolicyRule) -> Result<bool, StoreError> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        let v = |i: usize| rule.values.get(i).map(String::as_str).unwrap_or("");
        let deleted = sqlx::query(
            "DELETE FROM policy_rules WHERE ptype = $1 AND v0 = $2 AND v1 = $3 AND v2 = $4",
        )
        .bind(&rule.ptype)
        .bind(v(0))
        .bind(v(1))
        .bind(v(2))
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        if deleted.rows_affected() == 0 {
            return Ok(false);
        }
        record(&mut tx, &[ChangeKind::AccessChanged]).await?;
        tx.commit().await.map_err(backend)?;
        Ok(true)
    }

    async fn dag_versions(&self, name: &str, limit: usize) -> Result<Vec<DagVersion>, StoreError> {
        let rows = sqlx::query(
            "SELECT dag_hash, registered_at, registered_by FROM dag_versions
             WHERE dag_name = $1 ORDER BY id DESC LIMIT $2",
        )
        .bind(name)
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        rows.into_iter()
            .map(|row| {
                Ok(DagVersion {
                    dag_hash: row.try_get("dag_hash").map_err(backend)?,
                    registered_at: row.try_get("registered_at").map_err(backend)?,
                    registered_by: row.try_get("registered_by").map_err(backend)?,
                })
            })
            .collect()
    }

    async fn revoke_sessions(
        &self,
        key: &str,
        at: chrono::DateTime<chrono::Utc>,
        until: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), StoreError> {
        sqlx::query("DELETE FROM session_revocations WHERE until <= now()")
            .execute(&self.pool)
            .await
            .map_err(backend)?;
        sqlx::query(
            "INSERT INTO session_revocations (key, at, until) SELECT $1, $2, $3 WHERE $3 > now()
             ON CONFLICT (key) DO UPDATE SET
                 at = GREATEST(session_revocations.at, EXCLUDED.at),
                 until = GREATEST(session_revocations.until, EXCLUDED.until)",
        )
        .bind(key)
        .bind(at)
        .bind(until)
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        Ok(())
    }
    async fn session_secret(&self, fresh: [u8; 32]) -> Result<[u8; 32], StoreError> {
        // The first process's candidate wins; everyone reads what won.
        sqlx::query(
            "INSERT INTO secrets (name, value) VALUES ('session', $1) ON CONFLICT (name) DO NOTHING",
        )
        .bind(fresh.as_slice())
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        let stored: Vec<u8> =
            sqlx::query_scalar("SELECT value FROM secrets WHERE name = 'session'")
                .fetch_one(&self.pool)
                .await
                .map_err(backend)?;
        <[u8; 32]>::try_from(stored.as_slice())
            .map_err(|_| StoreError::Corrupt("session secret".into()))
    }
    async fn record_issued_tokens(
        &self,
        tokens: &[sewers_core::IssuedToken],
    ) -> Result<(), StoreError> {
        if tokens.is_empty() {
            return Ok(());
        }
        let col = |f: fn(&sewers_core::IssuedToken) -> String| -> Vec<String> {
            tokens.iter().map(f).collect()
        };
        // Tokens of a run that's gone (purged meanwhile) are dropped.
        sqlx::query(
            "INSERT INTO issued_tokens (run_id, jti, task_id, try_number, attempt, subject, \
                 audience, kid, issued_at, expires_at) \
             SELECT t.* FROM UNNEST($1::text[], $2::text[], $3::text[], $4::int[], $5::text[], \
                 $6::text[], $7::text[], $8::text[], $9::timestamptz[], $10::timestamptz[]) \
                 AS t(run_id, jti, task_id, try_number, attempt, subject, audience, kid, \
                      issued_at, expires_at) \
             WHERE EXISTS (SELECT 1 FROM runs r WHERE r.run_id = t.run_id) \
             ON CONFLICT (run_id, jti) DO NOTHING",
        )
        .bind(col(|t| t.run_id.clone()))
        .bind(col(|t| t.jti.clone()))
        .bind(col(|t| t.task_id.clone()))
        .bind(
            tokens
                .iter()
                .map(|t| t.try_number as i32)
                .collect::<Vec<_>>(),
        )
        .bind(col(|t| t.attempt.clone()))
        .bind(col(|t| t.subject.clone()))
        .bind(col(|t| t.audience.clone()))
        .bind(col(|t| t.kid.clone()))
        .bind(tokens.iter().map(|t| t.issued_at).collect::<Vec<_>>())
        .bind(tokens.iter().map(|t| t.expires_at).collect::<Vec<_>>())
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        Ok(())
    }
    async fn issued_tokens(
        &self,
        run_id: &str,
    ) -> Result<Vec<sewers_core::IssuedToken>, StoreError> {
        let rows = sqlx::query(
            "SELECT run_id, jti, task_id, try_number, attempt, subject, audience, kid, \
                    issued_at, expires_at \
             FROM issued_tokens WHERE run_id = $1 ORDER BY issued_at, jti",
        )
        .bind(run_id)
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        rows.iter()
            .map(|row| {
                Ok(sewers_core::IssuedToken {
                    run_id: row.try_get("run_id").map_err(backend)?,
                    jti: row.try_get("jti").map_err(backend)?,
                    task_id: row.try_get("task_id").map_err(backend)?,
                    try_number: row.try_get::<i32, _>("try_number").map_err(backend)? as u32,
                    attempt: row.try_get("attempt").map_err(backend)?,
                    subject: row.try_get("subject").map_err(backend)?,
                    audience: row.try_get("audience").map_err(backend)?,
                    kid: row.try_get("kid").map_err(backend)?,
                    issued_at: row.try_get("issued_at").map_err(backend)?,
                    expires_at: row.try_get("expires_at").map_err(backend)?,
                })
            })
            .collect()
    }
    async fn identity_keys(&self) -> Result<Vec<sewers_core::IdentityKey>, StoreError> {
        read_identity_keys(&mut *self.pool.acquire().await.map_err(backend)?).await
    }
    async fn add_identity_key(
        &self,
        key: sewers_core::IdentityKey,
        how: sewers_core::KeyAddition,
    ) -> Result<Vec<sewers_core::IdentityKey>, StoreError> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        // One change to the keys at a time, so two schedulers starting
        // together keep one first key.
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext('sewers-identity-keys'))")
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        let old = read_identity_keys(&mut tx).await?;
        let keys = sewers_core::with_identity_key(old.clone(), key, how);
        let gone: Vec<String> = old
            .iter()
            .filter(|o| !keys.iter().any(|k| k.kid == o.kid))
            .map(|o| o.kid.clone())
            .collect();
        sqlx::query("DELETE FROM identity_keys WHERE kid = ANY($1)")
            .bind(&gone)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        for k in keys.iter().filter(|k| !old.iter().any(|o| o.kid == k.kid)) {
            sqlx::query(
                "INSERT INTO identity_keys (kid, created_at, private_der, public_jwk)
                 VALUES ($1, $2, $3, $4)",
            )
            .bind(&k.kid)
            .bind(k.created_at)
            .bind(&k.private_der)
            .bind(&k.public_jwk)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        }
        tx.commit().await.map_err(backend)?;
        Ok(keys)
    }
    async fn session_revocations(&self) -> Result<Vec<sewers_core::SessionRevocation>, StoreError> {
        sqlx::query(
            "SELECT key, at, until FROM session_revocations WHERE until > now()
             ORDER BY key COLLATE \"C\"",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?
        .into_iter()
        .map(|row| {
            Ok(sewers_core::SessionRevocation {
                key: row.try_get("key").map_err(backend)?,
                at: row.try_get("at").map_err(backend)?,
                until: row.try_get("until").map_err(backend)?,
            })
        })
        .collect()
    }
    async fn claim_notification(&self, key: &str) -> Result<bool, StoreError> {
        let inserted = sqlx::query(
            "INSERT INTO notification_claims (key, claimed_at) VALUES ($1, now())
             ON CONFLICT (key) DO NOTHING",
        )
        .bind(key)
        .execute(&self.pool)
        .await
        .map_err(backend)?
        .rows_affected();
        Ok(inserted == 1)
    }
    async fn prune_notification_claims(
        &self,
        before: chrono::DateTime<chrono::Utc>,
    ) -> Result<u64, StoreError> {
        Ok(
            sqlx::query("DELETE FROM notification_claims WHERE claimed_at < $1")
                .bind(before)
                .execute(&self.pool)
                .await
                .map_err(backend)?
                .rows_affected(),
        )
    }
    async fn list_dags(&self) -> Result<Vec<DagRecord>, StoreError> {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {DAG_COLUMNS} FROM dags ORDER BY name COLLATE \"C\""
        )))
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?
        .into_iter()
        .map(dag_from_row)
        .collect()
    }

    async fn purge_dag(&self, name: &str) -> Result<PurgeReport, StoreError> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        lock_dag(&mut tx, name).await?;
        let archived: Option<bool> =
            sqlx::query_scalar("SELECT archived FROM dags WHERE name = $1 FOR UPDATE")
                .bind(name)
                .fetch_optional(&mut *tx)
                .await
                .map_err(backend)?;
        match archived {
            None => return Err(StoreError::UnknownDag(name.to_owned())),
            Some(false) => return Err(StoreError::NotArchived(name.to_owned())),
            Some(true) => {}
        }
        let active: Option<String> = sqlx::query_scalar(
            "SELECT run_id FROM runs WHERE dag_name = $1 AND state IN ('queued', 'running')
             ORDER BY run_id LIMIT 1",
        )
        .bind(name)
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
        if let Some(run) = active {
            return Err(StoreError::RunActive(run));
        }
        let count = |r: sqlx::postgres::PgQueryResult| {
            usize::try_from(r.rows_affected()).unwrap_or(usize::MAX)
        };
        // Task instances and commands go with their runs (ON DELETE CASCADE).
        let runs = sqlx::query("DELETE FROM runs WHERE dag_name = $1")
            .bind(name)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        let versions = sqlx::query("DELETE FROM dag_versions WHERE dag_name = $1")
            .bind(name)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        let backfills = sqlx::query("DELETE FROM backfills WHERE dag_name = $1")
            .bind(name)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        let materializations = sqlx::query("DELETE FROM materializations WHERE dag_name = $1")
            .bind(name)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        let mut assets: Vec<String> =
            sqlx::query_scalar("DELETE FROM assets WHERE dag_name = $1 RETURNING asset")
                .bind(name)
                .fetch_all(&mut *tx)
                .await
                .map_err(backend)?;
        assets.sort();
        sqlx::query("DELETE FROM dags WHERE name = $1")
            .bind(name)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        record(
            &mut tx,
            &[ChangeKind::DagPurged {
                dag: name.to_owned(),
            }],
        )
        .await?;
        tx.commit().await.map_err(backend)?;
        Ok(PurgeReport {
            runs: count(runs),
            versions: count(versions),
            backfills: count(backfills),
            materializations: count(materializations),
            assets,
        })
    }
    async fn set_dag_archived(&self, name: &str, archived: bool) -> Result<DagRecord, StoreError> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        let dag = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE dags SET archived = $2 WHERE name = $1 RETURNING {DAG_COLUMNS}"
        )))
        .bind(name)
        .bind(archived)
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?
        .map(dag_from_row)
        .transpose()?
        .ok_or_else(|| StoreError::UnknownDag(name.to_owned()))?;
        let change = ChangeKind::DagArchived {
            dag: name.to_owned(),
            archived,
        };
        record(&mut tx, &[change]).await?;
        tx.commit().await.map_err(backend)?;
        Ok(dag)
    }
    async fn set_dag_paused(&self, name: &str, paused: bool) -> Result<DagRecord, StoreError> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        let dag = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE dags SET paused = $2 WHERE name = $1 RETURNING {DAG_COLUMNS}"
        )))
        .bind(name)
        .bind(paused)
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?
        .map(dag_from_row)
        .transpose()?
        .ok_or_else(|| StoreError::UnknownDag(name.to_owned()))?;
        let change = ChangeKind::DagPaused {
            dag: name.to_owned(),
            paused,
        };
        record(&mut tx, &[change]).await?;
        tx.commit().await.map_err(backend)?;
        Ok(dag)
    }
}

/// Every stored identity key, newest first.
async fn read_identity_keys(
    conn: &mut sqlx::PgConnection,
) -> Result<Vec<sewers_core::IdentityKey>, StoreError> {
    let rows: Vec<(String, DateTime<Utc>, Vec<u8>, serde_json::Value)> =
        sqlx::query_as("SELECT kid, created_at, private_der, public_jwk FROM identity_keys")
            .fetch_all(&mut *conn)
            .await
            .map_err(backend)?;
    Ok(sewers_core::newest_first(
        rows.into_iter()
            .map(
                |(kid, created_at, private_der, public_jwk)| sewers_core::IdentityKey {
                    kid,
                    created_at,
                    private_der,
                    public_jwk,
                },
            )
            .collect(),
    ))
}
