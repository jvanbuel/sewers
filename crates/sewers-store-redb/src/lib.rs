//! Embedded [`MetadataStore`] backed by [redb](https://docs.rs/redb): a
//! single file, ACID transactions, one writer process at a time (redb takes
//! an exclusive file lock).
//!
//! redb is synchronous; each trait method runs its transaction on tokio's
//! blocking pool, so it must be called from within a tokio runtime.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use redb::{Database, ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sewers_core::breaker;
use sewers_core::{
    AssetDef, AssetRecord, BackfillRecord, Breaker, BreakerSettings, BreakerState, Change,
    ChangeCursor, ChangeKind, ChangeSignal, CommandRecord, DagRecord, DagSpec, DagVersion, Fence,
    Lease, Materialization, MaterializationQuery, MetadataStore, NewMaterialization, NewRun,
    PolicyRule, Pool, PoolStatus, Producer, PurgeReport, RunCommand, RunPage, RunQuery, RunRecord,
    RunState, SlotGrant, SlotRequest, StoreError, TaskInstance, TaskProducer, TaskState, User,
    check_location_claims, check_materializations, dag_inputs, dag_locations, dag_outputs,
    dag_pools, lease_expiry,
};

/// run_id -> JSON [`RunRecord`]
const RUNS: TableDefinition<&str, &str> = TableDefinition::new("runs");
/// (run_id, task_id) -> JSON [`TaskInstance`]
const TASKS: TableDefinition<(&str, &str), &str> = TableDefinition::new("task_instances");
/// dag_hash -> JSON [`DagSpec`]
const DAGS: TableDefinition<&str, &str> = TableDefinition::new("dag_snapshots");
/// run_id -> () for every run that is not terminal yet
const ACTIVE: TableDefinition<&str, ()> = TableDefinition::new("active_runs");
/// (created_at in ns, run_id) -> (): runs in creation order.
const RUNS_BY_TIME: TableDefinition<(i64, &str), ()> = TableDefinition::new("runs_by_time");
/// (dag_name, created_at in ns, run_id) -> (): each DAG's runs in creation order.
const RUNS_BY_DAG: TableDefinition<(&str, i64, &str), ()> = TableDefinition::new("runs_by_dag");
/// seq -> JSON [`Change`]: the change feed, in commit order (redb has one
/// writer at a time).
const CHANGES: TableDefinition<u64, &str> = TableDefinition::new("changes");
/// command id -> JSON [`CommandRecord`], until acknowledged. Few at a time,
/// so reads scan it.
const COMMANDS: TableDefinition<u64, &str> = TableDefinition::new("commands");
/// Counters.
const META: TableDefinition<&str, u64> = TableDefinition::new("meta");
const LAST_COMMAND_ID: &str = "last_command_id";
/// DAG name -> JSON [`DagRecord`]
const REGISTRY: TableDefinition<&str, &str> = TableDefinition::new("dag_registry");
/// Notification key -> when it was claimed (µs since the epoch).
const NOTIFICATION_CLAIMS: TableDefinition<&str, i64> = TableDefinition::new("notification_claims");
fn from_micros(micros: i64) -> Result<chrono::DateTime<Utc>, StoreError> {
    chrono::DateTime::from_timestamp_micros(micros)
        .ok_or_else(|| StoreError::Backend(format!("bad timestamp {micros}").into()))
}

/// Secrets by name (`session`: what sessions are signed with).
const SECRETS: TableDefinition<&str, &[u8]> = TableDefinition::new("secrets");

/// Keys tasks' tokens are signed with: kid -> the key as JSON.
const IDENTITY_KEYS: TableDefinition<&str, &str> = TableDefinition::new("identity_keys");
/// Tokens issued to attempts, by (run, jti): JSON `IssuedToken`s.
const ISSUED_TOKENS: TableDefinition<(&str, &str), &str> = TableDefinition::new("issued_tokens");

/// Session key -> (revoked at, kept until), in microseconds.
const SESSION_REVOCATIONS: TableDefinition<&str, (i64, i64)> =
    TableDefinition::new("session_revocations");
/// (DAG name, when it became current in µs) -> [`DagVersion`] (JSON).
const DAG_VERSIONS: TableDefinition<(&str, i64), &str> = TableDefinition::new("dag_versions");
/// id -> JSON [`Materialization`]
const MATERIALIZATIONS: TableDefinition<u64, &str> = TableDefinition::new("materializations");
/// (asset, id) -> (): each asset's materializations in order.
const MATERIALIZATIONS_BY_ASSET: TableDefinition<(&str, u64), ()> =
    TableDefinition::new("materializations_by_asset");
/// (asset, partition) -> id of its latest materialization.
const LATEST_MATERIALIZATION: TableDefinition<(&str, &str), u64> =
    TableDefinition::new("latest_materialization");
/// Before external assets: asset -> the DAG writing it. Migrated into
/// ASSETS when a file is opened.
const PRODUCERS: TableDefinition<&str, &str> = TableDefinition::new("asset_producers");
/// asset key -> JSON [`AssetRecord`]: DAG outputs and external assets.
const ASSETS: TableDefinition<&str, &str> = TableDefinition::new("assets");
const LAST_MATERIALIZATION_ID: &str = "last_materialization_id";
/// user name -> JSON [`User`]
const USERS: TableDefinition<&str, &str> = TableDefinition::new("users");
/// token hash -> user name
const USER_TOKENS: TableDefinition<&str, &str> = TableDefinition::new("user_tokens");
/// JSON [`PolicyRule`] -> ()
const POLICY_RULES: TableDefinition<&str, ()> = TableDefinition::new("policy_rules");
/// backfill id -> JSON [`BackfillRecord`]
const BACKFILLS: TableDefinition<&str, &str> = TableDefinition::new("backfills");
/// pool name -> JSON [`Pool`]
const POOLS: TableDefinition<&str, &str> = TableDefinition::new("pools");
/// (run_id, task_id) -> the pool it holds a slot of
const POOL_SLOTS: TableDefinition<(&str, &str), &str> = TableDefinition::new("pool_slots");
/// (run_id, task_id) -> JSON [`WaiterRow`]: pools' waiting lines. Small, so
/// reads scan it.
const POOL_WAITERS: TableDefinition<(&str, &str), &str> = TableDefinition::new("pool_waiters");
/// (pool, run_id, task_id): `POOL_SLOTS` by pool, so a claim reads only
/// its pool's.
const SLOTS_BY_POOL: TableDefinition<(&str, &str, &str), ()> =
    TableDefinition::new("pool_slots_by_pool");
/// (pool, run_id, task_id): `POOL_WAITERS` by pool.
const WAITERS_BY_POOL: TableDefinition<(&str, &str, &str), ()> =
    TableDefinition::new("pool_waiters_by_pool");
const LAST_WAITER_SEQ: &str = "last_waiter_seq";
/// pool name -> JSON [`Breaker`], for pools with a breaker that has been
/// used.
const BREAKERS: TableDefinition<&str, &str> = TableDefinition::new("pool_breakers");
/// run_id -> JSON [`LeaseRow`]
const LEASES: TableDefinition<&str, &str> = TableDefinition::new("leases");

#[derive(Serialize, Deserialize)]
struct LeaseRow {
    owner: String,
    /// Kept when the lease is released, so the next holder's token is higher.
    #[serde(default)]
    token: u64,
    expires_at: DateTime<Utc>,
    /// Released rows are kept (for their token) but grant nothing.
    #[serde(default)]
    released: bool,
}

#[derive(Serialize, Deserialize)]
struct WaiterRow {
    pool: String,
    priority: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    expected_secs: Option<u64>,
    /// When it joined the line.
    seq: u64,
}

macro_rules! db {
    ($e:expr) => {
        $e.map_err(|e| StoreError::backend(redb::Error::from(e)))
    };
}

fn de<T: DeserializeOwned>(raw: &str) -> Result<T, StoreError> {
    serde_json::from_str(raw).map_err(|e| StoreError::Corrupt(e.to_string()))
}

fn ser<T: Serialize + ?Sized>(value: &T) -> Result<String, StoreError> {
    serde_json::to_string(value).map_err(|e| StoreError::Corrupt(e.to_string()))
}

/// Index key for a creation time. Nanoseconds fit in an `i64` until 2262.
fn ts(t: DateTime<Utc>) -> i64 {
    t.timestamp_nanos_opt().unwrap_or(i64::MAX - 1)
}

fn index_run(txn: &redb::WriteTransaction, run: &RunRecord) -> Result<(), StoreError> {
    let at = ts(run.created_at);
    db!(db!(txn.open_table(RUNS_BY_TIME))?.insert((at, run.run_id.as_str()), ()))?;
    db!(db!(txn.open_table(RUNS_BY_DAG))?
        .insert((run.dag_name.as_str(), at, run.run_id.as_str()), ()))?;
    Ok(())
}

/// Whether a waiter of `run_id` keeps its place: its scheduler holds a
/// live lease, or it is `asking` itself.
fn lease_live(
    txn: &redb::WriteTransaction,
    run_id: &str,
    asking: Option<&str>,
    now: DateTime<Utc>,
) -> Result<bool, StoreError> {
    if asking == Some(run_id) {
        return Ok(true);
    }
    let leases = db!(txn.open_table(LEASES))?;
    Ok(match db!(leases.get(run_id))? {
        Some(raw) => {
            let lease: LeaseRow = de(raw.value())?;
            !lease.released && lease.expires_at > now
        }
        None => false,
    })
}

/// Adds or removes a slot of `pool` in `SLOTS_BY_POOL` (`POOL_SLOTS` is
/// the caller's).
fn index_slot(
    txn: &redb::WriteTransaction,
    pool: &str,
    run_id: &str,
    task_id: &str,
    held: bool,
) -> Result<(), StoreError> {
    let mut index = db!(txn.open_table(SLOTS_BY_POOL))?;
    if held {
        db!(index.insert((pool, run_id, task_id), ()))?;
    } else {
        db!(index.remove((pool, run_id, task_id)))?;
    }
    Ok(())
}

/// Adds or removes a place in `pool`'s line in `WAITERS_BY_POOL`.
fn index_waiter(
    txn: &redb::WriteTransaction,
    pool: &str,
    run_id: &str,
    task_id: &str,
    waiting: bool,
) -> Result<(), StoreError> {
    let mut index = db!(txn.open_table(WAITERS_BY_POOL))?;
    if waiting {
        db!(index.insert((pool, run_id, task_id), ()))?;
    } else {
        db!(index.remove((pool, run_id, task_id)))?;
    }
    Ok(())
}

/// The (run, task) keys of `pool` in a by-pool index.
fn in_pool(
    txn: &redb::WriteTransaction,
    index: TableDefinition<(&str, &str, &str), ()>,
    pool: &str,
) -> Result<Vec<(String, String)>, StoreError> {
    let table = db!(txn.open_table(index))?;
    let mut out = Vec::new();
    for entry in db!(table.range((pool, "", "")..))? {
        let (k, _) = db!(entry)?;
        let (p, run, task) = k.value();
        if p != pool {
            break;
        }
        out.push((run.to_owned(), task.to_owned()));
    }
    Ok(out)
}

/// Builds the by-pool indexes of files written before them.
fn index_pools(txn: &redb::WriteTransaction) -> Result<(), StoreError> {
    let slots: Vec<(String, String, String)> = {
        let table = db!(txn.open_table(POOL_SLOTS))?;
        let indexed = db!(db!(txn.open_table(SLOTS_BY_POOL))?.len())?;
        if db!(table.len())? == indexed {
            Vec::new()
        } else {
            let mut rows = Vec::new();
            for entry in db!(table.iter())? {
                let (k, v) = db!(entry)?;
                let (run, task) = k.value();
                rows.push((v.value().to_owned(), run.to_owned(), task.to_owned()));
            }
            rows
        }
    };
    for (pool, run, task) in slots {
        index_slot(txn, &pool, &run, &task, true)?;
    }
    let waiters: Vec<(String, String, String)> = {
        let table = db!(txn.open_table(POOL_WAITERS))?;
        let indexed = db!(db!(txn.open_table(WAITERS_BY_POOL))?.len())?;
        if db!(table.len())? == indexed {
            Vec::new()
        } else {
            let mut rows = Vec::new();
            for entry in db!(table.iter())? {
                let (k, v) = db!(entry)?;
                let (run, task) = k.value();
                let w: WaiterRow = de(v.value())?;
                rows.push((w.pool, run.to_owned(), task.to_owned()));
            }
            rows
        }
    };
    for (pool, run, task) in waiters {
        index_waiter(txn, &pool, &run, &task, true)?;
    }
    Ok(())
}

/// Releases what a task gives up by moving to `state` (see
/// [`MetadataStore::claim_pool_slots`]); returns the pools affected.
fn release_task(
    txn: &redb::WriteTransaction,
    run_id: &str,
    task_id: &str,
    state: TaskState,
) -> Result<Vec<String>, StoreError> {
    let mut pools = Vec::new();
    if !matches!(state, TaskState::Queued | TaskState::Running)
        && let Some(pool) = db!(db!(txn.open_table(POOL_SLOTS))?.remove((run_id, task_id)))?
    {
        let pool = pool.value().to_owned();
        index_slot(txn, &pool, run_id, task_id, false)?;
        pools.push(pool);
    }
    if state != TaskState::Queued
        && let Some(raw) = db!(db!(txn.open_table(POOL_WAITERS))?.remove((run_id, task_id)))?
    {
        let pool = de::<WaiterRow>(raw.value())?.pool;
        index_waiter(txn, &pool, run_id, task_id, false)?;
        pools.push(pool);
    }
    let now = Utc::now();
    for pool in &pools {
        update_breaker(txn, pool, |b| b.on_release(run_id, task_id, now))?;
    }
    Ok(pools)
}

/// The breaker of `pool`: its settings and state, if it has one.
fn load_breaker(
    txn: &redb::WriteTransaction,
    pool: &str,
) -> Result<Option<(BreakerSettings, Breaker)>, StoreError> {
    let settings = match db!(db!(txn.open_table(POOLS))?.get(pool))? {
        Some(raw) => de::<Pool>(raw.value())?.breaker,
        None => None,
    };
    let Some(settings) = settings else {
        return Ok(None);
    };
    let breaker = match db!(db!(txn.open_table(BREAKERS))?.get(pool))? {
        Some(raw) => de(raw.value())?,
        None => Breaker::default(),
    };
    Ok(Some((settings, breaker)))
}

/// Applies `f` to `pool`'s breaker, if it has one, and saves it. Returns
/// what `f` does: whether the breaker's state changed.
fn update_breaker(
    txn: &redb::WriteTransaction,
    pool: &str,
    f: impl FnOnce(&mut Breaker) -> bool,
) -> Result<bool, StoreError> {
    let Some((_, mut breaker)) = load_breaker(txn, pool)? else {
        return Ok(false);
    };
    let before = breaker.clone();
    let changed = f(&mut breaker);
    if breaker != before {
        db!(db!(txn.open_table(BREAKERS))?.insert(pool, ser(&breaker)?.as_str()))?;
    }
    Ok(changed)
}

/// Tells the breaker of the pool `ti` holds a slot of how its attempt
/// ended, if it did. Returns the pool if its breaker changed.
fn attempt_ended(
    txn: &redb::WriteTransaction,
    run_id: &str,
    dag: &str,
    expected: TaskState,
    ti: &TaskInstance,
) -> Result<Option<String>, StoreError> {
    if expected != TaskState::Running {
        return Ok(None);
    }
    let pool = match db!(db!(txn.open_table(POOL_SLOTS))?.get((run_id, ti.task_id.as_str())))? {
        Some(pool) => pool.value().to_owned(),
        None => return Ok(None),
    };
    let Some((settings, _)) = load_breaker(txn, &pool)? else {
        return Ok(None);
    };
    let now = Utc::now();
    let changed = update_breaker(txn, &pool, |b| match (ti.state, ti.failure) {
        (TaskState::Success, _) => b.on_success(&settings, run_id, &ti.task_id, now),
        (TaskState::UpForRetry | TaskState::Failed, Some(kind)) => {
            b.on_failure(&settings, run_id, &ti.task_id, dag, kind, now)
        }
        _ => false,
    })?;
    Ok(changed.then_some(pool))
}

/// Releases every slot and place in line of a finished run.
fn release_run(txn: &redb::WriteTransaction, run_id: &str) -> Result<Vec<String>, StoreError> {
    let mut pools = Vec::new();
    let mut slots = db!(txn.open_table(POOL_SLOTS))?;
    let held: Vec<(String, String)> = db!(slots.range((run_id, "")..))?
        .map(|e| {
            let (k, v) = db!(e)?;
            Ok((
                k.value().0.to_owned(),
                k.value().1.to_owned(),
                v.value().to_owned(),
            ))
        })
        .take_while(|r: &Result<_, StoreError>| r.as_ref().is_ok_and(|(run, _, _)| run == run_id))
        .map(|r| r.map(|(_, task, pool)| (task, pool)))
        .collect::<Result<_, _>>()?;
    for (task, pool) in held {
        db!(slots.remove((run_id, task.as_str())))?;
        index_slot(txn, &pool, run_id, &task, false)?;
        pools.push(pool);
    }
    let mut waiters = db!(txn.open_table(POOL_WAITERS))?;
    let waiting: Vec<(String, String)> = db!(waiters.range((run_id, "")..))?
        .map(|e| {
            let (k, v) = db!(e)?;
            Ok((
                k.value().0.to_owned(),
                k.value().1.to_owned(),
                de::<WaiterRow>(v.value())?.pool,
            ))
        })
        .take_while(|r: &Result<_, StoreError>| r.as_ref().is_ok_and(|(run, _, _)| run == run_id))
        .map(|r| r.map(|(_, task, pool)| (task, pool)))
        .collect::<Result<_, _>>()?;
    for (task, pool) in waiting {
        db!(waiters.remove((run_id, task.as_str())))?;
        index_waiter(txn, &pool, run_id, &task, false)?;
        pools.push(pool);
    }
    drop((slots, waiters));
    let probes: Vec<(String, String)> = {
        let breakers = db!(txn.open_table(BREAKERS))?;
        let mut probes = Vec::new();
        for entry in db!(breakers.iter())? {
            let (k, v) = db!(entry)?;
            if let BreakerState::HalfOpen {
                probe_run,
                probe_task,
                ..
            } = de::<Breaker>(v.value())?.state
                && probe_run == run_id
            {
                probes.push((k.value().to_owned(), probe_task));
            }
        }
        probes
    };
    let now = Utc::now();
    for (pool, task) in probes {
        update_breaker(txn, &pool, |b| b.on_release(run_id, &task, now))?;
    }
    Ok(pools)
}

fn pool_changes(pools: Vec<String>) -> impl Iterator<Item = ChangeKind> {
    pools
        .into_iter()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .map(|pool| ChangeKind::PoolChanged { pool })
}

/// Fails unless `fence` matches the run's current, unreleased lease.
fn check_fence(
    txn: &redb::WriteTransaction,
    run_id: &str,
    fence: Option<&Fence>,
) -> Result<(), StoreError> {
    let Some(fence) = fence else { return Ok(()) };
    let leases = db!(txn.open_table(LEASES))?;
    let current = match db!(leases.get(run_id))? {
        Some(raw) => Some(de::<LeaseRow>(raw.value())?),
        None => None,
    };
    match current {
        Some(l) if !l.released && l.owner == fence.owner && l.token == fence.token => Ok(()),
        _ => Err(StoreError::StaleLease {
            run: run_id.to_owned(),
            owner: fence.owner.clone(),
            token: fence.token,
        }),
    }
}

/// Moves the `asset_producers` table of files from before external assets
/// into `assets`, with each producing DAG's partitions.
/// Records `record`'s current definition as a new version of its DAG.
fn add_version(txn: &redb::WriteTransaction, record: &DagRecord) -> Result<(), StoreError> {
    let version = DagVersion {
        dag_hash: record.dag_hash.clone(),
        registered_at: record.registered_at,
        registered_by: record.registered_by.clone(),
    };
    let at = record.registered_at.timestamp_micros();
    db!(db!(txn.open_table(DAG_VERSIONS))?
        .insert((record.name.as_str(), at), ser(&version)?.as_str()))?;
    Ok(())
}

/// Files written before versions were kept: each registered DAG's current
/// definition becomes its first version.
fn migrate_versions(txn: &redb::WriteTransaction) -> Result<(), StoreError> {
    if db!(db!(txn.open_table(DAG_VERSIONS))?.len())? > 0 {
        return Ok(());
    }
    let records: Vec<DagRecord> = {
        let registry = db!(txn.open_table(REGISTRY))?;
        let mut all = Vec::new();
        for entry in db!(registry.iter())? {
            all.push(de(db!(entry)?.1.value())?);
        }
        all
    };
    for record in &records {
        add_version(txn, record)?;
    }
    Ok(())
}

fn migrate_producers(txn: &redb::WriteTransaction) -> Result<(), StoreError> {
    let old: Vec<(String, String)> = {
        let Ok(table) = txn.open_table(PRODUCERS) else {
            return Ok(());
        };
        let mut old = Vec::new();
        for entry in db!(table.iter())? {
            let (k, v) = db!(entry)?;
            old.push((k.value().to_owned(), v.value().to_owned()));
        }
        old
    };
    if old.is_empty() {
        return Ok(());
    }
    {
        let registry = db!(txn.open_table(REGISTRY))?;
        let dags = db!(txn.open_table(DAGS))?;
        let mut assets = db!(txn.open_table(ASSETS))?;
        for (asset, dag) in old {
            let partitions = match db!(registry.get(dag.as_str()))? {
                Some(raw) => {
                    let hash = de::<DagRecord>(raw.value())?.dag_hash;
                    match db!(dags.get(hash.as_str()))? {
                        Some(raw) => de::<DagSpec>(raw.value())?.partitions,
                        None => None,
                    }
                }
                None => None,
            };
            let record = AssetRecord {
                key: asset.clone(),
                producer: Some(dag),
                partitions,
                description: None,
                location: None,
            };
            db!(assets.insert(asset.as_str(), ser(&record)?.as_str()))?;
        }
    }
    db!(txn.delete_table(PRODUCERS))?;
    Ok(())
}

/// Cheaply cloneable handle to a redb metadata database.
#[derive(Clone)]
pub struct RedbStore {
    inner: Arc<Inner>,
}

struct Inner {
    db: Database,
    signal: ChangeSignal,
}

impl RedbStore {
    /// Opens (creating if needed) the database file at `path`.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        let db = db!(Database::create(path))?;
        // Create tables up front so read transactions never see them missing.
        let txn = db!(db.begin_write())?;
        db!(txn.open_table(RUNS))?;
        db!(txn.open_table(TASKS))?;
        db!(txn.open_table(DAGS))?;
        db!(txn.open_table(ACTIVE))?;
        db!(txn.open_table(LEASES))?;
        db!(txn.open_table(REGISTRY))?;
        db!(txn.open_table(RUNS_BY_TIME))?;
        db!(txn.open_table(RUNS_BY_DAG))?;
        db!(txn.open_table(CHANGES))?;
        db!(txn.open_table(COMMANDS))?;
        db!(txn.open_table(META))?;
        db!(txn.open_table(MATERIALIZATIONS))?;
        db!(txn.open_table(MATERIALIZATIONS_BY_ASSET))?;
        db!(txn.open_table(LATEST_MATERIALIZATION))?;
        db!(txn.open_table(ASSETS))?;
        db!(txn.open_table(USERS))?;
        db!(txn.open_table(USER_TOKENS))?;
        db!(txn.open_table(POLICY_RULES))?;
        db!(txn.open_table(POOLS))?;
        db!(txn.open_table(BACKFILLS))?;
        db!(txn.open_table(POOL_SLOTS))?;
        db!(txn.open_table(POOL_WAITERS))?;
        db!(txn.open_table(SLOTS_BY_POOL))?;
        db!(txn.open_table(WAITERS_BY_POOL))?;
        db!(txn.open_table(BREAKERS))?;
        db!(txn.open_table(NOTIFICATION_CLAIMS))?;
        db!(txn.open_table(SESSION_REVOCATIONS))?;
        db!(txn.open_table(SECRETS))?;
        db!(txn.open_table(IDENTITY_KEYS))?;
        db!(txn.open_table(ISSUED_TOKENS))?;
        migrate_producers(&txn)?;
        migrate_versions(&txn)?;
        index_pools(&txn)?;
        // Files written before the indexes existed: build them once.
        let (runs, indexed) = (
            db!(db!(txn.open_table(RUNS))?.len())?,
            db!(db!(txn.open_table(RUNS_BY_TIME))?.len())?,
        );
        if runs != indexed {
            let all: Vec<RunRecord> = {
                let table = db!(txn.open_table(RUNS))?;
                let mut all = Vec::new();
                for entry in db!(table.iter())? {
                    all.push(de(db!(entry)?.1.value())?);
                }
                all
            };
            for run in &all {
                index_run(&txn, run)?;
            }
        }
        db!(txn.commit())?;
        let head = Inner::read_head(&db)?;
        Ok(Self {
            inner: Arc::new(Inner {
                db,
                signal: ChangeSignal::new(head),
            }),
        })
    }

    /// Number of distinct DAG snapshots stored.
    pub fn snapshot_count(&self) -> Result<usize, StoreError> {
        self.inner.snapshot_count()
    }

    async fn blocking<T, F>(&self, f: F) -> Result<T, StoreError>
    where
        T: Send + 'static,
        F: FnOnce(&Inner) -> Result<T, StoreError> + Send + 'static,
    {
        let inner = self.inner.clone();
        tokio::task::spawn_blocking(move || f(&inner))
            .await
            .map_err(StoreError::backend)?
    }
}

impl MetadataStore for RedbStore {
    async fn create_run_with(&self, new: NewRun<'_>) -> Result<RunRecord, StoreError> {
        let run = RunRecord::new(&new, Utc::now());
        let dag = new.dag.clone();
        self.blocking(move |db| db.create_run(run, &dag)).await
    }

    async fn get_run(&self, run_id: &str) -> Result<Option<RunRecord>, StoreError> {
        let run_id = run_id.to_owned();
        self.blocking(move |db| db.get_run(&run_id)).await
    }

    async fn list_runs(&self) -> Result<Vec<RunRecord>, StoreError> {
        self.blocking(Inner::list_runs).await
    }

    async fn active_runs(&self) -> Result<Vec<RunRecord>, StoreError> {
        self.blocking(Inner::active_runs).await
    }

    async fn dag_snapshot(&self, hash: &str) -> Result<Option<DagSpec>, StoreError> {
        let hash = hash.to_owned();
        self.blocking(move |db| db.dag_snapshot(&hash)).await
    }

    async fn task_instances(
        &self,
        run_id: &str,
    ) -> Result<BTreeMap<String, TaskInstance>, StoreError> {
        let run_id = run_id.to_owned();
        self.blocking(move |db| db.task_instances(&run_id)).await
    }

    async fn commit_tasks(
        &self,
        run_id: &str,
        fence: Option<&Fence>,
        writes: Vec<(TaskState, TaskInstance)>,
        materialized: Vec<NewMaterialization>,
    ) -> Result<(), StoreError> {
        let (run_id, fence) = (run_id.to_owned(), fence.cloned());
        self.blocking(move |db| db.commit_batch(&run_id, fence.as_ref(), &writes, materialized))
            .await
    }

    async fn set_run_state_fenced(
        &self,
        run_id: &str,
        fence: Option<&Fence>,
        state: RunState,
    ) -> Result<RunRecord, StoreError> {
        let (run_id, fence) = (run_id.to_owned(), fence.cloned());
        self.blocking(move |db| db.set_run_state(&run_id, fence.as_ref(), state))
            .await
    }
    async fn acquire_lease(
        &self,
        run_id: &str,
        owner: &str,
        ttl: std::time::Duration,
    ) -> Result<Lease, StoreError> {
        let (run_id, owner) = (run_id.to_owned(), owner.to_owned());
        self.blocking(move |db| db.acquire_lease(&run_id, &owner, ttl))
            .await
    }

    async fn release_lease(&self, run_id: &str, owner: &str) -> Result<(), StoreError> {
        let (run_id, owner) = (run_id.to_owned(), owner.to_owned());
        self.blocking(move |db| db.release_lease(&run_id, &owner))
            .await
    }

    async fn record_backfill(&self, backfill: &BackfillRecord) -> Result<(), StoreError> {
        let backfill = backfill.clone();
        self.blocking(move |db| db.record_backfill(&backfill)).await
    }
    async fn get_backfill(&self, id: &str) -> Result<Option<BackfillRecord>, StoreError> {
        let id = id.to_owned();
        self.blocking(move |db| db.get_backfill(&id)).await
    }
    async fn list_backfills(
        &self,
        dag: Option<&str>,
        limit: usize,
    ) -> Result<Vec<BackfillRecord>, StoreError> {
        let dag = dag.map(str::to_owned);
        self.blocking(move |db| {
            Ok(sewers_core::store::newest_backfills(
                &db.all_backfills()?,
                dag.as_deref(),
                limit,
            ))
        })
        .await
    }
    async fn query_runs(&self, query: RunQuery) -> Result<RunPage, StoreError> {
        self.blocking(move |db| db.query_runs(&query)).await
    }

    async fn task_instances_for(
        &self,
        run_ids: &[String],
    ) -> Result<BTreeMap<String, BTreeMap<String, TaskInstance>>, StoreError> {
        let run_ids = run_ids.to_vec();
        self.blocking(move |db| {
            let mut out = BTreeMap::new();
            for id in run_ids {
                let tis = db.task_instances(&id)?;
                if !tis.is_empty() {
                    out.insert(id, tis);
                }
            }
            Ok(out)
        })
        .await
    }

    async fn start_queued_runs(&self, name: &str) -> Result<Vec<RunRecord>, StoreError> {
        let name = name.to_owned();
        self.blocking(move |db| db.start_queued_runs(&name)).await
    }

    async fn clear_tasks(&self, run_id: &str, tasks: &[String]) -> Result<RunRecord, StoreError> {
        let (run_id, tasks) = (run_id.to_owned(), tasks.to_vec());
        self.blocking(move |db| db.operate(&run_id, &tasks, None))
            .await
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
        let (run_id, tasks) = (run_id.to_owned(), tasks.to_vec());
        self.blocking(move |db| db.operate(&run_id, &tasks, Some(state)))
            .await
    }

    async fn push_command(
        &self,
        run_id: &str,
        command: RunCommand,
        by: &str,
    ) -> Result<CommandRecord, StoreError> {
        let (run_id, by) = (run_id.to_owned(), by.to_owned());
        self.blocking(move |db| db.push_command(&run_id, command, &by))
            .await
    }

    async fn pending_commands(&self, run_id: &str) -> Result<Vec<CommandRecord>, StoreError> {
        let run_id = run_id.to_owned();
        self.blocking(move |db| {
            let txn = db!(db.db.begin_read())?;
            let commands = db!(txn.open_table(COMMANDS))?;
            let mut out = Vec::new();
            for entry in db!(commands.iter())? {
                let command: CommandRecord = de(db!(entry)?.1.value())?;
                if command.run_id == run_id {
                    out.push(command);
                }
            }
            Ok(out)
        })
        .await
    }

    async fn ack_commands(
        &self,
        run_id: &str,
        fence: Option<&Fence>,
        ids: &[u64],
    ) -> Result<(), StoreError> {
        let (run_id, fence, ids) = (run_id.to_owned(), fence.cloned(), ids.to_vec());
        self.blocking(move |db| {
            let txn = db!(db.db.begin_write())?;
            {
                if db!(db!(txn.open_table(RUNS))?.get(run_id.as_str()))?.is_none() {
                    return Err(StoreError::UnknownRun(run_id));
                }
                check_fence(&txn, &run_id, fence.as_ref())?;
                let mut commands = db!(txn.open_table(COMMANDS))?;
                for id in ids {
                    let ours = match db!(commands.get(id))? {
                        Some(raw) => de::<CommandRecord>(raw.value())?.run_id == run_id,
                        None => false,
                    };
                    if ours {
                        db!(commands.remove(id))?;
                    }
                }
            }
            db!(txn.commit())
        })
        .await
    }

    async fn changes_since(
        &self,
        after: Option<&ChangeCursor>,
        limit: usize,
    ) -> Result<Vec<Change>, StoreError> {
        let after = after.copied();
        self.blocking(move |db| db.changes_since(after.as_ref(), limit))
            .await
    }

    async fn change_head(&self) -> Result<Option<ChangeCursor>, StoreError> {
        self.blocking(|db| Inner::read_head(&db.db)).await
    }

    async fn wait_for_changes(&self, after: Option<&ChangeCursor>) -> Result<(), StoreError> {
        // Every write goes through this process (redb locks the file), so
        // the in-memory signal sees them all.
        self.inner.signal.wait(after.copied()).await;
        Ok(())
    }

    async fn prune_changes(&self, before: DateTime<Utc>) -> Result<u64, StoreError> {
        self.blocking(move |db| db.prune_changes(before)).await
    }

    async fn register_dag(&self, dag: &DagSpec, owner: &str) -> Result<DagRecord, StoreError> {
        let (dag, owner) = (dag.clone(), owner.to_owned());
        self.blocking(move |db| db.register_dag(&dag, &owner)).await
    }

    async fn get_dag(&self, name: &str) -> Result<Option<DagRecord>, StoreError> {
        let name = name.to_owned();
        self.blocking(move |db| db.get_dag(&name)).await
    }

    async fn dag_versions(&self, name: &str, limit: usize) -> Result<Vec<DagVersion>, StoreError> {
        let name = name.to_owned();
        self.blocking(move |db| db.dag_versions(&name, limit)).await
    }
    async fn revoke_sessions(
        &self,
        key: &str,
        at: chrono::DateTime<chrono::Utc>,
        until: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), StoreError> {
        let key = key.to_owned();
        let (at, until) = (at.timestamp_micros(), until.timestamp_micros());
        self.blocking(move |db| {
            let now = Utc::now().timestamp_micros();
            let txn = db!(db.db.begin_write())?;
            {
                let mut table = db!(txn.open_table(SESSION_REVOCATIONS))?;
                db!(table.retain(|_, (_, until)| until > now))?;
                if until > now {
                    let old = db!(table.get(key.as_str()))?.map(|v| v.value());
                    let (at, until) = old.map_or((at, until), |(a, u)| (a.max(at), u.max(until)));
                    db!(table.insert(key.as_str(), (at, until)))?;
                }
            }
            db!(txn.commit())?;
            Ok(())
        })
        .await
    }
    async fn session_secret(&self, fresh: [u8; 32]) -> Result<[u8; 32], StoreError> {
        self.blocking(move |db| {
            let txn = db!(db.db.begin_write())?;
            let secret = {
                let mut table = db!(txn.open_table(SECRETS))?;
                let stored = db!(table.get("session"))?.map(|v| v.value().to_vec());
                match stored {
                    Some(bytes) => <[u8; 32]>::try_from(bytes.as_slice())
                        .map_err(|_| StoreError::Corrupt("session secret".into()))?,
                    None => {
                        db!(table.insert("session", fresh.as_slice()))?;
                        fresh
                    }
                }
            };
            db!(txn.commit())?;
            Ok(secret)
        })
        .await
    }
    async fn identity_keys(&self) -> Result<Vec<sewers_core::IdentityKey>, StoreError> {
        self.blocking(|db| {
            let txn = db!(db.db.begin_read())?;
            let table = db!(txn.open_table(IDENTITY_KEYS))?;
            read_identity_keys(&table)
        })
        .await
    }
    async fn add_identity_key(
        &self,
        key: sewers_core::IdentityKey,
        how: sewers_core::KeyAddition,
    ) -> Result<Vec<sewers_core::IdentityKey>, StoreError> {
        self.blocking(move |db| {
            let txn = db!(db.db.begin_write())?;
            let keys = {
                let mut table = db!(txn.open_table(IDENTITY_KEYS))?;
                let old = read_identity_keys(&table)?;
                let keys = sewers_core::with_identity_key(old.clone(), key, how);
                for gone in old.iter().filter(|o| !keys.iter().any(|k| k.kid == o.kid)) {
                    db!(table.remove(gone.kid.as_str()))?;
                }
                for k in keys.iter().filter(|k| !old.iter().any(|o| o.kid == k.kid)) {
                    db!(table.insert(k.kid.as_str(), ser(k)?.as_str()))?;
                }
                keys
            };
            db!(txn.commit())?;
            Ok(keys)
        })
        .await
    }
    async fn record_issued_tokens(
        &self,
        tokens: &[sewers_core::IssuedToken],
    ) -> Result<(), StoreError> {
        if tokens.is_empty() {
            return Ok(());
        }
        let tokens = tokens.to_vec();
        self.blocking(move |db| {
            let txn = db!(db.db.begin_write())?;
            {
                let mut table = db!(txn.open_table(ISSUED_TOKENS))?;
                for token in &tokens {
                    let key = (token.run_id.as_str(), token.jti.as_str());
                    if db!(table.get(key))?.is_none() {
                        db!(table.insert(key, ser(token)?.as_str()))?;
                    }
                }
            }
            db!(txn.commit())?;
            Ok(())
        })
        .await
    }
    async fn issued_tokens(
        &self,
        run_id: &str,
    ) -> Result<Vec<sewers_core::IssuedToken>, StoreError> {
        let run_id = run_id.to_owned();
        self.blocking(move |db| {
            let txn = db!(db.db.begin_read())?;
            let table = db!(txn.open_table(ISSUED_TOKENS))?;
            let mut tokens: Vec<sewers_core::IssuedToken> = Vec::new();
            for entry in db!(table.range((run_id.as_str(), "")..))? {
                let (key, value) = db!(entry)?;
                if key.value().0 != run_id {
                    break;
                }
                tokens.push(de(value.value())?);
            }
            tokens.sort_by(|a, b| (a.issued_at, &a.jti).cmp(&(b.issued_at, &b.jti)));
            Ok(tokens)
        })
        .await
    }
    async fn session_revocations(&self) -> Result<Vec<sewers_core::SessionRevocation>, StoreError> {
        self.blocking(|db| {
            let now = Utc::now().timestamp_micros();
            let txn = db!(db.db.begin_read())?;
            let table = db!(txn.open_table(SESSION_REVOCATIONS))?;
            let mut out = Vec::new();
            for entry in db!(table.iter())? {
                let (key, value) = db!(entry)?;
                let (at, until) = value.value();
                if until > now {
                    out.push(sewers_core::SessionRevocation {
                        key: key.value().to_owned(),
                        at: from_micros(at)?,
                        until: from_micros(until)?,
                    });
                }
            }
            Ok(out)
        })
        .await
    }
    async fn claim_notification(&self, key: &str) -> Result<bool, StoreError> {
        let key = key.to_owned();
        self.blocking(move |db| {
            let txn = db!(db.db.begin_write())?;
            let fresh = {
                let mut claims = db!(txn.open_table(NOTIFICATION_CLAIMS))?;
                let fresh = db!(claims.get(key.as_str()))?.is_none();
                if fresh {
                    db!(claims.insert(key.as_str(), Utc::now().timestamp_micros()))?;
                }
                fresh
            };
            db!(txn.commit())?;
            Ok(fresh)
        })
        .await
    }
    async fn prune_notification_claims(
        &self,
        before: chrono::DateTime<chrono::Utc>,
    ) -> Result<u64, StoreError> {
        let before = before.timestamp_micros();
        self.blocking(move |db| {
            let txn = db!(db.db.begin_write())?;
            let n = {
                let mut claims = db!(txn.open_table(NOTIFICATION_CLAIMS))?;
                let n = db!(claims.len())?;
                db!(claims.retain(|_, at| at >= before))?;
                n - db!(claims.len())?
            };
            db!(txn.commit())?;
            Ok(n)
        })
        .await
    }
    async fn list_dags(&self) -> Result<Vec<DagRecord>, StoreError> {
        self.blocking(Inner::list_dags).await
    }

    async fn purge_dag(&self, name: &str) -> Result<PurgeReport, StoreError> {
        let name = name.to_owned();
        self.blocking(move |db| db.purge_dag(&name)).await
    }
    async fn set_dag_archived(&self, name: &str, archived: bool) -> Result<DagRecord, StoreError> {
        let name = name.to_owned();
        self.blocking(move |db| db.set_dag_archived(&name, archived))
            .await
    }
    async fn set_dag_paused(&self, name: &str, paused: bool) -> Result<DagRecord, StoreError> {
        let name = name.to_owned();
        self.blocking(move |db| db.set_dag_paused(&name, paused))
            .await
    }

    async fn materializations(
        &self,
        query: MaterializationQuery,
    ) -> Result<Vec<Materialization>, StoreError> {
        self.blocking(move |db| db.materializations(&query)).await
    }

    async fn latest_materializations(
        &self,
        asset: &str,
        partitions: &[String],
    ) -> Result<BTreeMap<String, Materialization>, StoreError> {
        let (asset, partitions) = (asset.to_owned(), partitions.to_vec());
        self.blocking(move |db| db.latest_materializations(&asset, &partitions))
            .await
    }

    async fn register_external_assets(&self, defs: &[AssetDef]) -> Result<(), StoreError> {
        let defs = defs.to_vec();
        self.blocking(move |db| db.register_external_assets(&defs))
            .await
    }

    async fn assets(&self, keys: &[String]) -> Result<Vec<AssetRecord>, StoreError> {
        let keys = keys.to_vec();
        self.blocking(move |db| db.assets(Some(&keys))).await
    }

    async fn list_assets(&self) -> Result<Vec<AssetRecord>, StoreError> {
        self.blocking(|db| db.assets(None)).await
    }

    async fn record_external_materialization(
        &self,
        asset: &str,
        partition: Option<&str>,
        by: &str,
    ) -> Result<Materialization, StoreError> {
        let (asset, partition, by) = (
            asset.to_owned(),
            partition.map(ToOwned::to_owned),
            by.to_owned(),
        );
        self.blocking(move |db| db.record_external_materialization(&asset, partition, &by))
            .await
    }

    async fn set_pool(&self, pool: &Pool) -> Result<(), StoreError> {
        sewers_core::check_pool(pool)?;
        let pool = pool.clone();
        self.blocking(move |db| db.set_pool(&pool)).await
    }

    async fn delete_pool(&self, name: &str) -> Result<bool, StoreError> {
        let name = name.to_owned();
        self.blocking(move |db| db.delete_pool(&name)).await
    }

    async fn pools(&self) -> Result<Vec<PoolStatus>, StoreError> {
        self.blocking(|db| db.pools()).await
    }

    async fn claim_pool_slots(
        &self,
        run_id: &str,
        fence: Option<&Fence>,
        requests: Vec<SlotRequest>,
    ) -> Result<BTreeMap<String, SlotGrant>, StoreError> {
        let (run_id, fence) = (run_id.to_owned(), fence.cloned());
        self.blocking(move |db| db.claim_pool_slots(&run_id, fence.as_ref(), requests))
            .await
    }

    async fn create_user(&self, user: &User) -> Result<(), StoreError> {
        let user = user.clone();
        self.blocking(move |db| db.create_user(&user)).await
    }

    async fn delete_user(&self, name: &str) -> Result<bool, StoreError> {
        let name = name.to_owned();
        self.blocking(move |db| db.delete_user(&name)).await
    }

    async fn list_users(&self) -> Result<Vec<User>, StoreError> {
        self.blocking(Inner::list_users).await
    }

    async fn user_by_token_hash(&self, token_hash: &str) -> Result<Option<User>, StoreError> {
        let hash = token_hash.to_owned();
        self.blocking(move |db| db.user_by_token_hash(&hash)).await
    }

    async fn policy_rules(&self) -> Result<Vec<PolicyRule>, StoreError> {
        self.blocking(Inner::policy_rules).await
    }

    async fn add_policy_rule(&self, rule: &PolicyRule) -> Result<bool, StoreError> {
        rule.check()?;
        let rule = rule.clone();
        self.blocking(move |db| db.change_policy_rule(&rule, true))
            .await
    }

    async fn remove_policy_rule(&self, rule: &PolicyRule) -> Result<bool, StoreError> {
        let rule = rule.clone();
        self.blocking(move |db| db.change_policy_rule(&rule, false))
            .await
    }
}

impl Inner {
    fn read_head(db: &Database) -> Result<Option<ChangeCursor>, StoreError> {
        let txn = db!(db.begin_read())?;
        let changes = db!(txn.open_table(CHANGES))?;
        Ok(db!(changes.last())?.map(|(seq, _)| ChangeCursor { seq: seq.value() }))
    }

    /// Records `kinds` in the change feed as part of `txn`, commits it, and
    /// then wakes change-feed waiters.
    fn commit_recording(
        &self,
        txn: redb::WriteTransaction,
        kinds: Vec<ChangeKind>,
    ) -> Result<(), StoreError> {
        let mut head = None;
        if !kinds.is_empty() {
            let mut changes = db!(txn.open_table(CHANGES))?;
            let mut seq = db!(changes.last())?.map_or(0, |(seq, _)| seq.value());
            let at = Utc::now();
            for kind in kinds {
                seq += 1;
                let change = Change {
                    cursor: ChangeCursor { seq },
                    at,
                    kind,
                };
                db!(changes.insert(seq, ser(&change)?.as_str()))?;
            }
            head = Some(ChangeCursor { seq });
        }
        db!(txn.commit())?;
        if let Some(head) = head {
            self.signal.advance(head);
        }
        Ok(())
    }

    fn changes_since(
        &self,
        after: Option<&ChangeCursor>,
        limit: usize,
    ) -> Result<Vec<Change>, StoreError> {
        let txn = db!(self.db.begin_read())?;
        let changes = db!(txn.open_table(CHANGES))?;
        let from = after.map_or(0, |a| a.seq.saturating_add(1));
        let mut out = Vec::new();
        for entry in db!(changes.range(from..))?.take(limit) {
            out.push(de(db!(entry)?.1.value())?);
        }
        Ok(out)
    }

    /// Changes are appended in time order, so the old ones are a prefix.
    fn prune_changes(&self, before: DateTime<Utc>) -> Result<u64, StoreError> {
        let txn = db!(self.db.begin_write())?;
        let pruned = {
            let mut changes = db!(txn.open_table(CHANGES))?;
            // The newest change stays: the head survives, and the next
            // change's number follows it.
            let newest = db!(changes.last())?.map(|(seq, _)| seq.value());
            let mut old = Vec::new();
            for entry in db!(changes.iter())? {
                let (seq, raw) = db!(entry)?;
                if Some(seq.value()) == newest || de::<Change>(raw.value())?.at >= before {
                    break;
                }
                old.push(seq.value());
            }
            for seq in &old {
                db!(changes.remove(seq))?;
            }
            old.len() as u64
        };
        db!(txn.commit())?;
        Ok(pruned)
    }

    /// Atomically records `run` together with a `pending` instance for each
    /// task of `dag`, storing the DAG snapshot unless an identical one
    /// already exists.
    fn create_run(&self, run: RunRecord, dag: &DagSpec) -> Result<RunRecord, StoreError> {
        let run_id = run.run_id.as_str();
        let txn = db!(self.db.begin_write())?;
        {
            let mut runs = db!(txn.open_table(RUNS))?;
            if db!(runs.get(run_id))?.is_some() {
                return Err(StoreError::DuplicateRun(run_id.to_owned()));
            }
            db!(runs.insert(run_id, ser(&run)?.as_str()))?;
            db!(db!(txn.open_table(ACTIVE))?.insert(run_id, ()))?;
            index_run(&txn, &run)?;

            let mut dags = db!(txn.open_table(DAGS))?;
            if db!(dags.get(run.dag_hash.as_str()))?.is_none() {
                db!(dags.insert(run.dag_hash.as_str(), ser(dag)?.as_str()))?;
            }

            let mut tasks = db!(txn.open_table(TASKS))?;
            for task in &dag.tasks {
                let ti = ser(&TaskInstance::new(&task.id))?;
                db!(tasks.insert((run_id, task.id.as_str()), ti.as_str()))?;
            }
        }
        let created = ChangeKind::RunCreated {
            run_id: run.run_id.clone(),
            dag: run.dag_name.clone(),
            state: run.state,
        };
        self.commit_recording(txn, vec![created])?;
        Ok(run)
    }

    /// The DAG definition stored under `hash`.
    fn dag_snapshot(&self, hash: &str) -> Result<Option<DagSpec>, StoreError> {
        let txn = db!(self.db.begin_read())?;
        let dags = db!(txn.open_table(DAGS))?;
        let Some(raw) = db!(dags.get(hash))? else {
            return Ok(None);
        };
        Ok(Some(de(raw.value())?))
    }

    /// Number of distinct DAG snapshots stored.
    pub fn snapshot_count(&self) -> Result<usize, StoreError> {
        let txn = db!(self.db.begin_read())?;
        let dags = db!(txn.open_table(DAGS))?;
        Ok(db!(dags.len())? as usize)
    }

    /// Runs that have not reached a terminal state, oldest first, read from
    /// an index rather than by scanning every run.
    fn active_runs(&self) -> Result<Vec<RunRecord>, StoreError> {
        let txn = db!(self.db.begin_read())?;
        let active = db!(txn.open_table(ACTIVE))?;
        let runs = db!(txn.open_table(RUNS))?;
        let mut out = Vec::new();
        for entry in db!(active.iter())? {
            let (run_id, _) = db!(entry)?;
            if let Some(raw) = db!(runs.get(run_id.value()))? {
                out.push(de::<RunRecord>(raw.value())?);
            }
        }
        out.sort_by_key(|r| r.created_at);
        Ok(out)
    }

    fn get_run(&self, run_id: &str) -> Result<Option<RunRecord>, StoreError> {
        let txn = db!(self.db.begin_read())?;
        let runs = db!(txn.open_table(RUNS))?;
        let Some(raw) = db!(runs.get(run_id))? else {
            return Ok(None);
        };
        Ok(Some(de(raw.value())?))
    }

    /// All runs, oldest first.
    fn list_runs(&self) -> Result<Vec<RunRecord>, StoreError> {
        let txn = db!(self.db.begin_read())?;
        let runs = db!(txn.open_table(RUNS))?;
        let mut out = Vec::new();
        for entry in db!(runs.iter())? {
            let (_, raw) = db!(entry)?;
            out.push(de::<RunRecord>(raw.value())?);
        }
        out.sort_by_key(|r| r.created_at);
        Ok(out)
    }

    fn set_run_state(
        &self,
        run_id: &str,
        fence: Option<&Fence>,
        state: RunState,
    ) -> Result<RunRecord, StoreError> {
        let txn = db!(self.db.begin_write())?;
        let record = {
            let mut runs = db!(txn.open_table(RUNS))?;
            let mut record: RunRecord = match db!(runs.get(run_id))? {
                Some(raw) => de(raw.value())?,
                None => return Err(StoreError::UnknownRun(run_id.to_owned())),
            };
            check_fence(&txn, run_id, fence)?;
            record.state = state;
            record.ended_at = state.is_terminal().then(Utc::now);
            db!(runs.insert(run_id, ser(&record)?.as_str()))?;
            let mut active = db!(txn.open_table(ACTIVE))?;
            if state.is_terminal() {
                db!(active.remove(run_id))?;
            } else {
                db!(active.insert(run_id, ()))?;
            }
            record
        };
        let released = if state.is_terminal() {
            release_run(&txn, run_id)?
        } else {
            Vec::new()
        };
        let mut changes = vec![ChangeKind::RunState {
            run_id: run_id.to_owned(),
            dag: record.dag_name.clone(),
            state,
        }];
        changes.extend(pool_changes(released));
        self.commit_recording(txn, changes)?;
        Ok(record)
    }

    /// Task instances of a run, keyed by task id.
    fn task_instances(&self, run_id: &str) -> Result<BTreeMap<String, TaskInstance>, StoreError> {
        let txn = db!(self.db.begin_read())?;
        let tasks = db!(txn.open_table(TASKS))?;
        let mut out = BTreeMap::new();
        for entry in db!(tasks.range((run_id, "")..))? {
            let (key, raw) = db!(entry)?;
            let (run, task) = key.value();
            if run != run_id {
                break;
            }
            out.insert(task.to_owned(), de(raw.value())?);
        }
        Ok(out)
    }

    /// Writes several task instances of one run in a single transaction.
    ///
    /// Each entry carries the state the caller believes is persisted; if any
    /// differs (a lost update), nothing is written. Legality of the state
    /// changes themselves is checked by the caller, step by step.
    fn commit_batch(
        &self,
        run_id: &str,
        fence: Option<&Fence>,
        writes: &[(TaskState, TaskInstance)],
        materialized: Vec<NewMaterialization>,
    ) -> Result<(), StoreError> {
        let tries = check_materializations(writes, &materialized)?;
        let txn = db!(self.db.begin_write())?;
        let mut kinds = Vec::with_capacity(writes.len() + materialized.len());
        {
            let run = match db!(db!(txn.open_table(RUNS))?.get(run_id))? {
                Some(raw) => de::<RunRecord>(raw.value())?,
                None => return Err(StoreError::UnknownRun(run_id.to_owned())),
            };
            let dag = run.dag_name;
            check_fence(&txn, run_id, fence)?;
            let mut released = Vec::new();
            let mut tasks = db!(txn.open_table(TASKS))?;
            for (expected, ti) in writes {
                let key = (run_id, ti.task_id.as_str());
                let actual = match db!(tasks.get(key))? {
                    Some(raw) => de::<TaskInstance>(raw.value())?.state,
                    None => {
                        return Err(StoreError::UnknownTask {
                            run: run_id.to_owned(),
                            task: ti.task_id.clone(),
                        });
                    }
                };
                if actual != *expected {
                    // Dropping the uncommitted transaction discards earlier writes.
                    return Err(StoreError::Conflict {
                        run: run_id.to_owned(),
                        task: ti.task_id.clone(),
                        expected: *expected,
                        actual,
                    });
                }
                released.extend(attempt_ended(&txn, run_id, &dag, *expected, ti)?);
                db!(tasks.insert(key, ser(ti)?.as_str()))?;
                released.extend(release_task(&txn, run_id, &ti.task_id, ti.state)?);
                kinds.push(ChangeKind::TaskState {
                    run_id: run_id.to_owned(),
                    dag: dag.clone(),
                    task_id: ti.task_id.clone(),
                    state: ti.state,
                    try_number: ti.try_number,
                });
            }
            drop(tasks);
            kinds.extend(pool_changes(released));
            if !materialized.is_empty() {
                let mut meta = db!(txn.open_table(META))?;
                let mut all = db!(txn.open_table(MATERIALIZATIONS))?;
                let mut by_asset = db!(txn.open_table(MATERIALIZATIONS_BY_ASSET))?;
                let mut latest = db!(txn.open_table(LATEST_MATERIALIZATION))?;
                let mut id = db!(meta.get(LAST_MATERIALIZATION_ID))?.map_or(0, |v| v.value());
                let at = Utc::now();
                for (m, try_number) in materialized.into_iter().zip(tries) {
                    id += 1;
                    let record = Materialization {
                        id,
                        asset: m.asset,
                        partition: run.partition.clone(),
                        producer: Producer::Task(TaskProducer {
                            dag: dag.clone(),
                            run_id: run_id.to_owned(),
                            task_id: m.task_id,
                            try_number,
                        }),
                        at,
                    };
                    db!(all.insert(id, ser(&record)?.as_str()))?;
                    db!(by_asset.insert((record.asset.as_str(), id), ()))?;
                    if let Some(p) = &record.partition {
                        db!(latest.insert((record.asset.as_str(), p.as_str()), id))?;
                    }
                    kinds.push(ChangeKind::Materialized {
                        asset: record.asset,
                        partition: record.partition,
                        dag: Some(dag.clone()),
                        id,
                    });
                }
                db!(meta.insert(LAST_MATERIALIZATION_ID, id))?;
            }
        }
        self.commit_recording(txn, kinds)
    }

    fn register_external_assets(&self, defs: &[AssetDef]) -> Result<(), StoreError> {
        let txn = db!(self.db.begin_write())?;
        {
            let mut assets = db!(txn.open_table(ASSETS))?;
            for def in defs {
                if let Some(raw) = db!(assets.get(def.key.as_str()))?
                    && let Some(dag) = de::<AssetRecord>(raw.value())?.producer
                {
                    return Err(StoreError::AssetProducedElsewhere {
                        asset: def.key.clone(),
                        dag,
                    });
                }
            }
            let claims: Vec<(&str, &str)> = defs
                .iter()
                .filter_map(|d| Some((d.key.as_str(), d.location.as_deref()?)))
                .collect();
            let others = location_claims(&assets, |a| !defs.iter().any(|d| d.key == a.key))?;
            check_location_claims(&claims, &others)?;
            for def in defs {
                let record = AssetRecord {
                    key: def.key.clone(),
                    producer: None,
                    partitions: def.partitions.clone(),
                    description: def.description.clone(),
                    location: def.location.clone(),
                };
                db!(assets.insert(def.key.as_str(), ser(&record)?.as_str()))?;
            }
        }
        self.commit_recording(txn, Vec::new())
    }

    /// The assets named `keys`, or all of them (by key).
    fn assets(&self, keys: Option<&[String]>) -> Result<Vec<AssetRecord>, StoreError> {
        let txn = db!(self.db.begin_read())?;
        let assets = db!(txn.open_table(ASSETS))?;
        let mut out = Vec::new();
        match keys {
            Some(keys) => {
                for key in keys {
                    if let Some(raw) = db!(assets.get(key.as_str()))? {
                        out.push(de(raw.value())?);
                    }
                }
            }
            None => {
                for entry in db!(assets.iter())? {
                    out.push(de(db!(entry)?.1.value())?);
                }
            }
        }
        Ok(out)
    }

    fn set_pool(&self, pool: &Pool) -> Result<(), StoreError> {
        let txn = db!(self.db.begin_write())?;
        db!(db!(txn.open_table(POOLS))?.insert(pool.name.as_str(), ser(pool)?.as_str()))?;
        if pool.breaker.is_none() {
            db!(db!(txn.open_table(BREAKERS))?.remove(pool.name.as_str()))?;
        }
        let change = ChangeKind::PoolChanged {
            pool: pool.name.clone(),
        };
        self.commit_recording(txn, vec![change])
    }

    fn delete_pool(&self, name: &str) -> Result<bool, StoreError> {
        let txn = db!(self.db.begin_write())?;
        if db!(db!(txn.open_table(POOLS))?.remove(name))?.is_none() {
            return Ok(false);
        }
        db!(db!(txn.open_table(BREAKERS))?.remove(name))?;
        for (run, task) in in_pool(&txn, WAITERS_BY_POOL, name)? {
            db!(db!(txn.open_table(POOL_WAITERS))?.remove((run.as_str(), task.as_str())))?;
            index_waiter(&txn, name, &run, &task, false)?;
        }
        let change = ChangeKind::PoolChanged {
            pool: name.to_owned(),
        };
        self.commit_recording(txn, vec![change])?;
        Ok(true)
    }

    fn pools(&self) -> Result<Vec<PoolStatus>, StoreError> {
        // A write transaction, to share `lease_live`; nothing is written.
        let txn = db!(self.db.begin_write())?;
        let now = Utc::now();
        let mut out = Vec::new();
        {
            let mut running: BTreeMap<String, u32> = BTreeMap::new();
            for entry in db!(db!(txn.open_table(POOL_SLOTS))?.iter())? {
                *running.entry(db!(entry)?.1.value().to_owned()).or_default() += 1;
            }
            let mut waiting: BTreeMap<String, u32> = BTreeMap::new();
            let rows: Vec<(String, WaiterRow)> = {
                let waiters = db!(txn.open_table(POOL_WAITERS))?;
                let mut rows = Vec::new();
                for entry in db!(waiters.iter())? {
                    let (k, v) = db!(entry)?;
                    rows.push((k.value().0.to_owned(), de(v.value())?));
                }
                rows
            };
            for (run, w) in rows {
                if lease_live(&txn, &run, None, now)? {
                    *waiting.entry(w.pool).or_default() += 1;
                }
            }
            let pools: Vec<Pool> = {
                let table = db!(txn.open_table(POOLS))?;
                let mut pools = Vec::new();
                for entry in db!(table.iter())? {
                    pools.push(de(db!(entry)?.1.value())?);
                }
                pools
            };
            for pool in pools {
                let breaker = match load_breaker(&txn, &pool.name)? {
                    Some((_, b)) => b.state,
                    None => BreakerState::Closed,
                };
                out.push(PoolStatus {
                    running: running.get(&pool.name).copied().unwrap_or(0),
                    waiting: waiting.get(&pool.name).copied().unwrap_or(0),
                    breaker,
                    pool,
                });
            }
        }
        txn.abort()
            .map_err(|e| StoreError::backend(redb::Error::from(e)))?;
        Ok(out)
    }

    fn claim_pool_slots(
        &self,
        run_id: &str,
        fence: Option<&Fence>,
        requests: Vec<SlotRequest>,
    ) -> Result<BTreeMap<String, SlotGrant>, StoreError> {
        let txn = db!(self.db.begin_write())?;
        if db!(db!(txn.open_table(RUNS))?.get(run_id))?.is_none() {
            return Err(StoreError::UnknownRun(run_id.to_owned()));
        }
        check_fence(&txn, run_id, fence)?;
        {
            let tasks = db!(txn.open_table(TASKS))?;
            for r in &requests {
                let actual = match db!(tasks.get((run_id, r.task_id.as_str())))? {
                    Some(raw) => de::<TaskInstance>(raw.value())?.state,
                    None => {
                        return Err(StoreError::UnknownTask {
                            run: run_id.to_owned(),
                            task: r.task_id.clone(),
                        });
                    }
                };
                if actual != TaskState::Queued {
                    return Err(StoreError::Conflict {
                        run: run_id.to_owned(),
                        task: r.task_id.clone(),
                        expected: TaskState::Queued,
                        actual,
                    });
                }
            }
        }
        let mut grants = BTreeMap::new();
        let mut asked = BTreeSet::new();
        {
            let pools = db!(txn.open_table(POOLS))?;
            let slots = db!(txn.open_table(POOL_SLOTS))?;
            let mut waiters = db!(txn.open_table(POOL_WAITERS))?;
            let mut meta = db!(txn.open_table(META))?;
            let mut seq = db!(meta.get(LAST_WAITER_SEQ))?.map_or(0, |v| v.value());
            for r in requests {
                let key = (run_id, r.task_id.as_str());
                if db!(slots.get(key))?.is_some() {
                    grants.insert(r.task_id, SlotGrant::Granted);
                    continue;
                }
                let before = match db!(waiters.get(key))? {
                    Some(raw) => Some(de::<WaiterRow>(raw.value())?),
                    None => None,
                };
                if db!(pools.get(r.pool.as_str()))?.is_none() {
                    if let Some(w) = before {
                        db!(waiters.remove(key))?;
                        index_waiter(&txn, &w.pool, run_id, &r.task_id, false)?;
                    }
                    grants.insert(r.task_id, SlotGrant::NoSuchPool);
                    continue;
                }
                let kept = match before {
                    Some(w) if w.pool == r.pool => Some(w.seq),
                    Some(w) => {
                        index_waiter(&txn, &w.pool, run_id, &r.task_id, false)?;
                        None
                    }
                    None => None,
                };
                let row = WaiterRow {
                    pool: r.pool.clone(),
                    priority: r.priority,
                    expected_secs: r.expected_secs,
                    seq: kept.unwrap_or_else(|| {
                        seq += 1;
                        seq
                    }),
                };
                db!(waiters.insert(key, ser(&row)?.as_str()))?;
                index_waiter(&txn, &r.pool, run_id, &r.task_id, true)?;
                grants.insert(r.task_id, SlotGrant::Waiting);
                asked.insert(r.pool);
            }
            db!(meta.insert(LAST_WAITER_SEQ, seq))?;
        }
        let now = Utc::now();
        let mut changed = Vec::new();
        for pool in asked {
            let size = match db!(db!(txn.open_table(POOLS))?.get(pool.as_str()))? {
                Some(raw) => de::<Pool>(raw.value())?.slots,
                None => 0,
            };
            let held =
                u32::try_from(in_pool(&txn, SLOTS_BY_POOL, &pool)?.len()).unwrap_or(u32::MAX);
            let rows: Vec<(String, String, WaiterRow)> = {
                let line = in_pool(&txn, WAITERS_BY_POOL, &pool)?;
                let waiters = db!(txn.open_table(POOL_WAITERS))?;
                let mut rows = Vec::new();
                for (run, task) in line {
                    if let Some(raw) = db!(waiters.get((run.as_str(), task.as_str())))? {
                        let w: WaiterRow = de(raw.value())?;
                        rows.push((run, task, w));
                    }
                }
                rows
            };
            let mut live = Vec::new();
            for (run, task, w) in rows {
                if lease_live(&txn, &run, Some(run_id), now)? {
                    live.push((run, task, w));
                }
            }
            let breaker = match load_breaker(&txn, &pool)? {
                Some((settings, mut b)) => {
                    let before = b.state.clone();
                    b.tick(&settings, now);
                    if b.wants_probe(now)
                        && let Some((run, task, _)) = live.iter().min_by_key(|(_, _, w)| {
                            breaker::probe_order(w.expected_secs, w.priority, w.seq)
                        })
                    {
                        b.start_probe(&settings, run, task, now);
                    }
                    if b.state != before {
                        db!(
                            db!(txn.open_table(BREAKERS))?.insert(pool.as_str(), ser(&b)?.as_str())
                        )?;
                        changed.push(pool.clone());
                    }
                    Some(b)
                }
                None => None,
            };
            let mut line: Vec<_> = live
                .into_iter()
                .filter(|(run, task, _)| breaker.as_ref().is_none_or(|b| b.admits(run, task)))
                .map(|(run, task, w)| (-w.priority, w.seq, run, task))
                .collect();
            line.sort();
            let free = size.saturating_sub(held) as usize;
            let mut slots = db!(txn.open_table(POOL_SLOTS))?;
            let mut waiters = db!(txn.open_table(POOL_WAITERS))?;
            for (_, _, run, task) in line.into_iter().take(free) {
                if run == run_id && grants.get(&task) == Some(&SlotGrant::Waiting) {
                    db!(waiters.remove((run_id, task.as_str())))?;
                    db!(slots.insert((run_id, task.as_str()), pool.as_str()))?;
                    index_waiter(&txn, &pool, run_id, &task, false)?;
                    index_slot(&txn, &pool, run_id, &task, true)?;
                    grants.insert(task, SlotGrant::Granted);
                }
            }
        }
        self.commit_recording(txn, pool_changes(changed).collect())?;
        Ok(grants)
    }

    fn create_user(&self, user: &User) -> Result<(), StoreError> {
        let txn = db!(self.db.begin_write())?;
        {
            let mut users = db!(txn.open_table(USERS))?;
            let mut tokens = db!(txn.open_table(USER_TOKENS))?;
            if db!(users.get(user.name.as_str()))?.is_some() {
                return Err(StoreError::DuplicateUser(user.name.clone()));
            }
            if db!(tokens.get(user.token_hash.as_str()))?.is_some() {
                return Err(StoreError::Invalid("that token is in use".into()));
            }
            db!(users.insert(user.name.as_str(), ser(user)?.as_str()))?;
            db!(tokens.insert(user.token_hash.as_str(), user.name.as_str()))?;
        }
        self.commit_recording(txn, vec![ChangeKind::AccessChanged])
    }

    fn delete_user(&self, name: &str) -> Result<bool, StoreError> {
        let txn = db!(self.db.begin_write())?;
        {
            let mut users = db!(txn.open_table(USERS))?;
            let Some(raw) = db!(users.remove(name))? else {
                return Ok(false);
            };
            let user: User = de(raw.value())?;
            drop(raw);
            db!(db!(txn.open_table(USER_TOKENS))?.remove(user.token_hash.as_str()))?;
            let mut rules = db!(txn.open_table(POLICY_RULES))?;
            let mut theirs = Vec::new();
            for entry in db!(rules.iter())? {
                let (key, _) = db!(entry)?;
                let rule: PolicyRule = de(key.value())?;
                if rule.values.first().map(String::as_str) == Some(name) {
                    theirs.push(key.value().to_owned());
                }
            }
            for key in theirs {
                db!(rules.remove(key.as_str()))?;
            }
        }
        self.commit_recording(txn, vec![ChangeKind::AccessChanged])?;
        Ok(true)
    }

    fn record_backfill(&self, backfill: &BackfillRecord) -> Result<(), StoreError> {
        let txn = db!(self.db.begin_write())?;
        {
            let mut table = db!(txn.open_table(BACKFILLS))?;
            if db!(table.get(backfill.id.as_str()))?.is_some() {
                return Err(StoreError::DuplicateBackfill(backfill.id.clone()));
            }
            db!(table.insert(backfill.id.as_str(), ser(backfill)?.as_str()))?;
        }
        db!(txn.commit())
    }

    fn get_backfill(&self, id: &str) -> Result<Option<BackfillRecord>, StoreError> {
        let txn = db!(self.db.begin_read())?;
        let table = db!(txn.open_table(BACKFILLS))?;
        db!(table.get(id))?.map(|raw| de(raw.value())).transpose()
    }

    /// Few enough (one per backfill asked for) to read whole.
    fn all_backfills(&self) -> Result<Vec<BackfillRecord>, StoreError> {
        let txn = db!(self.db.begin_read())?;
        let table = db!(txn.open_table(BACKFILLS))?;
        let mut out = Vec::new();
        for entry in db!(table.iter())? {
            out.push(de(db!(entry)?.1.value())?);
        }
        Ok(out)
    }

    fn list_users(&self) -> Result<Vec<User>, StoreError> {
        let txn = db!(self.db.begin_read())?;
        let users = db!(txn.open_table(USERS))?;
        let mut out = Vec::new();
        for entry in db!(users.iter())? {
            out.push(de(db!(entry)?.1.value())?);
        }
        Ok(out)
    }

    fn user_by_token_hash(&self, hash: &str) -> Result<Option<User>, StoreError> {
        let txn = db!(self.db.begin_read())?;
        let Some(name) = db!(db!(txn.open_table(USER_TOKENS))?.get(hash))? else {
            return Ok(None);
        };
        let users = db!(txn.open_table(USERS))?;
        match db!(users.get(name.value()))? {
            Some(raw) => Ok(Some(de(raw.value())?)),
            None => Ok(None),
        }
    }

    fn policy_rules(&self) -> Result<Vec<PolicyRule>, StoreError> {
        let txn = db!(self.db.begin_read())?;
        let rules = db!(txn.open_table(POLICY_RULES))?;
        let mut out: Vec<PolicyRule> = Vec::new();
        for entry in db!(rules.iter())? {
            out.push(de(db!(entry)?.0.value())?);
        }
        out.sort();
        Ok(out)
    }

    /// Adds (`add`) or removes a rule; whether anything changed.
    fn change_policy_rule(&self, rule: &PolicyRule, add: bool) -> Result<bool, StoreError> {
        let key = ser(rule)?;
        let txn = db!(self.db.begin_write())?;
        let changed = {
            let mut rules = db!(txn.open_table(POLICY_RULES))?;
            if add {
                db!(rules.insert(key.as_str(), ()))?.is_none()
            } else {
                db!(rules.remove(key.as_str()))?.is_some()
            }
        };
        let kinds = if changed {
            vec![ChangeKind::AccessChanged]
        } else {
            Vec::new()
        };
        self.commit_recording(txn, kinds)?;
        Ok(changed)
    }

    fn record_external_materialization(
        &self,
        asset: &str,
        partition: Option<String>,
        by: &str,
    ) -> Result<Materialization, StoreError> {
        let txn = db!(self.db.begin_write())?;
        let record = {
            match db!(db!(txn.open_table(ASSETS))?.get(asset))? {
                None => return Err(StoreError::UnknownAsset(asset.to_owned())),
                Some(raw) => {
                    if let Some(dag) = de::<AssetRecord>(raw.value())?.producer {
                        return Err(StoreError::Invalid(format!(
                            "asset `{asset}` is written by DAG `{dag}`, not an external system"
                        )));
                    }
                }
            }
            let mut meta = db!(txn.open_table(META))?;
            let id = db!(meta.get(LAST_MATERIALIZATION_ID))?.map_or(0, |v| v.value()) + 1;
            db!(meta.insert(LAST_MATERIALIZATION_ID, id))?;
            let record = Materialization {
                id,
                asset: asset.to_owned(),
                partition,
                producer: Producer::External { by: by.to_owned() },
                at: Utc::now(),
            };
            db!(db!(txn.open_table(MATERIALIZATIONS))?.insert(id, ser(&record)?.as_str()))?;
            db!(db!(txn.open_table(MATERIALIZATIONS_BY_ASSET))?.insert((asset, id), ()))?;
            if let Some(p) = &record.partition {
                db!(db!(txn.open_table(LATEST_MATERIALIZATION))?.insert((asset, p.as_str()), id))?;
            }
            record
        };
        let change = ChangeKind::Materialized {
            asset: asset.to_owned(),
            partition: record.partition.clone(),
            dag: None,
            id: record.id,
        };
        self.commit_recording(txn, vec![change])?;
        Ok(record)
    }

    fn materializations(
        &self,
        query: &MaterializationQuery,
    ) -> Result<Vec<Materialization>, StoreError> {
        let mut out = Vec::new();
        if query.limit == 0 {
            return Ok(out);
        }
        let txn = db!(self.db.begin_read())?;
        let all = db!(txn.open_table(MATERIALIZATIONS))?;
        let before = query.before.unwrap_or(u64::MAX);
        let mut take = |raw: &str| -> Result<bool, StoreError> {
            let m: Materialization = de(raw)?;
            if query.matches(&m) {
                out.push(m);
            }
            Ok(out.len() < query.limit)
        };
        if let Some(asset) = &query.asset {
            let by_asset = db!(txn.open_table(MATERIALIZATIONS_BY_ASSET))?;
            for entry in db!(by_asset.range((asset.as_str(), 0)..(asset.as_str(), before)))?.rev() {
                let (key, _) = db!(entry)?;
                let id = key.value().1;
                let raw = db!(all.get(id))?.ok_or_else(|| {
                    StoreError::Corrupt(format!("materialization {id} is indexed but missing"))
                })?;
                if !take(raw.value())? {
                    break;
                }
            }
        } else {
            for entry in db!(all.range(..before))?.rev() {
                let (_, raw) = db!(entry)?;
                if !take(raw.value())? {
                    break;
                }
            }
        }
        Ok(out)
    }

    fn latest_materializations(
        &self,
        asset: &str,
        partitions: &[String],
    ) -> Result<BTreeMap<String, Materialization>, StoreError> {
        let txn = db!(self.db.begin_read())?;
        let all = db!(txn.open_table(MATERIALIZATIONS))?;
        let latest = db!(txn.open_table(LATEST_MATERIALIZATION))?;
        let mut out = BTreeMap::new();
        for p in partitions {
            if let Some(id) = db!(latest.get((asset, p.as_str())))? {
                let id = id.value();
                let raw = db!(all.get(id))?.ok_or_else(|| {
                    StoreError::Corrupt(format!("materialization {id} is indexed but missing"))
                })?;
                out.insert(p.clone(), de(raw.value())?);
            }
        }
        Ok(out)
    }

    fn acquire_lease(
        &self,
        run_id: &str,
        owner: &str,
        ttl: std::time::Duration,
    ) -> Result<Lease, StoreError> {
        let txn = db!(self.db.begin_write())?;
        let lease = {
            if db!(db!(txn.open_table(RUNS))?.get(run_id))?.is_none() {
                return Err(StoreError::UnknownRun(run_id.to_owned()));
            }
            let mut leases = db!(txn.open_table(LEASES))?;
            let now = Utc::now();
            let previous = match db!(leases.get(run_id))? {
                Some(raw) => Some(de::<LeaseRow>(raw.value())?),
                None => None,
            };
            let token = match previous {
                Some(held) if !held.released && held.owner != owner && held.expires_at > now => {
                    return Err(StoreError::LeaseHeld {
                        run: run_id.to_owned(),
                        owner: held.owner,
                        expires_at: held.expires_at,
                    });
                }
                // Renewal keeps the token; any other acquisition gets a new one.
                Some(held) if !held.released && held.owner == owner => held.token,
                Some(held) => held.token + 1,
                None => 1,
            };
            let row = LeaseRow {
                owner: owner.to_owned(),
                token,
                expires_at: lease_expiry(now, ttl),
                released: false,
            };
            db!(leases.insert(run_id, ser(&row)?.as_str()))?;
            Lease {
                run_id: run_id.to_owned(),
                owner: row.owner,
                token: row.token,
                expires_at: row.expires_at,
            }
        };
        db!(txn.commit())?;
        Ok(lease)
    }

    /// Walks an index newest-first from the cursor, loading and filtering
    /// records until the page (plus one, to know whether more follow) is full.
    fn query_runs(&self, query: &RunQuery) -> Result<RunPage, StoreError> {
        let txn = db!(self.db.begin_read())?;
        let runs = db!(txn.open_table(RUNS))?;
        let tasks = db!(txn.open_table(TASKS))?;
        let want = query.limit.saturating_add(1);
        let mut out = Vec::new();
        // Whether a task of the run last failed with `query.failure`.
        let has_failure = |run_id: &str| -> Result<bool, StoreError> {
            let Some(kind) = query.failure else {
                return Ok(true);
            };
            for entry in db!(tasks.range((run_id, "")..))? {
                let (key, raw) = db!(entry)?;
                if key.value().0 != run_id {
                    break;
                }
                if de::<TaskInstance>(raw.value())?.failure == Some(kind) {
                    return Ok(true);
                }
            }
            Ok(false)
        };
        let mut take = |run_id: &str| -> Result<bool, StoreError> {
            if let Some(raw) = db!(runs.get(run_id))? {
                let run: RunRecord = de(raw.value())?;
                if query.matches(&run) && has_failure(run_id)? {
                    out.push(run);
                }
            }
            Ok(out.len() < want)
        };
        // Exclusive upper bound: the cursor, or past every real timestamp.
        let (end_at, end_id) = match &query.after {
            Some(c) => (ts(c.created_at), c.run_id.as_str()),
            None => (i64::MAX, ""),
        };
        if query.limit > 0 {
            match &query.dag {
                Some(dag) => {
                    let index = db!(txn.open_table(RUNS_BY_DAG))?;
                    let range = (dag.as_str(), i64::MIN, "")..(dag.as_str(), end_at, end_id);
                    for entry in db!(index.range(range))?.rev() {
                        let (key, _) = db!(entry)?;
                        if !take(key.value().2)? {
                            break;
                        }
                    }
                }
                None => {
                    let index = db!(txn.open_table(RUNS_BY_TIME))?;
                    for entry in db!(index.range(..(end_at, end_id)))?.rev() {
                        let (key, _) = db!(entry)?;
                        if !take(key.value().1)? {
                            break;
                        }
                    }
                }
            }
        }
        Ok(query.page(out))
    }

    /// redb has a single writer, so reading the counts and promoting in one
    /// write transaction is race-free.
    fn start_queued_runs(&self, name: &str) -> Result<Vec<RunRecord>, StoreError> {
        let txn = db!(self.db.begin_write())?;
        let started = {
            let dag: DagRecord = match db!(db!(txn.open_table(REGISTRY))?.get(name))? {
                Some(raw) => de(raw.value())?,
                None => return Err(StoreError::UnknownDag(name.to_owned())),
            };
            if dag.paused || dag.archived {
                return Ok(Vec::new());
            }
            let active = db!(txn.open_table(ACTIVE))?;
            let mut runs = db!(txn.open_table(RUNS))?;
            let mut running = 0usize;
            let mut queued = Vec::new();
            for entry in db!(active.iter())? {
                let (run_id, _) = db!(entry)?;
                let Some(raw) = db!(runs.get(run_id.value()))? else {
                    continue;
                };
                let run: RunRecord = de(raw.value())?;
                if run.dag_name != name {
                    continue;
                }
                match run.state {
                    RunState::Running => running += 1,
                    RunState::Queued => queued.push(run),
                    _ => {}
                }
            }
            queued.sort_by(|a, b| (a.created_at, &a.run_id).cmp(&(b.created_at, &b.run_id)));
            let now = Utc::now();
            let free = (dag.max_active_runs as usize).saturating_sub(running);
            let mut started = Vec::new();
            for mut run in queued.into_iter().take(free) {
                run.state = RunState::Running;
                run.started_at = Some(now);
                db!(runs.insert(run.run_id.as_str(), ser(&run)?.as_str()))?;
                started.push(run);
            }
            started
        };
        let kinds = started
            .iter()
            .map(|run| ChangeKind::RunState {
                run_id: run.run_id.clone(),
                dag: run.dag_name.clone(),
                state: run.state,
            })
            .collect();
        self.commit_recording(txn, kinds)?;
        Ok(started)
    }

    /// Clears (`mark: None`) or marks `tasks` of a finished run.
    fn operate(
        &self,
        run_id: &str,
        tasks: &[String],
        mark: Option<TaskState>,
    ) -> Result<RunRecord, StoreError> {
        let txn = db!(self.db.begin_write())?;
        let mut kinds = Vec::new();
        let run = {
            let mut runs = db!(txn.open_table(RUNS))?;
            let mut run: RunRecord = match db!(runs.get(run_id))? {
                Some(raw) => de(raw.value())?,
                None => return Err(StoreError::UnknownRun(run_id.to_owned())),
            };
            if !run.state.is_terminal() {
                return Err(StoreError::RunActive(run_id.to_owned()));
            }
            let now = Utc::now();
            let mut table = db!(txn.open_table(TASKS))?;
            for task in tasks {
                let mut ti: TaskInstance = match db!(table.get((run_id, task.as_str())))? {
                    Some(raw) => de(raw.value())?,
                    None => {
                        return Err(StoreError::UnknownTask {
                            run: run_id.to_owned(),
                            task: task.clone(),
                        });
                    }
                };
                match mark {
                    Some(state) => {
                        ti.state = state;
                        ti.ended_at.get_or_insert(now);
                    }
                    None => {
                        ti.state = TaskState::Pending;
                        ti.started_at = None;
                        ti.ended_at = None;
                        ti.last_error = None;
                        ti.failure = None;
                        ti.dispatched_with = None;
                    }
                }
                db!(table.insert((run_id, task.as_str()), ser(&ti)?.as_str()))?;
                kinds.push(ChangeKind::TaskState {
                    run_id: run_id.to_owned(),
                    dag: run.dag_name.clone(),
                    task_id: task.clone(),
                    state: ti.state,
                    try_number: ti.try_number,
                });
            }
            match mark {
                Some(_) => {
                    let mut states = Vec::new();
                    for entry in db!(table.range((run_id, "")..))? {
                        let (key, raw) = db!(entry)?;
                        if key.value().0 != run_id {
                            break;
                        }
                        states.push(de::<TaskInstance>(raw.value())?.state);
                    }
                    run.state = RunState::of_tasks(states);
                    run.ended_at = Some(now);
                }
                None => {
                    run.state = RunState::Queued;
                    run.started_at = None;
                    run.ended_at = None;
                    db!(db!(txn.open_table(ACTIVE))?.insert(run_id, ()))?;
                }
            }
            db!(runs.insert(run_id, ser(&run)?.as_str()))?;
            kinds.push(ChangeKind::RunState {
                run_id: run_id.to_owned(),
                dag: run.dag_name.clone(),
                state: run.state,
            });
            run
        };
        self.commit_recording(txn, kinds)?;
        Ok(run)
    }

    fn push_command(
        &self,
        run_id: &str,
        command: RunCommand,
        by: &str,
    ) -> Result<CommandRecord, StoreError> {
        let txn = db!(self.db.begin_write())?;
        let record = {
            let run: RunRecord = match db!(db!(txn.open_table(RUNS))?.get(run_id))? {
                Some(raw) => de(raw.value())?,
                None => return Err(StoreError::UnknownRun(run_id.to_owned())),
            };
            if run.state.is_terminal() {
                return Err(StoreError::RunFinished(run_id.to_owned()));
            }
            // A counter, not the table's last key: acknowledging commands
            // empties the table, and ids must never be reused.
            let mut meta = db!(txn.open_table(META))?;
            let id = db!(meta.get(LAST_COMMAND_ID))?.map_or(0, |v| v.value()) + 1;
            db!(meta.insert(LAST_COMMAND_ID, id))?;
            let mut commands = db!(txn.open_table(COMMANDS))?;
            let record = CommandRecord {
                id,
                run_id: run_id.to_owned(),
                command,
                by: by.to_owned(),
                at: Utc::now(),
            };
            db!(commands.insert(record.id, ser(&record)?.as_str()))?;
            (record, run.dag_name)
        };
        let (record, dag) = record;
        let change = ChangeKind::Command {
            run_id: run_id.to_owned(),
            dag,
            id: record.id,
        };
        self.commit_recording(txn, vec![change])?;
        Ok(record)
    }

    fn register_dag(&self, dag: &DagSpec, owner: &str) -> Result<DagRecord, StoreError> {
        let hash = sewers_core::dag_hash(dag);
        let now = Utc::now();
        let txn = db!(self.db.begin_write())?;
        let record = {
            {
                let pools = db!(txn.open_table(POOLS))?;
                for pool in dag_pools(dag) {
                    if db!(pools.get(pool))?.is_none() {
                        return Err(StoreError::UnknownPool(pool.to_owned()));
                    }
                }
            }
            let mut assets = db!(txn.open_table(ASSETS))?;
            for input in dag_inputs(dag) {
                if db!(assets.get(input))?.is_none() {
                    return Err(StoreError::UnknownInput(input.to_owned()));
                }
            }
            let outputs = dag_outputs(dag);
            // Its claims, against every asset it doesn't write.
            let others = location_claims(&assets, |a| {
                a.producer.as_deref() != Some(dag.name.as_str())
            })?;
            check_location_claims(&dag_locations(dag), &others)?;
            for asset in &outputs {
                if let Some(raw) = db!(assets.get(*asset))? {
                    match de::<AssetRecord>(raw.value())?.producer {
                        None => return Err(StoreError::ExternalAsset((*asset).to_owned())),
                        Some(other) if other != dag.name => {
                            return Err(StoreError::AssetProducedElsewhere {
                                asset: (*asset).to_owned(),
                                dag: other,
                            });
                        }
                        Some(_) => {}
                    }
                }
            }
            // Assets this DAG's previous definition wrote.
            let previous = match db!(db!(txn.open_table(REGISTRY))?.get(dag.name.as_str()))? {
                Some(raw) => Some(de::<DagRecord>(raw.value())?.dag_hash),
                None => None,
            };
            if let Some(hash) = previous {
                let old = match db!(db!(txn.open_table(DAGS))?.get(hash.as_str()))? {
                    Some(raw) => de::<DagSpec>(raw.value())?,
                    None => return Err(StoreError::Corrupt(format!("snapshot {hash} is missing"))),
                };
                for asset in dag_outputs(&old) {
                    db!(assets.remove(asset))?;
                }
            }
            let locations: HashMap<&str, &str> = dag_locations(dag).into_iter().collect();
            for asset in outputs {
                let record = AssetRecord {
                    key: asset.to_owned(),
                    producer: Some(dag.name.clone()),
                    partitions: dag.partitions.clone(),
                    description: None,
                    location: locations.get(asset).map(|l| (*l).to_owned()),
                };
                db!(assets.insert(asset, ser(&record)?.as_str()))?;
            }
            let mut dags = db!(txn.open_table(DAGS))?;
            if db!(dags.get(hash.as_str()))?.is_none() {
                db!(dags.insert(hash.as_str(), ser(dag)?.as_str()))?;
            }
            let mut registry = db!(txn.open_table(REGISTRY))?;
            let previous = match db!(registry.get(dag.name.as_str()))? {
                Some(raw) => Some(de::<DagRecord>(raw.value())?),
                None => None,
            };
            let record = DagRecord::registered(dag, hash, owner, now, previous.as_ref());
            db!(registry.insert(dag.name.as_str(), ser(&record)?.as_str()))?;
            if record.registered_at == now {
                add_version(&txn, &record)?;
            }
            (record, previous.is_some_and(|p| p.archived))
        };
        let (record, was_archived) = record;
        let mut kinds = Vec::new();
        if record.registered_at == now {
            kinds.push(ChangeKind::DagRegistered {
                dag: record.name.clone(),
                dag_hash: record.dag_hash.clone(),
            });
        }
        if was_archived {
            kinds.push(ChangeKind::DagArchived {
                dag: record.name.clone(),
                archived: false,
            });
        }
        self.commit_recording(txn, kinds)?;
        Ok(record)
    }

    fn get_dag(&self, name: &str) -> Result<Option<DagRecord>, StoreError> {
        let txn = db!(self.db.begin_read())?;
        let registry = db!(txn.open_table(REGISTRY))?;
        let Some(raw) = db!(registry.get(name))? else {
            return Ok(None);
        };
        Ok(Some(de(raw.value())?))
    }

    fn dag_versions(&self, name: &str, limit: usize) -> Result<Vec<DagVersion>, StoreError> {
        let txn = db!(self.db.begin_read())?;
        let versions = db!(txn.open_table(DAG_VERSIONS))?;
        let mut out = Vec::new();
        for entry in db!(versions.range((name, i64::MIN)..=(name, i64::MAX)))?.rev() {
            if out.len() == limit {
                break;
            }
            out.push(de(db!(entry)?.1.value())?);
        }
        Ok(out)
    }

    /// By name: the table's key order.
    fn list_dags(&self) -> Result<Vec<DagRecord>, StoreError> {
        let txn = db!(self.db.begin_read())?;
        let registry = db!(txn.open_table(REGISTRY))?;
        let mut out = Vec::new();
        for entry in db!(registry.iter())? {
            let (_, raw) = db!(entry)?;
            out.push(de(raw.value())?);
        }
        Ok(out)
    }

    fn purge_dag(&self, name: &str) -> Result<PurgeReport, StoreError> {
        let txn = db!(self.db.begin_write())?;
        let report = {
            let mut registry = db!(txn.open_table(REGISTRY))?;
            let record: DagRecord = match db!(registry.get(name))? {
                Some(raw) => de(raw.value())?,
                None => return Err(StoreError::UnknownDag(name.to_owned())),
            };
            if !record.archived {
                return Err(StoreError::NotArchived(name.to_owned()));
            }

            // Its runs, refusing while one is queued or running.
            let mut runs: Vec<(i64, String)> = Vec::new();
            {
                let index = db!(txn.open_table(RUNS_BY_DAG))?;
                for entry in db!(index.range((name, i64::MIN, "")..))? {
                    let (key, _) = db!(entry)?;
                    let (dag, at, run) = key.value();
                    if dag != name {
                        break;
                    }
                    runs.push((at, run.to_owned()));
                }
            }
            {
                let active = db!(txn.open_table(ACTIVE))?;
                for (_, run) in &runs {
                    if db!(active.get(run.as_str()))?.is_some() {
                        return Err(StoreError::RunActive(run.clone()));
                    }
                }
            }
            let mut report = PurgeReport {
                runs: runs.len(),
                ..PurgeReport::default()
            };
            db!(registry.remove(name))?;
            drop(registry);

            let mut versions = db!(txn.open_table(DAG_VERSIONS))?;
            let keys: Vec<i64> = db!(versions.range((name, i64::MIN)..=(name, i64::MAX)))?
                .map(|e| db!(e).map(|(k, _)| k.value().1))
                .collect::<Result<_, _>>()?;
            for at in &keys {
                db!(versions.remove((name, *at)))?;
            }
            report.versions = keys.len();
            drop(versions);

            {
                let mut all_runs = db!(txn.open_table(RUNS))?;
                let mut by_time = db!(txn.open_table(RUNS_BY_TIME))?;
                let mut by_dag = db!(txn.open_table(RUNS_BY_DAG))?;
                let mut tasks = db!(txn.open_table(TASKS))?;
                let mut leases = db!(txn.open_table(LEASES))?;
                for (at, run) in &runs {
                    db!(all_runs.remove(run.as_str()))?;
                    db!(by_time.remove((*at, run.as_str())))?;
                    db!(by_dag.remove((name, *at, run.as_str())))?;
                    db!(leases.remove(run.as_str()))?;
                    let mut ids: Vec<String> = Vec::new();
                    for entry in db!(tasks.range((run.as_str(), "")..))? {
                        let (key, _) = db!(entry)?;
                        let (r, task) = key.value();
                        if r != run.as_str() {
                            break;
                        }
                        ids.push(task.to_owned());
                    }
                    for task in &ids {
                        db!(tasks.remove((run.as_str(), task.as_str())))?;
                    }
                }
                let mut issued = db!(txn.open_table(ISSUED_TOKENS))?;
                for (_, run) in &runs {
                    let jtis = run_keys(&issued, run)?;
                    for jti in &jtis {
                        db!(issued.remove((run.as_str(), jti.as_str())))?;
                    }
                }
                let mut commands = db!(txn.open_table(COMMANDS))?;
                let mut theirs = Vec::new();
                for entry in db!(commands.iter())? {
                    let (id, raw) = db!(entry)?;
                    let c: CommandRecord = de(raw.value())?;
                    if runs.iter().any(|(_, r)| *r == c.run_id) {
                        theirs.push(id.value());
                    }
                }
                for id in theirs {
                    db!(commands.remove(id))?;
                }
            }

            {
                let mut backfills = db!(txn.open_table(BACKFILLS))?;
                let mut theirs = Vec::new();
                for entry in db!(backfills.iter())? {
                    let (id, raw) = db!(entry)?;
                    let b: BackfillRecord = de(raw.value())?;
                    if b.dag == name {
                        theirs.push(id.value().to_owned());
                    }
                }
                for id in &theirs {
                    db!(backfills.remove(id.as_str()))?;
                }
                report.backfills = theirs.len();
            }

            // The materializations its tasks wrote, and the latest of each
            // partition of the assets they were of, rebuilt from the rest.
            {
                let mut all = db!(txn.open_table(MATERIALIZATIONS))?;
                let mut by_asset = db!(txn.open_table(MATERIALIZATIONS_BY_ASSET))?;
                let mut latest = db!(txn.open_table(LATEST_MATERIALIZATION))?;
                let mut theirs: Vec<Materialization> = Vec::new();
                for entry in db!(all.iter())? {
                    let m: Materialization = de(db!(entry)?.1.value())?;
                    if m.task().is_some_and(|t| t.dag == name) {
                        theirs.push(m);
                    }
                }
                let mut touched = BTreeSet::new();
                for m in &theirs {
                    db!(all.remove(m.id))?;
                    db!(by_asset.remove((m.asset.as_str(), m.id)))?;
                    touched.insert(m.asset.clone());
                }
                for asset in &touched {
                    let mut stale: Vec<String> = Vec::new();
                    for entry in db!(latest.range((asset.as_str(), "")..))? {
                        let (key, _) = db!(entry)?;
                        let (a, p) = key.value();
                        if a != asset.as_str() {
                            break;
                        }
                        stale.push(p.to_owned());
                    }
                    for p in &stale {
                        db!(latest.remove((asset.as_str(), p.as_str())))?;
                    }
                    let ids: Vec<u64> =
                        db!(by_asset.range((asset.as_str(), 0)..=(asset.as_str(), u64::MAX)))?
                            .map(|e| db!(e).map(|(k, _)| k.value().1))
                            .collect::<Result<_, _>>()?;
                    for id in ids {
                        let Some(raw) = db!(all.get(id))? else {
                            continue;
                        };
                        let m: Materialization = de(raw.value())?;
                        drop(raw);
                        if let Some(p) = &m.partition {
                            db!(latest.insert((asset.as_str(), p.as_str()), id))?;
                        }
                    }
                }
                report.materializations = theirs.len();
            }

            {
                let mut assets = db!(txn.open_table(ASSETS))?;
                let mut theirs = Vec::new();
                for entry in db!(assets.iter())? {
                    let (key, raw) = db!(entry)?;
                    let a: AssetRecord = de(raw.value())?;
                    if a.producer.as_deref() == Some(name) {
                        theirs.push(key.value().to_owned());
                    }
                }
                for key in &theirs {
                    db!(assets.remove(key.as_str()))?;
                }
                report.assets = theirs;
            }
            report
        };
        let change = ChangeKind::DagPurged {
            dag: name.to_owned(),
        };
        self.commit_recording(txn, vec![change])?;
        Ok(report)
    }

    fn set_dag_archived(&self, name: &str, archived: bool) -> Result<DagRecord, StoreError> {
        let txn = db!(self.db.begin_write())?;
        let record = {
            let mut registry = db!(txn.open_table(REGISTRY))?;
            let mut record: DagRecord = match db!(registry.get(name))? {
                Some(raw) => de(raw.value())?,
                None => return Err(StoreError::UnknownDag(name.to_owned())),
            };
            record.archived = archived;
            db!(registry.insert(name, ser(&record)?.as_str()))?;
            record
        };
        let change = ChangeKind::DagArchived {
            dag: name.to_owned(),
            archived,
        };
        self.commit_recording(txn, vec![change])?;
        Ok(record)
    }

    fn set_dag_paused(&self, name: &str, paused: bool) -> Result<DagRecord, StoreError> {
        let txn = db!(self.db.begin_write())?;
        let record = {
            let mut registry = db!(txn.open_table(REGISTRY))?;
            let mut record: DagRecord = match db!(registry.get(name))? {
                Some(raw) => de(raw.value())?,
                None => return Err(StoreError::UnknownDag(name.to_owned())),
            };
            record.paused = paused;
            db!(registry.insert(name, ser(&record)?.as_str()))?;
            record
        };
        let change = ChangeKind::DagPaused {
            dag: name.to_owned(),
            paused,
        };
        self.commit_recording(txn, vec![change])?;
        Ok(record)
    }

    fn release_lease(&self, run_id: &str, owner: &str) -> Result<(), StoreError> {
        let txn = db!(self.db.begin_write())?;
        {
            let mut leases = db!(txn.open_table(LEASES))?;
            let held = match db!(leases.get(run_id))? {
                Some(raw) => Some(de::<LeaseRow>(raw.value())?),
                None => None,
            };
            if let Some(mut row) = held
                && !row.released
                && row.owner == owner
            {
                // Keep the row for its token, so the next holder's is higher.
                row.released = true;
                db!(leases.insert(run_id, ser(&row)?.as_str()))?;
            }
        }
        db!(txn.commit())
    }
}

/// The location claims of the assets in `assets` that `keep` selects.
fn location_claims<T: redb::ReadableTable<&'static str, &'static str>>(
    assets: &T,
    keep: impl Fn(&AssetRecord) -> bool,
) -> Result<Vec<(String, String)>, StoreError> {
    let mut out = Vec::new();
    for row in db!(assets.iter())? {
        let (_, raw) = db!(row)?;
        let a = de::<AssetRecord>(raw.value())?;
        if keep(&a)
            && let Some(location) = a.location
        {
            out.push((a.key, location));
        }
    }
    Ok(out)
}

/// The second halves of the keys of `table` whose first half is `run`.
fn run_keys<T: ReadableTable<(&'static str, &'static str), &'static str>>(
    table: &T,
    run: &str,
) -> Result<Vec<String>, StoreError> {
    let mut keys = Vec::new();
    for entry in db!(table.range((run, "")..))? {
        let (key, _) = db!(entry)?;
        let (r, second) = key.value();
        if r != run {
            break;
        }
        keys.push(second.to_owned());
    }
    Ok(keys)
}

/// Every stored identity key, newest first.
fn read_identity_keys<T: ReadableTable<&'static str, &'static str>>(
    table: &T,
) -> Result<Vec<sewers_core::IdentityKey>, StoreError> {
    let mut keys = Vec::new();
    for entry in db!(table.iter())? {
        let (_, value) = db!(entry)?;
        keys.push(de(value.value())?);
    }
    Ok(sewers_core::newest_first(keys))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use sewers_core::conformance::{self, two_task_dag};
    use sewers_core::{Dag, RunnerRegistry};

    use super::*;

    #[tokio::test]
    async fn passes_the_store_conformance_suite() {
        let dir = tempfile::tempdir().unwrap();
        let n = AtomicUsize::new(0);
        conformance::run_all(|| {
            let file = format!("{}.redb", n.fetch_add(1, Ordering::Relaxed));
            let store = RedbStore::open(dir.path().join(file)).unwrap();
            async { store }
        })
        .await;
    }

    #[tokio::test]
    async fn persists_across_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("meta.redb");
        {
            let store = RedbStore::open(&path).unwrap();
            store.create_run("r1", &two_task_dag("one")).await.unwrap();
            let mut a = TaskInstance::new("a");
            a.state = TaskState::Queued;
            store
                .commit_batch("r1", vec![(TaskState::Pending, a)])
                .await
                .unwrap();
        }
        let store = RedbStore::open(&path).unwrap();
        let tis = store.task_instances("r1").await.unwrap();
        assert_eq!(tis["a"].state, TaskState::Queued);
        assert_eq!(tis["b"].state, TaskState::Pending);
        let run = store.get_run("r1").await.unwrap().unwrap();
        assert_eq!(
            store.dag_snapshot(&run.dag_hash).await.unwrap(),
            Some(two_task_dag("one"))
        );
    }

    #[tokio::test]
    async fn indexes_runs_of_files_written_before_the_indexes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("old.redb");
        {
            let store = RedbStore::open(&path).unwrap();
            store.create_run("r1", &two_task_dag("one")).await.unwrap();
            std::thread::sleep(std::time::Duration::from_millis(2));
            store.create_run("r2", &two_task_dag("two")).await.unwrap();
            // What an older version left behind: runs, no index tables.
            let txn = store.inner.db.begin_write().unwrap();
            txn.delete_table(RUNS_BY_TIME).unwrap();
            txn.delete_table(RUNS_BY_DAG).unwrap();
            txn.commit().unwrap();
        }
        let store = RedbStore::open(&path).unwrap();
        let page = store
            .query_runs(sewers_core::RunQuery {
                limit: 10,
                ..Default::default()
            })
            .await
            .unwrap();
        let ids: Vec<_> = page.runs.iter().map(|r| r.run_id.as_str()).collect();
        assert_eq!(ids, ["r2", "r1"]);
        let page = store
            .query_runs(sewers_core::RunQuery {
                dag: Some("one".into()),
                limit: 10,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(page.runs.len(), 1);
    }

    /// A run `r` of `n` queued tasks `t0`, `t1`, …, and a pool `q` with
    /// room for all of them.
    async fn queued_run_in_q(store: &RedbStore, n: usize) {
        let mut yaml = "name: wide\ntasks:\n".to_owned();
        for i in 0..n {
            yaml += &format!("  - {{ id: t{i}, run: {{ type: empty }} }}\n");
        }
        let dag = Dag::from_yaml_str(&yaml, Path::new("/"), &RunnerRegistry::new()).unwrap();
        store.create_run("r", dag.spec()).await.unwrap();
        store
            .acquire_lease("r", "me", std::time::Duration::from_secs(600))
            .await
            .unwrap();
        let writes = (0..n)
            .map(|i| {
                let mut ti = TaskInstance::new(format!("t{i}"));
                ti.state = TaskState::Queued;
                (TaskState::Pending, ti)
            })
            .collect();
        store.commit_batch("r", writes).await.unwrap();
        store
            .set_pool(&Pool {
                name: "q".into(),
                slots: 1000,
                description: None,
                breaker: None,
            })
            .await
            .unwrap();
    }

    /// How long `r`'s tasks take to claim a slot of `q`, one at a time.
    async fn claim_each(store: &RedbStore, n: usize) -> std::time::Duration {
        let started = std::time::Instant::now();
        for i in 0..n {
            let request = SlotRequest {
                task_id: format!("t{i}"),
                pool: "q".into(),
                priority: 0,
                expected_secs: None,
            };
            let grants = store
                .claim_pool_slots("r", None, vec![request])
                .await
                .unwrap();
            assert_eq!(grants[&format!("t{i}")], SlotGrant::Granted);
        }
        started.elapsed()
    }

    #[tokio::test]
    async fn claims_dont_read_other_pools_slots_and_lines() {
        const N: usize = 50;
        let dir = tempfile::tempdir().unwrap();
        let quiet = RedbStore::open(dir.path().join("quiet.redb")).unwrap();
        queued_run_in_q(&quiet, N).await;
        let alone = claim_each(&quiet, N).await;

        // A busy file, as an older version left it: another pool's many
        // slots and waiters, and no indexes.
        let path = dir.path().join("busy.redb");
        {
            let store = RedbStore::open(&path).unwrap();
            queued_run_in_q(&store, N).await;
            let txn = store.inner.db.begin_write().unwrap();
            {
                let mut slots = txn.open_table(POOL_SLOTS).unwrap();
                let mut waiters = txn.open_table(POOL_WAITERS).unwrap();
                let row = ser(&WaiterRow {
                    pool: "other".into(),
                    priority: 0,
                    expected_secs: None,
                    seq: 1,
                })
                .unwrap();
                for i in 0..20_000 {
                    let run = format!("x{i:05}");
                    slots.insert((run.as_str(), "a"), "other").unwrap();
                    waiters.insert((run.as_str(), "b"), row.as_str()).unwrap();
                }
            }
            txn.commit().unwrap();
        }
        let busy = RedbStore::open(&path).unwrap();
        let crowded = claim_each(&busy, N).await;
        assert!(
            crowded < alone * 3 + std::time::Duration::from_millis(300),
            "alone {alone:?}, next to another pool's 40000 rows {crowded:?}"
        );
        // The other pool's rows still count.
        let pools = busy.pools().await.unwrap();
        let other = pools.iter().find(|p| p.pool.name == "other");
        assert!(other.is_none(), "{pools:?}");
        let q = pools.iter().find(|p| p.pool.name == "q").unwrap();
        assert_eq!(q.running, N as u32);
    }

    #[tokio::test]
    async fn migrates_asset_producers_of_older_files() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("old.redb");
        let dag = conformance::assets::dag_with_outputs("orders", true, &["lake/orders"]);
        {
            let store = RedbStore::open(&path).unwrap();
            store.register_dag(&dag, "s").await.unwrap();
            // What the previous version left behind: producers by name only.
            let txn = store.inner.db.begin_write().unwrap();
            txn.delete_table(ASSETS).unwrap();
            txn.open_table(PRODUCERS)
                .unwrap()
                .insert("lake/orders", "orders")
                .unwrap();
            txn.commit().unwrap();
        }
        let store = RedbStore::open(&path).unwrap();
        let assets = store.list_assets().await.unwrap();
        assert_eq!(assets.len(), 1);
        assert_eq!(assets[0].producer.as_deref(), Some("orders"));
        assert_eq!(assets[0].partitions, dag.partitions);
        // Still one producer per asset.
        let other = conformance::assets::dag_with_outputs("other", true, &["lake/orders"]);
        assert!(matches!(
            store.register_dag(&other, "s").await,
            Err(StoreError::AssetProducedElsewhere { .. })
        ));
    }

    #[tokio::test]
    async fn older_files_get_their_current_definitions_as_versions() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("old.redb");
        let record = {
            let store = RedbStore::open(&path).unwrap();
            let record = store.register_dag(&two_task_dag("d"), "s").await.unwrap();
            // Before versions were kept.
            let txn = store.inner.db.begin_write().unwrap();
            txn.delete_table(DAG_VERSIONS).unwrap();
            txn.commit().unwrap();
            record
        };
        let store = RedbStore::open(&path).unwrap();
        let versions = store.dag_versions("d", 10).await.unwrap();
        assert_eq!(
            versions,
            [DagVersion {
                dag_hash: record.dag_hash,
                registered_at: record.registered_at,
                registered_by: "s".into(),
            }]
        );
        // Reopening adds nothing.
        drop(store);
        let store = RedbStore::open(&path).unwrap();
        assert_eq!(store.dag_versions("d", 10).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn waiters_wake_on_writes() {
        let dir = tempfile::tempdir().unwrap();
        let store = RedbStore::open(dir.path().join("w.redb")).unwrap();
        store.create_run("r0", &two_task_dag("d")).await.unwrap();
        let head = store.change_head().await.unwrap();
        let waiter = {
            let store = store.clone();
            tokio::spawn(async move { store.wait_for_changes(head.as_ref()).await })
        };
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(!waiter.is_finished());
        store.create_run("r1", &two_task_dag("d")).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), waiter)
            .await
            .expect("woken by the write")
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn the_change_feed_survives_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f.redb");
        let head = {
            let store = RedbStore::open(&path).unwrap();
            store.create_run("r1", &two_task_dag("d")).await.unwrap();
            store.change_head().await.unwrap().unwrap()
        };
        let store = RedbStore::open(&path).unwrap();
        assert_eq!(store.change_head().await.unwrap(), Some(head));
        // New changes continue after the old ones, and waiting on the old
        // head sees them.
        store.create_run("r2", &two_task_dag("d")).await.unwrap();
        let new = store.changes_since(Some(&head), 10).await.unwrap();
        assert_eq!(new.len(), 1);
        assert!(new[0].cursor > head);
        store.wait_for_changes(Some(&head)).await.unwrap();
    }

    #[tokio::test]
    async fn stores_each_snapshot_once() {
        let dir = tempfile::tempdir().unwrap();
        let store = RedbStore::open(dir.path().join("m.redb")).unwrap();
        store.create_run("r1", &two_task_dag("one")).await.unwrap();
        store.create_run("r2", &two_task_dag("one")).await.unwrap();
        assert_eq!(store.snapshot_count().unwrap(), 1);
        store.create_run("r3", &two_task_dag("two")).await.unwrap();
        assert_eq!(store.snapshot_count().unwrap(), 2);
    }

    #[tokio::test]
    async fn run_records_stay_small_for_big_dags() {
        let dir = tempfile::tempdir().unwrap();
        let store = RedbStore::open(dir.path().join("m.redb")).unwrap();
        let mut yaml = String::from("name: big\ntasks:\n");
        for i in 0..5_000 {
            yaml += &format!("  - {{ id: t{i}, run: {{ type: empty }} }}\n");
        }
        let big = Dag::from_yaml_str(&yaml, Path::new("/"), &RunnerRegistry::new())
            .unwrap()
            .spec()
            .clone();
        store.create_run("r1", &big).await.unwrap();

        let txn = store.inner.db.begin_read().unwrap();
        let runs = txn.open_table(RUNS).unwrap();
        let raw = runs.get("r1").unwrap().unwrap();
        assert!(
            raw.value().len() < 512,
            "run record is {} bytes",
            raw.value().len()
        );
    }
}
