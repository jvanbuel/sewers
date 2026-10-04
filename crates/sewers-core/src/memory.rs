//! An in-memory [`MetadataStore`] for tests and embedding.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Utc};

use crate::asset::AssetDef;
use crate::breaker::{self, Breaker};
use crate::dag::DagSpec;
use crate::signal::ChangeSignal;
use crate::state::{RunState, TaskState};
use crate::store::{
    AssetRecord, BackfillRecord, BreakerState, Change, ChangeCursor, ChangeKind, CommandRecord,
    DagRecord, Fence, Lease, Materialization, MaterializationQuery, MetadataStore,
    NewMaterialization, NewRun, PolicyRule, Pool, PoolStatus, Producer, PurgeReport, RunCommand,
    RunPage, RunQuery, RunRecord, SlotGrant, SlotRequest, StoreError, TaskInstance, TaskProducer,
    User, lease_expiry,
};

/// Non-durable [`MetadataStore`]; clones share the same data.
#[derive(Clone, Default)]
pub struct MemoryStore {
    inner: Arc<Mutex<Inner>>,
    signal: ChangeSignal,
}

#[derive(Default)]
struct Inner {
    runs: BTreeMap<String, RunRecord>,
    tasks: BTreeMap<String, BTreeMap<String, TaskInstance>>,
    /// Snapshots by hash.
    dags: HashMap<String, DagSpec>,
    registry: BTreeMap<String, DagRecord>,
    /// Notification key -> when it was claimed.
    notification_claims: BTreeMap<String, chrono::DateTime<Utc>>,
    /// What sessions are signed with (see `session_secret`).
    session_secret: Option<[u8; 32]>,
    /// What tasks' tokens are signed with, newest first.
    identity_keys: Vec<crate::identity::IdentityKey>,
    /// Tokens issued, by run, then by `jti`.
    issued_tokens: BTreeMap<String, BTreeMap<String, crate::identity::IssuedToken>>,
    /// Session key -> (revoked at, kept until).
    session_revocations: BTreeMap<String, (chrono::DateTime<Utc>, chrono::DateTime<Utc>)>,
    /// Per DAG, its definitions, oldest first.
    versions: BTreeMap<String, Vec<crate::store::DagVersion>>,
    active: BTreeSet<String>,
    leases: HashMap<String, Lease>,
    /// Last fencing token handed out per run; survives release.
    last_token: HashMap<String, u64>,
    changes: Vec<Change>,
    last_seq: u64,
    commands: BTreeMap<u64, CommandRecord>,
    last_command: u64,
    /// The last materialization id handed out (ids aren't reused, even
    /// after a purge).
    last_materialization: u64,
    backfills: BTreeMap<String, BackfillRecord>,
    materializations: Vec<Materialization>,
    /// Known assets: DAG outputs and external ones.
    assets: BTreeMap<String, AssetRecord>,
    users: BTreeMap<String, User>,
    rules: BTreeSet<PolicyRule>,
    pools: BTreeMap<String, Pool>,
    /// (run, task) -> the pool it holds a slot of.
    slots: BTreeMap<(String, String), String>,
    /// (run, task) -> its place in a pool's line.
    waiters: BTreeMap<(String, String), Waiter>,
    last_waiter: u64,
    /// Pool -> its breaker, for pools with one.
    breakers: BTreeMap<String, Breaker>,
}

struct Waiter {
    pool: String,
    priority: i32,
    expected_secs: Option<u64>,
    /// When it joined the line (a sequence number).
    seq: u64,
}

impl Inner {
    /// The finished run `run_id` and its instances of `tasks`, or why an
    /// operator action on them is refused.
    fn finished_run(&self, run_id: &str, tasks: &[String]) -> Result<RunRecord, StoreError> {
        let run = self
            .runs
            .get(run_id)
            .ok_or_else(|| StoreError::UnknownRun(run_id.to_owned()))?;
        if !run.state.is_terminal() {
            return Err(StoreError::RunActive(run_id.to_owned()));
        }
        let instances = &self.tasks[run_id];
        if let Some(task) = tasks.iter().find(|t| !instances.contains_key(*t)) {
            return Err(StoreError::UnknownTask {
                run: run_id.to_owned(),
                task: task.clone(),
            });
        }
        Ok(run.clone())
    }

    fn record(&mut self, kind: ChangeKind) {
        self.last_seq += 1;
        self.changes.push(Change {
            cursor: ChangeCursor { seq: self.last_seq },
            at: Utc::now(),
            kind,
        });
    }

    /// Whether a waiter of `run_id` keeps its place: its run's scheduler
    /// holds a live lease, or it is `asking` itself.
    fn live(&self, run_id: &str, asking: Option<&str>, now: DateTime<Utc>) -> bool {
        asking == Some(run_id) || self.leases.get(run_id).is_some_and(|l| l.expires_at > now)
    }

    /// Releases what a task gives up by moving to `state`: its slot unless
    /// it is still `queued` or `running`, its place in line unless it is
    /// still `queued`. Returns the pools affected.
    fn release_task(&mut self, run_id: &str, task_id: &str, state: TaskState) -> Vec<String> {
        let key = (run_id.to_owned(), task_id.to_owned());
        let mut pools = Vec::new();
        if !matches!(state, TaskState::Queued | TaskState::Running)
            && let Some(pool) = self.slots.remove(&key)
        {
            pools.push(pool);
        }
        if state != TaskState::Queued
            && let Some(w) = self.waiters.remove(&key)
        {
            pools.push(w.pool);
        }
        let now = Utc::now();
        for pool in &pools {
            if let Some(b) = self.breakers.get_mut(pool) {
                b.on_release(run_id, task_id, now);
            }
        }
        pools
    }

    /// Tells the breaker of the pool `ti` holds a slot of how its attempt
    /// ended, if it did. Returns the pool if its breaker changed.
    fn attempt_ended(
        &mut self,
        run_id: &str,
        dag: &str,
        expected: TaskState,
        ti: &TaskInstance,
    ) -> Option<String> {
        if expected != TaskState::Running {
            return None;
        }
        let pool = self
            .slots
            .get(&(run_id.to_owned(), ti.task_id.clone()))?
            .clone();
        let settings = self.pools.get(&pool)?.breaker?;
        let breaker = self.breakers.entry(pool.clone()).or_default();
        let now = Utc::now();
        let changed = match (ti.state, ti.failure) {
            (TaskState::Success, _) => breaker.on_success(&settings, run_id, &ti.task_id, now),
            (TaskState::UpForRetry | TaskState::Failed, Some(kind)) => {
                breaker.on_failure(&settings, run_id, &ti.task_id, dag, kind, now)
            }
            _ => false,
        };
        changed.then_some(pool)
    }

    /// Releases every slot and place in line of a finished run.
    fn release_run(&mut self, run_id: &str) -> BTreeSet<String> {
        let mut pools = BTreeSet::new();
        self.slots.retain(|(run, _), pool| {
            let mine = run == run_id;
            if mine {
                pools.insert(pool.clone());
            }
            !mine
        });
        self.waiters.retain(|(run, _), w| {
            let mine = run == run_id;
            if mine {
                pools.insert(w.pool.clone());
            }
            !mine
        });
        let now = Utc::now();
        for b in self.breakers.values_mut() {
            if let BreakerState::HalfOpen {
                probe_run,
                probe_task,
                ..
            } = &b.state
                && probe_run == run_id
            {
                let task = probe_task.clone();
                b.on_release(run_id, &task, now);
            }
        }
        pools
    }

    fn pools_changed(&mut self, pools: impl IntoIterator<Item = String>) {
        for pool in pools.into_iter().collect::<BTreeSet<_>>() {
            self.record(ChangeKind::PoolChanged { pool });
        }
    }

    fn check_fence(&self, run_id: &str, fence: Option<&Fence>) -> Result<(), StoreError> {
        let Some(fence) = fence else { return Ok(()) };
        match self.leases.get(run_id) {
            Some(l) if l.owner == fence.owner && l.token == fence.token => Ok(()),
            _ => Err(StoreError::StaleLease {
                run: run_id.to_owned(),
                owner: fence.owner.clone(),
                token: fence.token,
            }),
        }
    }
}

impl MemoryStore {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        // A panic while holding the lock can only come from a bug in this
        // file; the data is still consistent because every method validates
        // before it mutates.
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Ends a write: releases the lock, then wakes change-feed waiters.
    fn publish(&self, db: std::sync::MutexGuard<'_, Inner>) {
        let head = db.changes.last().map(|c| c.cursor);
        drop(db);
        if let Some(head) = head {
            self.signal.advance(head);
        }
    }
}

fn oldest_first(mut runs: Vec<RunRecord>) -> Vec<RunRecord> {
    runs.sort_by(|a, b| (a.created_at, &a.run_id).cmp(&(b.created_at, &b.run_id)));
    runs
}

impl MetadataStore for MemoryStore {
    async fn create_run_with(&self, new: NewRun<'_>) -> Result<RunRecord, StoreError> {
        let (run_id, dag) = (new.run_id, new.dag);
        let mut db = self.lock();
        if db.runs.contains_key(run_id) {
            return Err(StoreError::DuplicateRun(run_id.to_owned()));
        }
        let record = RunRecord::new(&new, Utc::now());
        db.dags
            .entry(record.dag_hash.clone())
            .or_insert_with(|| dag.clone());
        db.tasks.insert(
            run_id.to_owned(),
            dag.tasks
                .iter()
                .map(|t| (t.id.clone(), TaskInstance::new(&t.id)))
                .collect(),
        );
        db.active.insert(run_id.to_owned());
        db.runs.insert(run_id.to_owned(), record.clone());
        db.record(ChangeKind::RunCreated {
            run_id: run_id.to_owned(),
            dag: record.dag_name.clone(),
            state: record.state,
        });
        self.publish(db);
        Ok(record)
    }

    async fn get_run(&self, run_id: &str) -> Result<Option<RunRecord>, StoreError> {
        Ok(self.lock().runs.get(run_id).cloned())
    }

    async fn list_runs(&self) -> Result<Vec<RunRecord>, StoreError> {
        Ok(oldest_first(self.lock().runs.values().cloned().collect()))
    }

    async fn active_runs(&self) -> Result<Vec<RunRecord>, StoreError> {
        let db = self.lock();
        Ok(oldest_first(
            db.active
                .iter()
                .filter_map(|id| db.runs.get(id).cloned())
                .collect(),
        ))
    }

    async fn dag_snapshot(&self, hash: &str) -> Result<Option<DagSpec>, StoreError> {
        Ok(self.lock().dags.get(hash).cloned())
    }

    async fn task_instances(
        &self,
        run_id: &str,
    ) -> Result<BTreeMap<String, TaskInstance>, StoreError> {
        Ok(self.lock().tasks.get(run_id).cloned().unwrap_or_default())
    }

    async fn commit_tasks(
        &self,
        run_id: &str,
        fence: Option<&Fence>,
        writes: Vec<(TaskState, TaskInstance)>,
        materialized: Vec<NewMaterialization>,
    ) -> Result<(), StoreError> {
        let mut db = self.lock();
        if !db.runs.contains_key(run_id) {
            return Err(StoreError::UnknownRun(run_id.to_owned()));
        }
        db.check_fence(run_id, fence)?;
        let unknown = |task: &str| StoreError::UnknownTask {
            run: run_id.to_owned(),
            task: task.to_owned(),
        };
        let tasks = db
            .tasks
            .get(run_id)
            .ok_or_else(|| StoreError::UnknownRun(run_id.to_owned()))?;
        // Validate everything first so a rejected batch writes nothing.
        for (expected, ti) in &writes {
            let actual = tasks
                .get(&ti.task_id)
                .ok_or_else(|| unknown(&ti.task_id))?
                .state;
            if actual != *expected {
                return Err(StoreError::Conflict {
                    run: run_id.to_owned(),
                    task: ti.task_id.clone(),
                    expected: *expected,
                    actual,
                });
            }
        }
        let tries = crate::store::check_materializations(&writes, &materialized)?;
        let run = &db.runs[run_id];
        let (dag, partition) = (run.dag_name.clone(), run.partition.clone());
        let mut released = Vec::new();
        for (expected, ti) in writes {
            released.extend(db.attempt_ended(run_id, &dag, expected, &ti));
            released.extend(db.release_task(run_id, &ti.task_id, ti.state));
            db.record(ChangeKind::TaskState {
                run_id: run_id.to_owned(),
                dag: dag.clone(),
                task_id: ti.task_id.clone(),
                state: ti.state,
                try_number: ti.try_number,
            });
            db.tasks
                .get_mut(run_id)
                .expect("checked above")
                .insert(ti.task_id.clone(), ti);
        }
        db.pools_changed(released);
        let now = Utc::now();
        for (m, try_number) in materialized.into_iter().zip(tries) {
            let id = {
                db.last_materialization += 1;
                db.last_materialization
            };
            db.record(ChangeKind::Materialized {
                asset: m.asset.clone(),
                partition: partition.clone(),
                dag: Some(dag.clone()),
                id,
            });
            db.materializations.push(Materialization {
                id,
                asset: m.asset,
                partition: partition.clone(),
                producer: Producer::Task(TaskProducer {
                    dag: dag.clone(),
                    run_id: run_id.to_owned(),
                    task_id: m.task_id,
                    try_number,
                }),
                at: now,
            });
        }
        self.publish(db);
        Ok(())
    }

    async fn set_run_state_fenced(
        &self,
        run_id: &str,
        fence: Option<&Fence>,
        state: RunState,
    ) -> Result<RunRecord, StoreError> {
        let mut db = self.lock();
        if !db.runs.contains_key(run_id) {
            return Err(StoreError::UnknownRun(run_id.to_owned()));
        }
        db.check_fence(run_id, fence)?;
        let run = db
            .runs
            .get_mut(run_id)
            .ok_or_else(|| StoreError::UnknownRun(run_id.to_owned()))?;
        run.state = state;
        run.ended_at = state.is_terminal().then(Utc::now);
        let record = run.clone();
        if state.is_terminal() {
            db.active.remove(run_id);
            let released = db.release_run(run_id);
            db.pools_changed(released);
        } else {
            db.active.insert(run_id.to_owned());
        }
        db.record(ChangeKind::RunState {
            run_id: run_id.to_owned(),
            dag: record.dag_name.clone(),
            state,
        });
        self.publish(db);
        Ok(record)
    }
    async fn acquire_lease(
        &self,
        run_id: &str,
        owner: &str,
        ttl: std::time::Duration,
    ) -> Result<Lease, StoreError> {
        let mut db = self.lock();
        if !db.runs.contains_key(run_id) {
            return Err(StoreError::UnknownRun(run_id.to_owned()));
        }
        let now = Utc::now();
        if let Some(held) = db.leases.get(run_id)
            && held.owner != owner
            && held.expires_at > now
        {
            return Err(StoreError::LeaseHeld {
                run: run_id.to_owned(),
                owner: held.owner.clone(),
                expires_at: held.expires_at,
            });
        }
        // Renewal keeps the token; any other acquisition gets a new one.
        let token = match db.leases.get(run_id) {
            Some(held) if held.owner == owner => held.token,
            _ => db.last_token.get(run_id).copied().unwrap_or(0) + 1,
        };
        db.last_token.insert(run_id.to_owned(), token);
        let lease = Lease {
            run_id: run_id.to_owned(),
            owner: owner.to_owned(),
            token,
            expires_at: lease_expiry(now, ttl),
        };
        db.leases.insert(run_id.to_owned(), lease.clone());
        Ok(lease)
    }

    async fn release_lease(&self, run_id: &str, owner: &str) -> Result<(), StoreError> {
        let mut db = self.lock();
        if db.leases.get(run_id).is_some_and(|l| l.owner == owner) {
            db.leases.remove(run_id);
        }
        Ok(())
    }

    async fn record_backfill(&self, backfill: &BackfillRecord) -> Result<(), StoreError> {
        let mut db = self.lock();
        if db.backfills.contains_key(&backfill.id) {
            return Err(StoreError::DuplicateBackfill(backfill.id.clone()));
        }
        db.backfills.insert(backfill.id.clone(), backfill.clone());
        Ok(())
    }
    async fn get_backfill(&self, id: &str) -> Result<Option<BackfillRecord>, StoreError> {
        Ok(self.lock().backfills.get(id).cloned())
    }
    async fn list_backfills(
        &self,
        dag: Option<&str>,
        limit: usize,
    ) -> Result<Vec<BackfillRecord>, StoreError> {
        Ok(crate::store::newest_backfills(
            self.lock().backfills.values(),
            dag,
            limit,
        ))
    }
    async fn query_runs(&self, query: RunQuery) -> Result<RunPage, StoreError> {
        let db = self.lock();
        let mut runs: Vec<RunRecord> = db
            .runs
            .values()
            .filter(|r| query.matches(r))
            .filter(|r| query.after.as_ref().is_none_or(|c| c.precedes(r)))
            .filter(|r| {
                query.failure.is_none_or(|kind| {
                    db.tasks
                        .get(&r.run_id)
                        .is_some_and(|tis| tis.values().any(|ti| ti.failure == Some(kind)))
                })
            })
            .cloned()
            .collect();
        runs.sort_by(|a, b| (b.created_at, &b.run_id).cmp(&(a.created_at, &a.run_id)));
        runs.truncate(query.limit.saturating_add(1));
        Ok(query.page(runs))
    }

    async fn task_instances_for(
        &self,
        run_ids: &[String],
    ) -> Result<BTreeMap<String, BTreeMap<String, TaskInstance>>, StoreError> {
        let db = self.lock();
        Ok(run_ids
            .iter()
            .filter_map(|id| db.tasks.get(id).map(|tis| (id.clone(), tis.clone())))
            .collect())
    }

    async fn start_queued_runs(&self, name: &str) -> Result<Vec<RunRecord>, StoreError> {
        let mut db = self.lock();
        let dag = db
            .registry
            .get(name)
            .ok_or_else(|| StoreError::UnknownDag(name.to_owned()))?;
        if dag.paused || dag.archived {
            return Ok(Vec::new());
        }
        let limit = dag.max_active_runs as usize;
        let active: Vec<RunRecord> = db
            .active
            .iter()
            .filter_map(|id| db.runs.get(id))
            .filter(|r| r.dag_name == name)
            .cloned()
            .collect();
        let running = active
            .iter()
            .filter(|r| r.state == RunState::Running)
            .count();
        let queued = oldest_first(
            active
                .into_iter()
                .filter(|r| r.state == RunState::Queued)
                .collect(),
        );
        let now = Utc::now();
        let mut started = Vec::new();
        for run in queued.into_iter().take(limit.saturating_sub(running)) {
            let record = db.runs.get_mut(&run.run_id).expect("listed above");
            record.state = RunState::Running;
            record.started_at = Some(now);
            started.push(record.clone());
        }
        for run in &started {
            db.record(ChangeKind::RunState {
                run_id: run.run_id.clone(),
                dag: run.dag_name.clone(),
                state: run.state,
            });
        }
        self.publish(db);
        Ok(started)
    }

    async fn clear_tasks(&self, run_id: &str, tasks: &[String]) -> Result<RunRecord, StoreError> {
        let mut db = self.lock();
        let mut run = db.finished_run(run_id, tasks)?;
        run.state = RunState::Queued;
        run.started_at = None;
        run.ended_at = None;
        db.runs.insert(run_id.to_owned(), run.clone());
        db.active.insert(run_id.to_owned());
        db.record(ChangeKind::RunState {
            run_id: run_id.to_owned(),
            dag: run.dag_name.clone(),
            state: run.state,
        });
        for task in tasks {
            let ti = db
                .tasks
                .get_mut(run_id)
                .and_then(|t| t.get_mut(task))
                .expect("checked above");
            ti.state = TaskState::Pending;
            ti.started_at = None;
            ti.ended_at = None;
            ti.last_error = None;
            ti.failure = None;
            ti.dispatched_with = None;
            let change = ChangeKind::TaskState {
                run_id: run_id.to_owned(),
                dag: run.dag_name.clone(),
                task_id: task.clone(),
                state: ti.state,
                try_number: ti.try_number,
            };
            db.record(change);
        }
        self.publish(db);
        Ok(run)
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
        let mut db = self.lock();
        let mut run = db.finished_run(run_id, tasks)?;
        let now = Utc::now();
        for task in tasks {
            let ti = db
                .tasks
                .get_mut(run_id)
                .and_then(|t| t.get_mut(task))
                .expect("checked above");
            ti.state = state;
            ti.ended_at.get_or_insert(now);
            let change = ChangeKind::TaskState {
                run_id: run_id.to_owned(),
                dag: run.dag_name.clone(),
                task_id: task.clone(),
                state,
                try_number: ti.try_number,
            };
            db.record(change);
        }
        run.state = RunState::of_tasks(db.tasks[run_id].values().map(|ti| ti.state));
        run.ended_at = Some(now);
        db.runs.insert(run_id.to_owned(), run.clone());
        db.record(ChangeKind::RunState {
            run_id: run_id.to_owned(),
            dag: run.dag_name.clone(),
            state: run.state,
        });
        self.publish(db);
        Ok(run)
    }

    async fn push_command(
        &self,
        run_id: &str,
        command: RunCommand,
        by: &str,
    ) -> Result<CommandRecord, StoreError> {
        let mut db = self.lock();
        let run = db
            .runs
            .get(run_id)
            .ok_or_else(|| StoreError::UnknownRun(run_id.to_owned()))?;
        if run.state.is_terminal() {
            return Err(StoreError::RunFinished(run_id.to_owned()));
        }
        let dag = run.dag_name.clone();
        db.last_command += 1;
        let record = CommandRecord {
            id: db.last_command,
            run_id: run_id.to_owned(),
            command,
            by: by.to_owned(),
            at: Utc::now(),
        };
        db.commands.insert(record.id, record.clone());
        db.record(ChangeKind::Command {
            run_id: run_id.to_owned(),
            dag,
            id: record.id,
        });
        self.publish(db);
        Ok(record)
    }

    async fn pending_commands(&self, run_id: &str) -> Result<Vec<CommandRecord>, StoreError> {
        Ok(self
            .lock()
            .commands
            .values()
            .filter(|c| c.run_id == run_id)
            .cloned()
            .collect())
    }

    async fn ack_commands(
        &self,
        run_id: &str,
        fence: Option<&Fence>,
        ids: &[u64],
    ) -> Result<(), StoreError> {
        let mut db = self.lock();
        if !db.runs.contains_key(run_id) {
            return Err(StoreError::UnknownRun(run_id.to_owned()));
        }
        db.check_fence(run_id, fence)?;
        for id in ids {
            if db.commands.get(id).is_some_and(|c| c.run_id == run_id) {
                db.commands.remove(id);
            }
        }
        Ok(())
    }

    async fn changes_since(
        &self,
        after: Option<&ChangeCursor>,
        limit: usize,
    ) -> Result<Vec<Change>, StoreError> {
        let db = self.lock();
        // Cursors grow with position, so the first unseen one is found by
        // binary search.
        let start = after.map_or(0, |a| db.changes.partition_point(|c| c.cursor <= *a));
        Ok(db.changes[start..].iter().take(limit).cloned().collect())
    }

    async fn change_head(&self) -> Result<Option<ChangeCursor>, StoreError> {
        Ok(self.lock().changes.last().map(|c| c.cursor))
    }

    async fn wait_for_changes(&self, after: Option<&ChangeCursor>) -> Result<(), StoreError> {
        self.signal.wait(after.copied()).await;
        Ok(())
    }

    async fn prune_changes(&self, before: DateTime<Utc>) -> Result<u64, StoreError> {
        let mut db = self.lock();
        // In order, whatever the clock did; the newest change stays, so the
        // head survives.
        let keep = db.changes.len().saturating_sub(1);
        let n = db
            .changes
            .iter()
            .take(keep)
            .take_while(|c| c.at < before)
            .count();
        db.changes.drain(..n);
        Ok(n as u64)
    }

    async fn register_dag(&self, dag: &DagSpec, owner: &str) -> Result<DagRecord, StoreError> {
        let mut db = self.lock();
        if let Some(pool) = crate::store::dag_pools(dag)
            .into_iter()
            .find(|p| !db.pools.contains_key(*p))
        {
            return Err(StoreError::UnknownPool(pool.to_owned()));
        }
        if let Some(input) = crate::store::dag_inputs(dag)
            .into_iter()
            .find(|a| !db.assets.contains_key(*a))
        {
            return Err(StoreError::UnknownInput(input.to_owned()));
        }
        let outputs = crate::store::dag_outputs(dag);
        // Its claims, against every asset it doesn't write.
        let others: Vec<(String, String)> = db
            .assets
            .values()
            .filter(|a| a.producer.as_deref() != Some(dag.name.as_str()))
            .filter_map(|a| Some((a.key.clone(), a.location.clone()?)))
            .collect();
        crate::store::check_location_claims(&crate::store::dag_locations(dag), &others)?;
        for asset in &outputs {
            match db.assets.get(*asset).map(|a| &a.producer) {
                Some(None) => return Err(StoreError::ExternalAsset((*asset).to_owned())),
                Some(Some(other)) if *other != dag.name => {
                    return Err(StoreError::AssetProducedElsewhere {
                        asset: (*asset).to_owned(),
                        dag: other.clone(),
                    });
                }
                _ => {}
            }
        }
        db.assets
            .retain(|_, a| a.producer.as_deref() != Some(dag.name.as_str()));
        let locations: std::collections::HashMap<&str, &str> =
            crate::store::dag_locations(dag).into_iter().collect();
        for asset in outputs {
            db.assets.insert(
                asset.to_owned(),
                AssetRecord {
                    key: asset.to_owned(),
                    producer: Some(dag.name.clone()),
                    partitions: dag.partitions.clone(),
                    description: None,
                    location: locations.get(asset).map(|l| (*l).to_owned()),
                },
            );
        }
        let hash = crate::store::dag_hash(dag);
        db.dags.entry(hash.clone()).or_insert_with(|| dag.clone());
        let now = Utc::now();
        let was_archived = db.registry.get(&dag.name).is_some_and(|r| r.archived);
        let record = DagRecord::registered(dag, hash, owner, now, db.registry.get(&dag.name));
        db.registry.insert(dag.name.clone(), record.clone());
        if record.registered_at == now {
            db.versions
                .entry(record.name.clone())
                .or_default()
                .push(crate::store::DagVersion {
                    dag_hash: record.dag_hash.clone(),
                    registered_at: now,
                    registered_by: owner.to_owned(),
                });
            db.record(ChangeKind::DagRegistered {
                dag: record.name.clone(),
                dag_hash: record.dag_hash.clone(),
            });
        }
        if was_archived {
            db.record(ChangeKind::DagArchived {
                dag: record.name.clone(),
                archived: false,
            });
        }
        self.publish(db);
        Ok(record)
    }

    async fn get_dag(&self, name: &str) -> Result<Option<DagRecord>, StoreError> {
        Ok(self.lock().registry.get(name).cloned())
    }

    async fn dag_versions(
        &self,
        name: &str,
        limit: usize,
    ) -> Result<Vec<crate::store::DagVersion>, StoreError> {
        let db = self.lock();
        let versions = db.versions.get(name).map(Vec::as_slice).unwrap_or_default();
        Ok(versions.iter().rev().take(limit).cloned().collect())
    }
    async fn revoke_sessions(
        &self,
        key: &str,
        at: chrono::DateTime<chrono::Utc>,
        until: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), StoreError> {
        let now = Utc::now();
        let mut db = self.lock();
        db.session_revocations.retain(|_, (_, until)| *until > now);
        if until <= now {
            return Ok(());
        }
        let entry = db
            .session_revocations
            .entry(key.to_owned())
            .or_insert((at, until));
        *entry = (entry.0.max(at), entry.1.max(until));
        Ok(())
    }
    async fn session_secret(&self, fresh: [u8; 32]) -> Result<[u8; 32], StoreError> {
        Ok(*self.lock().session_secret.get_or_insert(fresh))
    }

    async fn identity_keys(&self) -> Result<Vec<crate::identity::IdentityKey>, StoreError> {
        Ok(self.lock().identity_keys.clone())
    }

    async fn add_identity_key(
        &self,
        key: crate::identity::IdentityKey,
        how: crate::identity::KeyAddition,
    ) -> Result<Vec<crate::identity::IdentityKey>, StoreError> {
        let mut inner = self.lock();
        let keys = std::mem::take(&mut inner.identity_keys);
        inner.identity_keys = crate::store::with_identity_key(keys, key, how);
        Ok(inner.identity_keys.clone())
    }
    async fn record_issued_tokens(
        &self,
        tokens: &[crate::identity::IssuedToken],
    ) -> Result<(), StoreError> {
        let mut db = self.lock();
        for token in tokens {
            db.issued_tokens
                .entry(token.run_id.clone())
                .or_default()
                .entry(token.jti.clone())
                .or_insert_with(|| token.clone());
        }
        Ok(())
    }
    async fn issued_tokens(
        &self,
        run_id: &str,
    ) -> Result<Vec<crate::identity::IssuedToken>, StoreError> {
        let db = self.lock();
        let mut tokens: Vec<_> = db
            .issued_tokens
            .get(run_id)
            .map(|t| t.values().cloned().collect())
            .unwrap_or_default();
        tokens.sort_by(|a, b| (a.issued_at, &a.jti).cmp(&(b.issued_at, &b.jti)));
        Ok(tokens)
    }
    async fn session_revocations(
        &self,
    ) -> Result<Vec<crate::store::SessionRevocation>, StoreError> {
        let now = Utc::now();
        let db = self.lock();
        Ok(db
            .session_revocations
            .iter()
            .filter(|(_, (_, until))| *until > now)
            .map(|(key, (at, until))| crate::store::SessionRevocation {
                key: key.clone(),
                at: *at,
                until: *until,
            })
            .collect())
    }
    async fn claim_notification(&self, key: &str) -> Result<bool, StoreError> {
        let mut db = self.lock();
        if db.notification_claims.contains_key(key) {
            return Ok(false);
        }
        db.notification_claims.insert(key.to_owned(), Utc::now());
        Ok(true)
    }
    async fn prune_notification_claims(
        &self,
        before: chrono::DateTime<chrono::Utc>,
    ) -> Result<u64, StoreError> {
        let mut db = self.lock();
        let n = db.notification_claims.len();
        db.notification_claims.retain(|_, at| *at >= before);
        Ok((n - db.notification_claims.len()) as u64)
    }
    async fn list_dags(&self) -> Result<Vec<DagRecord>, StoreError> {
        Ok(self.lock().registry.values().cloned().collect())
    }

    async fn purge_dag(&self, name: &str) -> Result<PurgeReport, StoreError> {
        let mut db = self.lock();
        let record = db
            .registry
            .get(name)
            .ok_or_else(|| StoreError::UnknownDag(name.to_owned()))?;
        if !record.archived {
            return Err(StoreError::NotArchived(name.to_owned()));
        }
        let runs: Vec<String> = db
            .runs
            .values()
            .filter(|r| r.dag_name == name)
            .map(|r| r.run_id.clone())
            .collect();
        if let Some(active) = runs.iter().find(|r| db.active.contains(*r)) {
            return Err(StoreError::RunActive(active.clone()));
        }
        let mut report = PurgeReport {
            runs: runs.len(),
            ..PurgeReport::default()
        };
        db.registry.remove(name);
        report.versions = db.versions.remove(name).map_or(0, |v| v.len());
        for run in &runs {
            db.runs.remove(run);
            db.tasks.remove(run);
            db.leases.remove(run);
            db.last_token.remove(run);
            db.issued_tokens.remove(run);
        }
        db.commands.retain(|_, c| !runs.contains(&c.run_id));
        let before = db.backfills.len();
        db.backfills.retain(|_, b| b.dag != name);
        report.backfills = before - db.backfills.len();
        let before = db.materializations.len();
        db.materializations
            .retain(|m| m.task().is_none_or(|t| t.dag != name));
        report.materializations = before - db.materializations.len();
        report.assets = db
            .assets
            .values()
            .filter(|a| a.producer.as_deref() == Some(name))
            .map(|a| a.key.clone())
            .collect();
        for key in &report.assets {
            db.assets.remove(key);
        }
        db.record(ChangeKind::DagPurged {
            dag: name.to_owned(),
        });
        self.publish(db);
        Ok(report)
    }
    async fn set_dag_archived(&self, name: &str, archived: bool) -> Result<DagRecord, StoreError> {
        let mut db = self.lock();
        let record = db
            .registry
            .get_mut(name)
            .ok_or_else(|| StoreError::UnknownDag(name.to_owned()))?;
        record.archived = archived;
        let record = record.clone();
        db.record(ChangeKind::DagArchived {
            dag: name.to_owned(),
            archived,
        });
        self.publish(db);
        Ok(record)
    }
    async fn set_dag_paused(&self, name: &str, paused: bool) -> Result<DagRecord, StoreError> {
        let mut db = self.lock();
        let record = db
            .registry
            .get_mut(name)
            .ok_or_else(|| StoreError::UnknownDag(name.to_owned()))?;
        record.paused = paused;
        let record = record.clone();
        db.record(ChangeKind::DagPaused {
            dag: name.to_owned(),
            paused,
        });
        self.publish(db);
        Ok(record)
    }

    async fn materializations(
        &self,
        query: MaterializationQuery,
    ) -> Result<Vec<Materialization>, StoreError> {
        if query.limit == 0 {
            return Ok(Vec::new());
        }
        Ok(self
            .lock()
            .materializations
            .iter()
            .rev()
            .filter(|m| query.matches(m))
            .take(query.limit)
            .cloned()
            .collect())
    }

    async fn latest_materializations(
        &self,
        asset: &str,
        partitions: &[String],
    ) -> Result<BTreeMap<String, Materialization>, StoreError> {
        let db = self.lock();
        let mut latest = BTreeMap::new();
        for m in db.materializations.iter().filter(|m| m.asset == asset) {
            if let Some(p) = m.partition.as_ref().filter(|p| partitions.contains(p)) {
                latest.insert(p.clone(), m.clone());
            }
        }
        Ok(latest)
    }

    async fn register_external_assets(&self, defs: &[AssetDef]) -> Result<(), StoreError> {
        let mut db = self.lock();
        for def in defs {
            if let Some(Some(dag)) = db.assets.get(&def.key).map(|a| &a.producer) {
                return Err(StoreError::AssetProducedElsewhere {
                    asset: def.key.clone(),
                    dag: dag.clone(),
                });
            }
        }
        let claims: Vec<(&str, &str)> = defs
            .iter()
            .filter_map(|d| Some((d.key.as_str(), d.location.as_deref()?)))
            .collect();
        let others: Vec<(String, String)> = db
            .assets
            .values()
            .filter(|a| !defs.iter().any(|d| d.key == a.key))
            .filter_map(|a| Some((a.key.clone(), a.location.clone()?)))
            .collect();
        crate::store::check_location_claims(&claims, &others)?;
        for def in defs {
            db.assets.insert(
                def.key.clone(),
                AssetRecord {
                    key: def.key.clone(),
                    producer: None,
                    partitions: def.partitions.clone(),
                    description: def.description.clone(),
                    location: def.location.clone(),
                },
            );
        }
        Ok(())
    }

    async fn assets(&self, keys: &[String]) -> Result<Vec<AssetRecord>, StoreError> {
        let db = self.lock();
        Ok(keys
            .iter()
            .filter_map(|k| db.assets.get(k).cloned())
            .collect())
    }

    async fn list_assets(&self) -> Result<Vec<AssetRecord>, StoreError> {
        Ok(self.lock().assets.values().cloned().collect())
    }

    async fn record_external_materialization(
        &self,
        asset: &str,
        partition: Option<&str>,
        by: &str,
    ) -> Result<Materialization, StoreError> {
        let mut db = self.lock();
        match db.assets.get(asset).map(|a| &a.producer) {
            None => return Err(StoreError::UnknownAsset(asset.to_owned())),
            Some(Some(dag)) => {
                return Err(StoreError::Invalid(format!(
                    "asset `{asset}` is written by DAG `{dag}`, not an external system"
                )));
            }
            Some(None) => {}
        }
        let id = {
            db.last_materialization += 1;
            db.last_materialization
        };
        let m = Materialization {
            id,
            asset: asset.to_owned(),
            partition: partition.map(ToOwned::to_owned),
            producer: Producer::External { by: by.to_owned() },
            at: Utc::now(),
        };
        db.materializations.push(m.clone());
        db.record(ChangeKind::Materialized {
            asset: asset.to_owned(),
            partition: m.partition.clone(),
            dag: None,
            id,
        });
        self.publish(db);
        Ok(m)
    }

    async fn set_pool(&self, pool: &Pool) -> Result<(), StoreError> {
        crate::store::check_pool(pool)?;
        let mut db = self.lock();
        db.pools.insert(pool.name.clone(), pool.clone());
        if pool.breaker.is_none() {
            db.breakers.remove(&pool.name);
        }
        db.record(ChangeKind::PoolChanged {
            pool: pool.name.clone(),
        });
        self.publish(db);
        Ok(())
    }

    async fn delete_pool(&self, name: &str) -> Result<bool, StoreError> {
        let mut db = self.lock();
        if db.pools.remove(name).is_none() {
            return Ok(false);
        }
        db.waiters.retain(|_, w| w.pool != name);
        db.breakers.remove(name);
        db.record(ChangeKind::PoolChanged {
            pool: name.to_owned(),
        });
        self.publish(db);
        Ok(true)
    }

    async fn pools(&self) -> Result<Vec<PoolStatus>, StoreError> {
        let db = self.lock();
        let now = Utc::now();
        Ok(db
            .pools
            .values()
            .map(|pool| PoolStatus {
                pool: pool.clone(),
                running: db.slots.values().filter(|p| **p == pool.name).count() as u32,
                waiting: db
                    .waiters
                    .iter()
                    .filter(|((run, _), w)| w.pool == pool.name && db.live(run, None, now))
                    .count() as u32,
                breaker: db
                    .breakers
                    .get(&pool.name)
                    .map(|b| b.state.clone())
                    .unwrap_or_default(),
            })
            .collect())
    }

    async fn claim_pool_slots(
        &self,
        run_id: &str,
        fence: Option<&Fence>,
        requests: Vec<SlotRequest>,
    ) -> Result<BTreeMap<String, SlotGrant>, StoreError> {
        let mut db = self.lock();
        let tasks = db
            .tasks
            .get(run_id)
            .ok_or_else(|| StoreError::UnknownRun(run_id.to_owned()))?;
        db.check_fence(run_id, fence)?;
        for r in &requests {
            let actual = tasks
                .get(&r.task_id)
                .ok_or_else(|| StoreError::UnknownTask {
                    run: run_id.to_owned(),
                    task: r.task_id.clone(),
                })?
                .state;
            if actual != TaskState::Queued {
                return Err(StoreError::Conflict {
                    run: run_id.to_owned(),
                    task: r.task_id.clone(),
                    expected: TaskState::Queued,
                    actual,
                });
            }
        }
        let mut grants = BTreeMap::new();
        let mut asked = BTreeSet::new();
        for r in requests {
            let key = (run_id.to_owned(), r.task_id.clone());
            if db.slots.contains_key(&key) {
                grants.insert(r.task_id, SlotGrant::Granted);
                continue;
            }
            if !db.pools.contains_key(&r.pool) {
                db.waiters.remove(&key);
                grants.insert(r.task_id, SlotGrant::NoSuchPool);
                continue;
            }
            // Keep the place in line of a task that asked before.
            let seq = match db.waiters.get(&key) {
                Some(w) if w.pool == r.pool => w.seq,
                _ => {
                    db.last_waiter += 1;
                    db.last_waiter
                }
            };
            db.waiters.insert(
                key,
                Waiter {
                    pool: r.pool.clone(),
                    priority: r.priority,
                    expected_secs: r.expected_secs,
                    seq,
                },
            );
            grants.insert(r.task_id, SlotGrant::Waiting);
            asked.insert(r.pool);
        }
        let now = Utc::now();
        let mut changed = Vec::new();
        for pool in asked {
            if let Some(settings) = db.pools[&pool].breaker {
                let probe = db
                    .waiters
                    .iter()
                    .filter(|((run, _), w)| w.pool == pool && db.live(run, Some(run_id), now))
                    .min_by_key(|(_, w)| breaker::probe_order(w.expected_secs, w.priority, w.seq))
                    .map(|(key, _)| key.clone());
                let b = db.breakers.entry(pool.clone()).or_default();
                let before = b.state.clone();
                b.tick(&settings, now);
                if b.wants_probe(now)
                    && let Some((run, task)) = &probe
                {
                    b.start_probe(&settings, run, task, now);
                }
                if b.state != before {
                    changed.push(pool.clone());
                }
            }
            let held = db.slots.values().filter(|p| **p == pool).count() as u32;
            let free = db.pools[&pool].slots.saturating_sub(held) as usize;
            let breaker = db.breakers.get(&pool);
            let mut line: Vec<(i32, u64, (String, String))> = db
                .waiters
                .iter()
                .filter(|((run, _), w)| w.pool == pool && db.live(run, Some(run_id), now))
                .filter(|((run, task), _)| breaker.is_none_or(|b| b.admits(run, task)))
                .map(|(key, w)| (-w.priority, w.seq, key.clone()))
                .collect();
            line.sort();
            for (_, _, key) in line.into_iter().take(free) {
                if key.0 == run_id && grants.get(&key.1) == Some(&SlotGrant::Waiting) {
                    db.waiters.remove(&key);
                    db.slots.insert(key.clone(), pool.clone());
                    grants.insert(key.1, SlotGrant::Granted);
                }
            }
        }
        if !changed.is_empty() {
            db.pools_changed(changed);
            self.publish(db);
        }
        Ok(grants)
    }

    async fn create_user(&self, user: &User) -> Result<(), StoreError> {
        let mut db = self.lock();
        if db.users.contains_key(&user.name) {
            return Err(StoreError::DuplicateUser(user.name.clone()));
        }
        if db.users.values().any(|u| u.token_hash == user.token_hash) {
            return Err(StoreError::Invalid("that token is in use".into()));
        }
        db.users.insert(user.name.clone(), user.clone());
        db.record(ChangeKind::AccessChanged);
        self.publish(db);
        Ok(())
    }

    async fn delete_user(&self, name: &str) -> Result<bool, StoreError> {
        let mut db = self.lock();
        if db.users.remove(name).is_none() {
            return Ok(false);
        }
        db.rules
            .retain(|r| r.values.first().map(String::as_str) != Some(name));
        db.record(ChangeKind::AccessChanged);
        self.publish(db);
        Ok(true)
    }

    async fn list_users(&self) -> Result<Vec<User>, StoreError> {
        Ok(self.lock().users.values().cloned().collect())
    }

    async fn user_by_token_hash(&self, token_hash: &str) -> Result<Option<User>, StoreError> {
        Ok(self
            .lock()
            .users
            .values()
            .find(|u| u.token_hash == token_hash)
            .cloned())
    }

    async fn policy_rules(&self) -> Result<Vec<PolicyRule>, StoreError> {
        Ok(self.lock().rules.iter().cloned().collect())
    }

    async fn add_policy_rule(&self, rule: &PolicyRule) -> Result<bool, StoreError> {
        rule.check()?;
        let mut db = self.lock();
        if !db.rules.insert(rule.clone()) {
            return Ok(false);
        }
        db.record(ChangeKind::AccessChanged);
        self.publish(db);
        Ok(true)
    }

    async fn remove_policy_rule(&self, rule: &PolicyRule) -> Result<bool, StoreError> {
        let mut db = self.lock();
        if !db.rules.remove(rule) {
            return Ok(false);
        }
        db.record(ChangeKind::AccessChanged);
        self.publish(db);
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn passes_the_store_conformance_suite() {
        crate::conformance::run_all(|| async { MemoryStore::new() }).await;
    }

    #[tokio::test]
    async fn waiters_wake_on_writes() {
        let store = MemoryStore::new();
        let head = store.change_head().await.unwrap();
        let waiter = {
            let store = store.clone();
            tokio::spawn(async move { store.wait_for_changes(head.as_ref()).await })
        };
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(!waiter.is_finished());
        store
            .create_run("r1", &crate::conformance::two_task_dag("d"))
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), waiter)
            .await
            .expect("woken by the write")
            .unwrap()
            .unwrap();
    }
}
