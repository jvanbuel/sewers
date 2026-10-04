//! A store that delegates to a [`MemoryStore`] but can misbehave on cue:
//! lose leases, fail renewals, take a command just as a run ends, or be
//! slow to hand over commands.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use sewers_core::{
    BackfillRecord, Change, ChangeCursor, DagRecord, DagSpec, Fence, Lease, MemoryStore,
    MetadataStore, NewRun, PurgeReport, RunCommand, RunPage, RunQuery, RunRecord, RunState,
    StoreError, TaskInstance, TaskState,
};

/// Delegates to a real store, but once `steal()` is called every lease
/// request fails as if another scheduler (`thief`) had taken the run.
/// With `fail_renewals()`, lease requests fail with a transient backend
/// error instead: the scheduler keeps going, unaware its lease is lapsing.
#[derive(Clone)]
pub struct Stealable {
    inner: MemoryStore,
    stolen: Arc<AtomicBool>,
    renewals_fail: Arc<AtomicBool>,
    /// Pushed just before the next run finishes (see
    /// [`Stealable::push_as_the_run_ends`]).
    as_run_ends: Arc<Mutex<Option<(String, RunCommand)>>>,
    /// How long the next read of pending commands that finds some takes.
    slow_commands: Arc<Mutex<Option<Duration>>>,
    /// Fail the next `get_dag`, as a store blip would.
    fail_get_dag: Arc<AtomicBool>,
    /// Runs to create before creating one fails (`usize::MAX`: never).
    runs_before_failing: Arc<std::sync::atomic::AtomicUsize>,
}

impl Stealable {
    pub fn new(inner: MemoryStore) -> Self {
        Self {
            inner,
            stolen: Arc::new(AtomicBool::new(false)),
            renewals_fail: Arc::new(AtomicBool::new(false)),
            as_run_ends: Arc::new(Mutex::new(None)),
            slow_commands: Arc::new(Mutex::new(None)),
            fail_get_dag: Arc::new(AtomicBool::new(false)),
            runs_before_failing: Arc::new(std::sync::atomic::AtomicUsize::new(usize::MAX)),
        }
    }

    pub fn steal(&self) {
        self.stolen.store(true, Ordering::SeqCst);
    }

    pub fn fail_renewals(&self) {
        self.renewals_fail.store(true, Ordering::SeqCst);
    }

    /// Pushes `command` for `run_id` right before the scheduler finishes
    /// that run: a command arriving in the moment between the scheduler's
    /// last look and the run's end.
    pub fn push_as_the_run_ends(&self, run_id: &str, command: RunCommand) {
        *self.as_run_ends.lock().unwrap() = Some((run_id.to_owned(), command));
    }

    /// Lets `n` more runs be created, then fails the next with a backend
    /// error (the database went away part-way).
    pub fn fail_after_creating(&self, n: usize) {
        self.runs_before_failing.store(n, Ordering::SeqCst);
    }

    /// Makes the next `get_dag` fail with a backend error.
    pub fn fail_next_get_dag(&self) {
        self.fail_get_dag.store(true, Ordering::SeqCst);
    }

    /// Makes the next read of pending commands that finds some take
    /// `delay`: attempts finish while the scheduler is applying them.
    pub fn slow_commands(&self, delay: Duration) {
        *self.slow_commands.lock().unwrap() = Some(delay);
    }
}

impl MetadataStore for Stealable {
    async fn create_run_with(&self, run: NewRun<'_>) -> Result<RunRecord, StoreError> {
        let left = self.runs_before_failing.load(Ordering::SeqCst);
        if left == 0 {
            return Err(StoreError::backend(std::io::Error::other(
                "connection lost (on cue)",
            )));
        }
        if left != usize::MAX {
            self.runs_before_failing.store(left - 1, Ordering::SeqCst);
        }
        self.inner.create_run_with(run).await
    }
    async fn get_run(&self, run_id: &str) -> Result<Option<RunRecord>, StoreError> {
        self.inner.get_run(run_id).await
    }
    async fn list_runs(&self) -> Result<Vec<RunRecord>, StoreError> {
        self.inner.list_runs().await
    }
    async fn active_runs(&self) -> Result<Vec<RunRecord>, StoreError> {
        self.inner.active_runs().await
    }
    async fn dag_snapshot(&self, hash: &str) -> Result<Option<DagSpec>, StoreError> {
        self.inner.dag_snapshot(hash).await
    }
    async fn task_instances(
        &self,
        run_id: &str,
    ) -> Result<std::collections::BTreeMap<String, TaskInstance>, StoreError> {
        self.inner.task_instances(run_id).await
    }
    async fn commit_tasks(
        &self,
        run_id: &str,
        fence: Option<&Fence>,
        writes: Vec<(TaskState, TaskInstance)>,
        materialized: Vec<sewers_core::NewMaterialization>,
    ) -> Result<(), StoreError> {
        self.inner
            .commit_tasks(run_id, fence, writes, materialized)
            .await
    }
    async fn set_run_state_fenced(
        &self,
        run_id: &str,
        fence: Option<&Fence>,
        state: RunState,
    ) -> Result<RunRecord, StoreError> {
        let late = {
            let mut late = self.as_run_ends.lock().unwrap();
            match &*late {
                Some((run, _)) if run == run_id && state.is_terminal() => late.take(),
                _ => None,
            }
        };
        if let Some((run, command)) = late {
            self.inner.push_command(&run, command, "late").await?;
        }
        self.inner.set_run_state_fenced(run_id, fence, state).await
    }
    async fn acquire_lease(
        &self,
        run_id: &str,
        owner: &str,
        ttl: Duration,
    ) -> Result<Lease, StoreError> {
        if self.renewals_fail.load(Ordering::SeqCst) {
            return Err(StoreError::backend(std::io::Error::other(
                "connection reset",
            )));
        }
        if self.stolen.load(Ordering::SeqCst) {
            return Err(StoreError::LeaseHeld {
                run: run_id.to_owned(),
                owner: "thief".into(),
                expires_at: chrono::Utc::now() + chrono::Duration::seconds(60),
            });
        }
        self.inner.acquire_lease(run_id, owner, ttl).await
    }
    async fn release_lease(&self, run_id: &str, owner: &str) -> Result<(), StoreError> {
        self.inner.release_lease(run_id, owner).await
    }
    async fn record_backfill(&self, backfill: &BackfillRecord) -> Result<(), StoreError> {
        self.inner.record_backfill(backfill).await
    }
    async fn get_backfill(&self, id: &str) -> Result<Option<BackfillRecord>, StoreError> {
        self.inner.get_backfill(id).await
    }
    async fn list_backfills(
        &self,
        dag: Option<&str>,
        limit: usize,
    ) -> Result<Vec<BackfillRecord>, StoreError> {
        self.inner.list_backfills(dag, limit).await
    }
    async fn query_runs(&self, query: RunQuery) -> Result<RunPage, StoreError> {
        self.inner.query_runs(query).await
    }
    async fn task_instances_for(
        &self,
        run_ids: &[String],
    ) -> Result<
        std::collections::BTreeMap<String, std::collections::BTreeMap<String, TaskInstance>>,
        StoreError,
    > {
        self.inner.task_instances_for(run_ids).await
    }
    async fn start_queued_runs(&self, name: &str) -> Result<Vec<RunRecord>, StoreError> {
        self.inner.start_queued_runs(name).await
    }
    async fn clear_tasks(&self, run_id: &str, tasks: &[String]) -> Result<RunRecord, StoreError> {
        self.inner.clear_tasks(run_id, tasks).await
    }
    async fn mark_tasks(
        &self,
        run_id: &str,
        tasks: &[String],
        state: TaskState,
    ) -> Result<RunRecord, StoreError> {
        self.inner.mark_tasks(run_id, tasks, state).await
    }
    async fn push_command(
        &self,
        run_id: &str,
        command: sewers_core::RunCommand,
        by: &str,
    ) -> Result<sewers_core::CommandRecord, StoreError> {
        self.inner.push_command(run_id, command, by).await
    }
    async fn pending_commands(
        &self,
        run_id: &str,
    ) -> Result<Vec<sewers_core::CommandRecord>, StoreError> {
        let commands = self.inner.pending_commands(run_id).await?;
        if !commands.is_empty() {
            let delay = self.slow_commands.lock().unwrap().take();
            if let Some(delay) = delay {
                tokio::time::sleep(delay).await;
            }
        }
        Ok(commands)
    }
    async fn ack_commands(
        &self,
        run_id: &str,
        fence: Option<&Fence>,
        ids: &[u64],
    ) -> Result<(), StoreError> {
        self.inner.ack_commands(run_id, fence, ids).await
    }
    async fn changes_since(
        &self,
        after: Option<&ChangeCursor>,
        limit: usize,
    ) -> Result<Vec<Change>, StoreError> {
        self.inner.changes_since(after, limit).await
    }
    async fn change_head(&self) -> Result<Option<ChangeCursor>, StoreError> {
        self.inner.change_head().await
    }
    async fn wait_for_changes(&self, after: Option<&ChangeCursor>) -> Result<(), StoreError> {
        self.inner.wait_for_changes(after).await
    }
    async fn prune_changes(
        &self,
        before: chrono::DateTime<chrono::Utc>,
    ) -> Result<u64, StoreError> {
        self.inner.prune_changes(before).await
    }
    async fn register_dag(&self, dag: &DagSpec, owner: &str) -> Result<DagRecord, StoreError> {
        self.inner.register_dag(dag, owner).await
    }
    async fn get_dag(&self, name: &str) -> Result<Option<DagRecord>, StoreError> {
        if self.fail_get_dag.swap(false, Ordering::SeqCst) {
            return Err(StoreError::backend(std::io::Error::other(
                "connection reset (on cue)",
            )));
        }
        self.inner.get_dag(name).await
    }
    async fn dag_versions(
        &self,
        name: &str,
        limit: usize,
    ) -> Result<Vec<sewers_core::DagVersion>, StoreError> {
        self.inner.dag_versions(name, limit).await
    }
    async fn claim_notification(&self, key: &str) -> Result<bool, StoreError> {
        self.inner.claim_notification(key).await
    }
    async fn revoke_sessions(
        &self,
        key: &str,
        at: chrono::DateTime<chrono::Utc>,
        until: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), StoreError> {
        self.inner.revoke_sessions(key, at, until).await
    }
    async fn session_secret(&self, fresh: [u8; 32]) -> Result<[u8; 32], StoreError> {
        self.inner.session_secret(fresh).await
    }
    async fn session_revocations(&self) -> Result<Vec<sewers_core::SessionRevocation>, StoreError> {
        self.inner.session_revocations().await
    }
    async fn identity_keys(&self) -> Result<Vec<sewers_core::IdentityKey>, StoreError> {
        self.inner.identity_keys().await
    }
    async fn add_identity_key(
        &self,
        key: sewers_core::IdentityKey,
        how: sewers_core::KeyAddition,
    ) -> Result<Vec<sewers_core::IdentityKey>, StoreError> {
        self.inner.add_identity_key(key, how).await
    }
    async fn record_issued_tokens(
        &self,
        tokens: &[sewers_core::IssuedToken],
    ) -> Result<(), StoreError> {
        self.inner.record_issued_tokens(tokens).await
    }
    async fn issued_tokens(
        &self,
        run_id: &str,
    ) -> Result<Vec<sewers_core::IssuedToken>, StoreError> {
        self.inner.issued_tokens(run_id).await
    }
    async fn prune_notification_claims(
        &self,
        before: chrono::DateTime<chrono::Utc>,
    ) -> Result<u64, StoreError> {
        self.inner.prune_notification_claims(before).await
    }
    async fn list_dags(&self) -> Result<Vec<DagRecord>, StoreError> {
        self.inner.list_dags().await
    }
    async fn purge_dag(&self, name: &str) -> Result<PurgeReport, StoreError> {
        self.inner.purge_dag(name).await
    }
    async fn set_dag_archived(&self, name: &str, archived: bool) -> Result<DagRecord, StoreError> {
        self.inner.set_dag_archived(name, archived).await
    }
    async fn set_dag_paused(&self, name: &str, paused: bool) -> Result<DagRecord, StoreError> {
        self.inner.set_dag_paused(name, paused).await
    }
    async fn materializations(
        &self,
        query: sewers_core::MaterializationQuery,
    ) -> Result<Vec<sewers_core::Materialization>, StoreError> {
        self.inner.materializations(query).await
    }
    async fn latest_materializations(
        &self,
        asset: &str,
        partitions: &[String],
    ) -> Result<std::collections::BTreeMap<String, sewers_core::Materialization>, StoreError> {
        self.inner.latest_materializations(asset, partitions).await
    }
    async fn register_external_assets(
        &self,
        defs: &[sewers_core::AssetDef],
    ) -> Result<(), StoreError> {
        self.inner.register_external_assets(defs).await
    }
    async fn assets(&self, keys: &[String]) -> Result<Vec<sewers_core::AssetRecord>, StoreError> {
        self.inner.assets(keys).await
    }
    async fn list_assets(&self) -> Result<Vec<sewers_core::AssetRecord>, StoreError> {
        self.inner.list_assets().await
    }
    async fn record_external_materialization(
        &self,
        asset: &str,
        partition: Option<&str>,
        by: &str,
    ) -> Result<sewers_core::Materialization, StoreError> {
        self.inner
            .record_external_materialization(asset, partition, by)
            .await
    }
    async fn create_user(&self, user: &sewers_core::User) -> Result<(), StoreError> {
        self.inner.create_user(user).await
    }
    async fn delete_user(&self, name: &str) -> Result<bool, StoreError> {
        self.inner.delete_user(name).await
    }
    async fn list_users(&self) -> Result<Vec<sewers_core::User>, StoreError> {
        self.inner.list_users().await
    }
    async fn user_by_token_hash(
        &self,
        hash: &str,
    ) -> Result<Option<sewers_core::User>, StoreError> {
        self.inner.user_by_token_hash(hash).await
    }
    async fn policy_rules(&self) -> Result<Vec<sewers_core::PolicyRule>, StoreError> {
        self.inner.policy_rules().await
    }
    async fn add_policy_rule(&self, rule: &sewers_core::PolicyRule) -> Result<bool, StoreError> {
        self.inner.add_policy_rule(rule).await
    }
    async fn remove_policy_rule(&self, rule: &sewers_core::PolicyRule) -> Result<bool, StoreError> {
        self.inner.remove_policy_rule(rule).await
    }
    async fn set_pool(&self, pool: &sewers_core::Pool) -> Result<(), StoreError> {
        self.inner.set_pool(pool).await
    }
    async fn delete_pool(&self, name: &str) -> Result<bool, StoreError> {
        self.inner.delete_pool(name).await
    }
    async fn pools(&self) -> Result<Vec<sewers_core::PoolStatus>, StoreError> {
        self.inner.pools().await
    }
    async fn claim_pool_slots(
        &self,
        run_id: &str,
        fence: Option<&Fence>,
        requests: Vec<sewers_core::SlotRequest>,
    ) -> Result<std::collections::BTreeMap<String, sewers_core::SlotGrant>, StoreError> {
        self.inner.claim_pool_slots(run_id, fence, requests).await
    }
}
