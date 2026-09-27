//! Several schedulers sharing one store: each run is driven by at most one
//! of them at a time, and a dead scheduler's runs are taken over once its
//! lease expires.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use common::{Entry, Env, task};
use sewers_core::{
    Change, ChangeCursor, DagRecord, DagSpec, Fence, Lease, MemoryStore, MetadataStore, NewRun,
    RunPage, RunQuery, RunRecord, RunState, StoreError, TaskInstance, TaskState,
};
use sewers_scheduler::{Scheduler, SchedulerError};

impl Env {
    fn one_task(&self, name: &str, cfg: &str) -> sewers_core::Dag {
        self.dag(&format!("name: {name}\ntasks:\n{}", task("t", &[], cfg)))
    }

    fn starts(&self, task: &str) -> usize {
        self.probe
            .journal()
            .iter()
            .filter(|e| **e == Entry::Start(task.into()))
            .count()
    }
}

const TTL: Duration = Duration::from_secs(30);

#[tokio::test]
async fn a_run_is_driven_by_one_scheduler_at_a_time() {
    let env = Env::new();
    let run_id = env
        .sched
        .create_run(&env.one_task("shared", "sleep_ms: 300"))
        .await
        .unwrap();
    let a = env.scheduler("a", TTL);
    let b = env.scheduler("b", TTL);

    let driving = tokio::spawn({
        let run_id = run_id.clone();
        async move { a.drive(&run_id).await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let err = b.drive(&run_id).await.unwrap_err();
    assert!(
        matches!(err, SchedulerError::RunLeased { ref owner, .. } if owner == "a"),
        "{err}"
    );
    assert_eq!(driving.await.unwrap().unwrap(), RunState::Success);
    assert_eq!(env.starts("t"), 1);
}

#[tokio::test]
async fn leases_are_renewed_while_driving() {
    let env = Env::new();
    let run_id = env
        .sched
        .create_run(&env.one_task("long", "sleep_ms: 800"))
        .await
        .unwrap();
    let a = env.scheduler("a", Duration::from_millis(150));
    let driving = tokio::spawn({
        let run_id = run_id.clone();
        async move { a.drive(&run_id).await }
    });
    // Well past the initial TTL: only renewal keeps the lease with `a`.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let err = env
        .store()
        .acquire_lease(&run_id, "b", TTL)
        .await
        .unwrap_err();
    assert!(
        matches!(err, StoreError::LeaseHeld { ref owner, .. } if owner == "a"),
        "{err}"
    );
    assert_eq!(driving.await.unwrap().unwrap(), RunState::Success);
}

#[tokio::test]
async fn finished_runs_release_their_lease() {
    let env = Env::new();
    let a = env.scheduler("a", TTL);
    let (run_id, state) = a.trigger(&env.one_task("done", "")).await.unwrap();
    assert_eq!(state, RunState::Success);
    // Nobody has to wait out the TTL.
    env.store().acquire_lease(&run_id, "b", TTL).await.unwrap();
}

#[tokio::test]
async fn refusing_a_run_releases_its_lease() {
    let env = Env::new();
    let run_id = env.sched.create_run(&env.one_task("x", "")).await.unwrap();
    // A binary without the `fake` runner refuses the run...
    let bare = Scheduler::new(
        env.store().clone(),
        Arc::new(sewers_core::RunnerRegistry::new()),
        "/logs",
    )
    .with_owner("bare");
    assert!(bare.drive(&run_id).await.is_err());
    // ...without leaving it leased.
    env.store().acquire_lease(&run_id, "b", TTL).await.unwrap();
}

#[tokio::test]
async fn a_dead_schedulers_run_is_taken_over_after_its_lease_expires() {
    let env = Env::new();
    let dag = env.dag(&format!(
        "name: orphan\ndefaults: {{ retries: 1 }}\ntasks:\n{}",
        task("t", &[], "")
    ));
    let run_id = env.sched.create_run(&dag).await.unwrap();
    // A scheduler that died mid-attempt, holding a short lease.
    env.store()
        .acquire_lease(&run_id, "dead", Duration::from_millis(300))
        .await
        .unwrap();
    let mut queued = TaskInstance::new("t");
    queued.state = TaskState::Queued;
    let mut running = queued.clone();
    running.state = TaskState::Running;
    running.try_number = 1;
    env.store()
        .commit_batch(&run_id, vec![(TaskState::Pending, queued)])
        .await
        .unwrap();
    env.store()
        .commit_batch(&run_id, vec![(TaskState::Queued, running)])
        .await
        .unwrap();

    let b = env.scheduler("b", TTL);
    let err = b.drive(&run_id).await.unwrap_err();
    assert!(
        matches!(err, SchedulerError::RunLeased { ref owner, .. } if owner == "dead"),
        "{err}"
    );
    assert_eq!(
        env.state_of(&run_id, "t").await,
        (TaskState::Running, 1),
        "untouched"
    );

    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(b.drive(&run_id).await.unwrap(), RunState::Success);
    assert_eq!(env.state_of(&run_id, "t").await, (TaskState::Success, 2));
}

#[tokio::test]
async fn losing_the_lease_stops_the_driver_and_cancels_attempts() {
    let env = Env::new();
    let store = Stealable::new(env.store().clone());
    let a = Scheduler::new(store.clone(), env.registry.clone(), "/logs")
        .with_owner("a")
        .with_lease_ttl(Duration::from_millis(150));
    let run_id = a
        .create_run(&env.one_task("stolen", "sleep_ms: 5000"))
        .await
        .unwrap();

    let driving = tokio::spawn({
        let run_id = run_id.clone();
        async move { a.drive(&run_id).await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(env.starts("t"), 1, "attempt started");
    store.steal();

    let err = tokio::time::timeout(Duration::from_secs(2), driving)
        .await
        .expect("driver kept going after losing its lease")
        .unwrap()
        .unwrap_err();
    assert!(
        matches!(err, SchedulerError::LeaseLost { ref owner, .. } if owner == "thief"),
        "{err}"
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !env.probe.journal().contains(&Entry::End("t".into())),
        "the in-flight attempt should have been cancelled: {:?}",
        env.probe.journal()
    );
    // Nothing more was written after the lease was lost.
    assert_eq!(env.state_of(&run_id, "t").await, (TaskState::Running, 1));
}

/// The A-B-A race fencing exists for: A's lease lapses while A keeps
/// running, B takes over and restarts the task (running again, attempt 2),
/// then A's attempt 1 finishes. A state-only check would let A write
/// "running -> success" over B's live attempt.
#[tokio::test]
async fn a_zombie_scheduler_cannot_overwrite_the_new_owners_attempt() {
    let env = Env::new();
    let store = Stealable::new(env.store().clone());
    let a = Scheduler::new(store.clone(), env.registry.clone(), "/logs")
        .with_owner("a")
        .with_lease_ttl(Duration::from_millis(200));
    let dag = env.dag(&format!(
        "name: aba\ndefaults: {{ retries: 1 }}\ntasks:\n{}",
        task("t", &[], "sleep_ms: 600")
    ));
    let run_id = a.create_run(&dag).await.unwrap();
    let zombie = tokio::spawn({
        let run_id = run_id.clone();
        async move { a.drive(&run_id).await }
    });

    tokio::time::sleep(Duration::from_millis(100)).await;
    store.fail_renewals(); // `a` carries on; its lease lapses at ~300ms.
    tokio::time::sleep(Duration::from_millis(300)).await;

    let b = env.scheduler("b", TTL);
    let heir = tokio::spawn({
        let run_id = run_id.clone();
        async move { b.drive(&run_id).await }
    });

    let zombie = zombie.await.unwrap();
    assert!(
        matches!(zombie, Err(SchedulerError::LeaseLost { .. })),
        "the zombie's late write must be refused: {zombie:?}"
    );
    assert_eq!(heir.await.unwrap().unwrap(), RunState::Success);
    // B's attempt 2 is the one on record.
    assert_eq!(env.state_of(&run_id, "t").await, (TaskState::Success, 2));
}

#[tokio::test]
async fn scheduled_run_ids_are_deterministic() {
    let env = Env::new();
    let dag = env.one_task("cron", "");
    let tick: chrono::DateTime<chrono::Utc> = "2026-09-24T12:00:00Z".parse().unwrap();
    let a = env.scheduler("a", TTL);
    let b = env.scheduler("b", TTL);
    let run_id = a.create_run_at(&dag, tick).await.unwrap();
    assert_eq!(run_id, "cron__20260924T120000Z");
    let err = b.create_run_at(&dag, tick).await.unwrap_err();
    assert!(
        matches!(err, SchedulerError::Store(StoreError::DuplicateRun(ref id)) if *id == run_id),
        "{err}"
    );
}

#[test]
fn schedulers_get_distinct_default_owners() {
    let env = Env::new();
    let a = Scheduler::new(env.store().clone(), env.registry.clone(), "/logs");
    let b = Scheduler::new(env.store().clone(), env.registry.clone(), "/logs");
    assert_ne!(a.owner(), b.owner());
    assert!(!a.owner().is_empty());
    assert_eq!(a.lease_ttl(), Duration::from_secs(30));
}

/// Delegates to a real store, but once `steal()` is called every lease
/// request fails as if another scheduler (`thief`) had taken the run.
/// With `fail_renewals()`, lease requests fail with a transient backend
/// error instead: the scheduler keeps going, unaware its lease is lapsing.
#[derive(Clone)]
struct Stealable {
    inner: MemoryStore,
    stolen: Arc<AtomicBool>,
    renewals_fail: Arc<AtomicBool>,
}

impl Stealable {
    fn new(inner: MemoryStore) -> Self {
        Self {
            inner,
            stolen: Arc::new(AtomicBool::new(false)),
            renewals_fail: Arc::new(AtomicBool::new(false)),
        }
    }

    fn steal(&self) {
        self.stolen.store(true, Ordering::SeqCst);
    }

    fn fail_renewals(&self) {
        self.renewals_fail.store(true, Ordering::SeqCst);
    }
}

impl MetadataStore for Stealable {
    async fn create_run_with(&self, run: NewRun<'_>) -> Result<RunRecord, StoreError> {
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
        self.inner.pending_commands(run_id).await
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
    async fn prune_notification_claims(
        &self,
        before: chrono::DateTime<chrono::Utc>,
    ) -> Result<u64, StoreError> {
        self.inner.prune_notification_claims(before).await
    }
    async fn list_dags(&self) -> Result<Vec<DagRecord>, StoreError> {
        self.inner.list_dags().await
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
