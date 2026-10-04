//! An object-safe view of the [`MetadataStore`] methods the API uses, so
//! handlers aren't generic over the store.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;

use sewers_core::ops::{Backfill, BackfillRequest, OpsError, PartitionStatus};
use sewers_core::{
    AssetRecord, Change, ChangeCursor, CommandRecord, Dag, DagRecord, DagSpec, DagVersion,
    Materialization, MaterializationQuery, MetadataStore, PolicyRule, Pool, PoolStatus, RunCommand,
    RunPage, RunQuery, RunRecord, StoreError, TaskInstance, TaskState, User,
};

pub(crate) type StoreFuture<'a, T> =
    Pin<Box<dyn Future<Output = Result<T, StoreError>> + Send + 'a>>;

pub(crate) type Instances = BTreeMap<String, TaskInstance>;

pub(crate) type OpsFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, OpsError>> + Send + 'a>>;

pub(crate) trait DynStore: Send + Sync + 'static {
    fn list_dags(&self) -> StoreFuture<'_, Vec<DagRecord>>;
    fn get_dag<'a>(&'a self, name: &'a str) -> StoreFuture<'a, Option<DagRecord>>;
    fn dag_snapshot<'a>(&'a self, hash: &'a str) -> StoreFuture<'a, Option<DagSpec>>;
    fn query_runs(&self, query: RunQuery) -> StoreFuture<'_, RunPage>;
    fn get_run<'a>(&'a self, run_id: &'a str) -> StoreFuture<'a, Option<RunRecord>>;
    fn task_instances<'a>(&'a self, run_id: &'a str) -> StoreFuture<'a, Instances>;
    fn task_instances_for<'a>(
        &'a self,
        run_ids: &'a [String],
    ) -> StoreFuture<'a, BTreeMap<String, Instances>>;
    fn changes_since<'a>(
        &'a self,
        after: Option<&'a ChangeCursor>,
        limit: usize,
    ) -> StoreFuture<'a, Vec<Change>>;
    fn change_head(&self) -> StoreFuture<'_, Option<ChangeCursor>>;
    fn wait_for_changes<'a>(&'a self, after: Option<&'a ChangeCursor>) -> StoreFuture<'a, ()>;
    fn list_assets(&self) -> StoreFuture<'_, Vec<AssetRecord>>;
    fn assets<'a>(&'a self, keys: &'a [String]) -> StoreFuture<'a, Vec<AssetRecord>>;
    fn record_external_materialization<'a>(
        &'a self,
        asset: &'a str,
        partition: Option<&'a str>,
        by: &'a str,
    ) -> StoreFuture<'a, Materialization>;
    fn set_dag_paused<'a>(&'a self, name: &'a str, paused: bool) -> StoreFuture<'a, DagRecord>;
    fn set_dag_archived<'a>(&'a self, name: &'a str, archived: bool) -> StoreFuture<'a, DagRecord>;
    fn purge_dag<'a>(&'a self, name: &'a str) -> StoreFuture<'a, sewers_core::PurgeReport>;
    fn register_dag<'a>(&'a self, dag: &'a DagSpec, owner: &'a str) -> StoreFuture<'a, DagRecord>;
    fn dag_versions<'a>(&'a self, name: &'a str, limit: usize) -> StoreFuture<'a, Vec<DagVersion>>;
    fn push_command<'a>(
        &'a self,
        run_id: &'a str,
        command: RunCommand,
        by: &'a str,
    ) -> StoreFuture<'a, CommandRecord>;
    fn clear_tasks<'a>(
        &'a self,
        run_id: &'a str,
        tasks: &'a [String],
    ) -> StoreFuture<'a, RunRecord>;
    fn mark_tasks<'a>(
        &'a self,
        run_id: &'a str,
        tasks: &'a [String],
        state: TaskState,
    ) -> StoreFuture<'a, RunRecord>;
    fn materializations(
        &self,
        query: MaterializationQuery,
    ) -> StoreFuture<'_, Vec<Materialization>>;
    fn partition_status<'a>(
        &'a self,
        asset: &'a str,
        partition: Option<&'a str>,
    ) -> StoreFuture<'a, PartitionStatus>;
    fn queue_manual_run<'a>(
        &'a self,
        dag: &'a Dag,
        partition: Option<&'a str>,
        params: &'a BTreeMap<String, String>,
    ) -> OpsFuture<'a, RunRecord>;
    fn backfill<'a>(
        &'a self,
        dag: &'a Dag,
        request: &'a BackfillRequest,
    ) -> OpsFuture<'a, Backfill>;
    fn get_backfill<'a>(&'a self, id: &'a str) -> StoreFuture<'a, Option<Backfill>>;
    fn list_backfills<'a>(
        &'a self,
        dag: Option<&'a str>,
        limit: usize,
    ) -> StoreFuture<'a, Vec<Backfill>>;
    fn create_user<'a>(&'a self, user: &'a User) -> StoreFuture<'a, ()>;
    fn delete_user<'a>(&'a self, name: &'a str) -> StoreFuture<'a, bool>;
    fn list_users(&self) -> StoreFuture<'_, Vec<User>>;
    fn user_by_token_hash<'a>(&'a self, hash: &'a str) -> StoreFuture<'a, Option<User>>;
    fn policy_rules(&self) -> StoreFuture<'_, Vec<PolicyRule>>;
    fn add_policy_rule<'a>(&'a self, rule: &'a PolicyRule) -> StoreFuture<'a, bool>;
    fn remove_policy_rule<'a>(&'a self, rule: &'a PolicyRule) -> StoreFuture<'a, bool>;
    #[cfg(feature = "sso")]
    fn revoke_sessions<'a>(
        &'a self,
        key: &'a str,
        at: chrono::DateTime<chrono::Utc>,
        until: chrono::DateTime<chrono::Utc>,
    ) -> StoreFuture<'a, ()>;
    fn session_revocations(&self) -> StoreFuture<'_, Vec<sewers_core::SessionRevocation>>;
    fn session_secret(&self, fresh: [u8; 32]) -> StoreFuture<'_, [u8; 32]>;
    fn identity_keys(&self) -> StoreFuture<'_, Vec<sewers_core::IdentityKey>>;
    fn issued_tokens<'a>(
        &'a self,
        run_id: &'a str,
    ) -> StoreFuture<'a, Vec<sewers_core::IssuedToken>>;
    fn set_pool<'a>(&'a self, pool: &'a Pool) -> StoreFuture<'a, ()>;
    fn delete_pool<'a>(&'a self, name: &'a str) -> StoreFuture<'a, bool>;
    fn pools(&self) -> StoreFuture<'_, Vec<PoolStatus>>;
}

impl<S: MetadataStore> DynStore for S {
    fn list_dags(&self) -> StoreFuture<'_, Vec<DagRecord>> {
        Box::pin(MetadataStore::list_dags(self))
    }
    fn get_dag<'a>(&'a self, name: &'a str) -> StoreFuture<'a, Option<DagRecord>> {
        Box::pin(MetadataStore::get_dag(self, name))
    }
    fn dag_snapshot<'a>(&'a self, hash: &'a str) -> StoreFuture<'a, Option<DagSpec>> {
        Box::pin(MetadataStore::dag_snapshot(self, hash))
    }
    fn query_runs(&self, query: RunQuery) -> StoreFuture<'_, RunPage> {
        Box::pin(MetadataStore::query_runs(self, query))
    }
    fn get_run<'a>(&'a self, run_id: &'a str) -> StoreFuture<'a, Option<RunRecord>> {
        Box::pin(MetadataStore::get_run(self, run_id))
    }
    fn task_instances<'a>(&'a self, run_id: &'a str) -> StoreFuture<'a, Instances> {
        Box::pin(MetadataStore::task_instances(self, run_id))
    }
    fn task_instances_for<'a>(
        &'a self,
        run_ids: &'a [String],
    ) -> StoreFuture<'a, BTreeMap<String, Instances>> {
        Box::pin(MetadataStore::task_instances_for(self, run_ids))
    }
    fn changes_since<'a>(
        &'a self,
        after: Option<&'a ChangeCursor>,
        limit: usize,
    ) -> StoreFuture<'a, Vec<Change>> {
        Box::pin(MetadataStore::changes_since(self, after, limit))
    }
    fn change_head(&self) -> StoreFuture<'_, Option<ChangeCursor>> {
        Box::pin(MetadataStore::change_head(self))
    }
    fn wait_for_changes<'a>(&'a self, after: Option<&'a ChangeCursor>) -> StoreFuture<'a, ()> {
        Box::pin(MetadataStore::wait_for_changes(self, after))
    }
    fn list_assets(&self) -> StoreFuture<'_, Vec<AssetRecord>> {
        Box::pin(MetadataStore::list_assets(self))
    }
    fn assets<'a>(&'a self, keys: &'a [String]) -> StoreFuture<'a, Vec<AssetRecord>> {
        Box::pin(MetadataStore::assets(self, keys))
    }
    fn record_external_materialization<'a>(
        &'a self,
        asset: &'a str,
        partition: Option<&'a str>,
        by: &'a str,
    ) -> StoreFuture<'a, Materialization> {
        Box::pin(MetadataStore::record_external_materialization(
            self, asset, partition, by,
        ))
    }
    fn register_dag<'a>(&'a self, dag: &'a DagSpec, owner: &'a str) -> StoreFuture<'a, DagRecord> {
        Box::pin(MetadataStore::register_dag(self, dag, owner))
    }
    fn dag_versions<'a>(&'a self, name: &'a str, limit: usize) -> StoreFuture<'a, Vec<DagVersion>> {
        Box::pin(MetadataStore::dag_versions(self, name, limit))
    }
    fn set_dag_archived<'a>(&'a self, name: &'a str, archived: bool) -> StoreFuture<'a, DagRecord> {
        Box::pin(MetadataStore::set_dag_archived(self, name, archived))
    }
    fn purge_dag<'a>(&'a self, name: &'a str) -> StoreFuture<'a, sewers_core::PurgeReport> {
        Box::pin(MetadataStore::purge_dag(self, name))
    }
    fn set_dag_paused<'a>(&'a self, name: &'a str, paused: bool) -> StoreFuture<'a, DagRecord> {
        Box::pin(MetadataStore::set_dag_paused(self, name, paused))
    }
    fn push_command<'a>(
        &'a self,
        run_id: &'a str,
        command: RunCommand,
        by: &'a str,
    ) -> StoreFuture<'a, CommandRecord> {
        Box::pin(MetadataStore::push_command(self, run_id, command, by))
    }
    fn clear_tasks<'a>(
        &'a self,
        run_id: &'a str,
        tasks: &'a [String],
    ) -> StoreFuture<'a, RunRecord> {
        Box::pin(MetadataStore::clear_tasks(self, run_id, tasks))
    }
    fn mark_tasks<'a>(
        &'a self,
        run_id: &'a str,
        tasks: &'a [String],
        state: TaskState,
    ) -> StoreFuture<'a, RunRecord> {
        Box::pin(MetadataStore::mark_tasks(self, run_id, tasks, state))
    }
    fn materializations(
        &self,
        query: MaterializationQuery,
    ) -> StoreFuture<'_, Vec<Materialization>> {
        Box::pin(MetadataStore::materializations(self, query))
    }
    fn partition_status<'a>(
        &'a self,
        asset: &'a str,
        partition: Option<&'a str>,
    ) -> StoreFuture<'a, PartitionStatus> {
        Box::pin(sewers_core::ops::partition_status(self, asset, partition))
    }
    fn queue_manual_run<'a>(
        &'a self,
        dag: &'a Dag,
        partition: Option<&'a str>,
        params: &'a BTreeMap<String, String>,
    ) -> OpsFuture<'a, RunRecord> {
        Box::pin(sewers_core::ops::queue_manual_run(
            self, dag, partition, params,
        ))
    }
    fn backfill<'a>(
        &'a self,
        dag: &'a Dag,
        request: &'a BackfillRequest,
    ) -> OpsFuture<'a, Backfill> {
        Box::pin(sewers_core::ops::backfill(self, dag, request))
    }
    fn get_backfill<'a>(&'a self, id: &'a str) -> StoreFuture<'a, Option<Backfill>> {
        Box::pin(MetadataStore::get_backfill(self, id))
    }
    fn list_backfills<'a>(
        &'a self,
        dag: Option<&'a str>,
        limit: usize,
    ) -> StoreFuture<'a, Vec<Backfill>> {
        Box::pin(MetadataStore::list_backfills(self, dag, limit))
    }
    fn create_user<'a>(&'a self, user: &'a User) -> StoreFuture<'a, ()> {
        Box::pin(MetadataStore::create_user(self, user))
    }
    fn delete_user<'a>(&'a self, name: &'a str) -> StoreFuture<'a, bool> {
        Box::pin(MetadataStore::delete_user(self, name))
    }
    fn list_users(&self) -> StoreFuture<'_, Vec<User>> {
        Box::pin(MetadataStore::list_users(self))
    }
    fn user_by_token_hash<'a>(&'a self, hash: &'a str) -> StoreFuture<'a, Option<User>> {
        Box::pin(MetadataStore::user_by_token_hash(self, hash))
    }
    fn policy_rules(&self) -> StoreFuture<'_, Vec<PolicyRule>> {
        Box::pin(MetadataStore::policy_rules(self))
    }
    fn add_policy_rule<'a>(&'a self, rule: &'a PolicyRule) -> StoreFuture<'a, bool> {
        Box::pin(MetadataStore::add_policy_rule(self, rule))
    }
    #[cfg(feature = "sso")]
    fn revoke_sessions<'a>(
        &'a self,
        key: &'a str,
        at: chrono::DateTime<chrono::Utc>,
        until: chrono::DateTime<chrono::Utc>,
    ) -> StoreFuture<'a, ()> {
        Box::pin(MetadataStore::revoke_sessions(self, key, at, until))
    }
    fn session_revocations(&self) -> StoreFuture<'_, Vec<sewers_core::SessionRevocation>> {
        Box::pin(MetadataStore::session_revocations(self))
    }
    fn session_secret(&self, fresh: [u8; 32]) -> StoreFuture<'_, [u8; 32]> {
        Box::pin(MetadataStore::session_secret(self, fresh))
    }
    fn identity_keys(&self) -> StoreFuture<'_, Vec<sewers_core::IdentityKey>> {
        Box::pin(MetadataStore::identity_keys(self))
    }
    fn issued_tokens<'a>(
        &'a self,
        run_id: &'a str,
    ) -> StoreFuture<'a, Vec<sewers_core::IssuedToken>> {
        Box::pin(MetadataStore::issued_tokens(self, run_id))
    }
    fn remove_policy_rule<'a>(&'a self, rule: &'a PolicyRule) -> StoreFuture<'a, bool> {
        Box::pin(MetadataStore::remove_policy_rule(self, rule))
    }
    fn set_pool<'a>(&'a self, pool: &'a Pool) -> StoreFuture<'a, ()> {
        Box::pin(MetadataStore::set_pool(self, pool))
    }
    fn delete_pool<'a>(&'a self, name: &'a str) -> StoreFuture<'a, bool> {
        Box::pin(MetadataStore::delete_pool(self, name))
    }
    fn pools(&self) -> StoreFuture<'_, Vec<PoolStatus>> {
        Box::pin(MetadataStore::pools(self))
    }
}
