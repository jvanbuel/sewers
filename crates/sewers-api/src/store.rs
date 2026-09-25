//! An object-safe view of the [`MetadataStore`] methods the API uses, so
//! handlers aren't generic over the store.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;

use sewers_core::{
    Change, ChangeCursor, DagRecord, DagSpec, MetadataStore, RunPage, RunQuery, RunRecord,
    StoreError, TaskInstance,
};

pub(crate) type StoreFuture<'a, T> =
    Pin<Box<dyn Future<Output = Result<T, StoreError>> + Send + 'a>>;

pub(crate) type Instances = BTreeMap<String, TaskInstance>;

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
}
