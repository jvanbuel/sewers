//! An in-memory [`MetadataStore`] for tests and embedding.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};

use chrono::Utc;

use crate::dag::DagSpec;
use crate::state::{RunState, TaskState};
use crate::store::{
    DagRecord, Fence, Lease, MetadataStore, NewRun, RunPage, RunQuery, RunRecord, StoreError,
    TaskInstance, lease_expiry,
};

/// Non-durable [`MetadataStore`]; clones share the same data.
#[derive(Clone, Default)]
pub struct MemoryStore {
    inner: Arc<Mutex<Inner>>,
}

#[derive(Default)]
struct Inner {
    runs: BTreeMap<String, RunRecord>,
    tasks: BTreeMap<String, BTreeMap<String, TaskInstance>>,
    /// Snapshots by hash.
    dags: HashMap<String, DagSpec>,
    registry: BTreeMap<String, DagRecord>,
    active: BTreeSet<String>,
    leases: HashMap<String, Lease>,
    /// Last fencing token handed out per run; survives release.
    last_token: HashMap<String, u64>,
}

impl Inner {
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

    async fn commit_batch_fenced(
        &self,
        run_id: &str,
        fence: Option<&Fence>,
        writes: Vec<(TaskState, TaskInstance)>,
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
            .get_mut(run_id)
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
        for (_, ti) in writes {
            tasks.insert(ti.task_id.clone(), ti);
        }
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
        } else {
            db.active.insert(run_id.to_owned());
        }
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

    async fn query_runs(&self, query: RunQuery) -> Result<RunPage, StoreError> {
        let db = self.lock();
        let mut runs: Vec<RunRecord> = db
            .runs
            .values()
            .filter(|r| query.matches(r))
            .filter(|r| query.after.as_ref().is_none_or(|c| c.precedes(r)))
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
        if dag.paused {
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
        Ok(started)
    }

    async fn register_dag(&self, dag: &DagSpec, owner: &str) -> Result<DagRecord, StoreError> {
        let mut db = self.lock();
        let hash = crate::store::dag_hash(dag);
        db.dags.entry(hash.clone()).or_insert_with(|| dag.clone());
        let record =
            DagRecord::registered(dag, hash, owner, Utc::now(), db.registry.get(&dag.name));
        db.registry.insert(dag.name.clone(), record.clone());
        Ok(record)
    }

    async fn get_dag(&self, name: &str) -> Result<Option<DagRecord>, StoreError> {
        Ok(self.lock().registry.get(name).cloned())
    }

    async fn list_dags(&self) -> Result<Vec<DagRecord>, StoreError> {
        Ok(self.lock().registry.values().cloned().collect())
    }

    async fn set_dag_paused(&self, name: &str, paused: bool) -> Result<DagRecord, StoreError> {
        let mut db = self.lock();
        let record = db
            .registry
            .get_mut(name)
            .ok_or_else(|| StoreError::UnknownDag(name.to_owned()))?;
        record.paused = paused;
        Ok(record.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn passes_the_store_conformance_suite() {
        crate::conformance::run_all(|| async { MemoryStore::new() }).await;
    }
}
