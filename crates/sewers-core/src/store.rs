//! Persisted records and the storage contract.
//!
//! The scheduler commits every state change through [`MetadataStore`]
//! *before* acting on it (a task is marked `running` before its runner is
//! invoked), so after a crash the store is an accurate record of what may
//! have started and a run can be resumed deterministically.

use std::collections::BTreeMap;
use std::future::Future;
use std::path::PathBuf;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::dag::DagSpec;
use crate::state::{RunState, TaskState};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunRecord {
    pub run_id: String,
    pub dag_name: String,
    /// Content hash of the DAG snapshot this run executes (see
    /// [`MetadataStore::dag_snapshot`]), so a run can be resumed even if the
    /// YAML on disk has since changed. Identical definitions share a snapshot.
    pub dag_hash: String,
    pub state: RunState,
    pub created_at: DateTime<Utc>,
    pub ended_at: Option<DateTime<Utc>>,
}

impl RunRecord {
    /// A fresh `running` record for a new run of `dag`.
    pub fn new(run_id: impl Into<String>, dag: &DagSpec) -> Self {
        Self {
            run_id: run_id.into(),
            dag_name: dag.name.clone(),
            dag_hash: dag_hash(dag),
            state: RunState::Running,
            created_at: Utc::now(),
            ended_at: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskInstance {
    pub task_id: String,
    pub state: TaskState,
    /// Number of attempts started so far (1-based once running).
    pub try_number: u32,
    pub started_at: Option<DateTime<Utc>>,
    pub ended_at: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
    pub log_path: Option<PathBuf>,
}

impl TaskInstance {
    pub fn new(task_id: impl Into<String>) -> Self {
        Self {
            task_id: task_id.into(),
            state: TaskState::Pending,
            try_number: 0,
            started_at: None,
            ended_at: None,
            last_error: None,
            log_path: None,
        }
    }
}

/// A scheduler's exclusive, expiring claim on driving one run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lease {
    pub run_id: String,
    pub owner: String,
    /// By the store's clock; the lease must be renewed before this.
    pub expires_at: DateTime<Utc>,
}

/// `now + ttl`, saturating instead of overflowing for absurd TTLs.
pub fn lease_expiry(now: DateTime<Utc>, ttl: Duration) -> DateTime<Utc> {
    chrono::TimeDelta::from_std(ttl)
        .ok()
        .and_then(|ttl| now.checked_add_signed(ttl))
        .unwrap_or(DateTime::<Utc>::MAX_UTC)
}

/// Stable content hash of a DAG definition (SHA-256 of its JSON form).
pub fn dag_hash(spec: &DagSpec) -> String {
    use sha2::{Digest, Sha256};
    // Field order is fixed by the struct definitions, and maps (task env,
    // runner configs) are ordered, so the JSON form is canonical. Enabling
    // serde_json's `preserve_order` feature would break this.
    let json = serde_json::to_vec(spec).expect("DagSpec always serialises");
    Sha256::digest(&json)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum StoreError {
    #[error("run `{0}` not found")]
    UnknownRun(String),
    #[error("run `{0}` already exists")]
    DuplicateRun(String),
    #[error("task `{task}` not found in run `{run}`")]
    UnknownTask { run: String, task: String },
    #[error("task `{task}` in run `{run}` is {actual}, expected {expected}")]
    Conflict {
        run: String,
        task: String,
        expected: TaskState,
        actual: TaskState,
    },
    #[error("run `{run}` is being driven by `{owner}` (lease until {expires_at})")]
    LeaseHeld {
        run: String,
        owner: String,
        expires_at: DateTime<Utc>,
    },
    #[error("corrupt record: {0}")]
    Corrupt(String),
    /// Backend-specific failure (I/O, connection, ...).
    #[error("storage backend error: {0}")]
    Backend(Box<dyn std::error::Error + Send + Sync>),
}

impl StoreError {
    pub fn backend(e: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self::Backend(Box::new(e))
    }
}

/// Durable run metadata. Implementations must make every method atomic.
///
/// `sewers_core::conformance` (feature `testing`) is the executable version
/// of this contract; every implementation should run it.
pub trait MetadataStore: Clone + Send + Sync + 'static {
    /// Records a new `running` run of `dag` with a `pending` instance per
    /// task, storing the DAG snapshot unless an identical one exists.
    fn create_run(
        &self,
        run_id: &str,
        dag: &DagSpec,
    ) -> impl Future<Output = Result<RunRecord, StoreError>> + Send;

    fn get_run(
        &self,
        run_id: &str,
    ) -> impl Future<Output = Result<Option<RunRecord>, StoreError>> + Send;

    /// All runs, oldest first.
    fn list_runs(&self) -> impl Future<Output = Result<Vec<RunRecord>, StoreError>> + Send;

    /// Runs not yet in a terminal state, oldest first. Must not scan
    /// finished runs.
    fn active_runs(&self) -> impl Future<Output = Result<Vec<RunRecord>, StoreError>> + Send;

    fn dag_snapshot(
        &self,
        hash: &str,
    ) -> impl Future<Output = Result<Option<DagSpec>, StoreError>> + Send;

    /// Task instances of a run, keyed by task id.
    fn task_instances(
        &self,
        run_id: &str,
    ) -> impl Future<Output = Result<BTreeMap<String, TaskInstance>, StoreError>> + Send;

    /// Writes several task instances in one transaction. Each write names
    /// the state it expects to replace; on any mismatch
    /// ([`StoreError::Conflict`]) or unknown task nothing is written.
    fn commit_batch(
        &self,
        run_id: &str,
        writes: Vec<(TaskState, TaskInstance)>,
    ) -> impl Future<Output = Result<(), StoreError>> + Send;

    /// Sets a run's state (stamping `ended_at` for terminal states) and
    /// keeps the active-run index in sync.
    fn set_run_state(
        &self,
        run_id: &str,
        state: RunState,
    ) -> impl Future<Output = Result<RunRecord, StoreError>> + Send;

    /// Claims `run_id` for `owner` until `ttl` from now, by the store's own
    /// clock (so scheduler hosts' clocks don't have to agree). Succeeds when
    /// the run is unclaimed, its lease has expired, or `owner` already holds
    /// it (which is how a lease is renewed); otherwise fails with
    /// [`StoreError::LeaseHeld`] naming the current holder.
    fn acquire_lease(
        &self,
        run_id: &str,
        owner: &str,
        ttl: Duration,
    ) -> impl Future<Output = Result<Lease, StoreError>> + Send;

    /// Gives up `owner`'s lease on `run_id`. A no-op if `owner` doesn't hold it.
    fn release_lease(
        &self,
        run_id: &str,
        owner: &str,
    ) -> impl Future<Output = Result<(), StoreError>> + Send;
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;

    use super::*;

    #[test]
    fn backend_errors_are_reported_once() {
        let err = StoreError::backend(std::io::Error::other("disk on fire"));
        assert_eq!(err.to_string(), "storage backend error: disk on fire");
        // Error-chain printers (anyhow's `{:#}`) append `source()`; the
        // message already includes it, so there must be none.
        assert!(err.source().is_none());
    }
}
