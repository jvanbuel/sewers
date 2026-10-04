use chrono::{DateTime, Utc};
use sewers_core::{DagError, PartitionError, StoreError, TaskState};

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SchedulerError {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Dag(#[from] DagError),
    #[error("run `{0}` not found")]
    UnknownRun(String),
    #[error("DAG snapshot {hash} for run `{run}` is missing")]
    SnapshotMissing { run: String, hash: String },
    #[error("illegal transition for task `{task}` in run `{run}`: {from} -> {to}")]
    IllegalTransition {
        run: String,
        task: String,
        from: TaskState,
        to: TaskState,
    },
    #[error("run `{0}` stalled: no task running or awaiting retry")]
    Stalled(String),
    #[error("run `{run}` is being driven by `{owner}` (lease until {expires_at})")]
    RunLeased {
        run: String,
        owner: String,
        expires_at: DateTime<Utc>,
    },
    #[error("lost the lease on run `{run}` to `{owner}`; stopped driving it")]
    LeaseLost { run: String, owner: String },
    #[error("run `{0}` is queued; a daemon starts it when its DAG has a free slot")]
    RunQueued(String),
    #[error("DAG `{0}` is defined more than once")]
    DuplicateDag(String),
    #[error(transparent)]
    Partition(#[from] PartitionError),
    #[error("DAG `{0}` is not partitioned")]
    NotPartitioned(String),
    #[error("DAG `{0}` is partitioned: its runs need a partition")]
    PartitionRequired(String),
    #[error("DAG `{0}` has no outputs, so no partition can be missing")]
    NoOutputs(String),
    #[error("DAG `{0}` is not scheduled by assets")]
    NotAssetScheduled(String),
    #[error(transparent)]
    Params(#[from] sewers_core::params::ParamError),
    #[error("cannot issue tasks' tokens: {0}")]
    Identity(String),
}

impl From<sewers_core::ops::OpsError> for SchedulerError {
    fn from(e: sewers_core::ops::OpsError) -> Self {
        use sewers_core::ops::OpsError as E;
        match e {
            E::Store(e) => Self::Store(e),
            E::Partition(e) => Self::Partition(e),
            E::NotPartitioned(dag) => Self::NotPartitioned(dag),
            E::PartitionRequired(dag) => Self::PartitionRequired(dag),
            E::NoOutputs(dag) => Self::NoOutputs(dag),
            E::Params(e) => Self::Params(e),
        }
    }
}
