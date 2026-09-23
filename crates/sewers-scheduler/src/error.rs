use sewers_core::{DagError, StoreError, TaskState};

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
    #[error("DAG `{0}` is defined more than once")]
    DuplicateDag(String),
}
