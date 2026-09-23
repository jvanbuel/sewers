//! sewers: an Airflow-inspired DAG scheduler built as an async, event-driven
//! state machine.
//!
//! * [`dag`]: YAML definitions validated into a `petgraph` DAG.
//! * [`state`]: explicit task/run state machines.
//! * [`trigger`]: Airflow-style trigger rules.
//! * [`store`]: durable, transactional metadata in `redb`.
//! * [`runner`]: process and (feature `wasm`) wasmtime task runners.
//! * [`scheduler`]: the tokio event loop tying them together.
//! * [`daemon`]: cron-scheduled runs for long-running deployments.

pub mod daemon;
pub mod dag;
pub mod runner;
pub mod scheduler;
pub mod state;
pub mod store;
pub mod trigger;

pub use dag::{Dag, DagSpec};
pub use scheduler::{RunReport, RunStats, Scheduler};
pub use state::{RunState, TaskState};
pub use store::Store;
