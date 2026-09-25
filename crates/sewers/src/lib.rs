//! sewers: an Airflow-inspired DAG scheduler built as an async, event-driven
//! state machine.
//!
//! This crate re-exports the workspace crates and ships the `sewers` CLI:
//!
//! * [`sewers_core`]: DAG model, state machine, trigger rules, and the
//!   [`MetadataStore`] / [`TaskRunner`] traits.
//! * [`sewers_scheduler`]: the run loop ([`Scheduler`]) and cron [`Daemon`].
//! * [`sewers_store_redb`]: the embedded [`RedbStore`].
//! * `sewers_store_postgres` (feature `postgres`, on by default): `PgStore`.
//! * `sewers_runner_process` / `sewers_runner_wasm` (features `process`,
//!   `wasm`, both on by default): the built-in task runners.
//!
//! [`default_runners`] is the one place those features are read.

use std::path::PathBuf;

pub use sewers_core::*;
pub use sewers_logs::{LocalLogs, ObjectStoreLogs};
pub use sewers_scheduler::{
    Backfill, BackfillSkip, Daemon, Evaluation, PartitionStatus, RunReport, RunStats, Scheduler,
    SchedulerError,
};
pub use sewers_store_redb::RedbStore;

#[cfg(feature = "postgres")]
pub use sewers_store_postgres::PgStore;

#[cfg(feature = "process")]
pub use sewers_runner_process::{ProcessConfig, ProcessRunner};
#[cfg(feature = "wasm")]
pub use sewers_runner_wasm::{WasmConfig, WasmError, WasmOptions, WasmRunner};

#[derive(Debug, Clone, Default)]
pub struct DefaultRunnerOptions {
    /// Cache compiled Wasm here across restarts (ignored without `wasm`).
    pub wasm_cache_dir: Option<PathBuf>,
}

#[derive(Debug, thiserror::Error)]
pub enum RunnerSetupError {
    #[cfg(feature = "wasm")]
    #[error("cannot start the wasm runner: {0}")]
    Wasm(#[from] WasmError),
}

/// A registry with every runner compiled into this build: always `empty`,
/// plus `process` and `wasm` when their features are enabled.
pub fn default_runners(options: DefaultRunnerOptions) -> Result<RunnerRegistry, RunnerSetupError> {
    #[cfg(not(feature = "wasm"))]
    let _ = options;
    #[allow(unused_mut)]
    let mut registry = RunnerRegistry::new();
    #[cfg(feature = "process")]
    registry.register(ProcessRunner);
    #[cfg(feature = "wasm")]
    registry.register(WasmRunner::with_options(WasmOptions {
        cache_dir: options.wasm_cache_dir,
    })?);
    Ok(registry)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registers_every_compiled_in_runner() {
        let registry = default_runners(DefaultRunnerOptions::default()).unwrap();
        let mut expected = vec!["empty"];
        if cfg!(feature = "process") {
            expected.push("process");
        }
        if cfg!(feature = "wasm") {
            expected.push("wasm");
        }
        assert_eq!(registry.kinds(), expected);
    }

    #[cfg(feature = "wasm")]
    #[test]
    fn passes_the_wasm_cache_dir_through() {
        let dir = tempfile::tempdir().unwrap();
        let cache = dir.path().join("cache");
        default_runners(DefaultRunnerOptions {
            wasm_cache_dir: Some(cache.clone()),
        })
        .unwrap();
        assert!(cache.is_dir(), "wasm runner did not set up its cache dir");
    }
}
