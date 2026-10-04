//! The sewers run loop and cron daemon, independent of storage backend and
//! task runners: bring any [`MetadataStore`] and a [`RunnerRegistry`].
//!
//! [`MetadataStore`]: sewers_core::MetadataStore
//! [`RunnerRegistry`]: sewers_core::RunnerRegistry

mod assets;
mod daemon;
mod error;
mod identity;
mod scheduler;
mod ship;

pub use assets::{Evaluation, PartitionStatus};
pub use daemon::{Daemon, MAX_CATCHUP_TICKS};
pub use error::SchedulerError;
pub use identity::{published_identity_keys, rotate_identity_key};
pub use scheduler::{
    Backfill, BackfillRequest, BackfillSkip, RunReport, RunStats, Scheduler,
    scheduled_partition_run_id,
};
