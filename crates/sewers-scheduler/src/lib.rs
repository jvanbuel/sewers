//! The sewers run loop and cron daemon, independent of storage backend and
//! task runners: bring any [`MetadataStore`] and a [`RunnerRegistry`].
//!
//! [`MetadataStore`]: sewers_core::MetadataStore
//! [`RunnerRegistry`]: sewers_core::RunnerRegistry

mod daemon;
mod error;
mod scheduler;
mod ship;

pub use daemon::Daemon;
pub use error::SchedulerError;
pub use scheduler::{RunReport, RunStats, Scheduler};
