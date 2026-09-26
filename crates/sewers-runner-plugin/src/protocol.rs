//! The plugin protocol, version 1.
//!
//! A plugin is an executable named `sewers-runner-<type>`; tasks use it
//! with `type: <type>`. The scheduler calls it with one subcommand per
//! operation, a JSON request on stdin, and reads a JSON answer from the
//! last line of stdout:
//!
//! | Call | Request | Answer |
//! |---|---|---|
//! | `describe` | none | [`Describe`] |
//! | `prepare` | [`PrepareRequest`] | [`PrepareResponse`] |
//! | `run` | [`Attempt`] | [`RunResult`]; stderr is the attempt's log |
//! | `cancel` | [`Attempt`] | nothing (exit 0 when stopped) |
//!
//! `prepare` validates and normalises a task's `run:` settings when its DAG
//! is loaded. `run` executes one attempt and exits when it has finished.
//! `cancel` stops an attempt a user cancelled or that timed out.
//!
//! A plugin that `describe`s itself with `reattach: true` runs attempts
//! somewhere that outlives the scheduler (a cluster, a batch service). Its
//! `run` must then be *idempotent*: name the remote work after
//! [`AttemptContext::attempt_id`], and when it already exists attach to it
//! (and write its whole log to stderr again) instead of starting another.
//! The scheduler kills a `run` process it no longer needs (it is shutting
//! down, or lost the run to another scheduler); that must leave the remote
//! work running, for the next scheduler to attach to. Only `cancel` stops
//! it.

use std::collections::BTreeMap;
use std::path::PathBuf;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sewers_core::{FailureKind, RunConfig, TaskContext, TaskOutcome};

/// The protocol version this crate speaks.
pub const PROTOCOL: u32 = 1;

/// What a plugin says about itself.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Describe {
    /// Must be [`PROTOCOL`].
    pub protocol: u32,
    /// Whether attempts outlive the scheduler and `run` attaches to them.
    #[serde(default)]
    pub reattach: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PrepareRequest {
    /// The task's `run:` block without `type`.
    pub config: RunConfig,
    /// The DAG file's directory, to resolve relative paths against.
    pub base_dir: PathBuf,
}

/// Either the normalised config or why it is invalid.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum PrepareResponse {
    Config { config: RunConfig },
    Error { error: String },
}

/// One attempt of a task: what `run` and `cancel` receive.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Attempt {
    pub config: RunConfig,
    pub context: AttemptContext,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AttemptContext {
    pub run_id: String,
    pub task_id: String,
    pub try_number: u32,
    /// Stable across schedulers; a valid DNS label. Name remote work after it.
    pub attempt_id: String,
    pub logical_time: DateTime<Utc>,
    pub started_at: DateTime<Utc>,
    /// The scheduler cancels the attempt when it runs out; a plugin may
    /// also pass it on (e.g. as a Job's deadline).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_secs: Option<u64>,
    /// `SEWERS_*` variables every task gets (run, task, try, logical time,
    /// partition); pass them on to the task.
    pub env: BTreeMap<String, String>,
}

impl Attempt {
    pub fn new(config: &RunConfig, ctx: &TaskContext) -> Self {
        Self {
            config: config.clone(),
            context: AttemptContext {
                run_id: ctx.run_id.clone(),
                task_id: ctx.task_id.clone(),
                try_number: ctx.try_number,
                attempt_id: ctx.attempt_id(),
                logical_time: ctx.logical_time,
                started_at: ctx.started_at,
                timeout_secs: ctx.timeout.map(|t| t.as_secs()),
                env: ctx
                    .env()
                    .into_iter()
                    .map(|(k, v)| (k.to_owned(), v))
                    .collect(),
            },
        }
    }
}

/// How an attempt ended.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum RunResult {
    Success,
    Failed {
        /// `user`, `external`, `timeout`, `task` or `unknown` (the default):
        /// decides whether it is retried.
        #[serde(default)]
        kind: FailureKind,
        reason: String,
    },
}

impl From<RunResult> for TaskOutcome {
    fn from(r: RunResult) -> Self {
        match r {
            RunResult::Success => TaskOutcome::Success,
            RunResult::Failed { kind, reason } => TaskOutcome::failed_as(kind, reason),
        }
    }
}

/// Writes `value` as one line of JSON to stdout: a plugin's answer.
pub fn answer<T: Serialize>(value: &T) {
    println!(
        "{}",
        serde_json::to_string(value).expect("protocol types serialise")
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn results_read_as_the_protocol_writes_them() {
        let ok: RunResult = serde_json::from_str(r#"{"outcome":"success"}"#).unwrap();
        assert_eq!(TaskOutcome::from(ok), TaskOutcome::Success);
        let failed: RunResult =
            serde_json::from_str(r#"{"outcome":"failed","kind":"external","reason":"503"}"#)
                .unwrap();
        assert_eq!(
            TaskOutcome::from(failed),
            TaskOutcome::failed_as(FailureKind::External, "503")
        );
        let unknown: RunResult =
            serde_json::from_str(r#"{"outcome":"failed","reason":"?"}"#).unwrap();
        assert!(matches!(
            unknown,
            RunResult::Failed {
                kind: FailureKind::Unknown,
                ..
            }
        ));
        let r: PrepareResponse = serde_json::from_str(r#"{"error":"no image"}"#).unwrap();
        assert_eq!(
            r,
            PrepareResponse::Error {
                error: "no image".into()
            }
        );
        let d: Describe = serde_json::from_str(r#"{"protocol":1}"#).unwrap();
        assert!(!d.reattach);
    }
}
