//! The plugin protocol, versions 1 and 2.
//!
//! A plugin is an executable named `sewers-runner-<type>`; tasks use it
//! with `type: <type>`. The scheduler calls it with one subcommand per
//! operation, a JSON request on stdin, and reads a JSON answer from the
//! last line of stdout. `describe` says which version it speaks.
//!
//! Version 1: the plugin runs each attempt, one process per attempt.
//!
//! | Call | Request | Answer |
//! |---|---|---|
//! | `describe` | none | [`Describe`] |
//! | `prepare` | [`PrepareRequest`] | [`PrepareResponse`] |
//! | `run` | [`Attempt`] | [`RunResult`]; stderr is the attempt's log |
//! | `cancel` | [`Attempt`] | nothing (exit 0 when stopped) |
//!
//! Version 2: the plugin *submits* attempts and answers questions about
//! them, and the scheduler does the waiting, for all attempts of a plugin
//! in one loop: each poll is one `status` and one `logs` call, however many
//! attempts are running.
//!
//! | Call | Request | Answer |
//! |---|---|---|
//! | `describe` | none | [`Describe`] |
//! | `prepare` | [`PrepareRequest`] | [`PrepareResponse`] |
//! | `submit` | [`Attempt`] | [`SubmitResult`] |
//! | `status` | [`StatusRequest`] | [`StatusResponse`] |
//! | `logs` | [`LogsRequest`] | [`LogsResponse`] |
//! | `cancel` | [`Attempt`] | nothing (exit 0 when stopped) |
//! | `refresh` | [`RefreshRequest`] | nothing (exit 0 when delivered) |
//!
//! `prepare` validates and normalises a task's `run:` settings when its DAG
//! is loaded. `cancel` stops an attempt a user cancelled or that timed out.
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

/// Where a task finds its identity's files.
pub const IDENTITY_DIR: &str = "/sewers/identity";

/// The newest protocol version this crate speaks.
pub const PROTOCOL: u32 = 2;

/// Every version the scheduler can use.
pub const SUPPORTED: &[u32] = &[1, 2];

/// What a plugin says about itself.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Describe {
    /// One of [`SUPPORTED`].
    pub protocol: u32,
    /// Whether attempts outlive the scheduler and `run` (version 1)
    /// attaches to them. Version 2 attempts always do.
    #[serde(default)]
    pub reattach: bool,
    /// How often to poll, in milliseconds (version 2; default 2000).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub poll_ms: Option<u64>,
    /// A JSON Schema of a task's settings (its `run:` block without
    /// `type`), for `sewers schema` and the SDKs. Optional: without one,
    /// the SDKs accept any settings and only `prepare` checks them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema: Option<serde_json::Value>,
    /// Whether it hands attempts their identity (and, version 2, takes
    /// `refresh` calls). Without it, attempts get none.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub identity: bool,
    /// The kinds of secret references it resolves for its tasks (see
    /// [`AttemptContext::secrets`]); a DAG naming another kind is refused.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub secrets: Vec<sewers_core::SecretKind>,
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
    /// The attempt as the task's `$SEWERS_CONTEXT` file has it
    /// (`TaskContext::context`). Hand it to the task as that file, adding
    /// `scratch_dir`: where the task sees its scratch directory, also its
    /// `TMPDIR`. Null from a host that predates it.
    #[serde(default, skip_serializing_if = "serde_json::Value::is_null")]
    pub sewers_context: serde_json::Value,
    /// The attempt's identity, for plugins that deliver one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity: Option<AttemptIdentity>,
    /// The task's secrets, by variable: where each value is (never the
    /// value). Resolve them where the task runs: `k8s` as a
    /// `secretKeyRef`, `vault` with the attempt's own login
    /// (`sewers_vault::tasks::vault_values`, with
    /// `sewers_core::secrets::VaultLogin::from_identity`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub secrets: BTreeMap<String, sewers_core::SecretRef>,
}

/// An attempt's tokens, and the variables pointing at them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttemptIdentity {
    /// Files to write into [`IDENTITY_DIR`], by name.
    pub files: BTreeMap<String, String>,
    /// Variables for the task; its own win over them.
    pub env: BTreeMap<String, String>,
}

impl AttemptIdentity {
    /// `credentials`' files, with fresh tokens, and variables.
    pub fn of(credentials: &sewers_core::Credentials) -> Result<Self, String> {
        Ok(Self {
            files: credentials.files(IDENTITY_DIR, Utc::now())?,
            env: credentials.env(IDENTITY_DIR).into_iter().collect(),
        })
    }
}

/// Fresh identity files for running attempts (version 2): rewrite each
/// attempt's [`IDENTITY_DIR`] with its [`AttemptContext::identity`]. An
/// attempt that has finished or is gone is skipped.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RefreshRequest {
    pub attempts: Vec<Attempt>,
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
                env: ctx.env().into_iter().collect(),
                sewers_context: ctx.context(),
                identity: None,
                secrets: ctx.secrets.clone(),
            },
        }
    }

    /// With the attempt's identity (fresh tokens), if it has one.
    pub fn with_identity(mut self, ctx: &TaskContext) -> Result<Self, String> {
        if let Some(identity) = &ctx.identity {
            self.context.identity = Some(AttemptIdentity::of(identity)?);
        }
        Ok(self)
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

/// What `submit` did.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum SubmitResult {
    /// The attempt is running (or queued) remotely. `existed`: it had been
    /// submitted before (by a scheduler that since went away), and nothing
    /// new was started.
    Submitted {
        #[serde(default)]
        existed: bool,
    },
    /// It can't be submitted, e.g. its settings are refused.
    Failed {
        #[serde(default)]
        kind: FailureKind,
        reason: String,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StatusRequest {
    pub attempts: Vec<Attempt>,
}

/// Where each attempt is, by attempt id. An attempt left out is `missing`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatusResponse {
    pub statuses: BTreeMap<String, AttemptStatus>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum AttemptStatus {
    /// Submitted, not started (queued, scheduling, pulling an image).
    Pending,
    Running,
    Succeeded,
    Failed {
        #[serde(default)]
        kind: FailureKind,
        reason: String,
    },
    /// Nothing by that name: it was deleted outside sewers, or never made.
    Missing,
    /// Where it is couldn't be found out (its cluster didn't answer): ask
    /// again later. Not an ending.
    Unknown {
        reason: String,
    },
}

impl AttemptStatus {
    pub fn is_finished(&self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed { .. } | Self::Missing)
    }
}

/// An attempt's log from `cursor` on (from the start without one).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LogRequest {
    pub attempt: Attempt,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LogsRequest {
    pub attempts: Vec<LogRequest>,
}

/// New log text, and the cursor to ask from next time. The cursor is the
/// plugin's own (an offset, a timestamp); the scheduler only hands it back.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogChunk {
    #[serde(default)]
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// There is more after this piece (the plugin reads a bounded amount
    /// at a time): the attempt isn't reported finished until it's read.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub more: bool,
}

/// New log text by attempt id; an attempt left out has none yet.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogsResponse {
    pub logs: BTreeMap<String, LogChunk>,
}

impl From<RunResult> for TaskOutcome {
    fn from(r: RunResult) -> Self {
        match r {
            RunResult::Success => TaskOutcome::Success,
            RunResult::Failed { kind, reason } => TaskOutcome::failed_as(kind, reason),
        }
    }
}

/// Reads the call's request from stdin, or exits (status 2) saying why.
pub fn request<T: serde::de::DeserializeOwned>() -> T {
    use std::io::Read;
    let mut input = String::new();
    if let Err(e) = std::io::stdin().read_to_string(&mut input) {
        eprintln!("cannot read the request: {e}");
        std::process::exit(2);
    }
    serde_json::from_str(&input).unwrap_or_else(|e| {
        eprintln!("not a request: {e}");
        std::process::exit(2);
    })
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
    fn an_attempt_carries_the_tasks_context_document() {
        let ctx = TaskContext {
            run_id: "r".into(),
            task_id: "t".into(),
            try_number: 2,
            started_at: chrono::Utc::now(),
            logical_time: "2026-09-24T12:00:00Z".parse().unwrap(),
            timeout: None,
            log_path: "/nonexistent".into(),
            partition: None,
            params: Default::default(),
            assets: Default::default(),
            identity: None,
            secrets: Default::default(),
        };
        let a = Attempt::new(&RunConfig::new(), &ctx);
        assert_eq!(a.context.sewers_context, ctx.context());
        // From a host that predates it: none, rather than a failure.
        let mut json = serde_json::to_value(&a).unwrap();
        json["context"]
            .as_object_mut()
            .unwrap()
            .remove("sewers_context");
        let old: Attempt = serde_json::from_value(json).unwrap();
        assert_eq!(old.context.sewers_context, serde_json::Value::Null);
    }

    #[test]
    fn an_attempt_carries_its_identity_when_asked() {
        let mut ctx = TaskContext {
            run_id: "r".into(),
            task_id: "t".into(),
            try_number: 1,
            started_at: chrono::Utc::now(),
            logical_time: chrono::Utc::now(),
            timeout: None,
            log_path: "/nonexistent".into(),
            partition: None,
            params: Default::default(),
            assets: Default::default(),
            identity: None,
            secrets: Default::default(),
        };
        // None to give.
        let a = Attempt::new(&RunConfig::new(), &ctx)
            .with_identity(&ctx)
            .unwrap();
        assert_eq!(a.context.identity, None);
        assert!(!serde_json::to_string(&a).unwrap().contains("identity"));

        ctx.identity = Some(sewers_core::identity::testing::credentials(
            "https://sewers.example.com",
        ));
        // Only when asked: a plugin that doesn't deliver one gets none.
        assert_eq!(Attempt::new(&RunConfig::new(), &ctx).context.identity, None);
        let a = Attempt::new(&RunConfig::new(), &ctx)
            .with_identity(&ctx)
            .unwrap();
        let identity = a.context.identity.unwrap();
        assert_eq!(
            identity.files.keys().collect::<Vec<_>>(),
            ["aws.jwt", "token.jwt"]
        );
        assert_eq!(
            identity.env["AWS_WEB_IDENTITY_TOKEN_FILE"],
            "/sewers/identity/aws.jwt"
        );
        assert_eq!(
            identity.env["SEWERS_IDENTITY_TOKEN_FILE"],
            "/sewers/identity/token.jwt"
        );
        let claims = sewers_core::identity::testing::claims_of(&identity.files["aws.jwt"]);
        assert_eq!(claims["aud"], "sts.amazonaws.com");
    }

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
        assert_eq!(d.schema, None);
        assert!(!d.identity);
    }
}
