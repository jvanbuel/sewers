//! The contract between the scheduler and the things that execute tasks.
//!
//! A runner crate implements [`TaskRunner`] for one `type:` value and owns
//! that type's config schema. The [`RunnerRegistry`] maps types to runners;
//! it validates configs when a DAG is loaded and dispatches at run time.

use std::collections::HashMap;
use std::fmt;
use std::fs::File;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::dag::{DagError, DagSpec};

/// A runner's own settings: everything in a task's `run:` block except `type`.
pub type RunConfig = serde_json::Map<String, serde_json::Value>;

/// Future returned by [`TaskRunner::run`].
pub type RunFuture<'a> = Pin<Box<dyn Future<Output = TaskOutcome> + Send + 'a>>;

/// Future returned by [`TaskRunner::cancel`].
pub type CancelFuture<'a> = Pin<Box<dyn Future<Output = ()> + Send + 'a>>;

/// Per-attempt information handed to a runner.
#[derive(Debug, Clone)]
pub struct TaskContext {
    pub run_id: String,
    pub task_id: String,
    pub try_number: u32,
    /// When the attempt started; a reattached attempt keeps its start.
    pub started_at: chrono::DateTime<chrono::Utc>,
    /// The run's logical time (see `RunRecord::logical_time`).
    pub logical_time: chrono::DateTime<chrono::Utc>,
    pub timeout: Option<Duration>,
    /// File that receives the attempt's combined stdout and stderr.
    pub log_path: PathBuf,
    /// The run's partition, for partitioned DAGs.
    pub partition: Option<crate::partition::Partition>,
    /// The run's params (see `RunRecord::params`).
    pub params: std::collections::BTreeMap<String, String>,
    /// The assets the task writes, and those its run consumed, with where
    /// each lives (see [`crate::location`]).
    pub assets: AttemptAssets,
    /// The attempt's identity, when the environment issues tokens (see
    /// [`crate::identity`]): runners hand its files to the task, in the
    /// attempt's `identity/` directory, and its variables.
    pub identity: Option<crate::identity::Credentials>,
    /// The task's secrets, by variable: where each value is, for the runner
    /// to resolve where the task runs (see [`crate::secrets`]). Never the
    /// values.
    pub secrets: std::collections::BTreeMap<String, crate::secrets::SecretRef>,
}

/// The assets an attempt deals with, each with where it lives for the
/// partition concerned.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AttemptAssets {
    /// What the run consumed (asset-triggered runs): each materialization
    /// it was created for.
    pub inputs: Vec<AssetLocation>,
    /// What the task writes, for the run's partition.
    pub outputs: Vec<AssetLocation>,
}

/// An asset, a partition of it, and where that partition lives, if its
/// producer said.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct AssetLocation {
    pub key: String,
    pub partition: Option<String>,
    /// Resolved for `partition`.
    pub location: Option<String>,
}

impl TaskContext {
    /// A name for this attempt that every scheduler derives the same way:
    /// `sewers-` and 16 hex digits, a valid DNS label (and so a valid name
    /// for a Kubernetes object). Runners of remote work name it after this,
    /// so starting an attempt twice finds the first one instead of making
    /// another.
    pub fn attempt_id(&self) -> String {
        use sha2::{Digest, Sha256};
        let digest = Sha256::digest(format!(
            "{}\0{}\0{}",
            self.run_id, self.task_id, self.try_number
        ));
        let hex: String = digest[..8].iter().map(|b| format!("{b:02x}")).collect();
        format!("sewers-{hex}")
    }

    /// Variables exposed to every task, whatever its runner.
    ///
    /// `SEWERS_LOGICAL_TIME` (RFC 3339, UTC) is the same for every attempt of
    /// a run, which is what makes reruns idempotent. `SEWERS_TRY_NUMBER`
    /// increases with every attempt of a task, whichever scheduler starts it,
    /// so it can fence writes to external systems. Partitioned runs add
    /// `SEWERS_PARTITION`, and for time partitions `SEWERS_PARTITION_START`
    /// and `SEWERS_PARTITION_END` (the window `[start, end)`). Each of the
    /// run's params is `SEWERS_PARAM_<NAME>`. `SEWERS_ATTEMPT_ID` (see
    /// [`TaskContext::attempt_id`]) names the attempt; runners can find
    /// the processes it started by it, even ones that left its process
    /// group.
    pub fn env(&self) -> Vec<(String, String)> {
        let time = |t: &chrono::DateTime<chrono::Utc>| {
            t.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)
        };
        let mut env = vec![
            ("SEWERS_RUN_ID", self.run_id.clone()),
            ("SEWERS_TASK_ID", self.task_id.clone()),
            ("SEWERS_TRY_NUMBER", self.try_number.to_string()),
            ("SEWERS_LOGICAL_TIME", time(&self.logical_time)),
            ("SEWERS_ATTEMPT_ID", self.attempt_id()),
        ];
        if let Some(p) = &self.partition {
            env.push(("SEWERS_PARTITION", p.key.clone()));
            if let Some(w) = &p.window {
                env.push(("SEWERS_PARTITION_START", time(&w.start)));
                env.push(("SEWERS_PARTITION_END", time(&w.end)));
            }
        }
        let mut env: Vec<(String, String)> =
            env.into_iter().map(|(k, v)| (k.to_owned(), v)).collect();
        env.extend(
            self.params
                .iter()
                .map(|(name, value)| (crate::params::env_var(name), value.clone())),
        );
        env
    }

    /// What an attempt is, as JSON: the file a runner hands its task as
    /// `$SEWERS_CONTEXT` (runners may add their own entries, such as the
    /// scratch directory). The same facts as [`TaskContext::env`], typed.
    pub fn context(&self) -> serde_json::Value {
        let time = |t: &chrono::DateTime<chrono::Utc>| {
            t.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)
        };
        let partition = self.partition.as_ref().map(|p| {
            let mut v = serde_json::json!({ "key": p.key });
            if let Some(w) = &p.window {
                v["start"] = time(&w.start).into();
                v["end"] = time(&w.end).into();
            }
            v
        });
        serde_json::json!({
            "run_id": self.run_id,
            "task_id": self.task_id,
            "try_number": self.try_number,
            "attempt_id": self.attempt_id(),
            "logical_time": time(&self.logical_time),
            "partition": partition,
            "params": self.params,
            "inputs": self.assets.inputs,
            "outputs": self.assets.outputs,
        })
    }

    /// Where this attempt's scratch directory is on the scheduler's host
    /// (see [`Scratch`]): under the scheduler's temporary directory, named
    /// after the attempt.
    pub fn scratch_dir(&self) -> PathBuf {
        std::env::temp_dir()
            .join("sewers-scratch")
            .join(self.attempt_id())
    }

    /// The variables of the attempt's identity, if it has one: its files
    /// are in `identity/` under `seen_as`, where the task sees the
    /// attempt's directory.
    pub fn identity_env(&self, seen_as: &Path) -> Vec<(String, String)> {
        match &self.identity {
            Some(identity) => identity.env(
                &seen_as
                    .join(crate::identity::IDENTITY_DIR)
                    .to_string_lossy(),
            ),
            None => Vec::new(),
        }
    }

    /// Creates (truncating) the attempt's log file and its directory.
    pub fn create_log_file(&self) -> std::io::Result<File> {
        if let Some(dir) = self.log_path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        File::create(&self.log_path)
    }
}

/// What an attempt is recorded as having been dispatched with
/// ([`crate::TaskInstance::dispatched_with`]): its runner as `type`, and
/// its settings as resolved (the environment file's filled in), but only
/// the names of its `env` variables.
pub fn dispatch_record(kind: &str, config: &RunConfig) -> serde_json::Value {
    let mut record = serde_json::Map::new();
    record.insert("type".into(), kind.into());
    for (key, value) in config {
        let value = match (key.as_str(), value) {
            ("env", serde_json::Value::Object(vars)) => vars
                .keys()
                .map(|name| (name.clone(), "<redacted>".into()))
                .collect::<serde_json::Map<_, _>>()
                .into(),
            _ => value.clone(),
        };
        record.insert(key.clone(), value);
    }
    record.into()
}

/// An attempt's own directory on the scheduler's host, for runners that
/// run tasks there (process, Wasm): the task's `TMPDIR`, and where its
/// `context.json` ([`TaskContext::context`]) is. Created empty for the
/// attempt, readable only by the scheduler's user, and removed when this
/// is dropped: when the attempt ends, however it ends.
#[derive(Debug)]
pub struct Scratch {
    dir: PathBuf,
    /// Keeps the attempt's token files fresh, if it has an identity.
    refresher: Option<RefresherHandle>,
}

/// A [`crate::identity::Refresher`], debug-printable.
struct RefresherHandle(#[allow(dead_code)] crate::identity::Refresher);

impl fmt::Debug for RefresherHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Refresher")
    }
}

impl Scratch {
    /// Creates [`TaskContext::scratch_dir`], replacing what an earlier
    /// start of the same attempt may have left, and writes `context.json`
    /// into it, with `scratch_dir` set to `seen_as`: where the task sees
    /// the directory (the same path for a process, a guest path for Wasm).
    pub fn create(ctx: &TaskContext, seen_as: &Path) -> std::io::Result<Self> {
        let dir = ctx.scratch_dir();
        if let Some(parent) = dir.parent() {
            std::fs::create_dir_all(parent)?;
        }
        match std::fs::remove_dir_all(&dir) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
        let mut builder = std::fs::DirBuilder::new();
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        builder.create(&dir)?;
        let mut scratch = Self {
            dir,
            refresher: None,
        };
        let mut context = ctx.context();
        context["scratch_dir"] = seen_as.to_string_lossy().into_owned().into();
        std::fs::write(scratch.context_file(), context.to_string())?;
        if let Some(identity) = &ctx.identity {
            let host = scratch.dir.join(crate::identity::IDENTITY_DIR);
            let seen = seen_as.join(crate::identity::IDENTITY_DIR);
            let seen = seen.to_string_lossy();
            identity.write(&host, &seen)?;
            scratch.refresher = Some(RefresherHandle(crate::identity::Refresher::start(
                identity.clone(),
                &host,
                &seen,
            )));
        }
        Ok(scratch)
    }

    pub fn path(&self) -> &Path {
        &self.dir
    }

    /// `context.json`, on the host.
    pub fn context_file(&self) -> PathBuf {
        self.dir.join("context.json")
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        // Stopped first, so it doesn't write into a directory being removed.
        self.refresher = None;
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskOutcome {
    Success,
    Failed(Failure),
}

impl TaskOutcome {
    /// A failure the runner can't classify.
    pub fn failed(reason: impl Into<String>) -> Self {
        Self::failed_as(FailureKind::Unknown, reason)
    }

    pub fn failed_as(kind: FailureKind, reason: impl Into<String>) -> Self {
        Self::Failed(Failure {
            kind,
            reason: reason.into(),
        })
    }
}

/// Why an attempt failed, and what kind of failure it was.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Failure {
    pub kind: FailureKind,
    pub reason: String,
}

/// What kind of failure an attempt had, as far as its runner can tell;
/// it decides whether the task is retried.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureKind {
    /// The task itself is wrong (bad input, configuration or usage): it
    /// would fail the same way again, so it isn't retried.
    User,
    /// Something the task depends on failed or is overloaded; retried.
    External,
    /// It ran out of time: the task is too slow or what it waits for is,
    /// which one isn't known. Retried; worth a look.
    Timeout,
    /// A bug in the task's own code; retried, in case it is a flake.
    Task,
    /// Nothing more is known (e.g. exit code 1); retried.
    #[default]
    Unknown,
}

impl FailureKind {
    /// Classifies a process's (or Wasm module's) exit code by the
    /// `sysexits.h` conventions: 64, 65, 66 and 78 (usage, data, no input,
    /// configuration) are the task's own fault; 69 and 75 (unavailable,
    /// temporary failure) are something else's; 70 (software) is a bug.
    pub fn from_exit_code(code: i32) -> Self {
        match code {
            64 | 65 | 66 | 78 => Self::User,
            69 | 75 => Self::External,
            70 => Self::Task,
            _ => Self::Unknown,
        }
    }

    /// Whether an attempt that failed this way is worth retrying.
    pub fn is_retryable(self) -> bool {
        self != Self::User
    }
}

impl fmt::Display for FailureKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::User => "user error",
            Self::External => "external error",
            Self::Timeout => "timeout",
            Self::Task => "task error",
            Self::Unknown => "error",
        })
    }
}

/// A runner rejected a task's config.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct ConfigError(pub String);

impl ConfigError {
    pub fn new(reason: impl fmt::Display) -> Self {
        Self(reason.to_string())
    }
}

pub trait TaskRunner: Send + Sync + 'static {
    /// The `type:` value this runner handles, e.g. `"process"`.
    fn kind(&self) -> &str;

    /// The JSON Schema of this runner's settings (the `run:` block without
    /// `type`), self-contained: see [`crate::schema::config_schema_of`].
    /// `None`: any settings (the SDKs can't type them).
    fn config_schema(&self) -> Option<serde_json::Value> {
        None
    }

    /// Whether this runner's attempts run somewhere else and outlive the
    /// scheduler that started them. For such a runner, [`TaskRunner::run`]
    /// must *attach* to an attempt already running under the context's
    /// [`TaskContext::attempt_id`] instead of starting a second one, so a
    /// scheduler taking a run over picks its running tasks up again rather
    /// than counting them as failed; and dropping the future only detaches.
    fn reattaches(&self) -> bool {
        false
    }

    /// Stops an attempt on purpose (the task was cancelled). Runners whose
    /// attempts die with the future dropped by the scheduler don't need it.
    fn cancel<'a>(&'a self, _config: &'a RunConfig, _ctx: &'a TaskContext) -> CancelFuture<'a> {
        Box::pin(std::future::ready(()))
    }

    /// Validates and normalises a task's config when its DAG is loaded, e.g.
    /// resolving relative paths against `base_dir`. The result is what gets
    /// snapshotted and later passed to [`TaskRunner::run`].
    fn prepare(&self, config: &mut RunConfig, base_dir: &Path) -> Result<(), ConfigError>;

    /// The kinds of [`crate::SecretRef`] it resolves where its tasks run
    /// (default none): a DAG naming another kind is refused at load.
    fn secret_kinds(&self) -> &[crate::SecretKind] {
        &[]
    }

    /// Executes one attempt. Must not panic on bad config; report
    /// [`TaskOutcome::Failed`] instead.
    fn run<'a>(&'a self, config: &'a RunConfig, ctx: &'a TaskContext) -> RunFuture<'a>;
}

/// Deserialises a runner's typed config.
pub fn parse_config<T: DeserializeOwned>(config: &RunConfig) -> Result<T, ConfigError> {
    serde_json::from_value(serde_json::Value::Object(config.clone())).map_err(ConfigError::new)
}

/// Serialises a typed config back into a [`RunConfig`] (after normalising).
pub fn to_config<T: Serialize>(config: &T) -> RunConfig {
    match serde_json::to_value(config) {
        Ok(serde_json::Value::Object(map)) => map,
        _ => panic!("runner configs must serialise to a map"),
    }
}

/// Makes `path` absolute relative to `base` if it is relative.
pub fn resolve_path(path: &mut PathBuf, base: &Path) {
    if path.is_relative() {
        *path = base.join(&*path);
    }
}

/// `type: empty`: does nothing and succeeds; useful as a join point. Always
/// registered.
pub struct EmptyRunner;

impl TaskRunner for EmptyRunner {
    fn kind(&self) -> &str {
        "empty"
    }

    fn config_schema(&self) -> Option<serde_json::Value> {
        Some(serde_json::json!({
            "description": "Does nothing: for tasks that only join others, and for tests.",
            "type": "object",
            "properties": {},
            "additionalProperties": false,
        }))
    }

    fn prepare(&self, config: &mut RunConfig, _: &Path) -> Result<(), ConfigError> {
        match config.keys().next() {
            None => Ok(()),
            Some(key) => Err(ConfigError::new(format!(
                "`empty` takes no settings, got `{key}`"
            ))),
        }
    }

    fn run<'a>(&'a self, _: &'a RunConfig, _: &'a TaskContext) -> RunFuture<'a> {
        Box::pin(std::future::ready(TaskOutcome::Success))
    }
}

/// Maps `type:` values to runners.
#[derive(Clone)]
pub struct RunnerRegistry {
    runners: HashMap<String, Arc<dyn TaskRunner>>,
    /// Runner type -> this environment's default settings for it.
    defaults: HashMap<String, RunConfig>,
}

impl Default for RunnerRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl RunnerRegistry {
    /// A registry containing only [`EmptyRunner`].
    pub fn new() -> Self {
        let mut registry = Self {
            runners: HashMap::new(),
            defaults: HashMap::new(),
        };
        registry.register(EmptyRunner);
        registry
    }

    /// Adds `runner`, replacing any runner already registered for its type.
    pub fn register(&mut self, runner: impl TaskRunner) -> &mut Self {
        self.register_arc(Arc::new(runner))
    }

    /// Adds an already shared runner (e.g. one found at run time).
    pub fn register_arc(&mut self, runner: Arc<dyn TaskRunner>) -> &mut Self {
        self.runners.insert(runner.kind().to_owned(), runner);
        self
    }

    /// Uses `env`'s default settings for its runners' tasks. Every runner
    /// it names must be registered.
    pub fn set_environment(
        &mut self,
        env: &crate::environment::Environment,
    ) -> Result<(), ConfigError> {
        if let Some(kind) = env.runners.keys().find(|k| !self.runners.contains_key(*k)) {
            return Err(ConfigError::new(format!(
                "the environment has settings for `{kind}`, which isn't a runner type here (known: {})",
                self.kinds().join(", ")
            )));
        }
        self.defaults = env
            .runners
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        Ok(())
    }

    /// A task's settings as its runner gets them: its own, with the
    /// environment's defaults for its runner type filled in.
    pub fn resolve(&self, kind: &str, config: &RunConfig) -> RunConfig {
        match self.defaults.get(kind) {
            Some(defaults) => crate::environment::with_defaults(defaults, config.clone()),
            None => config.clone(),
        }
    }

    pub fn get(&self, kind: &str) -> Option<&Arc<dyn TaskRunner>> {
        self.runners.get(kind)
    }

    /// Registered types, sorted.
    pub fn kinds(&self) -> Vec<&str> {
        let mut kinds: Vec<_> = self.runners.keys().map(String::as_str).collect();
        kinds.sort_unstable();
        kinds
    }

    /// Has each task's runner validate and normalise its config.
    ///
    /// A task is checked with the environment's defaults for its runner
    /// filled in, but the prepared spec (and so the stored snapshot) keeps
    /// only its own settings; [`RunnerRegistry::resolve`] fills the
    /// environment in when it is dispatched.
    pub fn prepare(&self, spec: &mut DagSpec, base_dir: &Path) -> Result<(), DagError> {
        for task in &mut spec.tasks {
            let runner = self.lookup(&task.id, &task.run.kind)?;
            let kinds = runner.secret_kinds();
            for reference in task.secrets.values() {
                if let Some(kind) = reference.kind().filter(|k| !kinds.contains(k)) {
                    let resolves = match kinds {
                        [] => "none".to_owned(),
                        kinds => kinds
                            .iter()
                            .map(ToString::to_string)
                            .collect::<Vec<_>>()
                            .join(", "),
                    };
                    return Err(DagError::InvalidSecrets {
                        task: task.id.clone(),
                        reason: format!(
                            "runner `{}` can't resolve `{kind}` secrets (it resolves: {resolves})",
                            task.run.kind
                        ),
                    });
                }
            }
            let env = self.resolve(&task.run.kind, &task.run.config);
            if let Some(serde_json::Value::Object(env)) = env.get("env")
                && let Some(name) = task.secrets.keys().find(|n| env.contains_key(*n))
            {
                return Err(DagError::InvalidSecrets {
                    task: task.id.clone(),
                    reason: format!("`{name}` is both in secrets and in env"),
                });
            }
            let invalid = |e: ConfigError| DagError::InvalidRunConfig {
                task: task.id.clone(),
                kind: task.run.kind.clone(),
                reason: e.0,
            };
            match self.defaults.get(&task.run.kind) {
                // Checked with the environment filled in; only the task's
                // own part is kept: the environment's is filled in again,
                // from the environment then, when the task is dispatched.
                Some(defaults) => {
                    let raw = task.run.config.clone();
                    let mut full = crate::environment::with_defaults(defaults, raw.clone());
                    runner.prepare(&mut full, base_dir).map_err(invalid)?;
                    task.run.config = crate::environment::own_part(&full, &raw);
                }
                None => runner
                    .prepare(&mut task.run.config, base_dir)
                    .map_err(invalid)?,
            }
        }
        Ok(())
    }

    /// Checks that every task's runner type is registered, e.g. before
    /// resuming a stored snapshot with a differently configured binary.
    pub fn check(&self, spec: &DagSpec) -> Result<(), DagError> {
        for task in &spec.tasks {
            self.lookup(&task.id, &task.run.kind)?;
        }
        Ok(())
    }

    fn lookup(&self, task: &str, kind: &str) -> Result<&Arc<dyn TaskRunner>, DagError> {
        self.get(kind).ok_or_else(|| DagError::UnknownRunner {
            task: task.to_owned(),
            kind: kind.to_owned(),
            known: self.kinds().join(", "),
        })
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn attempt_ids_are_stable_dns_labels_per_attempt() {
        let a = ctx();
        assert_eq!(a.attempt_id(), ctx().attempt_id(), "stable");
        assert!(a.attempt_id().starts_with("sewers-"));
        assert_eq!(a.attempt_id().len(), 23);
        assert!(
            a.attempt_id()
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
        );
        let mut b = ctx();
        b.try_number += 1;
        assert_ne!(a.attempt_id(), b.attempt_id(), "one per attempt");
        let mut c = ctx();
        c.task_id.push('x');
        assert_ne!(a.attempt_id(), c.attempt_id());
    }

    #[test]
    fn exit_codes_are_classified_by_sysexits() {
        use FailureKind::*;
        for (code, kind) in [
            (64, User),
            (65, User),
            (66, User),
            (78, User),
            (69, External),
            (75, External),
            (70, Task),
            (1, Unknown),
            (2, Unknown),
            (137, Unknown),
            (-1, Unknown),
        ] {
            assert_eq!(FailureKind::from_exit_code(code), kind, "exit {code}");
        }
        assert!(!User.is_retryable());
        assert!(
            [External, Timeout, Task, Unknown]
                .iter()
                .all(|k| k.is_retryable())
        );
        assert_eq!(serde_json::to_string(&External).unwrap(), "\"external\"");
    }

    use super::*;
    use crate::dag::Dag;

    struct Named(&'static str, &'static str);

    impl TaskRunner for Named {
        fn kind(&self) -> &str {
            self.0
        }
        fn prepare(&self, config: &mut RunConfig, _: &Path) -> Result<(), ConfigError> {
            config.insert("prepared_by".into(), self.1.into());
            Ok(())
        }
        fn run<'a>(&'a self, _: &'a RunConfig, _: &'a TaskContext) -> RunFuture<'a> {
            Box::pin(std::future::ready(TaskOutcome::failed(self.1)))
        }
    }

    /// Resolves Vault secrets only.
    struct VaultOnly;

    impl TaskRunner for VaultOnly {
        fn kind(&self) -> &str {
            "vaulty"
        }
        fn secret_kinds(&self) -> &[crate::SecretKind] {
            &[crate::SecretKind::Vault]
        }
        fn prepare(&self, _: &mut RunConfig, _: &Path) -> Result<(), ConfigError> {
            Ok(())
        }
        fn run<'a>(&'a self, _: &'a RunConfig, _: &'a TaskContext) -> RunFuture<'a> {
            Box::pin(std::future::ready(TaskOutcome::Success))
        }
    }

    #[test]
    fn secrets_are_checked_when_a_dag_is_loaded() {
        let mut reg = RunnerRegistry::new();
        reg.register(VaultOnly);
        let load = |task: &str| {
            Dag::from_yaml_str(
                &format!("name: d\ntasks:\n  - {task}\n"),
                Path::new("/"),
                &reg,
            )
        };
        let dag = load("{ id: t, secrets: { DB_PASSWORD: { vault: 'kv/data/db#pw' } }, run: { type: vaulty } }")
            .unwrap();
        assert_eq!(
            dag.spec().tasks[0].secrets["DB_PASSWORD"],
            crate::SecretRef::vault("kv/data/db#pw")
        );
        for (task, needle) in [
            // A kind its runner can't resolve.
            (
                "{ id: t, secrets: { K: { k8s: c/k } }, run: { type: vaulty } }",
                "can't resolve `k8s` secrets",
            ),
            (
                "{ id: t, secrets: { K: { vault: 'p#f' } }, run: { type: empty } }",
                "can't resolve `vault` secrets",
            ),
            // A malformed one.
            (
                "{ id: t, secrets: { K: { vault: nofield } }, run: { type: vaulty } }",
                "#",
            ),
            // The same variable twice.
            (
                "{ id: t, secrets: { K: { vault: 'p#f' } }, run: { type: vaulty, env: { K: x } } }",
                "both",
            ),
        ] {
            let err = load(task).unwrap_err().to_string();
            assert!(err.contains(needle), "{task}: {err}");
            assert!(err.contains("`t`"), "{err}");
        }
    }

    fn ctx() -> TaskContext {
        TaskContext {
            run_id: "r".into(),
            task_id: "t".into(),
            try_number: 1,
            started_at: chrono::Utc::now(),
            logical_time: "2026-09-24T12:00:00Z".parse().unwrap(),
            timeout: None,
            log_path: PathBuf::from("/nonexistent/t.log"),
            partition: None,
            params: Default::default(),
            assets: Default::default(),
            identity: None,
            secrets: Default::default(),
        }
    }

    #[test]
    fn the_scratch_directory_holds_the_attempts_identity() {
        let mut c = ctx();
        c.run_id = format!("identity-{}", std::process::id());
        c.identity = Some(crate::identity::tests::credentials(
            crate::identity::tests::just_an_issuer(),
        ));
        let seen = Path::new("/sewers");
        let scratch = Scratch::create(&c, seen).unwrap();
        let token = scratch.path().join("identity").join("token.jwt");
        let claims = crate::identity::testing::claims_of(&std::fs::read_to_string(&token).unwrap());
        assert_eq!(claims["sub"], "dag:orders:task:load");
        assert_eq!(
            c.identity_env(seen),
            [(
                "SEWERS_IDENTITY_TOKEN_FILE".to_owned(),
                "/sewers/identity/token.jwt".to_owned()
            )]
        );
        let dir = scratch.path().to_owned();
        drop(scratch);
        assert!(!dir.exists());
        // Without an identity there is nothing to point at.
        assert_eq!(ctx().identity_env(seen), []);
    }

    #[test]
    fn a_dispatch_record_is_the_runner_and_its_settings_without_env_values() {
        let config: RunConfig = serde_json::from_value(serde_json::json!({
            "image": "etl:1.4",
            "context": "prod-eu",
            "env": { "REGION": "eu", "API_KEY": "s3cret" },
            "labels": { "team": "data" },
        }))
        .unwrap();
        assert_eq!(
            dispatch_record("k8s", &config),
            serde_json::json!({
                "type": "k8s",
                "image": "etl:1.4",
                "context": "prod-eu",
                // Which variables were set, not their values: an
                // environment file may hold some that not everyone who
                // can read a run should see.
                "env": { "REGION": "<redacted>", "API_KEY": "<redacted>" },
                "labels": { "team": "data" },
            })
        );
        assert_eq!(
            dispatch_record("empty", &RunConfig::new()),
            serde_json::json!({ "type": "empty" })
        );
    }

    #[test]
    fn the_context_says_what_the_attempt_is() {
        let mut c = ctx();
        c.params = [("days".to_owned(), "7".to_owned())].into();
        c.partition = Some(crate::partition::Partition {
            key: "2026-09-24".into(),
            window: Some(crate::partition::Window {
                start: "2026-09-24T00:00:00Z".parse().unwrap(),
                end: "2026-09-25T00:00:00Z".parse().unwrap(),
            }),
        });
        c.assets.outputs = vec![AssetLocation {
            key: "marts/revenue".into(),
            partition: Some("2026-09-24".into()),
            location: Some("s3://marts/revenue/2026-09-24/".into()),
        }];
        c.assets.inputs = vec![AssetLocation {
            key: "lake/orders".into(),
            partition: Some("2026-09-24".into()),
            location: None,
        }];
        assert_eq!(
            c.context(),
            serde_json::json!({
                "run_id": "r",
                "task_id": "t",
                "try_number": 1,
                "attempt_id": c.attempt_id(),
                "logical_time": "2026-09-24T12:00:00Z",
                "partition": {
                    "key": "2026-09-24",
                    "start": "2026-09-24T00:00:00Z",
                    "end": "2026-09-25T00:00:00Z",
                },
                "params": { "days": "7" },
                "inputs": [
                    { "key": "lake/orders", "partition": "2026-09-24", "location": null },
                ],
                "outputs": [
                    {
                        "key": "marts/revenue",
                        "partition": "2026-09-24",
                        "location": "s3://marts/revenue/2026-09-24/",
                    },
                ],
            })
        );
        // Unpartitioned: no partition, rather than a guess.
        assert_eq!(ctx().context()["partition"], serde_json::Value::Null);
    }

    #[test]
    fn tasks_see_the_runs_params() {
        let mut ctx = ctx();
        ctx.params = [("days", "7"), ("dry_run", "false")]
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
            .collect();
        let env: std::collections::HashMap<_, _> = ctx.env().into_iter().collect();
        assert_eq!(env["SEWERS_PARAM_DAYS"], "7");
        assert_eq!(env["SEWERS_PARAM_DRY_RUN"], "false");
    }

    #[test]
    fn tasks_see_their_identity_in_the_environment() {
        let env: std::collections::HashMap<_, _> = ctx().env().into_iter().collect();
        assert_eq!(env["SEWERS_RUN_ID"], "r");
        assert_eq!(env["SEWERS_TASK_ID"], "t");
        assert_eq!(env["SEWERS_TRY_NUMBER"], "1");
        assert_eq!(env["SEWERS_LOGICAL_TIME"], "2026-09-24T12:00:00Z");
        // Unique to the attempt, and inherited by whatever it starts.
        assert_eq!(env["SEWERS_ATTEMPT_ID"], ctx().attempt_id());
        assert!(!env.contains_key("SEWERS_PARTITION"));
    }

    #[test]
    fn partitioned_tasks_see_their_partition() {
        use crate::partition::{Partition, Window};
        let mut ctx = ctx();
        ctx.partition = Some(Partition {
            key: "2026-09-23".into(),
            window: Some(Window {
                start: "2026-09-23T00:00:00Z".parse().unwrap(),
                end: "2026-09-24T00:00:00Z".parse().unwrap(),
            }),
        });
        let env: std::collections::HashMap<_, _> = ctx.env().into_iter().collect();
        assert_eq!(env["SEWERS_PARTITION"], "2026-09-23");
        assert_eq!(env["SEWERS_PARTITION_START"], "2026-09-23T00:00:00Z");
        assert_eq!(env["SEWERS_PARTITION_END"], "2026-09-24T00:00:00Z");

        ctx.partition = Some(Partition {
            key: "eu".into(),
            window: None,
        });
        let env: std::collections::HashMap<_, _> = ctx.env().into_iter().collect();
        assert_eq!(env["SEWERS_PARTITION"], "eu");
        assert!(!env.contains_key("SEWERS_PARTITION_START"));
        assert!(!env.contains_key("SEWERS_PARTITION_END"));
    }

    fn spec(yaml: &str) -> DagSpec {
        serde_yaml_ng::from_str(yaml).unwrap()
    }

    #[tokio::test]
    async fn empty_runner_is_built_in() {
        let reg = RunnerRegistry::new();
        assert_eq!(reg.kinds(), ["empty"]);
        let empty = reg.get("empty").unwrap();
        assert_eq!(
            empty.run(&RunConfig::new(), &ctx()).await,
            TaskOutcome::Success
        );
        assert!(reg.get("process").is_none());
    }

    #[tokio::test]
    async fn register_adds_and_replaces_by_kind() {
        let mut reg = RunnerRegistry::new();
        reg.register(Named("x", "first")).register(Named("y", "y"));
        reg.register(Named("x", "second"));
        assert_eq!(reg.kinds(), ["empty", "x", "y"]);
        let out = reg.get("x").unwrap().run(&RunConfig::new(), &ctx()).await;
        assert_eq!(out, TaskOutcome::failed("second"));
    }

    #[test]
    fn prepare_delegates_to_each_tasks_runner() {
        let mut reg = RunnerRegistry::new();
        reg.register(Named("x", "x-runner"));
        let mut s = spec(
            "name: d\ntasks:\n  - { id: a, run: { type: x } }\n  - { id: b, run: { type: empty } }\n",
        );
        reg.prepare(&mut s, Path::new("/")).unwrap();
        assert_eq!(s.tasks[0].run.config["prepared_by"], "x-runner");
        assert!(s.tasks[1].run.config.is_empty());
    }

    #[test]
    fn check_reports_unknown_types() {
        let s = spec("name: d\ntasks:\n  - { id: a, run: { type: x } }\n");
        let err = RunnerRegistry::new().check(&s).unwrap_err();
        assert!(
            matches!(err, DagError::UnknownRunner { ref kind, .. } if kind == "x"),
            "{err}"
        );
        let mut reg = RunnerRegistry::new();
        reg.register(Named("x", "x"));
        reg.check(&s).unwrap();
        // A registry-free structural load still works for stored snapshots.
        Dag::from_spec(s).unwrap();
    }

    #[test]
    fn parse_config_reports_the_bad_field() {
        #[derive(serde::Deserialize, Debug)]
        #[serde(deny_unknown_fields)]
        #[allow(dead_code)]
        struct C {
            n: u32,
        }
        let mut cfg = RunConfig::new();
        cfg.insert("n".into(), "nope".into());
        let err = parse_config::<C>(&cfg).unwrap_err();
        assert!(err.0.contains("invalid type"), "{err}");
        cfg.clear();
        cfg.insert("m".into(), 1.into());
        assert!(parse_config::<C>(&cfg).unwrap_err().0.contains("`m`"));
    }
}
