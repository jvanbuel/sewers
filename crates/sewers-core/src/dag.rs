//! DAG definitions: the YAML schema and its validated `petgraph` representation.
//!
//! A [`DagSpec`] is the serialisable form (what users write and what the store
//! snapshots with every run). A [`Dag`] is a validated spec plus a directed
//! graph whose edges point from an upstream task to its downstream tasks.
//!
//! The model knows nothing about individual runners: a task's `run:` block is
//! a [`RunSpec`] (`type` plus that runner's own config), checked by the
//! [`RunnerRegistry`] when the DAG is loaded.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};

use chrono::{DateTime, Utc};
use croner::Cron;
use petgraph::Direction;
use petgraph::algo::toposort;
use petgraph::dot::{Config, Dot};
use petgraph::graph::{DiGraph, NodeIndex};
use serde::{Deserialize, Serialize};

use crate::params::{ParamError, ParamSpec};
use crate::partition::{PartitionError, Partitions, PartitionsDef};
use crate::runner::{RunConfig, RunnerRegistry};
use crate::trigger::TriggerRule;

fn is_default<T: Default + PartialEq>(v: &T) -> bool {
    *v == T::default()
}

fn default_max_active_tasks() -> usize {
    16
}

fn default_max_active_runs() -> u32 {
    1
}

fn is_one(n: &u32) -> bool {
    *n == 1
}

/// A workflow definition: a DAG of tasks, and when it runs.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(rename = "Dag")]
pub struct DagSpec {
    /// The DAG's name, unique among the DAGs a scheduler runs.
    pub name: String,
    /// Shown in the UI and `sewers status`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// When `sewers serve` creates runs: a cron expression (5 fields, or 6
    /// with seconds; in `timezone`), `partitions` for a run per time partition,
    /// created when its window closes, or `{ assets: [...] }` for a run
    /// when its input assets have new materializations. With static
    /// partitions, each cron tick creates a run per partition.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<ScheduleSpec>,
    /// The time zone of a cron `schedule` (IANA, e.g. `Europe/Brussels`;
    /// default UTC), so `0 9 * * *` stays 9:00 local time across daylight
    /// saving changes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timezone: Option<String>,
    /// Splits the DAG's runs, and the assets its tasks write, into
    /// partitions; each run is for one of them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partitions: Option<PartitionsDef>,
    /// Give every scheduled window or tick a run. With `schedule:
    /// partitions`, also for windows that closed while no scheduler was
    /// running (back to the first partition). With a cron schedule (on an
    /// unpartitioned DAG), also for ticks missed while no scheduler ran,
    /// while the DAG was paused, or while it was busy (they queue rather
    /// than being skipped), back to the latest tick that has its run.
    #[serde(default, skip_serializing_if = "is_default")]
    pub catchup: bool,
    /// Upper bound on the number of tasks of a single run executing at once.
    #[serde(default = "default_max_active_tasks")]
    pub max_active_tasks: usize,
    /// Upper bound on the number of this DAG's runs executing at once;
    /// further runs wait `queued`.
    // Not serialised at its default, so DAGs written before it existed
    // keep their hash.
    #[serde(default = "default_max_active_runs", skip_serializing_if = "is_one")]
    pub max_active_runs: u32,
    /// Which tasks get a pool slot first when several wait for one:
    /// higher goes first (default 0). Tasks can override it.
    #[serde(default, skip_serializing_if = "is_default")]
    pub priority: i32,
    /// Values a run can be given (`sewers run --param days=30`, the API,
    /// the UI), by name: lowercase letters, digits and `_`. Tasks see each
    /// as `SEWERS_PARAM_<NAME>` (`days` as `SEWERS_PARAM_DAYS`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub params: BTreeMap<String, ParamSpec>,
    /// Values inherited by every task that does not override them.
    #[serde(default)]
    pub defaults: TaskDefaults,
    pub tasks: Vec<TaskSpec>,
}

/// An asset a task writes: its key, and where it lives if the DAG says
/// (see [`crate::location`]). Written as a plain key when it has no
/// location.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "OutputRepr", into = "OutputRepr")]
pub struct Output {
    pub key: String,
    pub location: Option<String>,
}

impl Output {
    /// An output without a location.
    pub fn new(key: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            location: None,
        }
    }
}

/// How an output is written in a DAG file.
#[derive(Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(untagged)]
#[schemars(rename = "Output")]
pub(crate) enum OutputRepr {
    /// An asset key, like `lake/orders`.
    Key(String),
    /// An asset key and where the asset lives.
    Located(LocatedOutput),
}

#[derive(Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct LocatedOutput {
    /// An asset key, like `lake/orders`.
    key: String,
    /// Where the asset lives: a URI (`s3://lake/orders/{partition}/`) or
    /// an absolute path; `{partition}` is the only variable. No other
    /// asset may claim an overlapping location.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    location: Option<String>,
}

impl From<OutputRepr> for Output {
    fn from(r: OutputRepr) -> Self {
        match r {
            OutputRepr::Key(key) => Output::new(key),
            OutputRepr::Located(LocatedOutput { key, location }) => Output { key, location },
        }
    }
}

impl From<Output> for OutputRepr {
    fn from(o: Output) -> Self {
        match o.location {
            None => OutputRepr::Key(o.key),
            location => OutputRepr::Located(LocatedOutput {
                key: o.key,
                location,
            }),
        }
    }
}

/// A DAG's `schedule`: a cron expression, `partitions`, or the assets
/// whose new materializations trigger a run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(untagged)]
#[schemars(rename = "Schedule")]
pub enum ScheduleSpec {
    /// A cron expression, or `partitions`.
    Expr(String),
    /// Runs when input assets are materialized.
    Assets(AssetSchedule),
}

/// `schedule: { assets: [...], mapping: identity | window }`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AssetSchedule {
    /// The input assets; a run needs all of them.
    pub assets: Vec<String>,
    #[serde(default, skip_serializing_if = "is_default")]
    pub mapping: Mapping,
}

/// Which input partitions a partition of an asset-triggered DAG needs.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum Mapping {
    /// The same partition of every input (same partitions definition).
    #[default]
    Identity,
    /// Every input partition whose window lies in this partition's window
    /// (e.g. hourly inputs of a daily DAG).
    Window,
}

impl std::fmt::Display for ScheduleSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Expr(expr) => f.write_str(expr),
            Self::Assets(s) => {
                write!(f, "assets: {}", s.assets.join(", "))?;
                if s.mapping == Mapping::Window {
                    f.write_str(" (window)")?;
                }
                Ok(())
            }
        }
    }
}

impl From<&str> for ScheduleSpec {
    fn from(expr: &str) -> Self {
        Self::Expr(expr.to_owned())
    }
}

/// Settings every task of the DAG gets unless it sets its own.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TaskDefaults {
    /// Retries after a failed attempt (default 0).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retries: Option<u32>,
    /// How long to wait before a retry (default none).
    #[serde(
        rename = "retry_delay",
        alias = "retry_delay_secs",
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::duration::opt"
    )]
    #[schemars(with = "Option<crate::duration::Schema>")]
    pub retry_delay_secs: Option<u64>,
    /// How long an attempt may run before it fails as `timeout`.
    #[serde(
        rename = "timeout",
        alias = "timeout_secs",
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::duration::opt"
    )]
    #[schemars(with = "Option<crate::duration::Schema>")]
    pub timeout_secs: Option<u64>,
    /// Double the retry delay after each failed attempt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_exponential_backoff: Option<bool>,
    /// Upper bound on a backed-off retry delay (default one day).
    #[serde(
        rename = "max_retry_delay",
        alias = "max_retry_delay_secs",
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::duration::opt"
    )]
    #[schemars(with = "Option<crate::duration::Schema>")]
    pub max_retry_delay_secs: Option<u64>,
    /// The pool tasks join unless they name their own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pool: Option<String>,
}

/// A task: what it runs, what it waits for, and how it is retried.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(rename = "Task")]
pub struct TaskSpec {
    /// Unique within the DAG.
    pub id: String,
    /// Tasks that must end first (see `trigger_rule`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub depends_on: Vec<String>,
    /// Overrides the DAG's default retries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retries: Option<u32>,
    /// Overrides the DAG's default retry delay.
    #[serde(
        rename = "retry_delay",
        alias = "retry_delay_secs",
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::duration::opt"
    )]
    #[schemars(with = "Option<crate::duration::Schema>")]
    pub retry_delay_secs: Option<u64>,
    /// How long an attempt may run before it fails as `timeout`.
    #[serde(
        rename = "timeout",
        alias = "timeout_secs",
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::duration::opt"
    )]
    #[schemars(with = "Option<crate::duration::Schema>")]
    pub timeout_secs: Option<u64>,
    /// Double the retry delay after each failed attempt (up to
    /// `max_retry_delay`), waiting between half and all of it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_exponential_backoff: Option<bool>,
    /// Upper bound on a backed-off retry delay (default one day).
    #[serde(
        rename = "max_retry_delay",
        alias = "max_retry_delay_secs",
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::duration::opt"
    )]
    #[schemars(with = "Option<crate::duration::Schema>")]
    pub max_retry_delay_secs: Option<u64>,
    /// When the task may run given its upstreams' outcomes.
    #[serde(default, skip_serializing_if = "is_default")]
    pub trigger_rule: TriggerRule,
    /// Assets this task writes: keys like `lake/orders`, or `{ key,
    /// location }` to say where the asset lives. When it succeeds, each is
    /// recorded as materialised for the run's partition.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(with = "Vec<OutputRepr>")]
    pub outputs: Vec<Output>,
    /// A pool (see `sewers pool`) whose slots limit how many of its tasks
    /// run at once, across every run and scheduler.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pool: Option<String>,
    /// Overrides the DAG's `priority` for this task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority: Option<i32>,
    /// Variables whose values are secrets, by where each is: `{ vault:
    /// "<path>#<field>" }` or `{ k8s: "<secret>/<key>" }`. Resolved where
    /// the task runs; never stored or logged by sewers.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub secrets: BTreeMap<String, crate::secrets::SecretRef>,
    /// How the task runs: a runner `type`, and its settings.
    pub run: RunSpec,
}

/// How a task is executed: the runner `type` plus that runner's settings.
///
/// ```yaml
/// run: { type: wasm, module: transform.wasm, fuel: 1000000 }
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunSpec {
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(flatten)]
    pub config: RunConfig,
}

/// Replaced, in [`crate::schema::dag_schema`], by one of the registered
/// runners' settings.
impl schemars::JsonSchema for RunSpec {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "Run".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({ "type": "object" })
    }
}

impl RunSpec {
    pub fn new(kind: impl Into<String>, config: RunConfig) -> Self {
        Self {
            kind: kind.into(),
            config,
        }
    }
}

impl TaskSpec {
    pub fn effective_retries(&self, defaults: &TaskDefaults) -> u32 {
        self.retries.or(defaults.retries).unwrap_or(0)
    }

    pub fn effective_retry_delay_secs(&self, defaults: &TaskDefaults) -> u64 {
        self.retry_delay_secs
            .or(defaults.retry_delay_secs)
            .unwrap_or(0)
    }

    /// How long after attempt `try_number` of this task in `run_id` failed
    /// its next attempt starts. Fixed delays are exact. With exponential
    /// backoff the delay `d` doubles per attempt (capped), and the wait is
    /// `d/2` plus a jitter in `[0, d/2)` derived from the run, task and
    /// attempt ("equal jitter"): tasks that failed together retry spread
    /// out, and any scheduler computes the same time for a task.
    pub fn retry_delay(
        &self,
        defaults: &TaskDefaults,
        run_id: &str,
        try_number: u32,
    ) -> std::time::Duration {
        use sha2::{Digest, Sha256};
        use std::time::Duration;
        let base_ms = self
            .effective_retry_delay_secs(defaults)
            .saturating_mul(1000);
        let backoff = self
            .retry_exponential_backoff
            .or(defaults.retry_exponential_backoff)
            .unwrap_or(false);
        if !backoff {
            return Duration::from_millis(base_ms);
        }
        let max_ms = self
            .max_retry_delay_secs
            .or(defaults.max_retry_delay_secs)
            .unwrap_or(24 * 3600)
            .saturating_mul(1000);
        let doublings = try_number.saturating_sub(1);
        let full_ms = 1u64
            .checked_shl(doublings)
            .map_or(u64::MAX, |factor| base_ms.saturating_mul(factor))
            .min(max_ms);
        // A stable pseudo-random fraction of the second half.
        let digest = Sha256::digest(format!("{run_id}\0{}\0{try_number}", self.id));
        let r = u64::from_be_bytes(digest[..8].try_into().expect("8 bytes"));
        let half = full_ms / 2;
        let jitter = ((u128::from(r) * u128::from(full_ms - half)) >> 64) as u64;
        Duration::from_millis(half + jitter)
    }

    pub fn effective_timeout_secs(&self, defaults: &TaskDefaults) -> Option<u64> {
        self.timeout_secs.or(defaults.timeout_secs)
    }

    /// The task's pool, if it uses one.
    pub fn effective_pool<'a>(&'a self, defaults: &'a TaskDefaults) -> Option<&'a str> {
        self.pool.as_deref().or(defaults.pool.as_deref())
    }

    /// The task's priority in pool lines.
    pub fn effective_priority(&self, dag: &DagSpec) -> i32 {
        self.priority.unwrap_or(dag.priority)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum DagError {
    #[error("failed to read {path}: {source}")]
    Io {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("DAG program {path}: {reason}")]
    Program { path: PathBuf, reason: String },
    #[error("invalid DAG YAML: {0}")]
    Yaml(serde_yaml_ng::Error),
    #[error("invalid DAG name `{0}`: use only ASCII letters, digits, `_`, `-` and `.`, not first")]
    InvalidName(String),
    #[error("`{field}` of {of} is longer than a century")]
    TooLong { field: &'static str, of: String },
    #[error("DAG name must not be empty")]
    EmptyName,
    #[error("DAG `{0}` has no tasks")]
    NoTasks(String),
    #[error("unknown time zone `{0}` (use an IANA name like `Europe/Brussels`)")]
    InvalidTimezone(String),
    #[error("invalid param `{name}`: {reason}")]
    InvalidParam { name: String, reason: String },
    #[error("`timezone` only applies to cron schedules")]
    TimezoneWithoutCron,
    #[error("max_active_tasks must be at least 1")]
    ZeroConcurrency,
    #[error("max_active_runs must be at least 1")]
    ZeroActiveRuns,
    #[error("invalid task id `{0}`: use only ASCII letters, digits, `_`, `-` and `.`, not first")]
    InvalidTaskId(String),
    #[error("DAG has no task `{0}`")]
    UnknownTask(String),
    #[error("task `{0}` is defined more than once")]
    DuplicateTask(String),
    #[error("task `{task}` depends on unknown task `{dependency}`")]
    UnknownDependency { task: String, dependency: String },
    #[error("task `{task}` lists `{dependency}` more than once in depends_on")]
    DuplicateDependency { task: String, dependency: String },
    #[error("dependency cycle detected involving task `{0}`")]
    Cycle(String),
    #[error("task `{task}` uses unknown runner type `{kind}` (known: {known})")]
    UnknownRunner {
        task: String,
        kind: String,
        known: String,
    },
    #[error("task `{task}` has an invalid `{kind}` config: {reason}")]
    InvalidRunConfig {
        task: String,
        kind: String,
        reason: String,
    },
    #[error("task `{task}`: secrets: {reason}")]
    InvalidSecrets { task: String, reason: String },
    #[error("invalid schedule `{schedule}`: {reason}")]
    InvalidSchedule { schedule: String, reason: String },
    #[error(transparent)]
    Partitions(PartitionError),
    #[error("invalid asset `{key}`: {reason}")]
    InvalidAsset { key: String, reason: String },
    #[error("invalid pool name `{0}`: use letters, digits and `_ . -`")]
    InvalidPool(String),
    #[error("`catchup` needs `schedule: partitions`, or a cron schedule on an unpartitioned DAG")]
    InvalidCatchup,
    #[error(
        "task `{task}` has an invalid output `{key}`: asset keys are `/`-separated parts of lowercase letters, digits, `_`, `-` and `.`"
    )]
    InvalidAssetKey { task: String, key: String },
    #[error("asset `{asset}` is an output of both `{first}` and `{second}`")]
    DuplicateOutput {
        asset: String,
        first: String,
        second: String,
    },
    #[error("asset `{asset}` has an invalid location: {reason}")]
    InvalidLocation { asset: String, reason: String },
    #[error("assets `{first}` and `{second}` claim overlapping locations")]
    OverlappingLocations { first: String, second: String },
}

/// A topological order of an acyclic `graph` that, among tasks ready at
/// the same time, takes the one defined first (Kahn's algorithm with a
/// priority queue; node index == definition position).
fn stable_order(graph: &DiGraph<usize, ()>) -> Vec<NodeIndex> {
    use std::cmp::Reverse;
    use std::collections::BinaryHeap;

    let mut waiting: Vec<usize> = graph
        .node_indices()
        .map(|n| graph.neighbors_directed(n, Direction::Incoming).count())
        .collect();
    let mut ready: BinaryHeap<Reverse<NodeIndex>> = graph
        .node_indices()
        .filter(|n| waiting[n.index()] == 0)
        .map(Reverse)
        .collect();
    let mut order = Vec::with_capacity(graph.node_count());
    while let Some(Reverse(n)) = ready.pop() {
        order.push(n);
        for d in graph.neighbors_directed(n, Direction::Outgoing) {
            waiting[d.index()] -= 1;
            if waiting[d.index()] == 0 {
                ready.push(Reverse(d));
            }
        }
    }
    order
}

/// A validated DAG.
#[derive(Debug, Clone)]
pub struct Dag {
    spec: DagSpec,
    /// Node weights are indices into `spec.tasks`; edges run upstream -> downstream.
    graph: DiGraph<usize, ()>,
    index: HashMap<String, NodeIndex>,
    topo: Vec<NodeIndex>,
    schedule: Schedule,
    partitions: Option<Partitions>,
}

#[derive(Debug, Clone)]
enum Schedule {
    None,
    /// A cron expression, read in a time zone.
    Cron(Box<Cron>, chrono_tz::Tz),
    /// A run per time partition, when its window closes.
    Partitions,
    /// Runs when input assets are materialized.
    Assets(AssetSchedule),
}

/// Whether `key` is a valid asset key: `/`-separated, non-empty parts of
/// lowercase ASCII letters, digits, `_`, `-` and `.`.
pub fn is_valid_asset_key(key: &str) -> bool {
    key.split('/').all(|part| {
        !part.is_empty()
            && part.chars().all(|c| {
                c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '_' | '-' | '.')
            })
    })
}

impl DagSpec {
    /// Parses a DAG file's text (YAML or JSON) without checking its tasks'
    /// settings or resolving their paths (see [`RunnerRegistry::prepare`]).
    pub fn parse(text: &str) -> Result<Self, DagError> {
        serde_yaml_ng::from_str(text).map_err(DagError::Yaml)
    }
}

impl Dag {
    /// Loads a DAG from a YAML file, or from what a DAG program prints (see
    /// [`crate::source`]). Each task's runner config is validated
    /// and normalised by `runners`; relative paths in it are resolved against
    /// the file's directory so the stored snapshot is location-independent.
    pub fn from_yaml_file(
        path: impl AsRef<Path>,
        runners: &RunnerRegistry,
    ) -> Result<Self, DagError> {
        let path = path.as_ref();
        let text = crate::source::read(path)?;
        let base = path
            .parent()
            .map(Path::to_owned)
            .unwrap_or_else(|| PathBuf::from("."));
        let base = std::path::absolute(&base).unwrap_or(base);
        Self::from_yaml_str(&text, &base, runners)
    }

    /// Parses YAML, has `runners` validate every task's config (resolving
    /// relative paths against `base_dir`), then validates the graph.
    pub fn from_yaml_str(
        text: &str,
        base_dir: &Path,
        runners: &RunnerRegistry,
    ) -> Result<Self, DagError> {
        let mut spec = DagSpec::parse(text)?;
        runners.prepare(&mut spec, base_dir)?;
        Self::from_spec(spec)
    }

    /// Validates the structure of an already-prepared spec (e.g. a stored
    /// snapshot). Runner configs are not re-checked here; see
    /// [`RunnerRegistry::check`].
    pub fn from_spec(spec: DagSpec) -> Result<Self, DagError> {
        if spec.name.trim().is_empty() {
            return Err(DagError::EmptyName);
        }
        // Names are the start of run ids, which name log directories.
        if !is_valid_task_id(&spec.name) {
            return Err(DagError::InvalidName(spec.name.clone()));
        }
        check_durations(
            "defaults",
            [
                spec.defaults.retry_delay_secs,
                spec.defaults.max_retry_delay_secs,
                spec.defaults.timeout_secs,
            ],
        )?;
        for task in &spec.tasks {
            crate::secrets::check_secrets(&task.secrets).map_err(|reason| {
                DagError::InvalidSecrets {
                    task: task.id.clone(),
                    reason,
                }
            })?;
            check_durations(
                &format!("task `{}`", task.id),
                [
                    task.retry_delay_secs,
                    task.max_retry_delay_secs,
                    task.timeout_secs,
                ],
            )?;
        }
        if spec.tasks.is_empty() {
            return Err(DagError::NoTasks(spec.name.clone()));
        }
        if spec.max_active_tasks == 0 {
            return Err(DagError::ZeroConcurrency);
        }
        if spec.max_active_runs == 0 {
            return Err(DagError::ZeroActiveRuns);
        }
        let pools = spec.tasks.iter().map(|t| &t.pool);
        for pool in pools.chain([&spec.defaults.pool]).flatten() {
            if crate::store::check_pool_name(pool).is_err() {
                return Err(DagError::InvalidPool(pool.clone()));
            }
        }
        let partitions = spec
            .partitions
            .as_ref()
            .map(Partitions::new)
            .transpose()
            .map_err(DagError::Partitions)?;
        let schedule = match spec.schedule.as_ref().map(|s| match s {
            ScheduleSpec::Expr(expr) => Ok(expr.as_str()),
            ScheduleSpec::Assets(a) => Err(a),
        }) {
            None => Schedule::None,
            Some(Err(assets)) => Schedule::Assets(assets.clone()),
            Some(Ok("partitions")) => {
                if !partitions.as_ref().is_some_and(Partitions::is_time_based) {
                    return Err(DagError::InvalidSchedule {
                        schedule: "partitions".into(),
                        reason: "needs time partitions (`daily`, `hourly` or `cron`)".into(),
                    });
                }
                Schedule::Partitions
            }
            Some(Ok(expr)) => {
                if partitions.as_ref().is_some_and(Partitions::is_time_based) {
                    return Err(DagError::InvalidSchedule {
                        schedule: expr.to_owned(),
                        reason: "time-partitioned DAGs use `schedule: partitions`".into(),
                    });
                }
                let cron = expr
                    .parse::<Cron>()
                    .map_err(|e| DagError::InvalidSchedule {
                        schedule: expr.to_owned(),
                        reason: e.to_string(),
                    })?;
                let tz = match &spec.timezone {
                    None => chrono_tz::UTC,
                    Some(name) => name
                        .parse::<chrono_tz::Tz>()
                        .map_err(|_| DagError::InvalidTimezone(name.clone()))?,
                };
                Schedule::Cron(Box::new(cron), tz)
            }
        };
        if spec.timezone.is_some() && !matches!(schedule, Schedule::Cron(..)) {
            return Err(DagError::TimezoneWithoutCron);
        }
        let scheduled = !matches!(schedule, Schedule::None);
        for (name, param) in &spec.params {
            crate::params::check(name, param, scheduled).map_err(|reason| {
                DagError::InvalidParam {
                    name: name.clone(),
                    reason,
                }
            })?;
        }
        let catches_up = match schedule {
            Schedule::Partitions => true,
            Schedule::Cron(..) => partitions.is_none(),
            Schedule::None | Schedule::Assets(_) => false,
        };
        if spec.catchup && !catches_up {
            return Err(DagError::InvalidCatchup);
        }
        let mut producers: HashMap<&str, &str> = HashMap::new();
        for task in &spec.tasks {
            for Output { key, .. } in &task.outputs {
                if !is_valid_asset_key(key) {
                    return Err(DagError::InvalidAssetKey {
                        task: task.id.clone(),
                        key: key.clone(),
                    });
                }
                if let Some(first) = producers.insert(key, &task.id) {
                    return Err(DagError::DuplicateOutput {
                        asset: key.clone(),
                        first: first.to_owned(),
                        second: task.id.clone(),
                    });
                }
            }
        }
        // Where its outputs live: valid, and no two the same data.
        let mut located: Vec<(&str, &str)> = spec
            .tasks
            .iter()
            .flat_map(|t| &t.outputs)
            .filter_map(|o| Some((o.key.as_str(), o.location.as_deref()?)))
            .collect();
        located.sort_unstable();
        for (i, (key, location)) in located.iter().enumerate() {
            crate::location::check(location, partitions.is_some()).map_err(|reason| {
                DagError::InvalidLocation {
                    asset: (*key).to_owned(),
                    reason,
                }
            })?;
            if let Some((other, _)) = located[i + 1..]
                .iter()
                .find(|(_, l)| crate::location::overlap(location, l))
            {
                return Err(DagError::OverlappingLocations {
                    first: (*key).to_owned(),
                    second: (*other).to_owned(),
                });
            }
        }

        if let Schedule::Assets(a) = &schedule {
            let invalid = |reason: String| DagError::InvalidSchedule {
                schedule: ScheduleSpec::Assets(a.clone()).to_string(),
                reason,
            };
            if a.assets.is_empty() {
                return Err(invalid("needs at least one asset".into()));
            }
            let mut seen = std::collections::HashSet::new();
            for key in &a.assets {
                if !is_valid_asset_key(key) {
                    return Err(invalid(format!("`{key}` is not a valid asset key")));
                }
                if !seen.insert(key) {
                    return Err(invalid(format!("`{key}` is listed twice")));
                }
                if spec
                    .tasks
                    .iter()
                    .any(|t| t.outputs.iter().any(|o| o.key == *key))
                {
                    return Err(invalid(format!(
                        "`{key}` is also an output of this DAG, so it would trigger itself"
                    )));
                }
            }
            if a.mapping == Mapping::Window
                && !partitions.as_ref().is_some_and(Partitions::is_time_based)
            {
                return Err(invalid("`mapping: window` needs time partitions".into()));
            }
        }

        let mut graph = DiGraph::with_capacity(spec.tasks.len(), spec.tasks.len());
        let mut index = HashMap::with_capacity(spec.tasks.len());
        for (i, task) in spec.tasks.iter().enumerate() {
            if !is_valid_task_id(&task.id) {
                return Err(DagError::InvalidTaskId(task.id.clone()));
            }
            let node = graph.add_node(i);
            if index.insert(task.id.clone(), node).is_some() {
                return Err(DagError::DuplicateTask(task.id.clone()));
            }
        }

        for task in &spec.tasks {
            let downstream = index[&task.id];
            for dep in &task.depends_on {
                let upstream = *index.get(dep).ok_or_else(|| DagError::UnknownDependency {
                    task: task.id.clone(),
                    dependency: dep.clone(),
                })?;
                if graph.contains_edge(upstream, downstream) {
                    return Err(DagError::DuplicateDependency {
                        task: task.id.clone(),
                        dependency: dep.clone(),
                    });
                }
                graph.add_edge(upstream, downstream, ());
            }
        }

        // petgraph finds (and names) a cycle; the order itself comes from
        // `stable_order`, so tasks nothing orders stay as written.
        toposort(&graph, None)
            .map_err(|cycle| DagError::Cycle(spec.tasks[graph[cycle.node_id()]].id.clone()))?;
        let topo = stable_order(&graph);

        Ok(Self {
            spec,
            graph,
            index,
            topo,
            schedule,
            partitions,
        })
    }

    pub fn name(&self) -> &str {
        &self.spec.name
    }

    /// The DAG's partitions, if it is partitioned.
    pub fn partitions(&self) -> Option<&Partitions> {
        self.partitions.as_ref()
    }

    /// The inputs of a DAG run by asset materializations (`schedule: {
    /// assets: [...] }`).
    pub fn asset_schedule(&self) -> Option<&AssetSchedule> {
        match &self.schedule {
            Schedule::Assets(a) => Some(a),
            _ => None,
        }
    }

    /// Every param of a run given `given`: those values, checked, and the
    /// defaults of the rest.
    pub fn resolve_params(
        &self,
        given: &BTreeMap<String, String>,
    ) -> Result<BTreeMap<String, String>, ParamError> {
        crate::params::resolve(&self.spec.params, given)
    }

    /// The time zone a cron schedule is read in (`UTC` unless the DAG sets
    /// `timezone`); `None` without a cron schedule.
    pub fn timezone(&self) -> Option<&'static str> {
        match &self.schedule {
            Schedule::Cron(_, tz) => Some(tz.name()),
            _ => None,
        }
    }

    /// Whether runs are created as time partitions close (`schedule:
    /// partitions`).
    pub fn schedules_partitions(&self) -> bool {
        matches!(self.schedule, Schedule::Partitions)
    }

    /// First scheduled time strictly after `t` (for `schedule: partitions`,
    /// when the next window closes), or `None` for unscheduled DAGs.
    pub fn next_fire_after(&self, t: DateTime<Utc>) -> Option<DateTime<Utc>> {
        match &self.schedule {
            Schedule::None | Schedule::Assets(_) => None,
            Schedule::Cron(cron, tz) => cron
                .find_next_occurrence(&t.with_timezone(tz), false)
                .ok()
                .map(|t| t.with_timezone(&Utc)),
            Schedule::Partitions => self
                .partitions
                .as_ref()?
                .next_to_close_after(t)?
                .window
                .map(|w| w.end),
        }
    }

    /// Cron ticks at or before `until`, newest first (for catching up);
    /// nothing for DAGs without a cron schedule.
    pub fn fires_up_to(&self, until: DateTime<Utc>) -> impl Iterator<Item = DateTime<Utc>> + '_ {
        let cron = match &self.schedule {
            Schedule::Cron(cron, tz) => Some((cron, *tz)),
            _ => None,
        };
        let mut next = cron.and_then(|(c, tz)| {
            c.find_previous_occurrence(&until.with_timezone(&tz), true)
                .ok()
        });
        std::iter::from_fn(move || {
            let tick = next?;
            next = cron.and_then(|(c, _)| c.find_previous_occurrence(&tick, false).ok());
            Some(tick.with_timezone(&Utc))
        })
    }

    /// `tasks` and everything downstream of them, in execution order.
    pub fn with_downstream<'a>(
        &self,
        tasks: impl IntoIterator<Item = &'a str>,
    ) -> Result<Vec<String>, DagError> {
        let mut marked = vec![false; self.spec.tasks.len()];
        let mut stack = Vec::new();
        for id in tasks {
            let pos = self
                .position(id)
                .ok_or_else(|| DagError::UnknownTask(id.to_owned()))?;
            stack.push(pos);
        }
        while let Some(pos) = stack.pop() {
            if !std::mem::replace(&mut marked[pos], true) {
                stack.extend(self.downstream_positions(pos));
            }
        }
        Ok(self
            .topo
            .iter()
            .map(|&n| self.graph[n])
            .filter(|&pos| marked[pos])
            .map(|pos| self.spec.tasks[pos].id.clone())
            .collect())
    }

    pub fn spec(&self) -> &DagSpec {
        &self.spec
    }

    pub fn len(&self) -> usize {
        self.spec.tasks.len()
    }

    pub fn is_empty(&self) -> bool {
        self.spec.tasks.is_empty()
    }

    pub fn task(&self, id: &str) -> Option<&TaskSpec> {
        self.index.get(id).map(|&n| &self.spec.tasks[self.graph[n]])
    }

    /// Task ids in a topological order (every task after all of its
    /// upstreams), keeping definition order where dependencies allow.
    pub fn topological_order(&self) -> impl Iterator<Item = &str> + '_ {
        self.topo
            .iter()
            .map(|&n| self.spec.tasks[self.graph[n]].id.as_str())
    }

    /// Direct upstream dependencies of `id`.
    pub fn upstream(&self, id: &str) -> impl Iterator<Item = &str> + '_ {
        self.neighbors(id, Direction::Incoming)
    }

    /// Tasks that directly depend on `id`.
    pub fn downstream(&self, id: &str) -> impl Iterator<Item = &str> + '_ {
        self.neighbors(id, Direction::Outgoing)
    }

    fn neighbors(&self, id: &str, dir: Direction) -> impl Iterator<Item = &str> + '_ {
        self.index.get(id).into_iter().flat_map(move |&n| {
            self.graph
                .neighbors_directed(n, dir)
                .map(|m| self.spec.tasks[self.graph[m]].id.as_str())
        })
    }

    /// Position of `id` in `spec().tasks`; the index-based accessors below
    /// use these positions so hot loops can work on `Vec`s instead of maps.
    pub fn position(&self, id: &str) -> Option<usize> {
        self.index.get(id).map(|&n| self.graph[n])
    }

    /// Positions of the direct upstreams of the task at `pos`.
    pub fn upstream_positions(&self, pos: usize) -> impl Iterator<Item = usize> + '_ {
        self.neighbor_positions(pos, Direction::Incoming)
    }

    /// Positions of the direct downstreams of the task at `pos`.
    pub fn downstream_positions(&self, pos: usize) -> impl Iterator<Item = usize> + '_ {
        self.neighbor_positions(pos, Direction::Outgoing)
    }

    fn neighbor_positions(&self, pos: usize, dir: Direction) -> impl Iterator<Item = usize> + '_ {
        // Nodes are added in spec order, so node index == position.
        self.graph
            .neighbors_directed(NodeIndex::new(pos), dir)
            .map(|n| self.graph[n])
    }

    /// Graphviz rendering of the dependency graph.
    pub fn to_dot(&self) -> String {
        let labelled = self
            .graph
            .map(|_, &i| self.spec.tasks[i].id.as_str(), |_, _| "");
        format!("{}", Dot::with_config(&labelled, &[Config::EdgeNoLabel]))
    }
}

/// Task ids and DAG names: path components (of log files), so neither
/// `.`, `..` nor anything hidden.
fn is_valid_task_id(id: &str) -> bool {
    !id.is_empty()
        && !id.starts_with('.')
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
}

/// The longest a delay or timeout may be: a century (anything longer is
/// "never", and would overflow the calendar when added to a date).
pub const MAX_DURATION_SECS: u64 = 100 * 366 * 86_400;

/// Checks `retry_delay`, `max_retry_delay` and `timeout` (in that order) of
/// `of`.
fn check_durations(of: &str, secs: [Option<u64>; 3]) -> Result<(), DagError> {
    for (field, secs) in ["retry_delay", "max_retry_delay", "timeout"]
        .into_iter()
        .zip(secs)
    {
        if secs.is_some_and(|s| s > MAX_DURATION_SECS) {
            return Err(DagError::TooLong {
                field,
                of: of.to_owned(),
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::{
        ConfigError, RunFuture, TaskContext, TaskOutcome, TaskRunner, parse_config,
    };
    use std::path::PathBuf;

    /// A runner whose config has one path to resolve, like the real ones.
    struct FileRunner;

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct FileConfig {
        path: PathBuf,
    }

    impl TaskRunner for FileRunner {
        fn kind(&self) -> &str {
            "file"
        }
        fn prepare(&self, config: &mut RunConfig, base_dir: &Path) -> Result<(), ConfigError> {
            let mut c: FileConfig = parse_config(config)?;
            crate::runner::resolve_path(&mut c.path, base_dir);
            *config = crate::runner::to_config(&c);
            Ok(())
        }
        fn run<'a>(&'a self, _: &'a RunConfig, _: &'a TaskContext) -> RunFuture<'a> {
            Box::pin(async { TaskOutcome::Success })
        }
    }

    fn registry() -> RunnerRegistry {
        let mut r = RunnerRegistry::new();
        r.register(FileRunner);
        r
    }

    fn parse(yaml: &str) -> Result<Dag, DagError> {
        Dag::from_yaml_str(yaml, Path::new("/base"), &registry())
    }

    #[test]
    fn outputs_are_keys_or_keys_with_locations() {
        let dag = parse(
            "name: o\npartitions: { daily: { start: 2026-01-01 } }\ntasks:\n  - id: t\n    outputs:\n      - lake/plain\n      - { key: lake/orders, location: \"s3://lake/orders/{partition}/\" }\n    run: { type: empty }\n",
        )
        .unwrap();
        assert_eq!(
            dag.spec().tasks[0].outputs,
            [
                Output::new("lake/plain"),
                Output {
                    key: "lake/orders".into(),
                    location: Some("s3://lake/orders/{partition}/".into()),
                },
            ]
        );
        // Without a location, an output is written as before, so the
        // versions of DAGs that don't use locations don't change.
        assert_eq!(
            serde_json::to_value(&dag.spec().tasks[0].outputs).unwrap(),
            serde_json::json!([
                "lake/plain",
                { "key": "lake/orders", "location": "s3://lake/orders/{partition}/" },
            ])
        );
    }

    #[test]
    fn locations_are_checked_when_a_dag_is_loaded() {
        let with = |partitions: &str, outputs: &str| {
            parse(&format!(
                "name: o\n{partitions}tasks:\n  - {{ id: a, outputs: {outputs}, run: {{ type: empty }} }}\n  - {{ id: b, outputs: [{{ key: lake/b, location: \"s3://lake/b/\" }}], run: {{ type: empty }} }}\n"
            ))
        };
        let daily = "partitions: { daily: { start: 2026-01-01 } }\n";
        assert!(
            with(
                daily,
                "[{ key: lake/a, location: \"s3://lake/a/{partition}/\" }]"
            )
            .is_ok()
        );
        match with(
            daily,
            "[{ key: lake/a, location: \"s3://lake/a/{date}/\" }]",
        ) {
            Err(DagError::InvalidLocation { asset, reason }) => {
                assert_eq!(asset, "lake/a");
                assert!(reason.contains("{date}"), "{reason}");
            }
            other => panic!("expected InvalidLocation, got {other:?}"),
        }
        assert!(matches!(
            with(
                "",
                "[{ key: lake/a, location: \"s3://lake/a/{partition}/\" }]"
            ),
            Err(DagError::InvalidLocation { .. })
        ));
        // Two of its own outputs can't claim the same data either.
        match with("", "[{ key: lake/a, location: \"s3://lake/b/a/\" }]") {
            Err(DagError::OverlappingLocations { first, second }) => {
                assert_eq!((first.as_str(), second.as_str()), ("lake/a", "lake/b"));
            }
            other => panic!("expected OverlappingLocations, got {other:?}"),
        }
    }

    #[test]
    fn names_ids_and_durations_stay_within_bounds() {
        // Names end up in paths (logs) and run ids: no `..` or `/`.
        for name in ["../../etc", "/abs", "a/b", ".hidden", "a b"] {
            let dag = parse(&format!(
                "name: '{name}'\ntasks:\n  - {{ id: a, run: {{ type: empty }} }}\n"
            ));
            assert!(
                matches!(dag, Err(DagError::InvalidName(_))),
                "{name}: {dag:?}"
            );
        }
        assert!(
            parse("name: etl.daily-v2_x\ntasks:\n  - { id: a, run: { type: empty } }\n").is_ok()
        );
        for id in ["..", ".", ".a"] {
            let dag = parse(&format!(
                "name: x\ntasks:\n  - {{ id: '{id}', run: {{ type: empty }} }}\n"
            ));
            assert!(
                matches!(dag, Err(DagError::InvalidTaskId(_))),
                "{id}: {dag:?}"
            );
        }
        // Past any calendar: refused, not left to overflow at run time.
        for field in ["retry_delay", "max_retry_delay", "timeout"] {
            let dag = parse(&format!(
                "name: x\ntasks:\n  - {{ id: a, {field}: 100000000d, run: {{ type: empty }} }}\n"
            ));
            assert!(
                matches!(dag, Err(DagError::TooLong { .. })),
                "{field}: {dag:?}"
            );
            let dag = parse(&format!(
                "name: x\ndefaults: {{ {field}: 100000000d }}\ntasks:\n  - {{ id: a, run: {{ type: empty }} }}\n"
            ));
            assert!(
                matches!(dag, Err(DagError::TooLong { .. })),
                "defaults {field}: {dag:?}"
            );
        }
        assert!(
            parse("name: x\ntasks:\n  - { id: a, timeout: 3650d, run: { type: empty } }\n").is_ok()
        );
    }

    const DIAMOND: &str = r#"
name: diamond
defaults:
  retries: 2
tasks:
  - id: a
    run: { type: empty }
  - id: b
    depends_on: [a]
    retries: 0
    run: { type: empty }
  - id: c
    depends_on: [a]
    run: { type: file, path: mods/c.wat }
  - id: d
    depends_on: [b, c]
    run: { type: file, path: /abs/d }
"#;

    #[test]
    fn parses_and_orders_diamond() {
        let dag = parse(DIAMOND).unwrap();
        let order: Vec<_> = dag.topological_order().collect();
        let pos = |id| order.iter().position(|t| *t == id).unwrap();
        assert!(pos("a") < pos("b") && pos("a") < pos("c"));
        assert!(pos("b") < pos("d") && pos("c") < pos("d"));

        let mut up: Vec<_> = dag.upstream("d").collect();
        up.sort();
        assert_eq!(up, ["b", "c"]);
        let mut down: Vec<_> = dag.downstream("a").collect();
        down.sort();
        assert_eq!(down, ["b", "c"]);
    }

    #[test]
    fn applies_defaults_and_overrides() {
        let dag = parse(DIAMOND).unwrap();
        let d = &dag.spec().defaults;
        assert_eq!(dag.task("a").unwrap().effective_retries(d), 2);
        assert_eq!(dag.task("b").unwrap().effective_retries(d), 0);
        assert_eq!(dag.task("a").unwrap().effective_timeout_secs(d), None);
    }

    #[test]
    fn runners_normalise_their_config() {
        let dag = parse(DIAMOND).unwrap();
        let path = |id: &str| {
            dag.task(id).unwrap().run.config["path"]
                .as_str()
                .unwrap()
                .to_owned()
        };
        assert_eq!(path("c"), "/base/mods/c.wat");
        assert_eq!(path("d"), "/abs/d");
        assert_eq!(dag.task("a").unwrap().run.kind, "empty");
    }

    #[test]
    fn rejects_unknown_runner_types() {
        let err =
            parse("name: x\ntasks:\n  - { id: a, run: { type: docker, image: x } }\n").unwrap_err();
        assert!(
            matches!(err, DagError::UnknownRunner { ref task, ref kind, ref known }
                if task == "a" && kind == "docker" && known.contains("empty") && known.contains("file")),
            "{err}"
        );
    }

    #[test]
    fn rejects_invalid_runner_config() {
        let err =
            parse("name: x\ntasks:\n  - { id: a, run: { type: file, pth: x } }\n").unwrap_err();
        assert!(
            matches!(err, DagError::InvalidRunConfig { ref task, ref kind, ref reason }
                if task == "a" && kind == "file" && reason.contains("pth")),
            "{err}"
        );
        let err = parse("name: x\ntasks:\n  - { id: a, run: { type: empty, command: [x] } }\n")
            .unwrap_err();
        assert!(matches!(err, DagError::InvalidRunConfig { .. }), "{err}");
    }

    #[test]
    fn rejects_cycles() {
        let err = parse(
            r#"
name: cyclic
tasks:
  - { id: a, depends_on: [c], run: { type: empty } }
  - { id: b, depends_on: [a], run: { type: empty } }
  - { id: c, depends_on: [b], run: { type: empty } }
"#,
        )
        .unwrap_err();
        assert!(matches!(err, DagError::Cycle(_)), "{err}");
    }

    #[test]
    fn rejects_self_dependency() {
        let err = parse(
            r#"
name: selfdep
tasks:
  - { id: a, depends_on: [a], run: { type: empty } }
"#,
        )
        .unwrap_err();
        assert!(matches!(err, DagError::Cycle(ref t) if t == "a"), "{err}");
    }

    #[test]
    fn rejects_structural_errors() {
        let unknown = parse(
            r#"
name: x
tasks:
  - { id: a, depends_on: [nope], run: { type: empty } }
"#,
        );
        assert!(matches!(unknown, Err(DagError::UnknownDependency { .. })));

        let dup = parse(
            r#"
name: x
tasks:
  - { id: a, run: { type: empty } }
  - { id: a, run: { type: empty } }
"#,
        );
        assert!(matches!(dup, Err(DagError::DuplicateTask(_))));

        let bad_id = parse(
            r#"
name: x
tasks:
  - { id: "a b", run: { type: empty } }
"#,
        );
        assert!(matches!(bad_id, Err(DagError::InvalidTaskId(_))));

        let unknown_field = parse(
            r#"
name: x
tasks:
  - { id: a, dependson: [b], run: { type: empty } }
"#,
        );
        assert!(matches!(unknown_field, Err(DagError::Yaml(_))));
    }

    #[test]
    fn max_active_runs_defaults_to_one_and_must_be_positive() {
        let dag = parse(DIAMOND).unwrap();
        assert_eq!(dag.spec().max_active_runs, 1);
        // The default is not serialised, so existing DAGs keep their hash.
        let json = serde_json::to_string(dag.spec()).unwrap();
        assert!(!json.contains("max_active_runs"), "{json}");

        let four =
            parse("name: x\nmax_active_runs: 4\ntasks:\n  - { id: a, run: { type: empty } }\n")
                .unwrap();
        assert_eq!(four.spec().max_active_runs, 4);
        let zero =
            parse("name: x\nmax_active_runs: 0\ntasks:\n  - { id: a, run: { type: empty } }\n");
        assert!(matches!(zero, Err(DagError::ZeroActiveRuns)), "{zero:?}");
    }

    #[test]
    fn collects_tasks_with_their_downstream() {
        let dag = parse(DIAMOND).unwrap();
        // In execution order (the DAG's topological order), each once.
        let order: Vec<&str> = dag.topological_order().collect();
        let in_order = |ids: &[&str]| -> Vec<String> {
            order
                .iter()
                .filter(|t| ids.contains(t))
                .map(|t| (*t).to_owned())
                .collect()
        };
        assert_eq!(dag.with_downstream(["b"]).unwrap(), ["b", "d"]);
        assert_eq!(
            dag.with_downstream(["c", "b", "c"]).unwrap(),
            in_order(&["b", "c", "d"])
        );
        assert_eq!(dag.with_downstream(["a"]).unwrap(), order);
        assert_eq!(dag.with_downstream(["d"]).unwrap(), ["d"]);
        let err = dag.with_downstream(["nope"]).unwrap_err();
        assert!(
            matches!(err, DagError::UnknownTask(ref t) if t == "nope"),
            "{err}"
        );
    }

    #[test]
    fn topological_order_follows_the_definition_where_it_can() {
        // Nothing forces an order between the roots or the middle tasks, so
        // they keep the order they were written in (what people expect to
        // see, e.g. as grid rows).
        let dag = parse(
            r#"
name: x
tasks:
  - { id: zeta, run: { type: empty } }
  - { id: alpha, run: { type: empty } }
  - { id: mid2, depends_on: [zeta], run: { type: empty } }
  - { id: mid1, depends_on: [alpha], run: { type: empty } }
  - { id: end, depends_on: [mid1, mid2], run: { type: empty } }
  - { id: early, depends_on: [end], run: { type: empty } }
"#,
        )
        .unwrap();
        let order: Vec<_> = dag.topological_order().collect();
        assert_eq!(order, ["zeta", "alpha", "mid2", "mid1", "end", "early"]);

        // Dependencies still win over definition order.
        let dag = parse(
            r#"
name: y
tasks:
  - { id: last, depends_on: [first], run: { type: empty } }
  - { id: first, run: { type: empty } }
"#,
        )
        .unwrap();
        assert_eq!(
            dag.topological_order().collect::<Vec<_>>(),
            ["first", "last"]
        );
    }

    #[test]
    fn spec_round_trips_through_json() {
        let dag = parse(DIAMOND).unwrap();
        let json = serde_json::to_string(dag.spec()).unwrap();
        let back: DagSpec = serde_json::from_str(&json).unwrap();
        assert_eq!(&back, dag.spec());
    }

    #[test]
    fn renders_dot() {
        let dot = parse(DIAMOND).unwrap().to_dot();
        assert!(dot.starts_with("digraph"));
        assert!(dot.contains("\"d\""));
    }

    #[test]
    fn parses_trigger_rules() {
        let dag = parse(
            r#"
name: rules
tasks:
  - { id: a, run: { type: empty } }
  - { id: cleanup, depends_on: [a], trigger_rule: all_done, run: { type: empty } }
  - { id: alert, depends_on: [a], trigger_rule: one_failed, run: { type: empty } }
"#,
        )
        .unwrap();
        assert_eq!(dag.task("a").unwrap().trigger_rule, TriggerRule::AllSuccess);
        assert_eq!(
            dag.task("cleanup").unwrap().trigger_rule,
            TriggerRule::AllDone
        );
        assert_eq!(
            dag.task("alert").unwrap().trigger_rule,
            TriggerRule::OneFailed
        );

        let bad = parse(
            r#"
name: rules
tasks:
  - { id: a, trigger_rule: sometimes, run: { type: empty } }
"#,
        );
        assert!(matches!(bad, Err(DagError::Yaml(_))));
    }

    fn scheduled(schedule: &str) -> Result<Dag, DagError> {
        parse(&format!(
            "name: s\nschedule: \"{schedule}\"\ntasks:\n  - {{ id: a, run: {{ type: empty }} }}\n"
        ))
    }

    fn utc(s: &str) -> DateTime<Utc> {
        s.parse().unwrap()
    }

    #[test]
    fn computes_next_fire_times() {
        let daily = scheduled("0 0 * * *").unwrap();
        assert_eq!(
            daily.next_fire_after(utc("2026-01-01T12:00:00Z")),
            Some(utc("2026-01-02T00:00:00Z"))
        );
        // Strictly after: firing exactly on a boundary moves to the next one.
        assert_eq!(
            daily.next_fire_after(utc("2026-01-02T00:00:00Z")),
            Some(utc("2026-01-03T00:00:00Z"))
        );
        let every_10s = scheduled("*/10 * * * * *").unwrap();
        assert_eq!(
            every_10s.next_fire_after(utc("2026-01-01T12:00:05Z")),
            Some(utc("2026-01-01T12:00:10Z"))
        );
        assert_eq!(parse(DIAMOND).unwrap().next_fire_after(Utc::now()), None);
    }

    #[test]
    fn retries_back_off_exponentially_with_equal_jitter() {
        use std::time::Duration;
        let yaml = "name: r\ndefaults: { retry_delay_secs: 10, retry_exponential_backoff: true, max_retry_delay_secs: 60 }\ntasks:\n  - { id: t, run: { type: empty } }\n  - { id: fixed, retry_delay_secs: 10, retry_exponential_backoff: false, run: { type: empty } }\n";
        let dag = Dag::from_yaml_str(yaml, Path::new("."), &registry()).unwrap();
        let spec = dag.spec();
        let (t, fixed) = (&spec.tasks[0], &spec.tasks[1]);
        for try_number in 1..=8 {
            let full = Duration::from_secs((10u64 << (try_number - 1)).min(60));
            let wait = t.retry_delay(&spec.defaults, "run-1", try_number);
            assert!(
                full / 2 <= wait && wait <= full,
                "try {try_number}: {wait:?} outside [{:?}, {full:?}]",
                full / 2
            );
            // The same for every scheduler that computes it.
            assert_eq!(wait, t.retry_delay(&spec.defaults, "run-1", try_number));
            // Fixed delays stay exact.
            assert_eq!(
                fixed.retry_delay(&spec.defaults, "run-1", try_number),
                Duration::from_secs(10)
            );
        }
        // Tasks of different runs that failed together spread out over
        // the second half of the delay.
        let waits: Vec<Duration> = (0..200)
            .map(|i| t.retry_delay(&spec.defaults, &format!("run-{i}"), 1))
            .collect();
        let (low, high) = (
            waits
                .iter()
                .filter(|w| **w < Duration::from_millis(7500))
                .count(),
            waits
                .iter()
                .filter(|w| **w >= Duration::from_millis(7500))
                .count(),
        );
        assert!(low > 60 && high > 60, "{low} early, {high} late");
        // Huge attempt numbers don't overflow; the cap holds.
        assert!(t.retry_delay(&spec.defaults, "r", 200) <= Duration::from_secs(60));
        // No backoff by default.
        let plain = parse(DIAMOND).unwrap();
        let p = &plain.spec().tasks[0];
        assert_eq!(
            p.retry_delay(&plain.spec().defaults, "r", 3),
            Duration::ZERO
        );
    }

    #[test]
    fn tasks_can_use_pools_and_priorities() {
        let yaml = "name: p\npriority: 5\ndefaults: { pool: warehouse }\ntasks:\n  - { id: a, run: { type: empty } }\n  - { id: b, pool: api, priority: 9, run: { type: empty } }\n";
        let dag = Dag::from_yaml_str(yaml, Path::new("."), &registry()).unwrap();
        let spec = dag.spec();
        let (a, b) = (&spec.tasks[0], &spec.tasks[1]);
        assert_eq!(a.effective_pool(&spec.defaults), Some("warehouse"));
        assert_eq!(b.effective_pool(&spec.defaults), Some("api"));
        assert_eq!(a.effective_priority(spec), 5);
        assert_eq!(b.effective_priority(spec), 9);
        let plain = parse(DIAMOND).unwrap();
        let t = &plain.spec().tasks[0];
        assert_eq!(t.effective_pool(&plain.spec().defaults), None);
        assert_eq!(t.effective_priority(plain.spec()), 0);
        // Pool names are checked where they are written.
        for bad in ["defaults: { pool: 'no spaces' }\n", ""] {
            let task_pool = if bad.is_empty() { ", pool: ''" } else { "" };
            let yaml = format!(
                "name: p\n{bad}tasks:\n  - {{ id: a{task_pool}, run: {{ type: empty }} }}\n"
            );
            assert!(
                matches!(
                    Dag::from_yaml_str(&yaml, Path::new("."), &registry()),
                    Err(DagError::InvalidPool(_))
                ),
                "{yaml}"
            );
        }
        // DAGs that don't use them keep their hash.
        let yaml = serde_json::to_string(plain.spec()).unwrap();
        assert!(
            !yaml.contains("pool") && !yaml.contains("priority"),
            "{yaml}"
        );
    }

    #[test]
    fn cron_dags_can_catch_up_on_missed_ticks() {
        let yaml = "name: c\nschedule: '0 * * * *'\ncatchup: true\ntasks:\n  - { id: t, run: { type: empty } }\n";
        let dag = Dag::from_yaml_str(yaml, Path::new("."), &registry()).unwrap();
        assert!(dag.spec().catchup);
        let ticks: Vec<_> = dag
            .fires_up_to(utc("2026-01-01T03:00:00Z"))
            .take(3)
            .collect();
        assert_eq!(
            ticks,
            [
                utc("2026-01-01T03:00:00Z"),
                utc("2026-01-01T02:00:00Z"),
                utc("2026-01-01T01:00:00Z"),
            ]
        );
        assert_eq!(
            dag.fires_up_to(utc("2026-01-01T03:30:00Z")).next(),
            Some(utc("2026-01-01T03:00:00Z"))
        );
        // Only cron schedules have ticks.
        assert_eq!(parse(DIAMOND).unwrap().fires_up_to(Utc::now()).next(), None);
    }

    #[test]
    fn rejects_invalid_schedules() {
        for bad in ["every day", "61 * * * *", ""] {
            assert!(
                matches!(scheduled(bad), Err(DagError::InvalidSchedule { .. })),
                "{bad:?} was accepted"
            );
        }
    }

    const PARTITIONED: &str = r#"
name: orders_daily
partitions: { daily: { start: 2026-01-01 } }
schedule: partitions
catchup: true
max_active_runs: 4
tasks:
  - id: extract
    run: { type: empty }
  - id: load
    depends_on: [extract]
    outputs: [lake/orders, lake/order_lines]
    run: { type: empty }
"#;

    #[test]
    fn parses_partitions_and_outputs() {
        let dag = parse(PARTITIONED).unwrap();
        let spec = dag.spec();
        assert_eq!(
            spec.partitions,
            Some(crate::PartitionsDef::Daily {
                start: "2026-01-01".into()
            })
        );
        assert!(spec.catchup);
        assert_eq!(
            dag.task("load").unwrap().outputs,
            [Output::new("lake/orders"), Output::new("lake/order_lines")]
        );
        assert!(dag.task("extract").unwrap().outputs.is_empty());
        assert!(dag.schedules_partitions());
        let partitions = dag.partitions().unwrap();
        assert_eq!(
            partitions.partition("2026-09-23").unwrap().key,
            "2026-09-23"
        );
        // Fires when a window closes.
        assert_eq!(
            dag.next_fire_after(utc("2026-09-23T10:00:00Z")),
            Some(utc("2026-09-24T00:00:00Z"))
        );
        // Round-trips through the stored (JSON) form.
        let json = serde_json::to_string(spec).unwrap();
        assert_eq!(&serde_json::from_str::<DagSpec>(&json).unwrap(), spec);
    }

    #[test]
    fn unpartitioned_dags_keep_their_stored_form() {
        // New fields are left out at their defaults, so snapshots (and
        // their hashes) of existing DAGs don't change.
        let dag = parse(DIAMOND).unwrap();
        let json = serde_json::to_string(dag.spec()).unwrap();
        for field in ["partitions", "catchup", "outputs"] {
            assert!(!json.contains(field), "{field} in {json}");
        }
        assert!(dag.partitions().is_none());
        assert!(!dag.schedules_partitions());
    }

    #[test]
    fn partitioned_dags_may_also_run_on_a_cron_schedule_or_by_hand() {
        let dag = parse(
            "name: p\npartitions: { static: [eu, us] }\ntasks:\n  - { id: a, run: { type: empty } }\n",
        )
        .unwrap();
        assert!(!dag.schedules_partitions());
        assert_eq!(dag.next_fire_after(utc("2026-01-01T00:00:00Z")), None);
        let dag = parse(
            "name: p\npartitions: { static: [eu] }\nschedule: '0 0 * * *'\ntasks:\n  - { id: a, run: { type: empty } }\n",
        )
        .unwrap();
        assert!(dag.next_fire_after(utc("2026-01-01T00:00:00Z")).is_some());
        // A cron tick of a time-partitioned DAG wouldn't say which window it
        // is for; `schedule: partitions` does.
        assert!(matches!(
            parse(
                "name: p\npartitions: { daily: { start: 2026-01-01 } }\nschedule: '0 0 * * *'\ntasks:\n  - { id: a, run: { type: empty } }\n",
            ),
            Err(DagError::InvalidSchedule { .. })
        ));
    }

    #[test]
    fn rejects_bad_partition_settings() {
        let with = |extra: &str, outputs: &str| {
            parse(&format!(
                "name: p\n{extra}\ntasks:\n  - {{ id: a, outputs: {outputs}, run: {{ type: empty }} }}\n  - {{ id: b, run: {{ type: empty }} }}\n"
            ))
        };
        assert!(matches!(
            with("partitions: { daily: { start: someday } }", "[]"),
            Err(DagError::Partitions(_))
        ));
        // `schedule: partitions` needs partitions, and windows to close.
        assert!(matches!(
            with("schedule: partitions", "[]"),
            Err(DagError::InvalidSchedule { .. })
        ));
        assert!(matches!(
            with("schedule: partitions\npartitions: { static: [eu] }", "[]"),
            Err(DagError::InvalidSchedule { .. })
        ));
        // Catching up means scheduling missed windows or ticks.
        assert!(matches!(
            with(
                "catchup: true\npartitions: { daily: { start: 2026-01-01 } }",
                "[]"
            ),
            Err(DagError::InvalidCatchup)
        ));
        assert!(matches!(
            with("catchup: true", "[]"),
            Err(DagError::InvalidCatchup)
        ));
        // Static partitions on a cron schedule get a run per key per tick,
        // which isn't caught up.
        assert!(matches!(
            with(
                "catchup: true\nschedule: '0 3 * * *'\npartitions: { static: [eu, us] }",
                "[]"
            ),
            Err(DagError::InvalidCatchup)
        ));
        for bad in [
            "[Lake/Orders]",
            "[lake//orders]",
            "[/lake]",
            "[lake/]",
            "[\"lake orders\"]",
            "[\"\"]",
        ] {
            assert!(
                matches!(with("", bad), Err(DagError::InvalidAssetKey { .. })),
                "{bad} was accepted"
            );
        }
        assert!(with("", "[lake/orders.v2, raw_events, a-b/c_d/e.f]").is_ok());
        assert!(matches!(
            with("", "[lake/orders, lake/orders]"),
            Err(DagError::DuplicateOutput { .. })
        ));
        let two_producers = parse(
            "name: p\ntasks:\n  - { id: a, outputs: [x], run: { type: empty } }\n  - { id: b, outputs: [x], run: { type: empty } }\n",
        );
        match two_producers {
            Err(DagError::DuplicateOutput {
                asset,
                first,
                second,
            }) => {
                assert_eq!(
                    (asset.as_str(), first.as_str(), second.as_str()),
                    ("x", "a", "b")
                );
            }
            other => panic!("expected DuplicateOutput, got {other:?}"),
        }
    }

    #[test]
    fn parses_asset_schedules() {
        let dag = parse(
            "name: revenue\npartitions: { daily: { start: 2026-01-01 } }\nschedule: { assets: [lake/orders, lake/fx] }\ntasks:\n  - { id: a, outputs: [marts/revenue], run: { type: empty } }\n",
        )
        .unwrap();
        let s = dag.asset_schedule().expect("asset schedule");
        assert_eq!(s.assets, ["lake/orders", "lake/fx"]);
        assert_eq!(s.mapping, Mapping::Identity);
        // Runs come from materializations, not the clock.
        assert_eq!(dag.next_fire_after(utc("2026-01-01T00:00:00Z")), None);
        assert!(!dag.schedules_partitions());
        assert_eq!(
            dag.spec().schedule.as_ref().unwrap().to_string(),
            "assets: lake/orders, lake/fx"
        );

        let hourly_to_daily = parse(
            "name: daily\npartitions: { daily: { start: 2026-01-01 } }\nschedule: { assets: [raw/events], mapping: window }\ntasks:\n  - { id: a, run: { type: empty } }\n",
        )
        .unwrap();
        assert_eq!(
            hourly_to_daily.asset_schedule().unwrap().mapping,
            Mapping::Window
        );
        assert_eq!(
            hourly_to_daily
                .spec()
                .schedule
                .as_ref()
                .unwrap()
                .to_string(),
            "assets: raw/events (window)"
        );

        // Cron schedules keep their plain string form, and hash.
        let cron = parse(DIAMOND).unwrap();
        assert!(cron.asset_schedule().is_none());
        let json = serde_json::to_string(scheduled("0 3 * * *").unwrap().spec()).unwrap();
        assert!(json.contains(r#""schedule":"0 3 * * *""#), "{json}");
        // And asset schedules round-trip.
        let json = serde_json::to_string(dag.spec()).unwrap();
        assert_eq!(&serde_json::from_str::<DagSpec>(&json).unwrap(), dag.spec());
    }

    #[test]
    fn rejects_bad_asset_schedules() {
        let with = |partitions: &str, schedule: &str, outputs: &str| {
            parse(&format!(
                "name: c\n{partitions}schedule: {schedule}\ntasks:\n  - {{ id: a, outputs: {outputs}, run: {{ type: empty }} }}\n"
            ))
        };
        let daily = "partitions: { daily: { start: 2026-01-01 } }\n";
        for (partitions, schedule, outputs) in [
            ("", "{ assets: [] }", "[]"),
            ("", "{ assets: [Bad Key] }", "[]"),
            ("", "{ assets: [a, a] }", "[]"),
            // A DAG can't consume what it writes.
            ("", "{ assets: [x] }", "[x]"),
            // Windows need time partitions.
            ("", "{ assets: [x], mapping: window }", "[]"),
            (
                "partitions: { static: [eu] }\n",
                "{ assets: [x], mapping: window }",
                "[]",
            ),
            // Catch-up is for partition schedules.
            (&format!("{daily}catchup: true\n"), "{ assets: [x] }", "[]"),
        ] {
            assert!(
                matches!(
                    with(partitions, schedule, outputs),
                    Err(DagError::InvalidSchedule { .. } | DagError::InvalidCatchup)
                ),
                "{partitions}{schedule} was accepted"
            );
        }
        assert!(
            serde_yaml_ng::from_str::<DagSpec>(
                "name: c\nschedule: { assets: [x], mapping: sideways }\ntasks: []\n"
            )
            .is_err()
        );
        assert!(with(daily, "{ assets: [x], mapping: window }", "[]").is_ok());
    }

    #[test]
    fn empty_runner_is_always_available() {
        let dag = Dag::from_yaml_str(
            "name: e\ntasks:\n  - { id: join, run: { type: empty } }\n",
            Path::new("/"),
            &RunnerRegistry::new(),
        )
        .unwrap();
        assert_eq!(
            dag.task("join").unwrap().run,
            RunSpec::new("empty", RunConfig::new())
        );
    }

    #[test]
    fn index_accessors_agree_with_ids() {
        let dag = parse(DIAMOND).unwrap();
        let ids = |ps: Vec<usize>| {
            let mut v: Vec<_> = ps
                .into_iter()
                .map(|p| dag.spec().tasks[p].id.as_str())
                .collect();
            v.sort();
            v
        };
        let d = dag.position("d").unwrap();
        assert_eq!(dag.spec().tasks[d].id, "d");
        assert_eq!(ids(dag.upstream_positions(d).collect()), ["b", "c"]);
        let a = dag.position("a").unwrap();
        assert_eq!(ids(dag.downstream_positions(a).collect()), ["b", "c"]);
        assert_eq!(dag.upstream_positions(a).count(), 0);
        assert_eq!(dag.position("nope"), None);
    }

    #[test]
    fn durations_are_seconds_or_amounts_with_units() {
        let yaml = "name: d\ndefaults: { timeout: 1h30m, retry_delay: 30s, max_retry_delay: 3600 }\ntasks:\n  - { id: t, timeout: 5m, run: { type: empty } }\n  - { id: old, timeout_secs: 7, retry_delay_secs: 2, max_retry_delay_secs: 9, run: { type: empty } }\n";
        let dag = Dag::from_yaml_str(yaml, Path::new("."), &registry()).unwrap();
        let spec = dag.spec();
        assert_eq!(spec.defaults.timeout_secs, Some(5400));
        assert_eq!(spec.defaults.retry_delay_secs, Some(30));
        assert_eq!(spec.defaults.max_retry_delay_secs, Some(3600));
        assert_eq!(spec.tasks[0].timeout_secs, Some(300));
        // The old names still load (files and stored versions).
        let old = &spec.tasks[1];
        assert_eq!(
            (
                old.timeout_secs,
                old.retry_delay_secs,
                old.max_retry_delay_secs
            ),
            (Some(7), Some(2), Some(9))
        );
        // Written back as seconds, under the new names.
        let json = serde_json::to_value(spec).unwrap();
        assert_eq!(json["defaults"]["timeout"], 5400);
        assert_eq!(json["tasks"][1]["retry_delay"], 2);
        assert!(json["tasks"][1].get("timeout_secs").is_none());

        let err = Dag::from_yaml_str(
            "name: d\ntasks:\n  - { id: t, timeout: 5 minutes, run: { type: empty } }\n",
            Path::new("."),
            &registry(),
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("5 minutes"), "{err}");
    }

    fn in_brussels(schedule: &str) -> Result<Dag, DagError> {
        Dag::from_yaml_str(
            &format!(
                "name: d\nschedule: \"{schedule}\"\ntimezone: Europe/Brussels\ntasks:\n  - {{ id: t, run: {{ type: empty }} }}\n"
            ),
            Path::new("."),
            &registry(),
        )
    }

    #[test]
    fn cron_schedules_follow_their_time_zone_across_daylight_saving() {
        let dag = in_brussels("0 9 * * *").unwrap();
        // 9:00 is 08:00 UTC in winter, 07:00 in summer.
        assert_eq!(
            dag.next_fire_after(utc("2026-01-10T00:00:00Z")),
            Some(utc("2026-01-10T08:00:00Z"))
        );
        assert_eq!(
            dag.next_fire_after(utc("2026-07-10T00:00:00Z")),
            Some(utc("2026-07-10T07:00:00Z"))
        );
        // Clocks go forward on 2026-03-29.
        let ticks: Vec<_> = dag
            .fires_up_to(utc("2026-03-30T00:00:00Z"))
            .take(3)
            .collect();
        assert_eq!(
            ticks,
            [
                utc("2026-03-29T07:00:00Z"),
                utc("2026-03-28T08:00:00Z"),
                utc("2026-03-27T08:00:00Z"),
            ]
        );
    }

    #[test]
    fn a_local_time_that_happens_twice_fires_once() {
        // 02:30 happens twice on 2026-10-25, when clocks go back.
        let dag = in_brussels("30 2 * * *").unwrap();
        let on_the_day = dag
            .fires_up_to(utc("2026-10-26T00:00:00Z"))
            .take_while(|t| *t >= utc("2026-10-24T22:00:00Z"))
            .count();
        assert_eq!(on_the_day, 1);
        // And one that doesn't happen (2026-03-29) makes no second run.
        let on_the_day = dag
            .fires_up_to(utc("2026-03-30T00:00:00Z"))
            .take_while(|t| *t >= utc("2026-03-28T23:00:00Z"))
            .count();
        assert!(on_the_day <= 1);
    }

    #[test]
    fn time_zones_are_checked() {
        let err = Dag::from_yaml_str(
            "name: d\nschedule: \"0 9 * * *\"\ntimezone: Mars/Olympus\ntasks:\n  - { id: t, run: { type: empty } }\n",
            Path::new("."),
            &registry(),
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("Mars/Olympus"), "{err}");
        // Only cron schedules have one.
        let err = Dag::from_yaml_str(
            "name: d\npartitions: { daily: { start: 2026-01-01 } }\nschedule: partitions\ntimezone: Europe/Brussels\ntasks:\n  - { id: t, run: { type: empty } }\n",
            Path::new("."),
            &registry(),
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("timezone"), "{err}");
        // UTC by default; left out of the definition when unset.
        let dag = Dag::from_yaml_str(
            "name: d\nschedule: \"0 9 * * *\"\ntasks:\n  - { id: t, run: { type: empty } }\n",
            Path::new("."),
            &registry(),
        )
        .unwrap();
        assert_eq!(
            dag.next_fire_after(utc("2026-07-10T00:00:00Z")),
            Some(utc("2026-07-10T09:00:00Z"))
        );
        assert!(
            serde_json::to_value(dag.spec())
                .unwrap()
                .get("timezone")
                .is_none()
        );
    }

    fn with_params(extra: &str, params: &str) -> Result<Dag, DagError> {
        Dag::from_yaml_str(
            &format!(
                "name: d\n{extra}params:\n{params}tasks:\n  - {{ id: t, run: {{ type: empty }} }}\n"
            ),
            Path::new("."),
            &registry(),
        )
    }

    fn given(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    #[test]
    fn runs_get_their_params_or_the_defaults() {
        let dag = with_params(
            "",
            "  days: { default: 7, description: How far back }\n  mode: { default: incremental, allowed: [incremental, full] }\n  dry_run: { default: false }\n",
        )
        .unwrap();
        let p = &dag.spec().params;
        assert_eq!(p["days"].default.as_deref(), Some("7"));
        assert_eq!(p["days"].description.as_deref(), Some("How far back"));
        assert_eq!(p["dry_run"].default.as_deref(), Some("false"));
        assert_eq!(p["mode"].allowed, ["incremental", "full"]);

        assert_eq!(
            dag.resolve_params(&given(&[])).unwrap(),
            given(&[("days", "7"), ("dry_run", "false"), ("mode", "incremental")])
        );
        assert_eq!(
            dag.resolve_params(&given(&[("days", "30"), ("mode", "full")]))
                .unwrap(),
            given(&[("days", "30"), ("dry_run", "false"), ("mode", "full")])
        );

        let err = dag.resolve_params(&given(&[("dayz", "1")])).unwrap_err();
        assert_eq!(err, ParamError::Unknown("dayz".into()));
        assert!(err.to_string().contains("dayz"), "{err}");
        let err = dag
            .resolve_params(&given(&[("mode", "partial")]))
            .unwrap_err();
        assert!(matches!(err, ParamError::NotAllowed { .. }), "{err:?}");
        let msg = err.to_string();
        assert!(
            msg.contains("partial") && msg.contains("incremental, full"),
            "{msg}"
        );

        let dag = with_params("", "  table: { description: Which one }\n").unwrap();
        let err = dag.resolve_params(&given(&[])).unwrap_err();
        assert_eq!(err, ParamError::Missing("table".into()));
        assert_eq!(
            dag.resolve_params(&given(&[("table", "orders")])).unwrap(),
            given(&[("table", "orders")])
        );
    }

    #[test]
    fn params_are_checked() {
        let msg = |r: Result<Dag, DagError>| match r {
            Ok(_) => panic!("accepted"),
            Err(e) => e.to_string(),
        };
        let err = msg(with_params("", "  Days: { default: 1 }\n"));
        assert!(err.contains("Days"), "{err}");
        let err = msg(with_params("", "  mode: { default: x, allowed: [a, b] }\n"));
        assert!(err.contains("mode") && err.contains('x'), "{err}");
        // Scheduled runs have no one to ask: every param needs a default.
        let err = msg(with_params("schedule: \"0 3 * * *\"\n", "  table: {}\n"));
        assert!(err.contains("table") && err.contains("default"), "{err}");
        with_params("schedule: \"0 3 * * *\"\n", "  table: { default: t }\n").unwrap();
        // Absent from the definition when there are none, keeping hashes.
        let dag = Dag::from_yaml_str(
            "name: d\ntasks:\n  - { id: t, run: { type: empty } }\n",
            Path::new("."),
            &registry(),
        )
        .unwrap();
        assert!(
            serde_json::to_value(dag.spec())
                .unwrap()
                .get("params")
                .is_none()
        );
    }
}
