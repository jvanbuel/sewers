//! The API's own types. They mirror the store's records but are defined
//! here, so storage can change without changing the public contract.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sewers_core::{Dag, DagRecord, RunRecord, TaskInstance};
use utoipa::ToSchema;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum RunState {
    Queued,
    Running,
    Success,
    Failed,
}

impl From<sewers_core::RunState> for RunState {
    fn from(s: sewers_core::RunState) -> Self {
        use sewers_core::RunState as S;
        match s {
            S::Queued => Self::Queued,
            S::Running => Self::Running,
            S::Success => Self::Success,
            S::Failed => Self::Failed,
        }
    }
}

impl From<TaskState> for sewers_core::TaskState {
    fn from(s: TaskState) -> Self {
        use sewers_core::TaskState as S;
        match s {
            TaskState::Pending => S::Pending,
            TaskState::Queued => S::Queued,
            TaskState::Running => S::Running,
            TaskState::UpForRetry => S::UpForRetry,
            TaskState::Success => S::Success,
            TaskState::Failed => S::Failed,
            TaskState::UpstreamFailed => S::UpstreamFailed,
            TaskState::Skipped => S::Skipped,
        }
    }
}

impl From<RunState> for sewers_core::RunState {
    fn from(s: RunState) -> Self {
        match s {
            RunState::Queued => Self::Queued,
            RunState::Running => Self::Running,
            RunState::Success => Self::Success,
            RunState::Failed => Self::Failed,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum TaskState {
    Pending,
    Queued,
    Running,
    UpForRetry,
    Success,
    Failed,
    UpstreamFailed,
    Skipped,
}

impl From<sewers_core::TaskState> for TaskState {
    fn from(s: sewers_core::TaskState) -> Self {
        use sewers_core::TaskState as S;
        match s {
            S::Pending => Self::Pending,
            S::Queued => Self::Queued,
            S::Running => Self::Running,
            S::UpForRetry => Self::UpForRetry,
            S::Success => Self::Success,
            S::Failed => Self::Failed,
            S::UpstreamFailed => Self::UpstreamFailed,
            S::Skipped => Self::Skipped,
        }
    }
}

/// What kind of failure a task's last error was: `user` (the task's own
/// fault; not retried), `external` (something it depends on), `timeout`,
/// `task` (a bug in it) or `unknown`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum FailureKind {
    User,
    External,
    Timeout,
    Task,
    Unknown,
}

impl From<FailureKind> for sewers_core::FailureKind {
    fn from(k: FailureKind) -> Self {
        match k {
            FailureKind::User => Self::User,
            FailureKind::External => Self::External,
            FailureKind::Timeout => Self::Timeout,
            FailureKind::Task => Self::Task,
            FailureKind::Unknown => Self::Unknown,
        }
    }
}

impl From<sewers_core::FailureKind> for FailureKind {
    fn from(k: sewers_core::FailureKind) -> Self {
        use sewers_core::FailureKind as K;
        match k {
            K::User => Self::User,
            K::External => Self::External,
            K::Timeout => Self::Timeout,
            K::Task => Self::Task,
            K::Unknown => Self::Unknown,
        }
    }
}

/// Serde name of a unit-like value, e.g. a trigger rule (`all_success`).
pub(crate) fn serde_name(value: &impl Serialize) -> String {
    match serde_json::to_value(value) {
        Ok(serde_json::Value::String(s)) => s,
        Ok(serde_json::Value::Object(map)) => map
            .get("kind")
            .and_then(|k| k.as_str())
            .unwrap_or_default()
            .to_owned(),
        _ => String::new(),
    }
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct Health {
    /// `ok` when the store answers.
    pub status: String,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct Login {
    /// The API token (`SEWERS_API_TOKEN`).
    pub token: String,
}

/// A run of a DAG.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct Run {
    pub run_id: String,
    pub dag: String,
    /// Snapshot of the DAG definition the run executes.
    pub dag_hash: String,
    pub state: RunState,
    /// What created it: `manual` or `schedule`.
    pub trigger: String,
    pub partition: Option<String>,
    /// Its params: the values it was given, and the defaults of the rest.
    pub params: BTreeMap<String, String>,
    /// The point in time the run is for (its schedule tick, or creation).
    pub logical_time: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub ended_at: Option<DateTime<Utc>>,
}

impl From<RunRecord> for Run {
    fn from(r: RunRecord) -> Self {
        Self {
            trigger: serde_name(&r.trigger),
            run_id: r.run_id,
            dag: r.dag_name,
            dag_hash: r.dag_hash,
            state: r.state.into(),
            partition: r.partition,
            params: r.params,
            logical_time: r.logical_time,
            created_at: r.created_at,
            started_at: r.started_at,
            ended_at: r.ended_at,
        }
    }
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct RunList {
    pub runs: Vec<Run>,
    /// Pass as `cursor` for the next page; absent on the last page.
    pub next: Option<String>,
}

/// A registered DAG, for listings.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct DagSummary {
    pub name: String,
    pub description: Option<String>,
    /// Cron expression, in `timezone`.
    pub schedule: Option<String>,
    /// The time zone of a cron schedule (IANA, `UTC` by default).
    pub timezone: Option<String>,
    pub paused: bool,
    /// Out of service: not served, and left out of lists by default.
    pub archived: bool,
    pub max_active_runs: u32,
    pub task_count: usize,
    /// Who registered it last: a user (a push), a scheduler (`sewers serve`
    /// with DAG files) or a tool.
    pub registered_by: String,
    /// When its current definition became current.
    pub registered_at: DateTime<Utc>,
    /// When it was last registered, whether or not that changed it.
    pub last_seen_at: DateTime<Utc>,
    pub next_fire: Option<DateTime<Utc>>,
    pub latest_run: Option<Run>,
}

impl DagSummary {
    pub(crate) fn new(record: DagRecord, dag: &Dag, latest_run: Option<Run>) -> Self {
        let spec = dag.spec();
        Self {
            description: spec.description.clone(),
            schedule: spec.schedule.as_ref().map(ToString::to_string),
            timezone: dag.timezone().map(str::to_owned),
            task_count: dag.len(),
            next_fire: dag.next_fire_after(Utc::now()),
            latest_run,
            name: record.name,
            paused: record.paused,
            archived: record.archived,
            max_active_runs: record.max_active_runs,
            registered_by: record.registered_by,
            registered_at: record.registered_at,
            last_seen_at: record.last_seen_at,
        }
    }
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct DagList {
    pub dags: Vec<DagSummary>,
}

/// A task of a DAG definition.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct TaskDef {
    pub id: String,
    pub depends_on: Vec<String>,
    /// Runner type, e.g. `process` or `wasm`.
    pub runner: String,
    pub trigger_rule: String,
    pub retries: u32,
    pub retry_delay_secs: u64,
    pub timeout_secs: Option<u64>,
    /// Assets it writes.
    pub outputs: Vec<String>,
}

/// A DAG's current definition and settings.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct DagDetail {
    pub name: String,
    pub description: Option<String>,
    pub schedule: Option<String>,
    /// The time zone of a cron schedule (IANA, `UTC` by default).
    pub timezone: Option<String>,
    pub paused: bool,
    /// Out of service: not served, and left out of lists by default.
    pub archived: bool,
    pub max_active_runs: u32,
    pub max_active_tasks: usize,
    pub dag_hash: String,
    pub next_fire: Option<DateTime<Utc>>,
    /// How runs are partitioned, e.g. `daily from 2026-01-01`; a run needs
    /// one of its partitions.
    pub partitions: Option<String>,
    /// Assets whose materializations trigger it (`schedule: { assets }`).
    pub inputs: Vec<String>,
    /// What a run can be given, by name.
    pub params: Vec<ParamDef>,
    /// In execution order.
    pub tasks: Vec<TaskDef>,
    /// What the caller may do to this DAG (`read`, `trigger`, `pause`, …,
    /// and `purge` for admins), so a UI can hide the rest.
    pub allowed: Vec<String>,
}

impl DagDetail {
    pub(crate) fn new(record: DagRecord, dag: &Dag, allowed: Vec<String>) -> Self {
        let spec = dag.spec();
        let tasks = dag
            .topological_order()
            .map(|id| {
                let t = dag.task(id).expect("ids come from the DAG");
                TaskDef {
                    id: t.id.clone(),
                    depends_on: t.depends_on.clone(),
                    runner: t.run.kind.clone(),
                    trigger_rule: serde_name(&t.trigger_rule),
                    retries: t.effective_retries(&spec.defaults),
                    retry_delay_secs: t.effective_retry_delay_secs(&spec.defaults),
                    timeout_secs: t.effective_timeout_secs(&spec.defaults),
                    outputs: t.outputs.iter().map(|o| o.key.clone()).collect(),
                }
            })
            .collect();
        Self {
            description: spec.description.clone(),
            schedule: spec.schedule.as_ref().map(ToString::to_string),
            timezone: dag.timezone().map(str::to_owned),
            max_active_tasks: spec.max_active_tasks,
            next_fire: dag.next_fire_after(Utc::now()),
            partitions: spec.partitions.as_ref().map(ToString::to_string),
            inputs: dag
                .asset_schedule()
                .map(|a| a.assets.clone())
                .unwrap_or_default(),
            params: spec
                .params
                .iter()
                .map(|(name, p)| ParamDef {
                    name: name.clone(),
                    default: p.default.clone(),
                    description: p.description.clone(),
                    allowed: p.allowed.clone(),
                })
                .collect(),
            tasks,
            allowed,
            name: record.name,
            paused: record.paused,
            archived: record.archived,
            max_active_runs: record.max_active_runs,
            dag_hash: record.dag_hash,
        }
    }
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct GraphNode {
    pub id: String,
    pub runner: String,
}

/// `from` must finish before `to` may start.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct GraphEdge {
    pub from: String,
    pub to: String,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct Graph {
    /// In execution order.
    pub nodes: Vec<GraphNode>,
    pub edges: Vec<GraphEdge>,
}

impl Graph {
    pub(crate) fn of(dag: &Dag) -> Self {
        let nodes = dag
            .topological_order()
            .map(|id| GraphNode {
                id: id.to_owned(),
                runner: dag.task(id).expect("from the DAG").run.kind.clone(),
            })
            .collect();
        let edges = dag
            .topological_order()
            .flat_map(|to| {
                dag.upstream(to).map(move |from| GraphEdge {
                    from: from.to_owned(),
                    to: to.to_owned(),
                })
            })
            .collect();
        Self { nodes, edges }
    }
}

/// One task's state within one run.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct TaskRun {
    pub task_id: String,
    pub state: TaskState,
    /// Attempts started so far.
    pub try_number: u32,
    pub started_at: Option<DateTime<Utc>>,
    pub ended_at: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
    /// What kind of failure `last_error` was.
    pub failure: Option<FailureKind>,
    /// For a task waiting to retry: when it will.
    pub retry_at: Option<DateTime<Utc>>,
    /// Where the latest attempt's log is (on the scheduler's host for now).
    pub log_path: Option<String>,
    /// What the latest attempt was dispatched with, recorded when it
    /// started: its runner (`type`) and settings, the environment file's
    /// filled in as they were then; `env` variables by name only.
    pub dispatched_with: Option<BTreeMap<String, serde_json::Value>>,
}

impl From<TaskInstance> for TaskRun {
    fn from(ti: TaskInstance) -> Self {
        Self {
            task_id: ti.task_id,
            state: ti.state.into(),
            try_number: ti.try_number,
            started_at: ti.started_at,
            ended_at: ti.ended_at,
            last_error: ti.last_error,
            failure: ti.failure.map(Into::into),
            retry_at: None,
            log_path: ti.log_path.map(|p| p.to_string_lossy().into_owned()),
            dispatched_with: match ti.dispatched_with {
                Some(serde_json::Value::Object(map)) => Some(map.into_iter().collect()),
                _ => None,
            },
        }
    }
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct TaskRunList {
    /// In execution order.
    pub tasks: Vec<TaskRun>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct GridCell {
    pub state: TaskState,
    pub try_number: u32,
    /// When the latest attempt started and ended (the UI shades a cell by
    /// how long it took).
    pub started_at: Option<DateTime<Utc>>,
    pub ended_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct GridRun {
    pub run: Run,
    /// By task id.
    pub tasks: BTreeMap<String, GridCell>,
}

/// Recent runs of a DAG by task, for the grid view.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct Grid {
    /// Task ids in execution order (the grid's rows).
    pub tasks: Vec<String>,
    /// Newest first (the grid's columns).
    pub runs: Vec<GridRun>,
}

/// An asset: written by a DAG (`producer`), or by a system outside sewers
/// (`producer` is null).
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct Asset {
    pub key: String,
    pub producer: Option<String>,
    /// How it's partitioned, e.g. `daily from 2026-01-01`.
    pub partitions: Option<String>,
    pub description: Option<String>,
    /// Where it lives, as its producer declared it (`{partition}` stands
    /// for a partition's key); no other asset's location overlaps it.
    pub location: Option<String>,
}

impl From<sewers_core::AssetRecord> for Asset {
    fn from(a: sewers_core::AssetRecord) -> Self {
        Self {
            key: a.key,
            producer: a.producer,
            partitions: a.partitions.map(|p| p.to_string()),
            description: a.description,
            location: a.location,
        }
    }
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct AssetList {
    /// By key.
    pub assets: Vec<Asset>,
}

/// An external system reports that it wrote (a partition of) an asset.
#[derive(Debug, Default, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct NewMaterialization {
    /// Required for partitioned assets, e.g. `2026-09-23`.
    #[serde(default)]
    pub partition: Option<String>,
    /// Which system wrote it (default `api`).
    #[serde(default)]
    pub by: Option<String>,
}

/// A record that (a partition of) an asset was written: by a task
/// (`dag`, `run_id`, `task_id`, `try_number`) or by an external system
/// (`by`).
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct Materialization {
    pub id: u64,
    pub asset: String,
    pub partition: Option<String>,
    pub dag: Option<String>,
    pub run_id: Option<String>,
    pub task_id: Option<String>,
    pub try_number: Option<u32>,
    pub by: Option<String>,
    pub at: DateTime<Utc>,
}

impl From<sewers_core::Materialization> for Materialization {
    fn from(m: sewers_core::Materialization) -> Self {
        let (dag, run_id, task_id, try_number, by) = match m.producer {
            sewers_core::Producer::Task(t) => (
                Some(t.dag),
                Some(t.run_id),
                Some(t.task_id),
                Some(t.try_number),
                None,
            ),
            sewers_core::Producer::External { by } => (None, None, None, None, Some(by)),
        };
        Self {
            id: m.id,
            asset: m.asset,
            partition: m.partition,
            dag,
            run_id,
            task_id,
            try_number,
            by,
            at: m.at,
        }
    }
}

/// `PATCH /dags/{dag}`.
#[derive(Debug, Default, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct DagPatch {
    pub paused: Option<bool>,
    /// Archive it (needs `push`), or restore it.
    pub archived: Option<bool>,
}

/// After `PUT /dags/{dag}` or going back to an earlier version.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct PushedDag {
    /// Whether the DAG's current definition changed (false: it already
    /// was this one).
    pub changed: bool,
    pub dag: DagDetail,
}

/// One definition a DAG had.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct DagVersion {
    pub dag_hash: String,
    /// When it became current.
    pub registered_at: DateTime<Utc>,
    /// The user, scheduler or tool that registered it.
    pub registered_by: String,
    /// Whether it is the DAG's current definition.
    pub current: bool,
    pub task_count: usize,
    pub schedule: Option<String>,
}

/// A DAG's definitions, newest first.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct DagVersionList {
    pub versions: Vec<DagVersion>,
}

/// A setting that differs between two definitions; `old` or `new` is
/// missing if it was added or removed.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct FieldChange {
    /// Dotted path, e.g. `run.image`; lists are compared whole.
    pub path: String,
    pub old: Option<serde_json::Value>,
    pub new: Option<serde_json::Value>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct TaskChange {
    pub task_id: String,
    pub fields: Vec<FieldChange>,
}

/// What a version changed, from `from` (null: nothing before it) to `to`.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct DagDiff {
    pub from: Option<String>,
    pub to: String,
    /// The DAG's own settings.
    pub fields: Vec<FieldChange>,
    pub tasks_added: Vec<String>,
    pub tasks_removed: Vec<String>,
    pub tasks_changed: Vec<TaskChange>,
}

impl DagDiff {
    pub(crate) fn new(from: Option<String>, to: String, d: sewers_core::diff::DagDiff) -> Self {
        let field = |f: sewers_core::diff::FieldChange| FieldChange {
            path: f.path,
            old: f.old,
            new: f.new,
        };
        Self {
            from,
            to,
            fields: d.fields.into_iter().map(field).collect(),
            tasks_added: d.tasks_added,
            tasks_removed: d.tasks_removed,
            tasks_changed: d
                .tasks_changed
                .into_iter()
                .map(|t| TaskChange {
                    task_id: t.task_id,
                    fields: t.fields.into_iter().map(field).collect(),
                })
                .collect(),
        }
    }
}

/// A definition of a DAG, as stored: relative paths resolved.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct DagDefinition {
    pub dag_hash: String,
    /// The DAG, in the format of a DAG file (JSON).
    pub definition: serde_json::Value,
}

/// `POST /dags/{dag}/runs`.
#[derive(Debug, Default, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct NewRun {
    /// Required for partitioned DAGs.
    #[serde(default)]
    pub partition: Option<String>,
    /// Values of the DAG's params; the others get their defaults.
    #[serde(default)]
    pub params: BTreeMap<String, String>,
}

/// A param a run can be given.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct ParamDef {
    pub name: String,
    /// The value of runs that aren't given one; without it, runs need one.
    pub default: Option<String>,
    pub description: Option<String>,
    /// The only values allowed (any, when empty).
    pub allowed: Vec<String>,
}

/// `POST /dags/{dag}/backfills`: a run per partition from `from` to `to`
/// (both included; every static partition when both are absent).
#[derive(Debug, Default, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct NewBackfill {
    #[serde(default)]
    pub from: Option<String>,
    #[serde(default)]
    pub to: Option<String>,
    /// Skip partitions every output of the DAG has been materialized for.
    #[serde(default)]
    pub missing_only: bool,
    /// Params of every run, as for [`NewRun`].
    #[serde(default)]
    pub params: BTreeMap<String, String>,
}

/// What purging a DAG deleted.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct Purged {
    pub dag: String,
    pub runs: usize,
    pub versions: usize,
    pub backfills: usize,
    pub materializations: usize,
    /// Assets it wrote, which another DAG may write now.
    pub assets: Vec<String>,
}

/// A backfill: what was asked for, what it queued and skipped, and how
/// far its runs are.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct Backfill {
    pub id: String,
    pub dag: String,
    /// The range asked for; neither for every static partition.
    pub from: Option<String>,
    pub to: Option<String>,
    pub missing_only: bool,
    /// The params of every run.
    pub params: BTreeMap<String, String>,
    /// Who asked.
    pub by: String,
    pub created_at: DateTime<Utc>,
    /// Run ids, in partition order.
    pub queued: Vec<String>,
    pub skipped: Vec<BackfillSkip>,
    /// Its runs by state now.
    pub progress: BackfillProgress,
}

/// How many of a backfill's runs are in each state.
#[derive(Debug, Default, Serialize, Deserialize, ToSchema)]
pub struct BackfillProgress {
    pub queued: usize,
    pub running: usize,
    pub success: usize,
    pub failed: usize,
}

impl BackfillProgress {
    pub(crate) fn of<'a>(runs: impl IntoIterator<Item = &'a RunRecord>) -> Self {
        let mut p = Self::default();
        for run in runs {
            *match run.state {
                sewers_core::RunState::Queued => &mut p.queued,
                sewers_core::RunState::Running => &mut p.running,
                sewers_core::RunState::Success => &mut p.success,
                sewers_core::RunState::Failed => &mut p.failed,
            } += 1;
        }
        p
    }
}

/// A backfill and its runs, in partition order.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct BackfillDetail {
    pub backfill: Backfill,
    pub runs: Vec<Run>,
}

/// A DAG's backfills, newest first.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct BackfillList {
    pub backfills: Vec<Backfill>,
}

/// The runs of a backfill that were told to stop (those not finished).
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct BackfillCancelled {
    pub cancelled: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct BackfillSkip {
    pub partition: String,
    /// `active` (a run of it is queued or running: `run_id`) or
    /// `materialized` (with `missing_only`).
    pub reason: String,
    pub run_id: Option<String>,
}

impl Backfill {
    /// `b`, with the progress of `runs` (its runs).
    pub(crate) fn new(b: sewers_core::ops::Backfill, runs: &[RunRecord]) -> Self {
        Self {
            progress: BackfillProgress::of(runs),
            id: b.id,
            dag: b.dag,
            from: b.from,
            to: b.to,
            missing_only: b.missing_only,
            params: b.params,
            by: b.by,
            created_at: b.created_at,
            queued: b.queued,
            skipped: b
                .skipped
                .into_iter()
                .map(|(partition, why)| match why {
                    sewers_core::ops::BackfillSkip::Active(run) => BackfillSkip {
                        partition,
                        reason: "active".into(),
                        run_id: Some(run),
                    },
                    sewers_core::ops::BackfillSkip::Materialized => BackfillSkip {
                        partition,
                        reason: "materialized".into(),
                        run_id: None,
                    },
                })
                .collect(),
        }
    }
}

/// A command queued for the scheduler driving a run.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct CommandAccepted {
    pub id: u64,
    pub run_id: String,
}

/// `POST /runs/{run}/tasks/{task}/clear`.
#[derive(Debug, Default, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ClearTask {
    /// Also clear every task downstream of it.
    #[serde(default)]
    pub downstream: bool,
}

/// `POST /runs/{run}/tasks/{task}/mark`.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct MarkTask {
    /// A finished state: `success`, `failed`, `skipped` or
    /// `upstream_failed`.
    pub state: TaskState,
}

/// An asset, who writes it, who reads it, and its latest materialization.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct AssetDetail {
    pub key: String,
    /// The DAG that writes it; null for an asset written outside sewers.
    pub producer: Option<String>,
    pub partitions: Option<String>,
    pub description: Option<String>,
    /// Where it lives, as its producer declared it.
    pub location: Option<String>,
    /// DAGs triggered by it (`schedule: { assets }`).
    pub consumers: Vec<String>,
    pub latest: Option<Materialization>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct PartitionStatus {
    /// Null for an unpartitioned asset.
    pub key: Option<String>,
    /// `missing`, `materialized` or `stale`.
    pub status: String,
    /// The latest materialization's id.
    pub materialization: Option<u64>,
    /// For stale partitions: the inputs written again since.
    pub changed: Vec<String>,
}

impl PartitionStatus {
    pub(crate) fn new(key: Option<String>, s: sewers_core::ops::PartitionStatus) -> Self {
        use sewers_core::ops::PartitionStatus as S;
        let (status, materialization, changed) = match s {
            S::Missing => ("missing", None, Vec::new()),
            S::Materialized { id } => ("materialized", Some(id), Vec::new()),
            S::Stale { id, changed } => ("stale", Some(id), changed),
        };
        Self {
            key,
            status: status.into(),
            materialization,
            changed,
        }
    }
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct PartitionStatusList {
    /// In partition order.
    pub partitions: Vec<PartitionStatus>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct MaterializationList {
    /// Newest first.
    pub materializations: Vec<Materialization>,
    /// Pass as `cursor` for the next page; absent on the last page.
    pub next: Option<String>,
}

/// First event of a stream opened without a cursor: where "now" is.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct Hello {
    pub cursor: String,
}

/// One entry of the change feed (`GET /api/v1/events`). The SSE event
/// name is `type`, and the SSE id is `cursor` (send it back as
/// `Last-Event-ID` to resume).
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct ChangeEvent {
    pub cursor: String,
    pub at: DateTime<Utc>,
    #[serde(flatten)]
    pub change: ChangeData,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ChangeData {
    RunCreated {
        run_id: String,
        dag: String,
        state: RunState,
    },
    RunState {
        run_id: String,
        dag: String,
        state: RunState,
    },
    TaskState {
        run_id: String,
        dag: String,
        task_id: String,
        state: TaskState,
        try_number: u32,
    },
    /// Registered for the first time, or with a new definition.
    DagRegistered {
        dag: String,
        dag_hash: String,
    },
    DagPaused {
        dag: String,
        paused: bool,
    },
    /// Archived, or restored.
    DagArchived {
        dag: String,
        archived: bool,
    },
    /// Deleted with its history (see `POST /dags/{dag}/purge`).
    DagPurged {
        dag: String,
    },
    /// A command for the scheduler driving the run.
    Command {
        run_id: String,
        dag: String,
        id: u64,
    },
    /// A partition of an asset was written (`partition` is null for
    /// unpartitioned assets), by a DAG, or by an external system (`dag` is
    /// null); `id` identifies the materialization.
    Materialized {
        asset: String,
        partition: Option<String>,
        dag: Option<String>,
        id: u64,
    },
    /// A pool was created, resized or deleted, or its slots or waiting
    /// line changed.
    PoolChanged {
        pool: String,
    },
}

impl ChangeData {
    /// `None` for kinds this API version doesn't know.
    pub(crate) fn of(kind: sewers_core::ChangeKind) -> Option<Self> {
        use sewers_core::ChangeKind as K;
        Some(match kind {
            K::RunCreated { run_id, dag, state } => Self::RunCreated {
                run_id,
                dag,
                state: state.into(),
            },
            K::RunState { run_id, dag, state } => Self::RunState {
                run_id,
                dag,
                state: state.into(),
            },
            K::TaskState {
                run_id,
                dag,
                task_id,
                state,
                try_number,
            } => Self::TaskState {
                run_id,
                dag,
                task_id,
                state: state.into(),
                try_number,
            },
            K::DagRegistered { dag, dag_hash } => Self::DagRegistered { dag, dag_hash },
            K::DagPaused { dag, paused } => Self::DagPaused { dag, paused },
            K::DagArchived { dag, archived } => Self::DagArchived { dag, archived },
            K::DagPurged { dag } => Self::DagPurged { dag },
            K::Command { run_id, dag, id } => Self::Command { run_id, dag, id },
            K::Materialized {
                asset,
                partition,
                dag,
                id,
            } => Self::Materialized {
                asset,
                partition,
                dag,
                id,
            },
            K::PoolChanged { pool } => Self::PoolChanged { pool },
            _ => return None,
        })
    }

    /// What reading this change needs access to.
    pub(crate) fn resource(&self) -> crate::auth::Resource {
        use crate::auth::Resource;
        match self {
            Self::Materialized { asset, .. } => Resource::Asset(asset.clone()),
            // Pools are shared by every DAG.
            Self::PoolChanged { .. } => Resource::All,
            Self::RunCreated { dag, .. }
            | Self::RunState { dag, .. }
            | Self::TaskState { dag, .. }
            | Self::DagRegistered { dag, .. }
            | Self::DagPaused { dag, .. }
            | Self::DagArchived { dag, .. }
            | Self::DagPurged { dag }
            | Self::Command { dag, .. } => Resource::Dag(dag.clone()),
        }
    }

    /// The SSE event name.
    pub(crate) fn name(&self) -> &'static str {
        match self {
            Self::RunCreated { .. } => "run_created",
            Self::RunState { .. } => "run_state",
            Self::TaskState { .. } => "task_state",
            Self::DagRegistered { .. } => "dag_registered",
            Self::DagPaused { .. } => "dag_paused",
            Self::DagArchived { .. } => "dag_archived",
            Self::DagPurged { .. } => "dag_purged",
            Self::Command { .. } => "command",
            Self::Materialized { .. } => "materialized",
            Self::PoolChanged { .. } => "pool_changed",
        }
    }
}

/// A provider people can sign in with.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct SsoProvider {
    pub id: String,
    /// For the sign-in button.
    pub name: String,
    /// Where to send the browser to sign in (append `?next=/path`).
    pub login: String,
}

/// The single sign-on providers (none when it isn't set up).
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct SsoProviders {
    pub providers: Vec<SsoProvider>,
}

/// Signed out.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct Logout {
    /// Where to send the browser to sign out at the identity provider too
    /// (for people whose provider has `sign_out_at_provider`); it comes
    /// back to the UI.
    pub redirect: Option<String>,
}

/// Who the caller is.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct Me {
    /// The service account, or the person (`<provider>:<username>`); null
    /// for the root token (and when auth is off).
    pub user: Option<String>,
    /// `root`, `service_account`, `person` or `anonymous` (auth off).
    pub kind: String,
    /// A person's groups at their provider, as policy subjects
    /// (`group:<provider>/<group>`; only those some rule names).
    pub groups: Vec<String>,
    /// Whether the caller may manage users and policies.
    pub admin: bool,
    /// The caller's roles, directly or through other roles or groups.
    pub roles: Vec<String>,
}

/// A user (never their token).
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct UserInfo {
    pub name: String,
    /// Roles granted directly (`g` rules).
    pub roles: Vec<String>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct UserList {
    pub users: Vec<UserInfo>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct NewUser {
    /// Letters, digits and `_ . @ -`; not a built-in role's name.
    pub name: String,
    /// Roles to grant, e.g. `["viewer"]`.
    #[serde(default)]
    pub roles: Vec<String>,
}

/// A new user and their token, shown only this once.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct CreatedUser {
    pub name: String,
    pub token: String,
}

/// An access policy rule: `p` = `[subject, object, action]` (a user or role
/// may do `action` to `object`, e.g. `["team-a", "dag/team_a_*", "trigger"]`),
/// `g` = `[user or role, role]` (membership).
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct Policy {
    pub ptype: String,
    pub values: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct PolicyList {
    pub rules: Vec<Policy>,
}

impl From<sewers_core::PolicyRule> for Policy {
    fn from(r: sewers_core::PolicyRule) -> Self {
        Self {
            ptype: r.ptype,
            values: r.values,
        }
    }
}

impl From<Policy> for sewers_core::PolicyRule {
    fn from(p: Policy) -> Self {
        Self {
            ptype: p.ptype,
            values: p.values,
        }
    }
}

/// A pool: a shared limit on how many of its tasks run at once.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct PoolInfo {
    pub name: String,
    pub slots: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Slots held by tasks granted one.
    pub running: u32,
    /// Tasks waiting for a slot.
    pub waiting: u32,
    /// Its circuit breaker, if it has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub breaker: Option<BreakerInfo>,
}

impl From<sewers_core::PoolStatus> for PoolInfo {
    fn from(p: sewers_core::PoolStatus) -> Self {
        Self {
            name: p.pool.name,
            slots: p.pool.slots,
            description: p.pool.description,
            running: p.running,
            waiting: p.waiting,
            breaker: p.pool.breaker.map(|settings| BreakerInfo {
                settings: settings.into(),
                state: p.breaker.into(),
            }),
        }
    }
}

/// A pool's circuit breaker. It trips after `failures` failures pointing
/// at what the pool guards (each external error, and timeouts once per
/// DAG) within `window_secs`; then the pool hands out no slots for
/// `cooldown_secs`, after which one probe (the waiting task that usually
/// finishes soonest) has `probe_timeout_secs` to succeed and close it.
/// A failed probe opens it again for twice as long (up to an hour).
#[derive(Debug, Clone, Copy, Serialize, Deserialize, ToSchema)]
pub struct BreakerConfig {
    pub failures: u32,
    pub window_secs: u64,
    pub cooldown_secs: u64,
    pub probe_timeout_secs: u64,
}

impl From<sewers_core::BreakerSettings> for BreakerConfig {
    fn from(b: sewers_core::BreakerSettings) -> Self {
        Self {
            failures: b.failures,
            window_secs: b.window_secs,
            cooldown_secs: b.cooldown_secs,
            probe_timeout_secs: b.probe_timeout_secs,
        }
    }
}

impl From<BreakerConfig> for sewers_core::BreakerSettings {
    fn from(b: BreakerConfig) -> Self {
        Self {
            failures: b.failures,
            window_secs: b.window_secs,
            cooldown_secs: b.cooldown_secs,
            probe_timeout_secs: b.probe_timeout_secs,
        }
    }
}

/// A breaker's settings and where it is.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct BreakerInfo {
    #[serde(flatten)]
    pub settings: BreakerConfig,
    pub state: BreakerStatus,
}

/// Where a breaker is.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum BreakerStatus {
    /// Slots are handed out as usual.
    Closed,
    /// No slots until `until`.
    Open {
        until: DateTime<Utc>,
        cooldown_secs: u64,
    },
    /// Only the probe gets a slot; it must succeed by `deadline`.
    HalfOpen {
        probe_run: String,
        probe_task: String,
        deadline: DateTime<Utc>,
        cooldown_secs: u64,
    },
}

impl From<sewers_core::BreakerState> for BreakerStatus {
    fn from(s: sewers_core::BreakerState) -> Self {
        use sewers_core::BreakerState as S;
        match s {
            S::Closed => Self::Closed,
            S::Open {
                until,
                cooldown_secs,
            } => Self::Open {
                until,
                cooldown_secs,
            },
            S::HalfOpen {
                probe_run,
                probe_task,
                deadline,
                cooldown_secs,
            } => Self::HalfOpen {
                probe_run,
                probe_task,
                deadline,
                cooldown_secs,
            },
        }
    }
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct PoolList {
    pub pools: Vec<PoolInfo>,
}

/// A pool's settings, to create or change it.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct PoolSettings {
    /// Tasks of the pool running at once; 0 holds them all back.
    pub slots: u32,
    #[serde(default)]
    pub description: Option<String>,
    /// A circuit breaker; leaving it out removes the pool's.
    #[serde(default)]
    pub breaker: Option<BreakerConfig>,
}

/// A token sewers signed for an attempt of a run (never the token itself).
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct IssuedToken {
    pub jti: String,
    pub task_id: String,
    pub try_number: u32,
    pub attempt: String,
    /// `dag:<dag>:task:<task>`.
    pub subject: String,
    /// Who it was for: `sts.amazonaws.com`, `vault`, the issuer, ….
    pub audience: String,
    /// The key that signed it.
    pub kid: String,
    pub issued_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

impl From<sewers_core::IssuedToken> for IssuedToken {
    fn from(t: sewers_core::IssuedToken) -> Self {
        Self {
            jti: t.jti,
            task_id: t.task_id,
            try_number: t.try_number,
            attempt: t.attempt,
            subject: t.subject,
            audience: t.audience,
            kid: t.kid,
            issued_at: t.issued_at,
            expires_at: t.expires_at,
        }
    }
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct IssuedTokenList {
    /// Oldest first.
    pub tokens: Vec<IssuedToken>,
}
