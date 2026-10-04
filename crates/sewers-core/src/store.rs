//! Persisted records and the storage contract.
//!
//! The scheduler commits every state change through [`MetadataStore`]
//! *before* acting on it (a task is marked `running` before its runner is
//! invoked), so after a crash the store is an accurate record of what may
//! have started and a run can be resumed deterministically.

use std::collections::BTreeMap;
use std::future::Future;
use std::path::PathBuf;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::asset::{AssetDef, ConsumedInput};
use crate::dag::DagSpec;
use crate::partition::PartitionsDef;
use crate::state::{RunState, TaskState};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(from = "StoredRunRecord")]
pub struct RunRecord {
    pub run_id: String,
    pub dag_name: String,
    /// Content hash of the DAG snapshot this run executes (see
    /// [`MetadataStore::dag_snapshot`]), so a run can be resumed even if the
    /// YAML on disk has since changed. Identical definitions share a snapshot.
    pub dag_hash: String,
    pub state: RunState,
    /// What created the run.
    pub trigger: RunTrigger,
    /// The partition this run materialises, for partitioned DAGs.
    pub partition: Option<String>,
    /// The materializations of its input assets it was created for
    /// (asset-triggered runs; empty otherwise).
    pub inputs: Vec<ConsumedInput>,
    /// Its params (see [`crate::params`]): the values it was given, and the
    /// defaults of the rest when it was created.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub params: BTreeMap<String, String>,
    /// The point in time this run is *for*: its schedule tick, or its
    /// creation time for manual runs. Stable across retries and takeovers,
    /// so tasks can use it to process the same data slice every time.
    pub logical_time: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
    /// When it left `queued` (its creation time if it never queued).
    pub started_at: Option<DateTime<Utc>>,
    pub ended_at: Option<DateTime<Utc>>,
}

/// What created a run.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum RunTrigger {
    /// `sewers run`, or an explicit trigger through a tool.
    #[default]
    Manual,
    /// The DAG's `schedule`.
    Schedule,
    /// A backfill (one of the runs it queued, one per partition).
    Backfill { id: String },
    /// New materializations of the DAG's input assets (`schedule: {
    /// assets }`); the run records which ones in `inputs`.
    Asset,
}

/// On-disk form, accepting records written by older versions.
#[derive(Deserialize)]
struct StoredRunRecord {
    run_id: String,
    dag_name: String,
    dag_hash: String,
    state: RunState,
    #[serde(default)]
    trigger: RunTrigger,
    #[serde(default)]
    partition: Option<String>,
    #[serde(default)]
    inputs: Vec<ConsumedInput>,
    #[serde(default)]
    params: BTreeMap<String, String>,
    #[serde(default)]
    logical_time: Option<DateTime<Utc>>,
    created_at: DateTime<Utc>,
    /// Absent (outer `None`) before queueing existed, when every run
    /// started on creation; `null` for a run that hasn't started.
    #[serde(default, deserialize_with = "present")]
    started_at: Option<Option<DateTime<Utc>>>,
    ended_at: Option<DateTime<Utc>>,
}

/// Tells a present `null` (`Some(None)`) from an absent field (`None`).
fn present<'de, D, T>(d: D) -> Result<Option<Option<T>>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(d).map(Some)
}

impl From<StoredRunRecord> for RunRecord {
    fn from(r: StoredRunRecord) -> Self {
        Self {
            logical_time: r.logical_time.unwrap_or(r.created_at),
            started_at: r.started_at.unwrap_or(Some(r.created_at)),
            run_id: r.run_id,
            dag_name: r.dag_name,
            dag_hash: r.dag_hash,
            state: r.state,
            trigger: r.trigger,
            partition: r.partition,
            inputs: r.inputs,
            params: r.params,
            created_at: r.created_at,
            ended_at: r.ended_at,
        }
    }
}

/// A run to create; see [`MetadataStore::create_run_with`].
///
/// Defaults to a manual run for "now" that starts immediately.
#[derive(Debug, Clone)]
pub struct NewRun<'a> {
    pub run_id: &'a str,
    pub dag: &'a DagSpec,
    /// Defaults to the creation time.
    pub logical_time: Option<DateTime<Utc>>,
    pub partition: Option<String>,
    pub trigger: RunTrigger,
    /// See [`RunRecord::inputs`].
    pub inputs: Vec<ConsumedInput>,
    /// Values of the DAG's params; [`RunRecord::new`] adds the defaults of
    /// the rest. Check them first with [`crate::dag::Dag::resolve_params`].
    pub params: BTreeMap<String, String>,
    /// Created `queued` (waiting for [`MetadataStore::start_queued_runs`])
    /// rather than `running`.
    pub queued: bool,
}

impl<'a> NewRun<'a> {
    pub fn new(run_id: &'a str, dag: &'a DagSpec) -> Self {
        Self {
            run_id,
            dag,
            logical_time: None,
            partition: None,
            trigger: RunTrigger::Manual,
            inputs: Vec::new(),
            params: BTreeMap::new(),
            queued: false,
        }
    }

    pub fn params(mut self, params: BTreeMap<String, String>) -> Self {
        self.params = params;
        self
    }

    pub fn at(mut self, logical_time: DateTime<Utc>) -> Self {
        self.logical_time = Some(logical_time);
        self
    }

    pub fn partition(mut self, key: impl Into<String>) -> Self {
        self.partition = Some(key.into());
        self
    }

    pub fn trigger(mut self, trigger: RunTrigger) -> Self {
        self.trigger = trigger;
        self
    }

    pub fn queued(mut self) -> Self {
        self.queued = true;
        self
    }

    pub fn inputs(mut self, inputs: Vec<ConsumedInput>) -> Self {
        self.inputs = inputs;
        self
    }
}

impl RunRecord {
    /// The record a store writes for `new`, created at `now`.
    pub fn new(new: &NewRun<'_>, now: DateTime<Utc>) -> Self {
        Self {
            run_id: new.run_id.to_owned(),
            dag_name: new.dag.name.clone(),
            dag_hash: dag_hash(new.dag),
            state: if new.queued {
                RunState::Queued
            } else {
                RunState::Running
            },
            trigger: new.trigger.clone(),
            partition: new.partition.clone(),
            inputs: new.inputs.clone(),
            params: {
                let mut params = crate::params::defaults(&new.dag.params);
                params.extend(new.params.clone());
                params
            },
            logical_time: new.logical_time.unwrap_or(now),
            created_at: now,
            started_at: (!new.queued).then_some(now),
            ended_at: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskInstance {
    pub task_id: String,
    pub state: TaskState,
    /// Number of attempts started so far (1-based once running).
    pub try_number: u32,
    pub started_at: Option<DateTime<Utc>>,
    pub ended_at: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
    /// What kind of failure `last_error` was.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<crate::runner::FailureKind>,
    pub log_path: Option<PathBuf>,
    /// What the latest attempt was dispatched with: its runner (`type`)
    /// and settings, the environment file's filled in as they were then
    /// (see [`crate::runner::dispatch_record`]). Where it ran, as a fact.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dispatched_with: Option<serde_json::Value>,
}

impl TaskInstance {
    pub fn new(task_id: impl Into<String>) -> Self {
        Self {
            task_id: task_id.into(),
            state: TaskState::Pending,
            try_number: 0,
            started_at: None,
            ended_at: None,
            last_error: None,
            failure: None,
            log_path: None,
            dispatched_with: None,
        }
    }
}

/// Which runs [`MetadataStore::query_runs`] returns: every filter that is
/// set must match. Results are newest first.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunQuery {
    pub dag: Option<String>,
    /// Any of these states; all states when empty.
    pub states: Vec<RunState>,
    pub partition: Option<String>,
    /// Only the runs of this backfill.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backfill: Option<String>,
    /// Only runs with a task whose last failure was of this kind.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<crate::runner::FailureKind>,
    /// Continue after this position (from a previous page's `next`).
    pub after: Option<RunCursor>,
    /// Page size; `0` returns nothing.
    pub limit: usize,
}

/// A backfill: what was asked for, and what it queued and skipped. Its
/// runs carry its id ([`RunTrigger::Backfill`]), so how far it got is in
/// their states.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackfillRecord {
    pub id: String,
    pub dag: String,
    /// The range asked for; neither for every static partition.
    pub from: Option<String>,
    pub to: Option<String>,
    /// Whether partitions every output had been materialized for were
    /// skipped.
    pub missing_only: bool,
    /// The params of every run (defaults filled in).
    #[serde(default)]
    pub params: BTreeMap<String, String>,
    /// Who asked: a user, or the tool (`cli`).
    pub by: String,
    pub created_at: DateTime<Utc>,
    /// Ids of the runs it queued, in partition order (recorded before
    /// they are created: if that fails part-way, some are missing).
    pub queued: Vec<String>,
    /// Partitions it left alone, and why.
    pub skipped: Vec<(String, BackfillSkip)>,
}

/// Up to `limit` of `backfills` (of `dag`, or all), newest first: for
/// [`MetadataStore::list_backfills`] in stores that filter in memory.
pub fn newest_backfills<'a>(
    backfills: impl IntoIterator<Item = &'a BackfillRecord>,
    dag: Option<&str>,
    limit: usize,
) -> Vec<BackfillRecord> {
    let mut found: Vec<BackfillRecord> = backfills
        .into_iter()
        .filter(|b| dag.is_none_or(|d| b.dag == d))
        .cloned()
        .collect();
    found.sort_by(|a, b| (b.created_at, &b.id).cmp(&(a.created_at, &a.id)));
    found.truncate(limit);
    found
}

/// What [`MetadataStore::purge_dag`] deleted.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PurgeReport {
    pub runs: usize,
    pub versions: usize,
    pub backfills: usize,
    pub materializations: usize,
    /// Assets it wrote, released from the registry.
    pub assets: Vec<String>,
}

/// Why a backfill skipped a partition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BackfillSkip {
    /// This run of it is queued or running.
    Active(String),
    /// Every output of the DAG has been materialised for it (with
    /// `missing_only`).
    Materialized,
}

/// A position in the newest-first order of runs: `(created_at, run_id)`,
/// both descending.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunCursor {
    pub created_at: DateTime<Utc>,
    pub run_id: String,
}

impl RunCursor {
    pub fn of(run: &RunRecord) -> Self {
        Self {
            created_at: run.created_at,
            run_id: run.run_id.clone(),
        }
    }

    /// Whether `run` comes after this position in newest-first order.
    pub fn precedes(&self, run: &RunRecord) -> bool {
        (run.created_at, run.run_id.as_str()) < (self.created_at, self.run_id.as_str())
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct RunPage {
    pub runs: Vec<RunRecord>,
    /// Set when more runs may follow; pass it as [`RunQuery::after`].
    pub next: Option<RunCursor>,
}

impl RunQuery {
    /// Whether `run` passes the filters (not the cursor).
    pub fn matches(&self, run: &RunRecord) -> bool {
        self.dag.as_ref().is_none_or(|d| *d == run.dag_name)
            && (self.states.is_empty() || self.states.contains(&run.state))
            && self
                .partition
                .as_ref()
                .is_none_or(|p| run.partition.as_ref() == Some(p))
            && self
                .backfill
                .as_ref()
                .is_none_or(|b| matches!(&run.trigger, RunTrigger::Backfill { id } if id == b))
    }

    /// Builds the page from up to `limit + 1` matching runs in order.
    pub fn page(&self, mut runs: Vec<RunRecord>) -> RunPage {
        let more = runs.len() > self.limit;
        runs.truncate(self.limit);
        let next = if more {
            runs.last().map(RunCursor::of)
        } else {
            None
        };
        RunPage { runs, next }
    }
}

/// A position in the change feed. Ordered: later changes have greater
/// cursors, and a store never makes a change readable after one with a
/// greater cursor has been read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ChangeCursor {
    pub seq: u64,
}

impl std::fmt::Display for ChangeCursor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.seq)
    }
}

impl std::str::FromStr for ChangeCursor {
    type Err = std::num::ParseIntError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(Self { seq: s.parse()? })
    }
}

/// One entry of the change feed: something a write changed, recorded in the
/// same transaction as the write.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Change {
    pub cursor: ChangeCursor,
    pub at: DateTime<Utc>,
    pub kind: ChangeKind,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ChangeKind {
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
    /// A DAG was registered for the first time or with a new definition
    /// (not on heartbeats).
    DagRegistered {
        dag: String,
        dag_hash: String,
    },
    DagPaused {
        dag: String,
        paused: bool,
    },
    /// A DAG was archived, or restored (`archived: false`), which
    /// registering an archived DAG again does too.
    DagArchived {
        dag: String,
        archived: bool,
    },
    /// A task wrote a partition of an asset (see
    /// [`MetadataStore::commit_tasks`]).
    Materialized {
        asset: String,
        partition: Option<String>,
        /// The producing DAG (none for an external system).
        dag: Option<String>,
        /// The [`Materialization::id`].
        id: u64,
    },
    /// Users or access policy rules changed; API processes reload them.
    AccessChanged,
    /// A pool was created, resized or deleted, or its slots or waiting
    /// line changed so that a waiting task may now get a slot.
    PoolChanged {
        pool: String,
    },
    /// A command for the scheduler driving the run (see
    /// [`MetadataStore::push_command`]).
    Command {
        run_id: String,
        dag: String,
        id: u64,
    },
    /// An archived DAG and its history were deleted (see
    /// [`MetadataStore::purge_dag`]).
    DagPurged {
        dag: String,
    },
}

/// An instruction for whichever scheduler drives a run. A command is
/// applied at least once: a scheduler that dies between applying and
/// acknowledging it leaves it for the next. Cancelling and marking twice
/// changes nothing; clearing twice may run the tasks once more, which
/// tasks allow for anyway (they run at least once).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum RunCommand {
    /// Stop the run: in-flight attempts are aborted and every unfinished
    /// task fails, so the run fails.
    Cancel,
    /// Stop these tasks the same way (without retries); the run goes on.
    CancelTasks { tasks: Vec<String> },
    /// Start these tasks over: back to `pending` (a running attempt is
    /// stopped first), to run again once their upstreams allow.
    Clear { tasks: Vec<String> },
    /// Set these tasks to the finished `state` (a running attempt is
    /// stopped first); downstream tasks go on from there.
    Mark {
        tasks: Vec<String>,
        state: TaskState,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandRecord {
    /// Increases with every command pushed to the store.
    pub id: u64,
    pub run_id: String,
    pub command: RunCommand,
    /// Who asked, for the record (e.g. `api`, a user name).
    pub by: String,
    pub at: DateTime<Utc>,
}

/// A record that one partition of an asset (or the whole asset, for
/// unpartitioned ones) was written, by a task or an external system.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "StoredMaterialization")]
pub struct Materialization {
    /// Increases with every materialization recorded in the store.
    pub id: u64,
    pub asset: String,
    /// The producing run's partition, or the one an external system
    /// reported.
    pub partition: Option<String>,
    pub producer: Producer,
    pub at: DateTime<Utc>,
}

/// What wrote a materialization.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Producer {
    Task(TaskProducer),
    /// Reported by a system outside sewers (see
    /// [`MetadataStore::record_external_materialization`]).
    External {
        by: String,
    },
}

/// The attempt of a task that wrote a materialization.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskProducer {
    pub dag: String,
    pub run_id: String,
    pub task_id: String,
    pub try_number: u32,
}

impl Materialization {
    /// The task attempt that wrote it, unless an external system did.
    pub fn task(&self) -> Option<&TaskProducer> {
        match &self.producer {
            Producer::Task(t) => Some(t),
            Producer::External { .. } => None,
        }
    }

    /// The producing DAG, for materializations written by tasks.
    pub fn dag(&self) -> Option<&str> {
        self.task().map(|t| t.dag.as_str())
    }
}

/// On-disk form, also accepting the flat task fields of version 0.1's
/// first materializations.
#[derive(Deserialize)]
struct StoredMaterialization {
    id: u64,
    asset: String,
    partition: Option<String>,
    #[serde(default)]
    producer: Option<Producer>,
    #[serde(default)]
    dag: String,
    #[serde(default)]
    run_id: String,
    #[serde(default)]
    task_id: String,
    #[serde(default)]
    try_number: u32,
    at: DateTime<Utc>,
}

impl From<StoredMaterialization> for Materialization {
    fn from(m: StoredMaterialization) -> Self {
        Self {
            id: m.id,
            asset: m.asset,
            partition: m.partition,
            producer: m.producer.unwrap_or(Producer::Task(TaskProducer {
                dag: m.dag,
                run_id: m.run_id,
                task_id: m.task_id,
                try_number: m.try_number,
            })),
            at: m.at,
        }
    }
}

/// An asset known to the store: written by a registered DAG, or declared
/// external.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AssetRecord {
    pub key: String,
    /// The DAG that writes it; `None` for an external asset.
    pub producer: Option<String>,
    /// Its partitions: the producing DAG's, or as declared.
    pub partitions: Option<PartitionsDef>,
    pub description: Option<String>,
    /// Where it lives, as its producer (or asset file) declared it: its
    /// claim (see [`crate::location`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub location: Option<String>,
}

/// An asset a task wrote, to record with the commit that makes the task
/// succeed (see [`MetadataStore::commit_tasks`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NewMaterialization {
    pub task_id: String,
    pub asset: String,
}

/// Which materializations [`MetadataStore::materializations`] returns:
/// every filter that is set must match. Results are newest first.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MaterializationQuery {
    pub asset: Option<String>,
    pub partition: Option<String>,
    /// Only materializations with a smaller id (the last id of the
    /// previous page).
    pub before: Option<u64>,
    /// Page size; `0` returns nothing.
    pub limit: usize,
}

impl MaterializationQuery {
    /// The latest 100 materializations of `asset`.
    pub fn asset(asset: impl Into<String>) -> Self {
        Self {
            asset: Some(asset.into()),
            limit: 100,
            ..Self::default()
        }
    }

    pub fn limit(mut self, limit: usize) -> Self {
        self.limit = limit;
        self
    }

    /// Whether `m` passes the filters, including `before`.
    pub fn matches(&self, m: &Materialization) -> bool {
        self.asset.as_ref().is_none_or(|a| *a == m.asset)
            && self
                .partition
                .as_ref()
                .is_none_or(|p| m.partition.as_ref() == Some(p))
            && self.before.is_none_or(|b| m.id < b)
    }
}

/// Checks `materialized` against the batch it is committed with: each must
/// name a task the batch moves to `success`. Returns the attempt number of
/// each, in order. Shared by the store implementations.
pub fn check_materializations(
    writes: &[(TaskState, TaskInstance)],
    materialized: &[NewMaterialization],
) -> Result<Vec<u32>, StoreError> {
    materialized
        .iter()
        .map(|m| {
            writes
                .iter()
                .find(|(_, ti)| ti.task_id == m.task_id && ti.state == TaskState::Success)
                .map(|(_, ti)| ti.try_number)
                .ok_or_else(|| {
                    StoreError::Invalid(format!(
                        "task `{}` can only materialize `{}` in the commit that makes it succeed",
                        m.task_id, m.asset
                    ))
                })
        })
        .collect()
}

/// Checks new location claims (`(asset, location)`) against the claims of
/// the assets this registration doesn't replace (`others`): fails with
/// [`StoreError::LocationTaken`] for the first new claim, by asset key,
/// that overlaps one of them (see [`crate::location::overlap`]).
pub fn check_location_claims(
    new: &[(&str, &str)],
    others: &[(String, String)],
) -> Result<(), StoreError> {
    let mut others: Vec<&(String, String)> = others.iter().collect();
    others.sort_unstable();
    let mut new = new.to_vec();
    new.sort_unstable();
    for (asset, location) in new {
        if let Some((other, _)) = others
            .iter()
            .find(|(_, l)| crate::location::overlap(location, l))
        {
            return Err(StoreError::LocationTaken {
                asset: asset.to_owned(),
                location: location.to_owned(),
                other: other.clone(),
            });
        }
    }
    Ok(())
}

/// An asset's claims from a DAG: its outputs with a location, by key.
pub fn dag_locations(dag: &DagSpec) -> Vec<(&str, &str)> {
    let mut out: Vec<(&str, &str)> = dag
        .tasks
        .iter()
        .flat_map(|t| &t.outputs)
        .filter_map(|o| Some((o.key.as_str(), o.location.as_deref()?)))
        .collect();
    out.sort_unstable();
    out
}

/// The pools `dag`'s tasks run in (their own, or the DAG's default),
/// each once, sorted.
pub fn dag_pools(dag: &DagSpec) -> Vec<&str> {
    let mut out: Vec<&str> = dag
        .tasks
        .iter()
        .filter_map(|t| t.effective_pool(&dag.defaults))
        .collect();
    out.sort_unstable();
    out.dedup();
    out
}

/// The assets `dag` is scheduled on (`schedule: { assets: [...] }`), each
/// once, sorted.
pub fn dag_inputs(dag: &DagSpec) -> Vec<&str> {
    let mut out: Vec<&str> = match &dag.schedule {
        Some(crate::dag::ScheduleSpec::Assets(s)) => s.assets.iter().map(String::as_str).collect(),
        _ => Vec::new(),
    };
    out.sort_unstable();
    out.dedup();
    out
}

/// The order to register `dags` in (indices into it): a DAG after the
/// DAGs of the batch that write its inputs, as registering checks that
/// they are known; otherwise as given. DAGs that wait on each other (a
/// cycle) come in the order given, and the store refuses the first.
pub fn registration_order(dags: &[&DagSpec]) -> Vec<usize> {
    let producer: std::collections::HashMap<&str, usize> = dags
        .iter()
        .enumerate()
        .flat_map(|(i, d)| dag_outputs(d).into_iter().map(move |a| (a, i)))
        .collect();
    // For each DAG, the DAGs of the batch it waits for.
    let waits: Vec<Vec<usize>> = dags
        .iter()
        .enumerate()
        .map(|(i, d)| {
            dag_inputs(d)
                .into_iter()
                .filter_map(|a| producer.get(a).copied())
                .filter(|&p| p != i)
                .collect()
        })
        .collect();
    let mut placed = vec![false; dags.len()];
    let mut order = Vec::with_capacity(dags.len());
    while order.len() < dags.len() {
        let next = (0..dags.len())
            .find(|&i| !placed[i] && waits[i].iter().all(|&p| placed[p]))
            .or_else(|| (0..dags.len()).find(|&i| !placed[i]))
            .expect("one is left");
        placed[next] = true;
        order.push(next);
    }
    order
}

/// The assets `dag` writes, each once, sorted.
pub fn dag_outputs(dag: &DagSpec) -> Vec<&str> {
    let mut out: Vec<&str> = dag
        .tasks
        .iter()
        .flat_map(|t| t.outputs.iter().map(|o| o.key.as_str()))
        .collect();
    out.sort_unstable();
    out.dedup();
    out
}

/// Someone who may use the API, identified by their token. Only the
/// token's hash is stored (see [`token_hash`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct User {
    pub name: String,
    pub token_hash: String,
    pub created_at: DateTime<Utc>,
}

/// Names of the built-in roles, which users can't take.
pub const BUILT_IN_ROLES: [&str; 3] = ["viewer", "operator", "admin"];

/// A user name is letters, digits and `_ . @ -`, and not a built-in role.
pub fn check_user_name(name: &str) -> Result<(), StoreError> {
    let valid = !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '@' | '-'));
    if !valid {
        return Err(StoreError::Invalid(format!(
            "invalid user name `{name}`: use letters, digits and `_ . @ -`"
        )));
    }
    if BUILT_IN_ROLES.contains(&name) {
        return Err(StoreError::Invalid(format!(
            "`{name}` is a built-in role, not a user name"
        )));
    }
    Ok(())
}

/// SHA-256 of an API token, hex encoded: what the store keeps and looks
/// users up by.
pub fn token_hash(token: &str) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(token.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// A named limit on how many tasks run at once, across every run and
/// scheduler sharing the store. Tasks opt in with `pool:`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pool {
    pub name: String,
    /// Tasks of the pool running at once; `0` holds them all back.
    pub slots: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Stop handing out slots while what the pool guards is failing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub breaker: Option<BreakerSettings>,
}

/// A pool's circuit breaker. It trips (opens) after `failures` failures of
/// the pool's tasks that point at what the pool guards, within
/// `window_secs`: each `external` failure counts, `timeout`s once per DAG
/// (one slow task shouldn't trip it). While open, the pool grants no
/// slots: its tasks wait instead of failing. After the cooldown it lets
/// one probe through, the waiting task expected to finish soonest; if the
/// probe succeeds within `probe_timeout_secs` the breaker closes,
/// otherwise it opens again for twice as long.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BreakerSettings {
    pub failures: u32,
    pub window_secs: u64,
    pub cooldown_secs: u64,
    pub probe_timeout_secs: u64,
}

/// Where a pool's breaker is.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum BreakerState {
    /// Slots are handed out as usual.
    #[default]
    Closed,
    /// No slots until `until`; `cooldown_secs` is how long this opening
    /// lasts (it doubles each time a probe fails).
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

/// A pool and how it is used right now.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoolStatus {
    pub pool: Pool,
    /// Slots held: tasks granted a slot and not finished yet.
    pub running: u32,
    /// Tasks waiting for a slot, of runs whose scheduler is alive.
    pub waiting: u32,
    /// Always `Closed` for a pool without a breaker.
    #[serde(default)]
    pub breaker: BreakerState,
}

/// A queued task of a run asking for a slot of its pool.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlotRequest {
    pub task_id: String,
    pub pool: String,
    /// Higher goes first; equal priorities go in the order they asked.
    pub priority: i32,
    /// How long the task usually takes, if known (for choosing a
    /// breaker's probe: the one expected to finish soonest).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_secs: Option<u64>,
}

/// The answer to a [`SlotRequest`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SlotGrant {
    /// The task holds a slot until it stops running.
    Granted,
    /// No slot for it yet; it keeps its place in line.
    Waiting,
    /// The pool doesn't exist.
    NoSuchPool,
}

/// A pool name is letters, digits and `_ . -`.
pub fn check_pool_name(name: &str) -> Result<(), StoreError> {
    let valid = !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-'));
    if valid {
        Ok(())
    } else {
        Err(StoreError::Invalid(format!(
            "invalid pool name `{name}`: use letters, digits and `_ . -`"
        )))
    }
}

/// The longest a breaker's window, cooldown or probe may be: a century
/// ("forever", but still a time the calendar has).
pub const MAX_BREAKER_SECS: u64 = 100 * 366 * 86_400;

/// Checks a pool before it is stored: its name, and its breaker's times.
pub fn check_pool(pool: &Pool) -> Result<(), StoreError> {
    check_pool_name(&pool.name)?;
    if let Some(b) = &pool.breaker {
        for (what, secs) in [
            ("window_secs", b.window_secs),
            ("cooldown_secs", b.cooldown_secs),
            ("probe_timeout_secs", b.probe_timeout_secs),
        ] {
            if secs > MAX_BREAKER_SECS {
                return Err(StoreError::Invalid(format!(
                    "pool `{}`: breaker `{what}` {secs} is longer than a century",
                    pool.name
                )));
            }
        }
    }
    Ok(())
}

/// Sessions a person's identity provider ended (they signed out there):
/// those named by `key` (e.g. `"<provider> sub <subject>"`) and started at
/// or before `at` are void. Kept `until` every such session has expired
/// anyway.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionRevocation {
    pub key: String,
    pub at: DateTime<Utc>,
    pub until: DateTime<Utc>,
}

/// One line of the access policy, in Casbin's terms: `p` rules are
/// `[subject, object, action]` (e.g. `["team-a", "dag/team_a_*",
/// "trigger"]`), `g` rules are `[user, role]`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct PolicyRule {
    pub ptype: String,
    pub values: Vec<String>,
}

impl PolicyRule {
    /// Checks the rule's shape: `p` with three values, `g` with two, none
    /// empty.
    pub fn check(&self) -> Result<(), StoreError> {
        let want = match self.ptype.as_str() {
            "p" => 3,
            "g" => 2,
            other => {
                return Err(StoreError::Invalid(format!(
                    "policy rules are `p` or `g`, not `{other}`"
                )));
            }
        };
        if self.values.len() != want || self.values.iter().any(|v| v.trim().is_empty()) {
            return Err(StoreError::Invalid(format!(
                "a `{}` rule has {want} non-empty values",
                self.ptype
            )));
        }
        Ok(())
    }
}

/// A DAG known to the store: its current definition and operator settings.
///
/// Schedulers register the DAGs they serve (and re-register them as a
/// heartbeat), so tools that never see the YAML, like the API, can list and
/// trigger them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DagRecord {
    pub name: String,
    /// Snapshot of the current definition (see [`MetadataStore::dag_snapshot`]).
    pub dag_hash: String,
    /// No new runs are started while paused.
    pub paused: bool,
    /// Taken out of service: not served, its queued runs don't start, and
    /// lists leave it out. Registering it again brings it back. Its runs
    /// and versions are kept.
    #[serde(default)]
    pub archived: bool,
    /// From the current definition.
    pub max_active_runs: u32,
    /// Owner id of the scheduler that registered it last.
    pub registered_by: String,
    /// When the current definition was first registered.
    pub registered_at: DateTime<Utc>,
    /// When a scheduler last registered it (any definition).
    pub last_seen_at: DateTime<Utc>,
}

impl DagRecord {
    /// The record after `owner` registers `dag` (with snapshot `hash`) at
    /// `now`, given the `previous` record for its name. Shared by the store
    /// implementations so they agree on the rules.
    pub fn registered(
        dag: &DagSpec,
        hash: String,
        owner: &str,
        now: DateTime<Utc>,
        previous: Option<&DagRecord>,
    ) -> Self {
        let registered_at = match previous {
            Some(p) if p.dag_hash == hash => p.registered_at,
            _ => now,
        };
        Self {
            name: dag.name.clone(),
            dag_hash: hash,
            paused: previous.is_some_and(|p| p.paused),
            archived: false,
            max_active_runs: dag.max_active_runs,
            registered_by: owner.to_owned(),
            registered_at,
            last_seen_at: now,
        }
    }
}

/// One definition a DAG had: a registration that changed its current
/// definition (see [`MetadataStore::dag_versions`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DagVersion {
    /// Its snapshot (see [`MetadataStore::dag_snapshot`]).
    pub dag_hash: String,
    /// When it became current.
    pub registered_at: DateTime<Utc>,
    /// Who registered it: a scheduler's owner id, a user, or a tool.
    pub registered_by: String,
}

/// A scheduler's exclusive, expiring claim on driving one run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lease {
    pub run_id: String,
    pub owner: String,
    /// Fencing token: increases every time a different owner acquires the
    /// run, unchanged by renewals. Writes carry it (see [`Fence`]) so a
    /// scheduler that lost the run can no longer change it.
    pub token: u64,
    /// By the store's clock; the lease must be renewed before this.
    pub expires_at: DateTime<Utc>,
}

impl Lease {
    pub fn fence(&self) -> Fence {
        Fence {
            owner: self.owner.clone(),
            token: self.token,
        }
    }
}

/// Proof of holding a run's lease, checked atomically with a write: the run's
/// current lease must have this owner and token (it may have expired, as long
/// as nobody took it over). Otherwise the write fails with
/// [`StoreError::StaleLease`] and changes nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fence {
    pub owner: String,
    pub token: u64,
}

/// `now + ttl`, saturating instead of overflowing for absurd TTLs.
pub fn lease_expiry(now: DateTime<Utc>, ttl: Duration) -> DateTime<Utc> {
    chrono::TimeDelta::from_std(ttl)
        .ok()
        .and_then(|ttl| now.checked_add_signed(ttl))
        .unwrap_or(DateTime::<Utc>::MAX_UTC)
}

/// Stable content hash of a DAG definition (SHA-256 of its JSON form).
pub fn dag_hash(spec: &DagSpec) -> String {
    use sha2::{Digest, Sha256};
    // Field order is fixed by the struct definitions, and maps (task env,
    // runner configs) are ordered, so the JSON form is canonical. Enabling
    // serde_json's `preserve_order` feature would break this.
    let json = serde_json::to_vec(spec).expect("DagSpec always serialises");
    Sha256::digest(&json)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum StoreError {
    #[error("run `{0}` not found")]
    UnknownRun(String),
    #[error("DAG `{0}` is not registered")]
    UnknownDag(String),
    #[error("run `{0}` already exists")]
    DuplicateRun(String),
    #[error("task `{task}` not found in run `{run}`")]
    UnknownTask { run: String, task: String },
    #[error("task `{task}` in run `{run}` is {actual}, expected {expected}")]
    Conflict {
        run: String,
        task: String,
        expected: TaskState,
        actual: TaskState,
    },
    #[error("run `{run}` is being driven by `{owner}` (lease until {expires_at})")]
    LeaseHeld {
        run: String,
        owner: String,
        expires_at: DateTime<Utc>,
    },
    #[error(
        "write to run `{run}` by `{owner}` with lease token {token} rejected: the lease has changed hands"
    )]
    StaleLease {
        run: String,
        owner: String,
        token: u64,
    },
    #[error("run `{0}` is still active")]
    RunActive(String),
    #[error("run `{0}` has finished")]
    RunFinished(String),
    #[error("invalid request: {0}")]
    Invalid(String),
    #[error("asset `{asset}` is already written by DAG `{dag}`")]
    AssetProducedElsewhere { asset: String, dag: String },
    #[error("asset `{0}` is written outside sewers, so no DAG can write it")]
    ExternalAsset(String),
    #[error("asset `{0}` is not known")]
    UnknownAsset(String),
    #[error(
        "asset `{asset}` can't claim `{location}`: it overlaps the location of asset `{other}`"
    )]
    LocationTaken {
        asset: String,
        location: String,
        other: String,
    },
    #[error("pool `{0}` doesn't exist: create it first (`sewers pool set`)")]
    UnknownPool(String),
    #[error(
        "asset `{0}` is written by no registered DAG and declared by no asset file: register its producer first"
    )]
    UnknownInput(String),
    #[error("user `{0}` already exists")]
    DuplicateUser(String),
    #[error("backfill `{0}` already exists")]
    DuplicateBackfill(String),
    #[error("DAG `{0}` is not archived: archive it first")]
    NotArchived(String),
    #[error("corrupt record: {0}")]
    Corrupt(String),
    /// Backend-specific failure (I/O, connection, ...).
    #[error("storage backend error: {0}")]
    Backend(Box<dyn std::error::Error + Send + Sync>),
}

impl StoreError {
    pub fn backend(e: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self::Backend(Box::new(e))
    }
}

/// Durable run metadata. Implementations must make every method atomic.
///
/// `sewers_core::conformance` (feature `testing`) is the executable version
/// of this contract; every implementation should run it.
pub trait MetadataStore: Clone + Send + Sync + 'static {
    /// Records a new run (`queued` or `running`, see [`NewRun`]) with a
    /// `pending` instance per task, storing the DAG snapshot unless an
    /// identical one exists. Fails with [`StoreError::DuplicateRun`] if the
    /// id is taken.
    fn create_run_with(
        &self,
        run: NewRun<'_>,
    ) -> impl Future<Output = Result<RunRecord, StoreError>> + Send;

    /// A manual, `running` run of `dag` for "now".
    fn create_run<'a>(
        &'a self,
        run_id: &'a str,
        dag: &'a DagSpec,
    ) -> impl Future<Output = Result<RunRecord, StoreError>> + Send + 'a {
        self.create_run_with(NewRun::new(run_id, dag))
    }

    fn get_run(
        &self,
        run_id: &str,
    ) -> impl Future<Output = Result<Option<RunRecord>, StoreError>> + Send;

    /// All runs, oldest first.
    fn list_runs(&self) -> impl Future<Output = Result<Vec<RunRecord>, StoreError>> + Send;

    /// Runs not yet in a terminal state (`queued` or `running`), oldest
    /// first. Must not scan finished runs.
    fn active_runs(&self) -> impl Future<Output = Result<Vec<RunRecord>, StoreError>> + Send;

    /// Records a backfill; fails with [`StoreError::DuplicateBackfill`] if
    /// its id is taken.
    fn record_backfill(
        &self,
        backfill: &BackfillRecord,
    ) -> impl Future<Output = Result<(), StoreError>> + Send;

    fn get_backfill(
        &self,
        id: &str,
    ) -> impl Future<Output = Result<Option<BackfillRecord>, StoreError>> + Send;

    /// Up to `limit` backfills (of `dag`, or all), newest first.
    fn list_backfills(
        &self,
        dag: Option<&str>,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<BackfillRecord>, StoreError>> + Send;

    /// Runs matching `query`, newest first, a page at a time.
    fn query_runs(
        &self,
        query: RunQuery,
    ) -> impl Future<Output = Result<RunPage, StoreError>> + Send;

    fn dag_snapshot(
        &self,
        hash: &str,
    ) -> impl Future<Output = Result<Option<DagSpec>, StoreError>> + Send;

    /// Task instances of a run, keyed by task id.
    fn task_instances(
        &self,
        run_id: &str,
    ) -> impl Future<Output = Result<BTreeMap<String, TaskInstance>, StoreError>> + Send;

    /// Task instances of several runs at once, by run then task. Unknown
    /// runs are left out.
    fn task_instances_for(
        &self,
        run_ids: &[String],
    ) -> impl Future<Output = Result<BTreeMap<String, BTreeMap<String, TaskInstance>>, StoreError>> + Send;

    /// Writes several task instances in one transaction. Each write names
    /// the state it expects to replace; on any mismatch
    /// ([`StoreError::Conflict`]) or unknown task nothing is written. With a
    /// `fence`, the run's lease must still be the fenced one
    /// ([`StoreError::StaleLease`] otherwise), checked in the same
    /// transaction.
    ///
    /// `materialized` records, in the same transaction, the assets tasks
    /// wrote: each for the run's partition, by the attempt the batch
    /// finishes, with a [`ChangeKind::Materialized`] after the batch's task
    /// changes. Each must name a task the batch moves to `success`
    /// ([`StoreError::Invalid`] otherwise; see [`check_materializations`]).
    fn commit_tasks(
        &self,
        run_id: &str,
        fence: Option<&Fence>,
        writes: Vec<(TaskState, TaskInstance)>,
        materialized: Vec<NewMaterialization>,
    ) -> impl Future<Output = Result<(), StoreError>> + Send;

    /// [`MetadataStore::commit_tasks`] without materializations.
    fn commit_batch_fenced(
        &self,
        run_id: &str,
        fence: Option<&Fence>,
        writes: Vec<(TaskState, TaskInstance)>,
    ) -> impl Future<Output = Result<(), StoreError>> + Send {
        self.commit_tasks(run_id, fence, writes, Vec::new())
    }

    /// Sets a run's state (stamping `ended_at` for terminal states) and
    /// keeps the active-run index in sync; `fence` as for
    /// [`MetadataStore::commit_batch_fenced`].
    fn set_run_state_fenced(
        &self,
        run_id: &str,
        fence: Option<&Fence>,
        state: RunState,
    ) -> impl Future<Output = Result<RunRecord, StoreError>> + Send;

    /// [`MetadataStore::commit_batch_fenced`] without a lease check, for
    /// tools and tests. Schedulers must use the fenced form.
    fn commit_batch(
        &self,
        run_id: &str,
        writes: Vec<(TaskState, TaskInstance)>,
    ) -> impl Future<Output = Result<(), StoreError>> + Send {
        self.commit_batch_fenced(run_id, None, writes)
    }

    /// [`MetadataStore::set_run_state_fenced`] without a lease check.
    fn set_run_state(
        &self,
        run_id: &str,
        state: RunState,
    ) -> impl Future<Output = Result<RunRecord, StoreError>> + Send {
        self.set_run_state_fenced(run_id, None, state)
    }

    /// Claims `run_id` for `owner` until `ttl` from now, by the store's own
    /// clock (so scheduler hosts' clocks don't have to agree). Succeeds when
    /// the run is unclaimed, its lease has expired, or `owner` already holds
    /// it (which is how a lease is renewed); otherwise fails with
    /// [`StoreError::LeaseHeld`] naming the current holder.
    fn acquire_lease(
        &self,
        run_id: &str,
        owner: &str,
        ttl: Duration,
    ) -> impl Future<Output = Result<Lease, StoreError>> + Send;

    /// Gives up `owner`'s lease on `run_id`. A no-op if `owner` doesn't hold it.
    fn release_lease(
        &self,
        run_id: &str,
        owner: &str,
    ) -> impl Future<Output = Result<(), StoreError>> + Send;

    /// Atomically moves the oldest `queued` runs of DAG `name` to
    /// `running` (stamping `started_at`) while fewer than its
    /// `max_active_runs` are running, and returns them. Starts nothing
    /// while the DAG is paused; fails with [`StoreError::UnknownDag`] if it
    /// was never registered. Concurrent callers never exceed the limit.
    fn start_queued_runs(
        &self,
        name: &str,
    ) -> impl Future<Output = Result<Vec<RunRecord>, StoreError>> + Send;

    // --- Operator actions ---

    /// Sets `tasks` of a finished run back to `pending` (keeping their
    /// `try_number`, so attempt numbers keep growing) and the run to
    /// `queued`, to run them again. Fails with [`StoreError::RunActive`] if
    /// the run hasn't finished, or [`StoreError::UnknownTask`]; either way
    /// nothing changes. Callers choose the tasks (e.g. with their
    /// downstream, see `Dag::with_downstream`).
    fn clear_tasks(
        &self,
        run_id: &str,
        tasks: &[String],
    ) -> impl Future<Output = Result<RunRecord, StoreError>> + Send;

    /// Sets `tasks` of a finished run to the terminal `state` and the run
    /// to the state its tasks now imply (see [`RunState::of_tasks`]).
    fn mark_tasks(
        &self,
        run_id: &str,
        tasks: &[String],
        state: TaskState,
    ) -> impl Future<Output = Result<RunRecord, StoreError>> + Send;

    /// Queues `command` for the scheduler driving (or next starting) an
    /// active run. Fails with [`StoreError::RunFinished`] for a finished run.
    fn push_command(
        &self,
        run_id: &str,
        command: RunCommand,
        by: &str,
    ) -> impl Future<Output = Result<CommandRecord, StoreError>> + Send;

    /// A run's unacknowledged commands, oldest first.
    fn pending_commands(
        &self,
        run_id: &str,
    ) -> impl Future<Output = Result<Vec<CommandRecord>, StoreError>> + Send;

    /// Removes applied commands; fenced like the scheduler's other writes.
    fn ack_commands(
        &self,
        run_id: &str,
        fence: Option<&Fence>,
        ids: &[u64],
    ) -> impl Future<Output = Result<(), StoreError>> + Send;

    // --- Change feed ---

    /// Up to `limit` changes after `after` (from the start when `None`),
    /// oldest first. Every change a reader has been shown is final: no
    /// change with a smaller cursor appears later.
    fn changes_since(
        &self,
        after: Option<&ChangeCursor>,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<Change>, StoreError>> + Send;

    /// The cursor of the newest change `changes_since` would return, to
    /// start following the feed from "now".
    fn change_head(&self) -> impl Future<Output = Result<Option<ChangeCursor>, StoreError>> + Send;

    /// Resolves once there may be changes after `after`: at once if there
    /// already are, else when a write is signalled. Wake-ups are hints (a
    /// spurious one is possible, and a missed one is too with some
    /// backends), so callers bound the wait with a timeout and then call
    /// `changes_since`.
    fn wait_for_changes(
        &self,
        after: Option<&ChangeCursor>,
    ) -> impl Future<Output = Result<(), StoreError>> + Send;

    /// Deletes changes recorded before `before`, except the newest (so
    /// [`Self::change_head`] survives, and later changes come after it);
    /// returns how many.
    fn prune_changes(
        &self,
        before: DateTime<Utc>,
    ) -> impl Future<Output = Result<u64, StoreError>> + Send;

    // --- Notifications ---

    /// Records that this process sends the notification `key` (e.g. a
    /// webhook's name and a change's cursor): true the first time, false if
    /// any process claimed it before, so each is sent once however many
    /// schedulers follow the change feed.
    fn claim_notification(
        &self,
        key: &str,
    ) -> impl Future<Output = Result<bool, StoreError>> + Send;

    /// Forgets claims made before `before`; returns how many.
    fn prune_notification_claims(
        &self,
        before: DateTime<Utc>,
    ) -> impl Future<Output = Result<u64, StoreError>> + Send;

    // --- DAG registry ---

    /// Makes `dag` the current definition of its name, storing its snapshot,
    /// and records `owner` as having seen it now. Keeps `paused`, restores
    /// an archived DAG (recording [`ChangeKind::DagArchived`]);
    /// `registered_at` only moves when the definition changes.
    ///
    /// Each asset is written by one DAG: fails with
    /// [`StoreError::AssetProducedElsewhere`], changing nothing, if another
    /// registered DAG's current definition has one of `dag`'s outputs, or
    /// [`StoreError::ExternalAsset`] if one is declared external. The
    /// outputs are recorded as assets with the DAG's partitions.
    ///
    /// Names are checked here, once, not when a task runs: fails with
    /// [`StoreError::UnknownPool`] if a task's pool doesn't exist, and
    /// [`StoreError::UnknownInput`] if the DAG is scheduled on an asset no
    /// registered DAG writes and no asset file declares (the first, by
    /// name, of each), changing nothing.
    fn register_dag(
        &self,
        dag: &DagSpec,
        owner: &str,
    ) -> impl Future<Output = Result<DagRecord, StoreError>> + Send;

    fn get_dag(
        &self,
        name: &str,
    ) -> impl Future<Output = Result<Option<DagRecord>, StoreError>> + Send;

    /// The last `limit` definitions `name` had, newest (the current one)
    /// first: one per registration that changed it, so going back to an
    /// earlier definition is a new version. Empty for unknown DAGs.
    fn dag_versions(
        &self,
        name: &str,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<DagVersion>, StoreError>> + Send;

    /// All registered DAGs, by name.
    fn list_dags(&self) -> impl Future<Output = Result<Vec<DagRecord>, StoreError>> + Send;

    /// Archives a DAG (see [`DagRecord::archived`]) or restores it,
    /// recording [`ChangeKind::DagArchived`]. Fails with
    /// [`StoreError::UnknownDag`] if `name` was never registered.
    fn set_dag_archived(
        &self,
        name: &str,
        archived: bool,
    ) -> impl Future<Output = Result<DagRecord, StoreError>> + Send;

    /// Deletes an archived DAG and its history: its registration and
    /// versions, its runs (with their task instances and commands), its
    /// backfill records, the materializations its tasks wrote, and its
    /// outputs from the asset registry (another DAG may write them then).
    /// Records a [`ChangeKind::DagPurged`]. Fails with
    /// [`StoreError::NotArchived`], or [`StoreError::RunActive`] while one of
    /// its runs is queued or running. DAG snapshots stay (they are shared
    /// by content).
    fn purge_dag(&self, name: &str)
    -> impl Future<Output = Result<PurgeReport, StoreError>> + Send;

    /// Fails with [`StoreError::UnknownDag`] if `name` was never registered.
    fn set_dag_paused(
        &self,
        name: &str,
        paused: bool,
    ) -> impl Future<Output = Result<DagRecord, StoreError>> + Send;

    // --- Assets ---

    /// Materializations matching `query`, newest first.
    fn materializations(
        &self,
        query: MaterializationQuery,
    ) -> impl Future<Output = Result<Vec<Materialization>, StoreError>> + Send;

    /// The latest materialization of each of `partitions` of `asset`; those
    /// never materialized are left out.
    fn latest_materializations(
        &self,
        asset: &str,
        partitions: &[String],
    ) -> impl Future<Output = Result<BTreeMap<String, Materialization>, StoreError>> + Send;

    /// Declares (or updates) assets written outside sewers. Fails with
    /// [`StoreError::AssetProducedElsewhere`], changing nothing, if a DAG
    /// writes one of them.
    fn register_external_assets(
        &self,
        defs: &[AssetDef],
    ) -> impl Future<Output = Result<(), StoreError>> + Send;

    /// The known assets among `keys` (in no particular order).
    fn assets(
        &self,
        keys: &[String],
    ) -> impl Future<Output = Result<Vec<AssetRecord>, StoreError>> + Send;

    /// Every known asset, by key.
    fn list_assets(&self) -> impl Future<Output = Result<Vec<AssetRecord>, StoreError>> + Send;

    /// Records that an external system (`by`) wrote `partition` of the
    /// external asset `asset`, with a [`ChangeKind::Materialized`]. Fails
    /// with [`StoreError::UnknownAsset`] for an asset never declared, or
    /// [`StoreError::Invalid`] for one a DAG writes. Partition keys are the
    /// caller's to check.
    fn record_external_materialization(
        &self,
        asset: &str,
        partition: Option<&str>,
        by: &str,
    ) -> impl Future<Output = Result<Materialization, StoreError>> + Send;

    // --- Pools ---

    /// Creates or updates a pool (name checked with [`check_pool_name`]),
    /// with a [`ChangeKind::PoolChanged`].
    fn set_pool(&self, pool: &Pool) -> impl Future<Output = Result<(), StoreError>> + Send;

    /// Deletes a pool and its waiting line; `false` if there was none.
    /// Tasks holding its slots keep running; waiting ones are told
    /// [`SlotGrant::NoSuchPool`] when they ask again.
    fn delete_pool(&self, name: &str) -> impl Future<Output = Result<bool, StoreError>> + Send;

    /// Every pool with its use, by name.
    fn pools(&self) -> impl Future<Output = Result<Vec<PoolStatus>, StoreError>> + Send;

    /// Asks for pool slots for queued tasks of `run_id` (`fence` as for
    /// [`MetadataStore::commit_batch_fenced`]; each task must be
    /// `queued`). A task gets a slot when its pool has one free that no
    /// task ahead of it in line is owed: the line is ordered by priority,
    /// then by when each task first asked, and only counts tasks of runs
    /// with a live lease (or of `run_id`). A task that doesn't get one
    /// joins the line, or keeps its place. Asking again for a task that
    /// holds a slot is [`SlotGrant::Granted`].
    ///
    /// A slot is held until a commit moves the task out of `running`
    /// (or out of `queued` without starting it), or the run finishes;
    /// [`MetadataStore::commit_tasks`] then releases it, recording
    /// [`ChangeKind::PoolChanged`]. Leaving the line records one too.
    fn claim_pool_slots(
        &self,
        run_id: &str,
        fence: Option<&Fence>,
        requests: Vec<SlotRequest>,
    ) -> impl Future<Output = Result<BTreeMap<String, SlotGrant>, StoreError>> + Send;

    // --- Access ---

    /// Adds a user, with a [`ChangeKind::AccessChanged`]. Fails with
    /// [`StoreError::DuplicateUser`] for a name in use, or
    /// [`StoreError::Invalid`] for a token hash another user has.
    fn create_user(&self, user: &User) -> impl Future<Output = Result<(), StoreError>> + Send;

    /// Removes a user and every policy rule naming them first (their
    /// roles and own permissions); `false` if there was no such user.
    fn delete_user(&self, name: &str) -> impl Future<Output = Result<bool, StoreError>> + Send;

    /// Every user, by name.
    fn list_users(&self) -> impl Future<Output = Result<Vec<User>, StoreError>> + Send;

    fn user_by_token_hash(
        &self,
        token_hash: &str,
    ) -> impl Future<Output = Result<Option<User>, StoreError>> + Send;

    /// Every policy rule, sorted.
    fn policy_rules(&self) -> impl Future<Output = Result<Vec<PolicyRule>, StoreError>> + Send;

    /// Adds a rule (checked with [`PolicyRule::check`]); `false` if it was
    /// there already. A change records [`ChangeKind::AccessChanged`].
    fn add_policy_rule(
        &self,
        rule: &PolicyRule,
    ) -> impl Future<Output = Result<bool, StoreError>> + Send;

    /// Removes a rule; `false` if it wasn't there.
    fn remove_policy_rule(
        &self,
        rule: &PolicyRule,
    ) -> impl Future<Output = Result<bool, StoreError>> + Send;

    /// Voids the sessions `key` names started at or before `at`, until
    /// `until`. Revoking a key again keeps the later `at` and the later
    /// `until`; a revocation already past `until` isn't kept.
    fn revoke_sessions(
        &self,
        key: &str,
        at: DateTime<Utc>,
        until: DateTime<Utc>,
    ) -> impl Future<Output = Result<(), StoreError>> + Send;

    /// The secret API processes sign sessions with: `fresh` (random, from
    /// the caller) the first time, the stored one ever after, so every
    /// process sharing the store agrees on it.
    fn session_secret(
        &self,
        fresh: [u8; 32],
    ) -> impl Future<Output = Result<[u8; 32], StoreError>> + Send;

    /// The revocations not yet past their `until`, by key.
    fn session_revocations(
        &self,
    ) -> impl Future<Output = Result<Vec<SessionRevocation>, StoreError>> + Send;

    /// The keys tasks' tokens are signed with (see [`crate::identity`]),
    /// newest first: the first signs, all are published.
    fn identity_keys(
        &self,
    ) -> impl Future<Output = Result<Vec<crate::identity::IdentityKey>, StoreError>> + Send;

    /// Adds `key` as `how` says ([`crate::identity::KeyAddition`]), and
    /// returns the keys as they are then, newest first.
    fn add_identity_key(
        &self,
        key: crate::identity::IdentityKey,
        how: crate::identity::KeyAddition,
    ) -> impl Future<Output = Result<Vec<crate::identity::IdentityKey>, StoreError>> + Send;

    /// Logs tokens sewers signed. One already logged (by `jti`) is left as
    /// it is. Purging a DAG deletes its runs' tokens.
    fn record_issued_tokens(
        &self,
        tokens: &[crate::identity::IssuedToken],
    ) -> impl Future<Output = Result<(), StoreError>> + Send;

    /// The tokens issued to a run's attempts, oldest first (then by `jti`).
    fn issued_tokens(
        &self,
        run_id: &str,
    ) -> impl Future<Output = Result<Vec<crate::identity::IssuedToken>, StoreError>> + Send;
}

/// What is left of `keys` after `key` is added as `how` says, newest first:
/// the same for every store.
pub fn with_identity_key(
    mut keys: Vec<crate::identity::IdentityKey>,
    key: crate::identity::IdentityKey,
    how: crate::identity::KeyAddition,
) -> Vec<crate::identity::IdentityKey> {
    if how == crate::identity::KeyAddition::IfNone && !keys.is_empty() {
        return newest_first(keys);
    }
    keys.retain(|k| k.kid != key.kid);
    keys.push(key);
    let mut keys = newest_first(keys);
    keys.truncate(2);
    keys
}

/// `keys`, newest first (ties by `kid`, the larger first).
pub fn newest_first(
    mut keys: Vec<crate::identity::IdentityKey>,
) -> Vec<crate::identity::IdentityKey> {
    keys.sort_by(|a, b| (b.created_at, &b.kid).cmp(&(a.created_at, &a.kid)));
    keys
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;

    use super::*;

    fn spec(yaml: &str) -> DagSpec {
        crate::dag::Dag::from_yaml_str(
            yaml,
            std::path::Path::new("/"),
            &crate::RunnerRegistry::new(),
        )
        .expect("valid DAG")
        .spec()
        .clone()
    }

    fn writes(name: &str, asset: &str) -> DagSpec {
        spec(&format!(
            "name: {name}\ntasks:\n  - {{ id: t, outputs: [{asset}], run: {{ type: empty }} }}\n"
        ))
    }

    fn reads(name: &str, inputs: &str, asset: &str) -> DagSpec {
        spec(&format!(
            "name: {name}\nschedule: {{ assets: [{inputs}] }}\ntasks:\n  - {{ id: t, outputs: [{asset}], run: {{ type: empty }} }}\n"
        ))
    }

    #[test]
    fn producers_are_registered_before_their_consumers() {
        let (orders, fx) = (writes("orders", "lake/orders"), writes("fx", "lake/fx"));
        let revenue = reads("revenue", "lake/orders, lake/fx", "marts/revenue");
        let report = reads("report", "marts/revenue", "reports/daily");
        let other = writes("other", "lake/other");
        // Otherwise as given.
        assert_eq!(registration_order(&[&orders, &fx, &other]), [0, 1, 2]);
        assert_eq!(
            registration_order(&[&report, &revenue, &other, &orders, &fx]),
            [2, 3, 4, 1, 0]
        );
        // Inputs from outside the batch don't hold anything back.
        assert_eq!(registration_order(&[&report, &other]), [0, 1]);
        // A cycle doesn't hang: everything, in the order given.
        let a = reads("a", "y", "x");
        let b = reads("b", "x", "y");
        assert_eq!(registration_order(&[&a, &b, &other]), [2, 0, 1]);
    }

    #[test]
    fn backend_errors_are_reported_once() {
        let err = StoreError::backend(std::io::Error::other("disk on fire"));
        assert_eq!(err.to_string(), "storage backend error: disk on fire");
        // Error-chain printers (anyhow's `{:#}`) append `source()`; the
        // message already includes it, so there must be none.
        assert!(err.source().is_none());
    }

    #[test]
    fn records_from_older_versions_get_defaults() {
        let legacy = r#"{"run_id":"r1","dag_name":"d","dag_hash":"h","state":"running",
            "created_at":"2026-01-02T03:04:05Z","ended_at":null}"#;
        let run: RunRecord = serde_json::from_str(legacy).unwrap();
        assert_eq!(run.logical_time, run.created_at);
        assert_eq!(run.started_at, Some(run.created_at));
        assert_eq!(run.trigger, RunTrigger::Manual);
        assert_eq!(run.partition, None);
        assert!(run.params.is_empty());
        // A queued run keeps its unset `started_at` through a round trip.
        let queued: RunRecord = serde_json::from_str(
            r#"{"run_id":"r2","dag_name":"d","dag_hash":"h","state":"queued",
            "trigger":{"kind":"schedule"},"partition":null,
            "logical_time":"2026-01-02T03:04:05Z","created_at":"2026-01-02T03:04:05Z",
            "started_at":null,"ended_at":null}"#,
        )
        .unwrap();
        assert_eq!(queued.started_at, None);
        assert_eq!(queued.trigger, RunTrigger::Schedule);
        let back: RunRecord =
            serde_json::from_str(&serde_json::to_string(&queued).unwrap()).unwrap();
        assert_eq!(back, queued);
        // And the current form round-trips.
        let back: RunRecord = serde_json::from_str(&serde_json::to_string(&run).unwrap()).unwrap();
        assert_eq!(back, run);
    }

    #[test]
    fn materializations_from_before_external_assets_still_read() {
        let legacy = r#"{"id":3,"asset":"lake/x","partition":"2026-09-23","dag":"d",
            "run_id":"r","task_id":"t","try_number":2,"at":"2026-09-24T00:00:00Z"}"#;
        let m: Materialization = serde_json::from_str(legacy).unwrap();
        assert_eq!(
            m.task(),
            Some(&TaskProducer {
                dag: "d".into(),
                run_id: "r".into(),
                task_id: "t".into(),
                try_number: 2
            })
        );
        let back: Materialization =
            serde_json::from_str(&serde_json::to_string(&m).unwrap()).unwrap();
        assert_eq!(back, m);
    }
}
