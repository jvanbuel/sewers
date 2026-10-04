//! The event-driven scheduler loop.
//!
//! There is no tick: the loop sleeps on an `mpsc` channel and only wakes when
//! something happens (a task finishes, a retry delay elapses). Each wake-up it
//! applies the event to the task state machine, persists the transition, and
//! then re-evaluates which tasks became ready.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use sewers_core::{
    AssetLocation, AttemptAssets, AttemptRef, BreakerState, ChangeCursor, ChangeKind, Dag, Failure,
    FailureKind, Fence, LogStore, MetadataStore, NewMaterialization, NewRun, Partition, Readiness,
    RunCommand, RunConfig, RunQuery, RunRecord, RunState, RunTrigger, RunnerRegistry, SlotGrant,
    SlotRequest, StoreError, TaskContext, TaskInstance, TaskOutcome, TaskRunner, TaskState,
    UpstreamCounts,
};
use tokio::sync::mpsc;

use crate::SchedulerError;
use crate::ship::Shipper;

#[derive(Debug)]
enum Event {
    /// An attempt ended. Its try number tells it from a later attempt of
    /// the same task (after a clear) that may be running by the time the
    /// event is handled.
    TaskFinished {
        pos: usize,
        try_number: u32,
        outcome: TaskOutcome,
    },
    /// The task's retry delay after try `try_number` has passed.
    RetryDue { pos: usize, try_number: u32 },
}

/// Work done while driving a run; used to keep the loop's cost linear.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RunStats {
    /// Task slots inspected while deciding what to promote or start.
    pub tasks_examined: u64,
    /// Store write transactions (each one an fsync with a durable store).
    pub commits: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunReport {
    pub state: RunState,
    pub stats: RunStats,
}

const DEFAULT_LEASE_TTL: Duration = Duration::from_secs(30);

pub use sewers_core::ops::{Backfill, BackfillRequest, BackfillSkip};
use sewers_core::ops::{partition_of, partition_run, stamp, unpartitioned};

/// The id of the scheduled run of partition `key` of `dag`.
pub fn scheduled_partition_run_id(dag: &Dag, key: &str) -> String {
    format!("{}__{}", dag.name(), key)
}

/// Creates and drives runs against any [`MetadataStore`], dispatching tasks
/// to the runners in a [`RunnerRegistry`].
///
/// Several schedulers may share one store: a run is only driven while this
/// scheduler holds its lease (see [`MetadataStore::acquire_lease`]), which is
/// renewed every third of [`Scheduler::lease_ttl`] and released when the
/// run finishes. If a scheduler dies, others can take its runs over once the
/// lease expires. Tasks run at least once: an attempt the dead scheduler
/// had started may run again.
#[derive(Clone)]
pub struct Scheduler<S> {
    store: S,
    runners: Arc<RunnerRegistry>,
    logs_dir: PathBuf,
    owner: String,
    lease_ttl: Duration,
    log_store: Option<Arc<dyn LogStore>>,
    log_flush: Duration,
    /// Issues attempts' tokens, when the environment says to.
    identity: Option<Arc<crate::identity::Issuer>>,
}

/// `host:pid:start-nanos:n`: unique per scheduler value in this process, and
/// across processes and restarts.
fn default_owner() -> String {
    use std::sync::OnceLock;
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    static PREFIX: OnceLock<String> = OnceLock::new();
    let prefix = PREFIX.get_or_init(|| {
        let host = std::env::var("HOSTNAME")
            .ok()
            .or_else(|| std::fs::read_to_string("/etc/hostname").ok())
            .map(|h| h.trim().to_owned())
            .filter(|h| !h.is_empty())
            .unwrap_or_else(|| "sewers".into());
        let started = Utc::now().timestamp_nanos_opt().unwrap_or_default();
        format!("{host}:{}:{started}", std::process::id())
    });
    format!("{prefix}:{}", NEXT.fetch_add(1, Ordering::Relaxed))
}

impl<S: MetadataStore> Scheduler<S> {
    /// Attempt logs go to `<logs_dir>/<run_id>/<task_id>/attempt-<n>.log`.
    pub fn new(store: S, runners: Arc<RunnerRegistry>, logs_dir: impl Into<PathBuf>) -> Self {
        Self {
            store,
            runners,
            logs_dir: logs_dir.into(),
            owner: default_owner(),
            lease_ttl: DEFAULT_LEASE_TTL,
            log_store: None,
            log_flush: Duration::from_secs(5),
            identity: None,
        }
    }

    /// Identifies this scheduler in run leases. Defaults to a value unique
    /// to this scheduler (host, process and a counter).
    pub fn with_owner(mut self, owner: impl Into<String>) -> Self {
        self.owner = owner.into();
        self
    }

    /// How long a run lease lasts without renewal (renewed every third of
    /// it while driving). Defaults to 30s. A shorter TTL means faster
    /// takeover after a crash, at the cost of more store writes.
    pub fn with_lease_ttl(mut self, ttl: Duration) -> Self {
        self.lease_ttl = ttl.max(Duration::from_millis(30));
        self
    }

    /// Copies attempts' logs to `logs` as they are written (every
    /// [`Scheduler::with_log_flush_interval`], and completely before the
    /// attempt's outcome is committed), so they can be read elsewhere.
    pub fn with_log_store(mut self, logs: Arc<dyn LogStore>) -> Self {
        self.log_store = Some(logs);
        self
    }

    /// Issues each attempt tokens as `config` says (see
    /// `sewers_core::identity`), signed with the store's newest key (one is
    /// made if the store has none).
    pub fn with_identity(mut self, config: sewers_core::IdentityConfig) -> Self {
        self.identity = Some(Arc::new(crate::identity::Issuer::new(config)));
        self
    }

    /// How often a running attempt's new output is shipped (default 5s).
    pub fn with_log_flush_interval(mut self, every: Duration) -> Self {
        self.log_flush = every.max(Duration::from_millis(10));
        self
    }

    pub fn owner(&self) -> &str {
        &self.owner
    }

    pub fn lease_ttl(&self) -> Duration {
        self.lease_ttl
    }

    /// Records a `queued` run of `dag` for the schedule tick `tick`; start it
    /// with [`Scheduler::start_queued`]. The id depends only on the DAG and
    /// the tick, so schedulers sharing a store that fire the same tick
    /// create it once; the others get
    /// `SchedulerError::Store(StoreError::DuplicateRun)`.
    pub async fn create_run_at(
        &self,
        dag: &Dag,
        tick: chrono::DateTime<Utc>,
    ) -> Result<String, SchedulerError> {
        unpartitioned(dag)?;
        let run_id = format!("{}__{}", dag.name(), tick.format("%Y%m%dT%H%M%SZ"));
        self.store
            .create_run_with(
                NewRun::new(&run_id, dag.spec())
                    .at(tick)
                    .trigger(RunTrigger::Schedule)
                    .queued(),
            )
            .await?;
        Ok(run_id)
    }

    /// Starts queued runs of DAG `name` while it has free slots (see
    /// [`MetadataStore::start_queued_runs`]) and returns their ids; the
    /// caller drives them.
    pub async fn start_queued(&self, name: &str) -> Result<Vec<String>, SchedulerError> {
        Ok(self
            .store
            .start_queued_runs(name)
            .await?
            .into_iter()
            .map(|r| r.run_id)
            .collect())
    }

    pub fn store(&self) -> &S {
        &self.store
    }

    pub fn runners(&self) -> &RunnerRegistry {
        &self.runners
    }

    /// Records a new run of `dag` (all tasks `pending`) and returns its id.
    /// Partitioned DAGs need [`Scheduler::create_partition_run`].
    pub async fn create_run(&self, dag: &Dag) -> Result<String, SchedulerError> {
        self.create_run_with_params(dag, None, &BTreeMap::new())
            .await
    }

    /// Records a manual, `running` run of partition `key` of `dag` and
    /// returns its id.
    pub async fn create_partition_run(
        &self,
        dag: &Dag,
        key: &str,
    ) -> Result<String, SchedulerError> {
        self.create_run_with_params(dag, Some(key), &BTreeMap::new())
            .await
    }

    /// Records a manual, `running` run of `dag` (of `partition`, which
    /// partitioned DAGs need) with `params` (see [`Dag::resolve_params`])
    /// and returns its id.
    pub async fn create_run_with_params(
        &self,
        dag: &Dag,
        partition: Option<&str>,
        params: &BTreeMap<String, String>,
    ) -> Result<String, SchedulerError> {
        let params = dag.resolve_params(params)?;
        let (run_id, new) = match partition {
            Some(key) => {
                let p = partition_of(dag, key)?;
                let run_id = format!("{}__{}__{}", dag.name(), p.key, stamp(Utc::now()));
                (run_id, Some(p))
            }
            None => {
                unpartitioned(dag)?;
                (format!("{}__{}", dag.name(), stamp(Utc::now())), None)
            }
        };
        let run = match &new {
            Some(p) => partition_run(&run_id, dag, p),
            None => NewRun::new(&run_id, dag.spec()),
        };
        self.store.create_run_with(run.params(params)).await?;
        Ok(run_id)
    }

    /// Queues the scheduled run of time partition `p` (see `schedule:
    /// partitions`). Its id is `<dag>__<key>`, so daemons sharing a store
    /// create it once; the others get
    /// `SchedulerError::Store(StoreError::DuplicateRun)`.
    pub async fn queue_scheduled_partition(
        &self,
        dag: &Dag,
        p: &Partition,
    ) -> Result<String, SchedulerError> {
        let run_id = scheduled_partition_run_id(dag, &p.key);
        self.store
            .create_run_with(
                partition_run(&run_id, dag, p)
                    .trigger(RunTrigger::Schedule)
                    .queued(),
            )
            .await?;
        Ok(run_id)
    }

    /// Queues a run of each static partition of `dag` for the cron tick
    /// `tick`, with ids `<dag>__<tick>__<key>` (created once across daemons,
    /// like [`Scheduler::create_run_at`]). Returns the ids it created.
    pub async fn queue_tick_partitions(
        &self,
        dag: &Dag,
        tick: chrono::DateTime<Utc>,
    ) -> Result<Vec<String>, SchedulerError> {
        let all = dag
            .partitions()
            .and_then(|p| p.all())
            .ok_or_else(|| SchedulerError::NotPartitioned(dag.name().to_owned()))?;
        let mut created = Vec::new();
        for p in all {
            let run_id = format!(
                "{}__{}__{}",
                dag.name(),
                tick.format("%Y%m%dT%H%M%SZ"),
                p.key
            );
            match self
                .store
                .create_run_with(
                    partition_run(&run_id, dag, &p)
                        .at(tick)
                        .trigger(RunTrigger::Schedule)
                        .queued(),
                )
                .await
            {
                Ok(_) => created.push(run_id),
                Err(StoreError::DuplicateRun(_)) => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(created)
    }

    /// Creates a run of partition `key` and drives it to completion.
    pub async fn trigger_partition(
        &self,
        dag: &Dag,
        key: &str,
    ) -> Result<(String, RunState), SchedulerError> {
        let run_id = self.create_partition_run(dag, key).await?;
        let state = self.drive(&run_id).await?;
        Ok((run_id, state))
    }

    /// Queues a run for each partition from `from` to `to` (both included;
    /// all static partitions when both are `None`), except partitions that
    /// have a queued or running run already and, with `missing_only`,
    /// partitions every output of the DAG has been materialised for. A
    /// daemon starts them as `max_active_runs` allows.
    pub async fn backfill(
        &self,
        dag: &Dag,
        request: &BackfillRequest,
    ) -> Result<Backfill, SchedulerError> {
        Ok(sewers_core::ops::backfill(&self.store, dag, request).await?)
    }

    /// Creates a run and drives it to completion.
    pub async fn trigger(&self, dag: &Dag) -> Result<(String, RunState), SchedulerError> {
        let run_id = self.create_run(dag).await?;
        let state = self.drive(&run_id).await?;
        Ok((run_id, state))
    }

    /// Drives an existing run until every task is terminal.
    ///
    /// Safe to call on a run whose previous scheduler process died: tasks left
    /// `queued` go back to `pending`, and tasks left `running` count as a
    /// failed attempt (retried if they have retries left) because their
    /// outcome was never observed. Fails without touching the run if one of
    /// its runner types is not registered, with
    /// [`SchedulerError::RunLeased`] if another scheduler is driving it, or
    /// with [`SchedulerError::RunQueued`] if it hasn't been started.
    pub async fn drive(&self, run_id: &str) -> Result<RunState, SchedulerError> {
        Ok(self.drive_with_stats(run_id).await?.state)
    }

    /// Like [`Scheduler::drive`], also reporting how much work the loop did.
    pub async fn drive_with_stats(&self, run_id: &str) -> Result<RunReport, SchedulerError> {
        self.drive_nudged(run_id, None).await
    }

    /// Like [`Scheduler::drive_with_stats`], also checking the run's
    /// commands (see [`MetadataStore::push_command`]) whenever `nudges`
    /// yields, rather than only on lease renewals. The daemon nudges from
    /// the change feed.
    pub async fn drive_nudged(
        &self,
        run_id: &str,
        nudges: Option<mpsc::UnboundedReceiver<()>>,
    ) -> Result<RunReport, SchedulerError> {
        let record = self
            .store
            .get_run(run_id)
            .await?
            .ok_or_else(|| SchedulerError::UnknownRun(run_id.to_owned()))?;
        if record.state.is_terminal() {
            return Ok(RunReport {
                state: record.state,
                stats: RunStats::default(),
            });
        }
        if record.state == RunState::Queued {
            return Err(SchedulerError::RunQueued(run_id.to_owned()));
        }
        let spec = self
            .store
            .dag_snapshot(&record.dag_hash)
            .await?
            .ok_or_else(|| SchedulerError::SnapshotMissing {
                run: run_id.to_owned(),
                hash: record.dag_hash.clone(),
            })?;
        self.runners.check(&spec)?;
        let dag = Dag::from_spec(spec)?;

        let lease = self
            .store
            .acquire_lease(run_id, &self.owner, self.lease_ttl)
            .await
            .map_err(|e| match e {
                StoreError::LeaseHeld {
                    run,
                    owner,
                    expires_at,
                } => SchedulerError::RunLeased {
                    run,
                    owner,
                    expires_at,
                },
                e => e.into(),
            })?;
        let result = self.drive_leased(run_id, dag, lease.fence(), nudges).await;
        // The run's tokens are in the log before its driver returns (and
        // `sewers run` exits).
        if let Some(issuer) = &self.identity {
            issuer.flush().await;
        }
        // A lost lease belongs to someone else now; anything else is ours to
        // give back so nobody has to wait out the TTL.
        if !matches!(result, Err(SchedulerError::LeaseLost { .. }))
            && let Err(e) = self.store.release_lease(run_id, &self.owner).await
        {
            tracing::warn!(run = %run_id, "could not release lease: {e}");
        }
        result
    }

    async fn drive_leased(
        &self,
        run_id: &str,
        dag: Dag,
        fence: Fence,
        nudges: Option<mpsc::UnboundedReceiver<()>>,
    ) -> Result<RunReport, SchedulerError> {
        // The run may have finished between the first read and taking the
        // lease (another scheduler completed it).
        let record = self
            .store
            .get_run(run_id)
            .await?
            .ok_or_else(|| SchedulerError::UnknownRun(run_id.to_owned()))?;
        if record.state.is_terminal() {
            return Ok(RunReport {
                state: record.state,
                stats: RunStats::default(),
            });
        }
        let partition = match &record.partition {
            None => None,
            Some(key) => Some(match dag.partitions() {
                Some(partitions) => partitions.partition(key)?,
                // A run recorded with a key its DAG doesn't define.
                None => Partition {
                    key: key.clone(),
                    window: None,
                },
            }),
        };
        let instances = self.store.task_instances(run_id).await?;
        let inputs = self.input_locations(&record).await?;
        let mut run = RunDriver::new(
            self.clone(),
            &record,
            dag,
            fence,
            instances,
            partition,
            inputs,
        )?;
        run.recover()?;
        // Commands that arrived while the run was queued or undriven.
        run.apply_commands().await?;
        let state = run.event_loop(nudges).await?;
        Ok(RunReport {
            state,
            stats: run.stats,
        })
    }
}

impl<S: MetadataStore> Scheduler<S> {
    /// What `run` consumed, with where each input lives (as its producer
    /// declared it now), resolved for the input's partition.
    async fn input_locations(&self, run: &RunRecord) -> Result<Vec<AssetLocation>, SchedulerError> {
        if run.inputs.is_empty() {
            return Ok(Vec::new());
        }
        let mut keys: Vec<String> = run.inputs.iter().map(|i| i.asset.clone()).collect();
        keys.sort_unstable();
        keys.dedup();
        let located: HashMap<String, String> = self
            .store
            .assets(&keys)
            .await?
            .into_iter()
            .filter_map(|a| Some((a.key, a.location?)))
            .collect();
        Ok(run
            .inputs
            .iter()
            .map(|i| AssetLocation {
                key: i.asset.clone(),
                partition: i.partition.clone(),
                location: located
                    .get(&i.asset)
                    .map(|l| sewers_core::location::resolve(l, i.partition.as_deref())),
            })
            .collect())
    }
}

/// The next nudge, or never if there is no nudge channel.
async fn next_nudge(nudges: &mut Option<mpsc::UnboundedReceiver<()>>) -> Option<()> {
    match nudges {
        Some(rx) => rx.recv().await,
        None => std::future::pending().await,
    }
}

struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl<S> Drop for RunDriver<S> {
    fn drop(&mut self) {
        for (attempt, _) in self.in_flight.values() {
            attempt.abort();
        }
    }
}

fn panic_message(payload: Box<dyn std::any::Any + Send>) -> String {
    payload
        .downcast_ref::<&str>()
        .map(|s| (*s).to_owned())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "non-string panic payload".into())
}

/// Drives one run. All decisions are made against in-memory state; changes
/// are buffered and committed in one transaction per loop pass, before any
/// newly started task is dispatched.
///
/// The loop's work is O(V + E) over the whole run: a pending task is only
/// re-evaluated when one of its upstreams reaches a terminal state, trigger
/// rules read running per-task counts, and queued tasks wait in a FIFO.
///
/// Dropping the driver aborts its in-flight attempts.
struct RunDriver<S> {
    sched: Scheduler<S>,
    run_id: String,
    logical_time: chrono::DateTime<Utc>,
    partition: Option<Partition>,
    params: std::collections::BTreeMap<String, String>,
    /// What the run consumed, with where each input lives.
    inputs: Vec<AssetLocation>,
    /// Outputs of tasks that succeeded since the last commit.
    materialized: Vec<NewMaterialization>,
    /// Every write carries it, so none lands once the run changed hands.
    fence: Fence,
    dag: Dag,
    /// Indexed by task position (`Dag::position`).
    instances: Vec<TaskInstance>,
    upstream: Vec<UpstreamCounts>,
    /// Tasks changed since the last commit, with their persisted state.
    dirty: HashMap<usize, TaskState>,
    /// Pending tasks whose upstreams changed since they were last evaluated.
    candidates: Vec<usize>,
    /// Queued tasks waiting for a slot.
    ready: VecDeque<usize>,
    /// Queued tasks granted a slot of their pool, not started yet.
    granted: HashSet<usize>,
    /// The change feed position before the last pool claim: a slot freed
    /// after it wakes the run.
    pool_cursor: Option<ChangeCursor>,
    /// When a breaker holding back a pool this run waits for next lets a
    /// task through (its cooldown ends) or gives up on its probe; nothing
    /// in the change feed marks either.
    breaker_wake: Option<chrono::DateTime<Utc>>,
    /// How long each task usually takes, from recent runs of the DAG
    /// (read once, when the run first asks for a slot).
    expected_secs: Option<HashMap<String, u64>>,
    /// Tasks marked running in the current pass; dispatched after the commit.
    /// Tasks to hand to their runners after the next commit, with the
    /// settings to run them with (the environment's filled in).
    to_dispatch: Vec<(usize, TaskContext, RunConfig)>,
    unfinished: usize,
    running: usize,
    retries_pending: usize,
    /// Dispatched attempts that haven't reported back, by task position.
    /// With each its context, to cancel it by.
    in_flight: HashMap<usize, (tokio::task::AbortHandle, TaskContext)>,
    stats: RunStats,
    tx: mpsc::UnboundedSender<Event>,
    rx: mpsc::UnboundedReceiver<Event>,
    /// Set by a `Cancel` command: who cancelled the run.
    cancelled_by: Option<String>,
}

impl<S: MetadataStore> RunDriver<S> {
    fn new(
        sched: Scheduler<S>,
        record: &RunRecord,
        dag: Dag,
        fence: Fence,
        mut persisted: BTreeMap<String, TaskInstance>,
        partition: Option<Partition>,
        inputs: Vec<AssetLocation>,
    ) -> Result<Self, SchedulerError> {
        let run_id = record.run_id.clone();
        let instances = dag
            .spec()
            .tasks
            .iter()
            .map(|t| {
                persisted.remove(&t.id).ok_or_else(|| {
                    StoreError::Corrupt(format!(
                        "run `{run_id}` has no instance for task `{}`",
                        t.id
                    ))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let upstream = (0..instances.len())
            .map(|pos| {
                let states: Vec<_> = dag
                    .upstream_positions(pos)
                    .map(|u| instances[u].state)
                    .collect();
                UpstreamCounts::from_states(&states)
            })
            .collect();
        let unfinished = instances
            .iter()
            .filter(|ti| !ti.state.is_terminal())
            .count();
        let (tx, rx) = mpsc::unbounded_channel();
        Ok(Self {
            sched,
            run_id,
            logical_time: record.logical_time,
            partition,
            params: record.params.clone(),
            inputs,
            materialized: Vec::new(),
            fence,
            dag,
            instances,
            upstream,
            dirty: HashMap::new(),
            candidates: Vec::new(),
            ready: VecDeque::new(),
            granted: HashSet::new(),
            pool_cursor: None,
            breaker_wake: None,
            expected_secs: None,
            to_dispatch: Vec::new(),
            unfinished,
            running: 0,
            retries_pending: 0,
            in_flight: HashMap::new(),
            stats: RunStats::default(),
            tx,
            rx,
            cancelled_by: None,
        })
    }

    fn id(&self, pos: usize) -> &str {
        &self.instances[pos].task_id
    }

    /// Reconciles state left behind by a scheduler that stopped mid-run, then
    /// seeds the work queues. Changes are committed with the first pass.
    fn recover(&mut self) -> Result<(), SchedulerError> {
        for pos in 0..self.instances.len() {
            match self.instances[pos].state {
                TaskState::Queued => self.transition(pos, TaskState::Pending, |_| {})?,
                // Its attempt runs elsewhere and may well still be running:
                // pick it up again.
                TaskState::Running if self.runner(pos).reattaches() => {
                    let ti = &self.instances[pos];
                    tracing::info!(run = %self.run_id, task = %self.id(pos), try_number = ti.try_number,
                        "task was running when the scheduler stopped; reattaching to its attempt");
                    let started_at = ti.started_at.unwrap_or_else(Utc::now);
                    let ctx = self.context(pos, ti.try_number, started_at);
                    // Not a new attempt: its record stays as it was.
                    let config = self.resolved(pos);
                    self.running += 1;
                    self.to_dispatch.push((pos, ctx, config));
                }
                TaskState::Running => {
                    tracing::warn!(run = %self.run_id, task = %self.id(pos),
                        "task was running when the scheduler stopped; counting the attempt as failed");
                    self.finish_attempt(
                        pos,
                        TaskOutcome::failed("scheduler stopped while the task was running"),
                    )?;
                }
                // The retry timer died with the old process; restart it for
                // what is left of the delay (every scheduler computes the
                // same one), so a restart doesn't retry everything at once.
                TaskState::UpForRetry => {
                    let ti = &self.instances[pos];
                    let delay = self.dag.spec().tasks[pos].retry_delay(
                        &self.dag.spec().defaults,
                        &self.run_id,
                        ti.try_number,
                    );
                    // Saturating: a delay past the end of time never comes.
                    let due = ti
                        .ended_at
                        .unwrap_or_else(Utc::now)
                        .checked_add_signed(
                            chrono::TimeDelta::from_std(delay).unwrap_or(chrono::TimeDelta::MAX),
                        )
                        .unwrap_or(chrono::DateTime::<Utc>::MAX_UTC);
                    let left = (due - Utc::now()).to_std().unwrap_or(Duration::ZERO);
                    let try_number = ti.try_number;
                    self.retry_after(pos, try_number, left);
                }
                _ => {}
            }
        }
        self.candidates = (0..self.instances.len())
            .filter(|&pos| self.instances[pos].state == TaskState::Pending)
            .collect();
        Ok(())
    }

    async fn event_loop(
        &mut self,
        mut nudges: Option<mpsc::UnboundedReceiver<()>>,
    ) -> Result<RunState, SchedulerError> {
        let mut renew = tokio::time::interval(self.sched.lease_ttl / 3);
        renew.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        renew.tick().await; // The first tick is immediate; the lease is fresh.
        loop {
            self.promote()?;
            self.claim_slots().await?;
            self.start_ready()?;
            self.flush().await?;
            self.load_identity().await?;
            self.dispatch();

            if self.unfinished == 0 {
                // A command pushed since the last check (a clear, say) may
                // give the run more to do.
                self.apply_commands().await?;
                if self.unfinished == 0 {
                    return self.finalize().await;
                }
                continue;
            }
            let waiting = self.waiting_pools();
            if self.running == 0 && self.retries_pending == 0 && waiting.is_empty() {
                // Unreachable for a validated DAG; guards against hanging forever.
                return Err(SchedulerError::Stalled(self.run_id.clone()));
            }
            // Tasks waiting for a pool slot follow the change feed, so a
            // slot freed by any run of any scheduler wakes them.
            let pool_freed =
                pool_freed(self.sched.store.clone(), self.pool_cursor, waiting.clone());
            let breaker_wake = self.breaker_wake.filter(|_| !waiting.is_empty());
            let breaker_timer = async move {
                match breaker_wake {
                    Some(at) => {
                        let left = (at - Utc::now()).to_std().unwrap_or(Duration::ZERO);
                        tokio::time::sleep(left).await;
                    }
                    None => std::future::pending().await,
                }
            };

            // Sleep until something happens, then take everything that has
            // arrived so one commit covers the whole burst.
            tokio::select! {
                event = self.rx.recv() => {
                    self.handle(event.expect("sender is owned by self"))?;
                    while let Ok(event) = self.rx.try_recv() {
                        self.handle(event)?;
                    }
                }
                _ = renew.tick() => {
                    self.renew_lease().await?;
                    self.apply_commands().await?;
                }
                nudge = next_nudge(&mut nudges) => match nudge {
                    Some(()) => self.apply_commands().await?,
                    None => nudges = None,
                },
                () = breaker_timer => self.breaker_wake = None,
                freed = pool_freed, if !waiting.is_empty() => match freed {
                    Ok(cursor) => self.pool_cursor = cursor,
                    Err(e) => {
                        tracing::warn!(run = %self.run_id, "cannot follow the change feed for pool slots: {e}");
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                },
            }
        }
    }

    fn lease_lost(&self, owner: &str) -> SchedulerError {
        tracing::error!(run = %self.run_id, %owner, "lost the run lease; stopping");
        SchedulerError::LeaseLost {
            run: self.run_id.clone(),
            owner: owner.to_owned(),
        }
    }

    /// A write refused because the lease changed hands means we lost the run.
    fn fenced_error(&self, e: StoreError) -> SchedulerError {
        match e {
            StoreError::StaleLease { .. } => self.lease_lost("another scheduler (write fenced)"),
            e => e.into(),
        }
    }

    /// Extends our lease. Losing it to another scheduler ends the drive (and
    /// dropping the driver cancels in-flight attempts); a transient store
    /// error is retried on the next tick, well before the lease expires.
    async fn renew_lease(&mut self) -> Result<(), SchedulerError> {
        let sched = &self.sched;
        match sched
            .store
            .acquire_lease(&self.run_id, &sched.owner, sched.lease_ttl)
            .await
        {
            Ok(lease) if lease.token == self.fence.token => Ok(()),
            // Someone held the run in between, so our state may be stale.
            Ok(_) => Err(self.lease_lost("another scheduler (in between)")),
            Err(StoreError::LeaseHeld { owner, .. }) => Err(self.lease_lost(&owner)),
            Err(e) => {
                tracing::warn!(run = %self.run_id, "lease renewal failed, will retry: {e}");
                Ok(())
            }
        }
    }

    fn handle(&mut self, event: Event) -> Result<(), SchedulerError> {
        match event {
            Event::TaskFinished {
                pos,
                try_number,
                outcome,
            } => {
                // A stopped attempt (cancelled, cleared or marked) may have
                // finished just before it was aborted: its outcome is moot,
                // and the task may be on another attempt by now.
                let current = self
                    .in_flight
                    .get(&pos)
                    .is_some_and(|(_, ctx)| ctx.try_number == try_number);
                if !current {
                    return Ok(());
                }
                self.in_flight.remove(&pos);
                self.running -= 1;
                self.finish_attempt(pos, outcome)
            }
            Event::RetryDue { pos, try_number } => {
                self.retries_pending -= 1;
                // Unless the task was cancelled, cleared or marked while it
                // waited (and maybe failed again, with a retry of its own).
                let ti = &self.instances[pos];
                if ti.state != TaskState::UpForRetry || ti.try_number != try_number {
                    return Ok(());
                }
                self.transition(pos, TaskState::Queued, |_| {})
            }
        }
    }

    /// Applies the run's pending commands, commits the result, and then
    /// acknowledges them (so a crash in between re-applies them; see
    /// [`RunCommand`]).
    async fn apply_commands(&mut self) -> Result<(), SchedulerError> {
        let commands = self.sched.store.pending_commands(&self.run_id).await?;
        if commands.is_empty() {
            return Ok(());
        }
        for c in &commands {
            tracing::info!(run = %self.run_id, by = %c.by, command = ?c.command, "applying command");
            match &c.command {
                RunCommand::Cancel => self.cancel_run(&c.by)?,
                RunCommand::CancelTasks { tasks } => {
                    for task in tasks {
                        match self.dag.position(task) {
                            Some(pos) => self.cancel_task(pos, &c.by)?,
                            None => tracing::warn!(run = %self.run_id, %task,
                                "cannot cancel unknown task"),
                        }
                    }
                }
                RunCommand::Clear { tasks } => {
                    for pos in self.positions(tasks, "clear") {
                        self.set_state(pos, TaskState::Pending, &c.by)?;
                    }
                }
                RunCommand::Mark { tasks, state } if state.is_terminal() => {
                    for pos in self.positions(tasks, "mark") {
                        self.set_state(pos, *state, &c.by)?;
                    }
                }
                other => tracing::warn!(run = %self.run_id, command = ?other,
                    "ignoring a command this scheduler doesn't know"),
            }
        }
        self.flush().await?;
        let ids: Vec<u64> = commands.iter().map(|c| c.id).collect();
        self.sched
            .store
            .ack_commands(&self.run_id, Some(&self.fence), &ids)
            .await
            .map_err(|e| self.fenced_error(e))
    }

    /// The positions of `tasks`, leaving out (and logging) unknown ones.
    fn positions(&self, tasks: &[String], what: &str) -> Vec<usize> {
        tasks
            .iter()
            .filter_map(|task| {
                let pos = self.dag.position(task);
                if pos.is_none() {
                    tracing::warn!(run = %self.run_id, %task, "cannot {what} unknown task");
                }
                pos
            })
            .collect()
    }

    /// Stops the task's attempt, if one is in flight.
    fn stop_attempt(&mut self, pos: usize) {
        if let Some((attempt, ctx)) = self.in_flight.remove(&pos) {
            attempt.abort();
            self.running -= 1;
            // Dropping the attempt only detaches one that runs elsewhere.
            let runner = self.runner(pos).clone();
            let run = &self.dag.spec().tasks[pos].run;
            let config = self.sched.runners.resolve(&run.kind, &run.config);
            tokio::spawn(async move { runner.cancel(&config, &ctx).await });
        }
    }

    /// Puts the task at `pos` in `to`, whatever state it is in: an
    /// operator's clear (`pending`: it starts over) or mark (a finished
    /// state). Not a transition of the state machine: the attempt in flight
    /// is stopped, and what its old state told its downstream tasks is
    /// taken back.
    fn set_state(&mut self, pos: usize, to: TaskState, by: &str) -> Result<(), SchedulerError> {
        let from = self.instances[pos].state;
        if from == to {
            return Ok(());
        }
        self.stop_attempt(pos);
        self.dirty.entry(pos).or_insert(from);
        // The commit gives a slot or place in line back.
        self.granted.remove(&pos);
        if from.is_terminal() {
            self.unfinished += 1;
            for down in self.dag.downstream_positions(pos) {
                self.upstream[down].unfinish(from);
            }
        }
        let now = Utc::now();
        let ti = &mut self.instances[pos];
        ti.state = to;
        ti.failure = None;
        ti.last_error = (to == TaskState::Failed).then(|| format!("marked failed by {by}"));
        if to == TaskState::Pending {
            ti.started_at = None;
            ti.ended_at = None;
            self.candidates.push(pos);
        } else {
            ti.ended_at = Some(now);
            self.unfinished -= 1;
            for down in self.dag.downstream_positions(pos) {
                self.upstream[down].finish(to);
                self.candidates.push(down);
            }
        }
        Ok(())
    }

    /// Fails an unfinished task without retrying it, aborting its attempt if
    /// one is in flight.
    fn cancel_task(&mut self, pos: usize, by: &str) -> Result<(), SchedulerError> {
        if self.instances[pos].state.is_terminal() {
            return Ok(());
        }
        self.stop_attempt(pos);
        let now = Utc::now();
        let reason = format!("cancelled by {by}");
        self.transition(pos, TaskState::Failed, |ti| {
            ti.ended_at = Some(now);
            ti.last_error = Some(reason);
            // Stopped on purpose, not a failure of any kind.
            ti.failure = None;
        })
    }

    /// Fails every started task and skips the rest (so no cleanup or alert
    /// task starts either); the run then fails.
    fn cancel_run(&mut self, by: &str) -> Result<(), SchedulerError> {
        self.cancelled_by = Some(by.to_owned());
        let now = Utc::now();
        for pos in 0..self.instances.len() {
            match self.instances[pos].state {
                TaskState::Pending => {
                    self.transition(pos, TaskState::Skipped, |ti| ti.ended_at = Some(now))?
                }
                _ => self.cancel_task(pos, by)?,
            }
        }
        Ok(())
    }

    /// Applies trigger rules to pending tasks whose upstreams changed.
    fn promote(&mut self) -> Result<(), SchedulerError> {
        // Transitions to terminal states push more candidates, so skips and
        // upstream failures propagate all the way down within one pass.
        while let Some(pos) = self.candidates.pop() {
            self.stats.tasks_examined += 1;
            if self.instances[pos].state != TaskState::Pending {
                continue;
            }
            let rule = self.dag.spec().tasks[pos].trigger_rule;
            let now = Utc::now();
            match rule.decide(self.upstream[pos]) {
                Readiness::Wait => {}
                Readiness::Run => self.transition(pos, TaskState::Queued, |_| {})?,
                Readiness::Skip => {
                    self.transition(pos, TaskState::Skipped, |ti| ti.ended_at = Some(now))?
                }
                Readiness::UpstreamFailed => {
                    self.transition(pos, TaskState::UpstreamFailed, |ti| ti.ended_at = Some(now))?
                }
            }
        }
        Ok(())
    }

    /// The task's pool, if it has one.
    fn pool_of(&self, pos: usize) -> Option<&str> {
        let spec = self.dag.spec();
        spec.tasks[pos].effective_pool(&spec.defaults)
    }

    /// Queued tasks that need a pool slot they don't have yet, in line
    /// order.
    fn needing_slots(&self) -> Vec<usize> {
        let mut seen = HashSet::new();
        self.ready
            .iter()
            .copied()
            .filter(|&pos| {
                self.instances[pos].state == TaskState::Queued
                    && self.pool_of(pos).is_some()
                    && !self.granted.contains(&pos)
                    && seen.insert(pos)
            })
            .collect()
    }

    /// The pools tasks of this run are waiting for.
    fn waiting_pools(&self) -> BTreeSet<String> {
        self.needing_slots()
            .into_iter()
            .filter_map(|pos| self.pool_of(pos).map(str::to_owned))
            .collect()
    }

    /// Asks the store for pool slots for queued tasks, as many as the run
    /// could start now (a slot it can't use would sit idle while other
    /// runs wait). A task whose pool doesn't exist fails.
    async fn claim_slots(&mut self) -> Result<(), SchedulerError> {
        let room = self
            .dag
            .spec()
            .max_active_tasks
            .saturating_sub(self.running + self.granted.len());
        let asks: Vec<usize> = self.needing_slots().into_iter().take(room).collect();
        if asks.is_empty() {
            return Ok(());
        }
        // The store only grants slots to tasks it knows are queued.
        if asks.iter().any(|pos| self.dirty.contains_key(pos)) {
            self.flush().await?;
        }
        if self.expected_secs.is_none() {
            self.expected_secs = Some(self.expected_durations().await?);
        }
        let expected = self.expected_secs.as_ref().expect("read above");
        // Read before claiming, so a slot freed after the claim wakes us.
        self.pool_cursor = self.sched.store.change_head().await?;
        let spec = self.dag.spec();
        let requests = asks
            .iter()
            .map(|&pos| SlotRequest {
                task_id: spec.tasks[pos].id.clone(),
                pool: self.pool_of(pos).expect("only pooled tasks ask").to_owned(),
                priority: spec.tasks[pos].effective_priority(spec),
                expected_secs: expected.get(&spec.tasks[pos].id).copied(),
            })
            .collect();
        let grants = self
            .sched
            .store
            .claim_pool_slots(&self.run_id, Some(&self.fence), requests)
            .await
            .map_err(|e| self.fenced_error(e))?;
        let now = Utc::now();
        for pos in asks {
            match grants.get(self.id(pos)) {
                Some(SlotGrant::Granted) => {
                    self.granted.insert(pos);
                }
                Some(SlotGrant::NoSuchPool) => {
                    let reason = format!(
                        "pool `{}` doesn't exist (create it with `sewers pool set`)",
                        self.pool_of(pos).unwrap_or_default()
                    );
                    tracing::error!(run = %self.run_id, task = %self.id(pos), %reason, "task failed");
                    self.transition(pos, TaskState::Failed, |ti| {
                        ti.ended_at = Some(now);
                        ti.last_error = Some(reason);
                        ti.failure = Some(FailureKind::User);
                    })?;
                }
                Some(SlotGrant::Waiting) | None => {}
            }
        }
        self.breaker_wake = self.next_breaker_change().await?;
        Ok(())
    }

    /// When a breaker of a pool this run waits for will next change on its
    /// own: an open one's cooldown ending, a probe's deadline passing.
    async fn next_breaker_change(&self) -> Result<Option<chrono::DateTime<Utc>>, SchedulerError> {
        let waiting = self.waiting_pools();
        if waiting.is_empty() {
            return Ok(None);
        }
        let pools = self.sched.store.pools().await?;
        Ok(pools
            .iter()
            .filter(|p| waiting.contains(&p.pool.name))
            .filter_map(|p| match p.breaker {
                BreakerState::Closed => None,
                BreakerState::Open { until, .. } => Some(until),
                BreakerState::HalfOpen { deadline, .. } => Some(deadline),
            })
            .min())
    }

    /// The median duration of each task's recent successful attempts, over
    /// the DAG's last runs. Tasks without one are left out (their duration
    /// is unknown).
    async fn expected_durations(&self) -> Result<HashMap<String, u64>, SchedulerError> {
        const RECENT_RUNS: usize = 20;
        let store = &self.sched.store;
        let page = store
            .query_runs(RunQuery {
                dag: Some(self.dag.spec().name.clone()),
                limit: RECENT_RUNS,
                ..Default::default()
            })
            .await?;
        let ids: Vec<String> = page.runs.into_iter().map(|r| r.run_id).collect();
        let mut durations: HashMap<String, Vec<u64>> = HashMap::new();
        for tasks in store.task_instances_for(&ids).await?.into_values() {
            for ti in tasks.into_values() {
                if ti.state != TaskState::Success {
                    continue;
                }
                if let (Some(start), Some(end)) = (ti.started_at, ti.ended_at)
                    && let Ok(took) = (end - start).to_std()
                {
                    durations
                        .entry(ti.task_id)
                        .or_default()
                        .push(took.as_secs());
                }
            }
        }
        Ok(durations
            .into_iter()
            .map(|(task, mut secs)| {
                secs.sort_unstable();
                (task, secs[secs.len() / 2])
            })
            .collect())
    }

    /// Starts queued tasks while concurrency slots are free, skipping
    /// (and keeping in line) pooled tasks without a pool slot.
    fn start_ready(&mut self) -> Result<(), SchedulerError> {
        let max_active = self.dag.spec().max_active_tasks;
        let mut held_back = Vec::new();
        while self.running < max_active {
            let Some(pos) = self.ready.pop_front() else {
                break;
            };
            self.stats.tasks_examined += 1;
            if self.instances[pos].state != TaskState::Queued {
                continue;
            }
            if self.pool_of(pos).is_some() && !self.granted.remove(&pos) {
                held_back.push(pos);
                continue;
            }
            self.start(pos)?;
        }
        for pos in held_back.into_iter().rev() {
            self.ready.push_front(pos);
        }
        Ok(())
    }

    fn runner(&self, pos: usize) -> &Arc<dyn TaskRunner> {
        self.sched
            .runners
            .get(&self.dag.spec().tasks[pos].run.kind)
            .expect("runner types are checked before driving")
    }

    /// The context of attempt `try_number` of the task at `pos`.
    fn context(
        &self,
        pos: usize,
        try_number: u32,
        started_at: chrono::DateTime<Utc>,
    ) -> TaskContext {
        let spec = &self.dag.spec().tasks[pos];
        let mut ctx = TaskContext {
            logical_time: self.logical_time,
            run_id: self.run_id.clone(),
            task_id: spec.id.clone(),
            try_number,
            started_at,
            timeout: spec
                .effective_timeout_secs(&self.dag.spec().defaults)
                .map(Duration::from_secs),
            log_path: self
                .sched
                .logs_dir
                .join(&self.run_id)
                .join(&spec.id)
                .join(format!("attempt-{try_number}.log")),
            partition: self.partition.clone(),
            params: self.params.clone(),
            assets: AttemptAssets {
                inputs: self.inputs.clone(),
                outputs: spec
                    .outputs
                    .iter()
                    .map(|o| {
                        let partition = self.partition.as_ref().map(|p| p.key.as_str());
                        AssetLocation {
                            key: o.key.clone(),
                            partition: partition.map(str::to_owned),
                            location: o
                                .location
                                .as_deref()
                                .map(|l| sewers_core::location::resolve(l, partition)),
                        }
                    })
                    .collect(),
            },
            identity: None,
            secrets: spec.secrets.clone(),
        };
        if let Some(issuer) = &self.sched.identity {
            let claims = sewers_core::AttemptClaims {
                dag: self.dag.name().to_owned(),
                task: spec.id.clone(),
                run: self.run_id.clone(),
                attempt: ctx.attempt_id(),
                try_number,
                partition: self.partition.as_ref().map(|p| p.key.clone()),
                outputs: spec.outputs.iter().map(|o| o.key.clone()).collect(),
            };
            ctx.identity = Some(issuer.credentials(claims));
        }
        ctx
    }

    /// The task's settings with the environment's filled in, as they are
    /// now.
    fn resolved(&self, pos: usize) -> RunConfig {
        let spec = &self.dag.spec().tasks[pos].run;
        self.sched.runners.resolve(&spec.kind, &spec.config)
    }

    fn start(&mut self, pos: usize) -> Result<(), SchedulerError> {
        let try_number = self.instances[pos].try_number + 1;
        let now = Utc::now();
        let ctx = self.context(pos, try_number, now);
        let lp = ctx.log_path.clone();
        // What the attempt runs with, recorded with the commit that starts
        // it: where it ran is then a fact, whatever the environment file
        // says later.
        let config = self.resolved(pos);
        let mut record =
            sewers_core::dispatch_record(&self.dag.spec().tasks[pos].run.kind, &config);
        if let Some(identity) = &ctx.identity {
            record["identity"] = identity.summary();
        }
        if !ctx.secrets.is_empty() {
            record["secrets"] = ctx
                .secrets
                .iter()
                .map(|(name, r)| (name.clone(), r.describe().into()))
                .collect::<serde_json::Map<_, _>>()
                .into();
        }
        self.transition(pos, TaskState::Running, move |ti| {
            ti.try_number = try_number;
            ti.started_at = Some(now);
            ti.ended_at = None;
            ti.log_path = Some(lp);
            ti.dispatched_with = Some(record);
        })?;
        self.running += 1;
        self.to_dispatch.push((pos, ctx, config));
        Ok(())
    }

    /// Commits every change made since the last commit in one transaction.
    async fn flush(&mut self) -> Result<(), SchedulerError> {
        if self.dirty.is_empty() {
            return Ok(());
        }
        let writes: Vec<(TaskState, TaskInstance)> = self
            .dirty
            .drain()
            .map(|(pos, persisted)| (persisted, self.instances[pos].clone()))
            .collect();
        let materialized = std::mem::take(&mut self.materialized);
        self.sched
            .store
            .commit_tasks(&self.run_id, Some(&self.fence), writes, materialized)
            .await
            .map_err(|e| self.fenced_error(e))?;
        self.stats.commits += 1;
        Ok(())
    }

    /// Before attempts are dispatched with credentials, makes them sign with
    /// the store's newest key.
    async fn load_identity(&self) -> Result<(), SchedulerError> {
        match &self.sched.identity {
            Some(issuer) if !self.to_dispatch.is_empty() => issuer.load(&self.sched.store).await,
            _ => Ok(()),
        }
    }

    /// Hands tasks marked `running` by the last commit to their runners.
    fn dispatch(&mut self) {
        for (pos, ctx, config) in std::mem::take(&mut self.to_dispatch) {
            let try_number = ctx.try_number;
            tracing::info!(run = %ctx.run_id, task = %ctx.task_id, try_number = ctx.try_number, "task started");
            if let Some(identity) = &ctx.identity {
                tracing::info!(run = %ctx.run_id, task = %ctx.task_id, try_number,
                    subject = %identity.subject(), "issuing the attempt's tokens");
            }
            let runner = self.runner(pos).clone();
            let context = ctx.clone();
            let tx = self.tx.clone();
            let shipper = self.sched.log_store.clone().map(|logs| {
                let attempt = AttemptRef::new(&ctx.run_id, &ctx.task_id, ctx.try_number);
                Shipper::spawn(logs, attempt, ctx.log_path.clone(), self.sched.log_flush)
            });
            let supervisor = tokio::spawn(async move {
                // Run the attempt in its own task so a panicking runner
                // becomes a failed attempt instead of a lost event (which
                // would leave the run waiting forever). Aborting the
                // supervisor aborts the attempt too.
                let mut attempt =
                    AbortOnDrop(tokio::spawn(async move { runner.run(&config, &ctx).await }));
                let outcome = match (&mut attempt.0).await {
                    Ok(outcome) => outcome,
                    Err(e) if e.is_panic() => TaskOutcome::failed(format!(
                        "runner panicked: {}",
                        panic_message(e.into_panic())
                    )),
                    // Cancelled: the scheduler is shutting down.
                    Err(_) => return,
                };
                // The whole log is stored before the outcome is committed.
                if let Some(shipper) = shipper {
                    shipper.finish().await;
                }
                let _ = tx.send(Event::TaskFinished {
                    pos,
                    try_number,
                    outcome,
                });
            });
            self.in_flight
                .insert(pos, (supervisor.abort_handle(), context));
        }
    }

    fn finish_attempt(&mut self, pos: usize, outcome: TaskOutcome) -> Result<(), SchedulerError> {
        let spec = &self.dag.spec().tasks[pos];
        let defaults = &self.dag.spec().defaults;
        let max_retries = spec.effective_retries(defaults);
        let try_number = self.instances[pos].try_number;
        let delay = spec.retry_delay(defaults, &self.run_id, try_number);
        let now = Utc::now();

        match outcome {
            TaskOutcome::Success => {
                tracing::info!(run = %self.run_id, task = %self.id(pos), try_number, "task succeeded");
                self.transition(pos, TaskState::Success, |ti| {
                    ti.ended_at = Some(now);
                    ti.last_error = None;
                    ti.failure = None;
                })?;
                // Recorded with the commit that makes the task succeed.
                let spec = &self.dag.spec().tasks[pos];
                self.materialized
                    .extend(spec.outputs.iter().map(|asset| NewMaterialization {
                        task_id: spec.id.clone(),
                        asset: asset.key.clone(),
                    }));
                Ok(())
            }
            // A user error would fail the same way again.
            TaskOutcome::Failed(Failure { kind, reason })
                if kind.is_retryable() && try_number <= max_retries =>
            {
                tracing::warn!(run = %self.run_id, task = %self.id(pos), try_number, %reason,
                    %kind, retry_in = ?delay, "task failed; will retry");
                self.transition(pos, TaskState::UpForRetry, |ti| {
                    ti.ended_at = Some(now);
                    ti.last_error = Some(reason);
                    ti.failure = Some(kind);
                })?;
                self.retry_after(pos, try_number, delay);
                Ok(())
            }
            TaskOutcome::Failed(Failure { kind, reason }) => {
                tracing::error!(run = %self.run_id, task = %self.id(pos), try_number, %reason,
                    %kind, "task failed");
                self.transition(pos, TaskState::Failed, |ti| {
                    ti.ended_at = Some(now);
                    ti.last_error = Some(reason);
                    ti.failure = Some(kind);
                })
            }
        }
    }

    /// Requeues a task waiting to retry once `delay` has passed.
    fn retry_after(&mut self, pos: usize, try_number: u32, delay: Duration) {
        self.retries_pending += 1;
        let tx = self.tx.clone();
        tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            let _ = tx.send(Event::RetryDue { pos, try_number });
        });
    }

    async fn finalize(&mut self) -> Result<RunState, SchedulerError> {
        let state = if self.cancelled_by.is_some() {
            RunState::Failed
        } else {
            RunState::of_tasks(self.instances.iter().map(|ti| ti.state))
        };
        self.sched
            .store
            .set_run_state_fenced(&self.run_id, Some(&self.fence), state)
            .await
            .map_err(|e| self.fenced_error(e))?;
        self.stats.commits += 1;
        tracing::info!(run = %self.run_id, %state, "run finished");
        self.apply_late_commands().await;
        Ok(state)
    }

    /// Commands pushed after the last look but before the run finished
    /// (a later push is refused) apply as to any finished run: a clear
    /// queues the run to run those tasks again. Best effort: the run's
    /// outcome stands whatever happens here.
    async fn apply_late_commands(&self) {
        let store = &self.sched.store;
        let commands = match store.pending_commands(&self.run_id).await {
            Ok(commands) => commands,
            Err(e) => {
                tracing::warn!(run = %self.run_id, "cannot read commands after finishing: {e}");
                return;
            }
        };
        if commands.is_empty() {
            return;
        }
        for c in &commands {
            tracing::info!(run = %self.run_id, by = %c.by, command = ?c.command,
                "applying a command that arrived as the run finished");
            let applied = match &c.command {
                RunCommand::Clear { tasks } => store.clear_tasks(&self.run_id, tasks).await,
                RunCommand::Mark { tasks, state } => {
                    store.mark_tasks(&self.run_id, tasks, *state).await
                }
                // Nothing left to stop.
                _ => continue,
            };
            if let Err(e) = applied {
                tracing::warn!(run = %self.run_id, command = ?c.command,
                    "cannot apply a command to the finished run: {e}");
            }
        }
        let ids: Vec<u64> = commands.iter().map(|c| c.id).collect();
        if let Err(e) = store.ack_commands(&self.run_id, None, &ids).await {
            tracing::warn!(run = %self.run_id, "cannot acknowledge commands: {e}");
        }
    }

    /// Applies a state change in memory and marks it for the next commit.
    fn transition(
        &mut self,
        pos: usize,
        to: TaskState,
        update: impl FnOnce(&mut TaskInstance),
    ) -> Result<(), SchedulerError> {
        let ti = &mut self.instances[pos];
        let from = ti.state;
        if !from.can_transition_to(to) {
            return Err(SchedulerError::IllegalTransition {
                run: self.run_id.clone(),
                task: ti.task_id.clone(),
                from,
                to,
            });
        }
        self.dirty.entry(pos).or_insert(from);
        ti.state = to;
        update(ti);
        if to != TaskState::Running {
            // The commit gives the slot back.
            self.granted.remove(&pos);
        }

        if to == TaskState::Queued {
            self.ready.push_back(pos);
        }
        if to.is_terminal() {
            self.unfinished -= 1;
            for down in self.dag.downstream_positions(pos) {
                self.upstream[down].finish(to);
                self.candidates.push(down);
            }
        }
        Ok(())
    }
}

/// Resolves once a change frees a slot of one of `pools` (or changes its
/// line), with the feed position after it.
async fn pool_freed<S: MetadataStore>(
    store: S,
    mut cursor: Option<ChangeCursor>,
    pools: BTreeSet<String>,
) -> Result<Option<ChangeCursor>, StoreError> {
    loop {
        store.wait_for_changes(cursor.as_ref()).await?;
        loop {
            let changes = store.changes_since(cursor.as_ref(), 500).await?;
            let Some(last) = changes.last() else { break };
            cursor = Some(last.cursor);
            let relevant = changes.iter().any(
                |c| matches!(&c.kind, ChangeKind::PoolChanged { pool } if pools.contains(pool)),
            );
            if relevant {
                return Ok(cursor);
            }
        }
    }
}
