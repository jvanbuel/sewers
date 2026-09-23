//! The event-driven scheduler loop.
//!
//! There is no tick: the loop sleeps on an `mpsc` channel and only wakes when
//! something happens (a task finishes, a retry delay elapses). Each wake-up it
//! applies the event to the task state machine, persists the transition, and
//! then re-evaluates which tasks became ready.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context as _, bail};
use chrono::Utc;
use tokio::sync::mpsc;

use crate::dag::Dag;
use crate::runner::{Runners, TaskContext, TaskOutcome};
use crate::state::{RunState, TaskState};
use crate::store::{Store, StoreError, TaskInstance};
use crate::trigger::{Readiness, UpstreamCounts};

#[derive(Debug)]
enum Event {
    TaskFinished { pos: usize, outcome: TaskOutcome },
    RetryDue { pos: usize },
}

/// Work done while driving a run; used to keep the loop's cost linear.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RunStats {
    /// Task slots inspected while deciding what to promote or start.
    pub tasks_examined: u64,
    /// Store write transactions (each one an fsync).
    pub commits: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunReport {
    pub state: RunState,
    pub stats: RunStats,
}

#[derive(Clone)]
pub struct Scheduler {
    store: Store,
    runners: Arc<Runners>,
    logs_dir: PathBuf,
}

impl Scheduler {
    pub fn new(store: Store, runners: Arc<Runners>, logs_dir: impl Into<PathBuf>) -> Self {
        Self {
            store,
            runners,
            logs_dir: logs_dir.into(),
        }
    }

    pub fn store(&self) -> &Store {
        &self.store
    }

    /// Records a new run of `dag` (all tasks `pending`) and returns its id.
    pub async fn create_run(&self, dag: &Dag) -> anyhow::Result<String> {
        let run_id = format!(
            "{}__{}",
            dag.name(),
            Utc::now().format("%Y%m%dT%H%M%S%.6fZ")
        );
        let (id, spec) = (run_id.clone(), dag.spec().clone());
        self.blocking(move |s| s.create_run(&id, &spec)).await?;
        Ok(run_id)
    }

    /// Creates a run and drives it to completion.
    pub async fn trigger(&self, dag: &Dag) -> anyhow::Result<(String, RunState)> {
        let run_id = self.create_run(dag).await?;
        let state = self.drive(&run_id).await?;
        Ok((run_id, state))
    }

    /// Like [`Scheduler::drive`], also reporting how much work the loop did.
    pub async fn drive_with_stats(&self, run_id: &str) -> anyhow::Result<RunReport> {
        let id = run_id.to_owned();
        let record = self
            .blocking(move |s| s.get_run(&id))
            .await?
            .with_context(|| format!("run `{run_id}` not found"))?;
        if record.state.is_terminal() {
            return Ok(RunReport {
                state: record.state,
                stats: RunStats::default(),
            });
        }
        let hash = record.dag_hash.clone();
        let spec = self
            .blocking(move |s| s.dag_snapshot(&hash))
            .await?
            .with_context(|| format!("DAG snapshot {} is missing", record.dag_hash))?;
        let dag = Dag::from_spec(spec).context("stored DAG snapshot is invalid")?;
        let id = run_id.to_owned();
        let instances = self.blocking(move |s| s.task_instances(&id)).await?;

        let mut run = RunDriver::new(self.clone(), run_id.to_owned(), dag, instances)?;
        run.recover()?;
        let state = run.event_loop().await?;
        Ok(RunReport {
            state,
            stats: run.stats,
        })
    }

    /// Drives an existing run until every task is terminal.
    ///
    /// Safe to call on a run whose previous scheduler process died: tasks left
    /// `queued` go back to `pending`, and tasks left `running` count as a
    /// failed attempt (retried if they have retries left) because their
    /// outcome was never observed.
    pub async fn drive(&self, run_id: &str) -> anyhow::Result<RunState> {
        Ok(self.drive_with_stats(run_id).await?.state)
    }

    async fn blocking<T, F>(&self, f: F) -> Result<T, StoreError>
    where
        T: Send + 'static,
        F: FnOnce(&Store) -> Result<T, StoreError> + Send + 'static,
    {
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || f(&store))
            .await
            .expect("store operation panicked")
    }
}

/// Drives one run. All decisions are made against in-memory state; changes
/// are buffered and committed in one transaction per loop pass, before any
/// newly started task is dispatched.
///
/// The loop's work is O(V + E) over the whole run: a pending task is only
/// re-evaluated when one of its upstreams reaches a terminal state, trigger
/// rules read running per-task counts, and queued tasks wait in a FIFO.
struct RunDriver {
    sched: Scheduler,
    run_id: String,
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
    /// Tasks marked running in the current pass; dispatched after the commit.
    to_dispatch: Vec<(usize, TaskContext)>,
    unfinished: usize,
    running: usize,
    retries_pending: usize,
    stats: RunStats,
    tx: mpsc::UnboundedSender<Event>,
    rx: mpsc::UnboundedReceiver<Event>,
}

impl RunDriver {
    fn new(
        sched: Scheduler,
        run_id: String,
        dag: Dag,
        mut persisted: BTreeMap<String, TaskInstance>,
    ) -> anyhow::Result<Self> {
        let instances = dag
            .spec()
            .tasks
            .iter()
            .map(|t| {
                persisted
                    .remove(&t.id)
                    .with_context(|| format!("run `{run_id}` has no instance for task `{}`", t.id))
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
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
            dag,
            instances,
            upstream,
            dirty: HashMap::new(),
            candidates: Vec::new(),
            ready: VecDeque::new(),
            to_dispatch: Vec::new(),
            unfinished,
            running: 0,
            retries_pending: 0,
            stats: RunStats::default(),
            tx,
            rx,
        })
    }

    fn id(&self, pos: usize) -> &str {
        &self.instances[pos].task_id
    }

    /// Reconciles state left behind by a scheduler that stopped mid-run, then
    /// seeds the work queues. Changes are committed with the first pass.
    fn recover(&mut self) -> anyhow::Result<()> {
        for pos in 0..self.instances.len() {
            match self.instances[pos].state {
                TaskState::Queued => self.transition(pos, TaskState::Pending, |_| {})?,
                TaskState::Running => {
                    tracing::warn!(run = %self.run_id, task = %self.id(pos),
                        "task was running when the scheduler stopped; counting the attempt as failed");
                    self.finish_attempt(
                        pos,
                        TaskOutcome::Failed("scheduler stopped while the task was running".into()),
                    )?;
                }
                // The retry timer died with the old process; fire it now.
                TaskState::UpForRetry => {
                    self.retries_pending += 1;
                    self.tx
                        .send(Event::RetryDue { pos })
                        .expect("receiver is owned by self");
                }
                _ => {}
            }
        }
        self.candidates = (0..self.instances.len())
            .filter(|&pos| self.instances[pos].state == TaskState::Pending)
            .collect();
        Ok(())
    }

    async fn event_loop(&mut self) -> anyhow::Result<RunState> {
        loop {
            self.promote()?;
            self.start_ready()?;
            self.flush().await?;
            self.dispatch();

            if self.unfinished == 0 {
                return self.finalize().await;
            }
            if self.running == 0 && self.retries_pending == 0 {
                // Unreachable for a validated DAG; guards against hanging forever.
                bail!(
                    "run `{}` stalled: no task running or awaiting retry",
                    self.run_id
                );
            }

            // Sleep until something happens, then take everything that has
            // arrived so one commit covers the whole burst.
            let event = self.rx.recv().await.expect("sender is owned by self");
            self.handle(event)?;
            while let Ok(event) = self.rx.try_recv() {
                self.handle(event)?;
            }
        }
    }

    fn handle(&mut self, event: Event) -> anyhow::Result<()> {
        match event {
            Event::TaskFinished { pos, outcome } => {
                self.running -= 1;
                self.finish_attempt(pos, outcome)
            }
            Event::RetryDue { pos } => {
                self.retries_pending -= 1;
                self.transition(pos, TaskState::Queued, |_| {})
            }
        }
    }

    /// Applies trigger rules to pending tasks whose upstreams changed.
    fn promote(&mut self) -> anyhow::Result<()> {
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

    /// Starts queued tasks while concurrency slots are free.
    fn start_ready(&mut self) -> anyhow::Result<()> {
        let max_active = self.dag.spec().max_active_tasks;
        while self.running < max_active {
            let Some(pos) = self.ready.pop_front() else {
                break;
            };
            self.stats.tasks_examined += 1;
            if self.instances[pos].state == TaskState::Queued {
                self.start(pos)?;
            }
        }
        Ok(())
    }

    fn start(&mut self, pos: usize) -> anyhow::Result<()> {
        let try_number = self.instances[pos].try_number + 1;
        let log_path = self
            .sched
            .logs_dir
            .join(&self.run_id)
            .join(self.id(pos))
            .join(format!("attempt-{try_number}.log"));
        let lp = log_path.clone();
        let now = Utc::now();
        self.transition(pos, TaskState::Running, move |ti| {
            ti.try_number = try_number;
            ti.started_at = Some(now);
            ti.ended_at = None;
            ti.log_path = Some(lp);
        })?;
        let spec = &self.dag.spec().tasks[pos];
        let ctx = TaskContext {
            run_id: self.run_id.clone(),
            task_id: spec.id.clone(),
            try_number,
            timeout: spec
                .effective_timeout_secs(&self.dag.spec().defaults)
                .map(Duration::from_secs),
            log_path,
        };
        self.running += 1;
        self.to_dispatch.push((pos, ctx));
        Ok(())
    }

    /// Commits every change made since the last commit in one transaction.
    async fn flush(&mut self) -> anyhow::Result<()> {
        if self.dirty.is_empty() {
            return Ok(());
        }
        let writes: Vec<(TaskState, TaskInstance)> = self
            .dirty
            .drain()
            .map(|(pos, persisted)| (persisted, self.instances[pos].clone()))
            .collect();
        let run_id = self.run_id.clone();
        self.sched
            .blocking(move |s| s.commit_batch(&run_id, &writes))
            .await?;
        self.stats.commits += 1;
        Ok(())
    }

    /// Hands tasks marked `running` by the last commit to their runners.
    fn dispatch(&mut self) {
        for (pos, ctx) in self.to_dispatch.drain(..) {
            tracing::info!(run = %ctx.run_id, task = %ctx.task_id, try_number = ctx.try_number, "task started");
            let spec = self.dag.spec().tasks[pos].run.clone();
            let runners = self.sched.runners.clone();
            let tx = self.tx.clone();
            tokio::spawn(async move {
                let outcome = runners.execute(&spec, &ctx).await;
                let _ = tx.send(Event::TaskFinished { pos, outcome });
            });
        }
    }

    fn finish_attempt(&mut self, pos: usize, outcome: TaskOutcome) -> anyhow::Result<()> {
        let spec = &self.dag.spec().tasks[pos];
        let defaults = &self.dag.spec().defaults;
        let max_retries = spec.effective_retries(defaults);
        let delay = Duration::from_secs(spec.effective_retry_delay_secs(defaults));
        let try_number = self.instances[pos].try_number;
        let now = Utc::now();

        match outcome {
            TaskOutcome::Success => {
                tracing::info!(run = %self.run_id, task = %self.id(pos), try_number, "task succeeded");
                self.transition(pos, TaskState::Success, |ti| {
                    ti.ended_at = Some(now);
                    ti.last_error = None;
                })
            }
            TaskOutcome::Failed(reason) if try_number <= max_retries => {
                tracing::warn!(run = %self.run_id, task = %self.id(pos), try_number, %reason,
                    retry_in = ?delay, "task failed; will retry");
                self.transition(pos, TaskState::UpForRetry, |ti| {
                    ti.ended_at = Some(now);
                    ti.last_error = Some(reason);
                })?;
                self.retries_pending += 1;
                let tx = self.tx.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(delay).await;
                    let _ = tx.send(Event::RetryDue { pos });
                });
                Ok(())
            }
            TaskOutcome::Failed(reason) => {
                tracing::error!(run = %self.run_id, task = %self.id(pos), try_number, %reason, "task failed");
                self.transition(pos, TaskState::Failed, |ti| {
                    ti.ended_at = Some(now);
                    ti.last_error = Some(reason);
                })
            }
        }
    }

    async fn finalize(&mut self) -> anyhow::Result<RunState> {
        // Skipped tasks (e.g. an unneeded failure alert) don't fail the run;
        // any failed task does, even if cleanup tasks ran afterwards.
        let failed = self
            .instances
            .iter()
            .any(|ti| matches!(ti.state, TaskState::Failed | TaskState::UpstreamFailed));
        let state = if failed {
            RunState::Failed
        } else {
            RunState::Success
        };
        let run_id = self.run_id.clone();
        self.sched
            .blocking(move |s| s.set_run_state(&run_id, state))
            .await?;
        self.stats.commits += 1;
        tracing::info!(run = %self.run_id, %state, "run finished");
        Ok(state)
    }

    /// Applies a state change in memory and marks it for the next commit.
    fn transition(
        &mut self,
        pos: usize,
        to: TaskState,
        update: impl FnOnce(&mut TaskInstance),
    ) -> anyhow::Result<()> {
        let ti = &mut self.instances[pos];
        let from = ti.state;
        if !from.can_transition_to(to) {
            bail!(StoreError::IllegalTransition {
                run: self.run_id.clone(),
                task: ti.task_id.clone(),
                from,
                to,
            });
        }
        self.dirty.entry(pos).or_insert(from);
        ti.state = to;
        update(ti);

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
