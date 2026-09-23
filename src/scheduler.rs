//! The event-driven scheduler loop.
//!
//! There is no tick: the loop sleeps on an `mpsc` channel and only wakes when
//! something happens (a task finishes, a retry delay elapses). Each wake-up it
//! applies the event to the task state machine, persists the transition, and
//! then re-evaluates which tasks became ready.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context as _, bail};
use chrono::Utc;
use tokio::sync::mpsc;

use crate::dag::Dag;
use crate::runner::{Runners, TaskContext, TaskOutcome};
use crate::state::{RunState, TaskState};
use crate::store::{RunRecord, Store, StoreError, TaskInstance};
use crate::trigger::Readiness;

#[derive(Debug)]
enum Event {
    TaskFinished {
        task_id: String,
        outcome: TaskOutcome,
    },
    RetryDue {
        task_id: String,
    },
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
        let now = Utc::now();
        let run_id = format!("{}__{}", dag.name(), now.format("%Y%m%dT%H%M%S%.6fZ"));
        let record = RunRecord {
            run_id: run_id.clone(),
            dag: dag.spec().clone(),
            state: RunState::Running,
            created_at: now,
            ended_at: None,
        };
        self.blocking(move |s| s.create_run(&record)).await?;
        Ok(run_id)
    }

    /// Creates a run and drives it to completion.
    pub async fn trigger(&self, dag: &Dag) -> anyhow::Result<(String, RunState)> {
        let run_id = self.create_run(dag).await?;
        let state = self.drive(&run_id).await?;
        Ok((run_id, state))
    }

    /// Drives an existing run until every task is terminal.
    ///
    /// Safe to call on a run whose previous scheduler process died: tasks left
    /// `queued` go back to `pending`, and tasks left `running` count as a
    /// failed attempt (retried if they have retries left) because their
    /// outcome was never observed.
    pub async fn drive(&self, run_id: &str) -> anyhow::Result<RunState> {
        let id = run_id.to_owned();
        let record = self
            .blocking(move |s| s.get_run(&id))
            .await?
            .with_context(|| format!("run `{run_id}` not found"))?;
        if record.state.is_terminal() {
            return Ok(record.state);
        }
        let dag = Dag::from_spec(record.dag).context("stored DAG snapshot is invalid")?;
        let id = run_id.to_owned();
        let instances = self.blocking(move |s| s.task_instances(&id)).await?;

        let (tx, rx) = mpsc::unbounded_channel();
        let mut run = RunDriver {
            sched: self.clone(),
            run_id: run_id.to_owned(),
            dag,
            instances,
            running: 0,
            retries_pending: 0,
            tx,
            rx,
        };
        run.recover().await?;
        run.event_loop().await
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

struct RunDriver {
    sched: Scheduler,
    run_id: String,
    dag: Dag,
    /// Write-through mirror of the persisted task instances.
    instances: BTreeMap<String, TaskInstance>,
    running: usize,
    retries_pending: usize,
    tx: mpsc::UnboundedSender<Event>,
    rx: mpsc::UnboundedReceiver<Event>,
}

impl RunDriver {
    async fn recover(&mut self) -> anyhow::Result<()> {
        let stale: Vec<(String, TaskState)> = self
            .instances
            .iter()
            .filter(|(_, ti)| {
                matches!(
                    ti.state,
                    TaskState::Queued | TaskState::Running | TaskState::UpForRetry
                )
            })
            .map(|(id, ti)| (id.clone(), ti.state))
            .collect();

        for (task_id, state) in stale {
            match state {
                TaskState::Queued => {
                    self.transition(&task_id, TaskState::Pending, |_| {})
                        .await?;
                }
                TaskState::Running => {
                    tracing::warn!(run = %self.run_id, task = %task_id,
                        "task was running when the scheduler stopped; counting the attempt as failed");
                    self.finish_attempt(
                        &task_id,
                        TaskOutcome::Failed("scheduler stopped while the task was running".into()),
                    )
                    .await?;
                }
                // The retry timer died with the old process; fire it now.
                TaskState::UpForRetry => {
                    self.retries_pending += 1;
                    self.tx
                        .send(Event::RetryDue { task_id })
                        .expect("receiver is owned by self");
                }
                _ => unreachable!(),
            }
        }
        Ok(())
    }

    async fn event_loop(&mut self) -> anyhow::Result<RunState> {
        loop {
            self.schedule_ready().await?;

            if self.instances.values().all(|ti| ti.state.is_terminal()) {
                return self.finalize().await;
            }
            if self.running == 0 && self.retries_pending == 0 {
                // Unreachable for a validated DAG; guards against hanging forever.
                bail!(
                    "run `{}` stalled: no task running or awaiting retry",
                    self.run_id
                );
            }

            let event = self.rx.recv().await.expect("sender is owned by self");
            match event {
                Event::TaskFinished { task_id, outcome } => {
                    self.running -= 1;
                    self.finish_attempt(&task_id, outcome).await?;
                }
                Event::RetryDue { task_id } => {
                    self.retries_pending -= 1;
                    self.transition(&task_id, TaskState::Queued, |_| {}).await?;
                }
            }
        }
    }

    /// Promotes `pending` tasks whose upstreams are resolved, then starts
    /// `queued` tasks while concurrency slots are free.
    async fn schedule_ready(&mut self) -> anyhow::Result<()> {
        // Topological order means a single pass propagates skips and upstream
        // failures all the way down.
        let order: Vec<String> = self.dag.topological_order().map(str::to_owned).collect();
        for task_id in &order {
            if self.instances[task_id].state != TaskState::Pending {
                continue;
            }
            let upstream: Vec<TaskState> = self
                .dag
                .upstream(task_id)
                .map(|up| self.instances[up].state)
                .collect();
            let rule = self.dag.task(task_id).expect("task exists").trigger_rule;
            match rule.evaluate(&upstream) {
                Readiness::Wait => {}
                Readiness::Run => self.transition(task_id, TaskState::Queued, |_| {}).await?,
                Readiness::Skip => {
                    self.transition(task_id, TaskState::Skipped, |ti| {
                        ti.ended_at = Some(Utc::now());
                    })
                    .await?
                }
                Readiness::UpstreamFailed => {
                    self.transition(task_id, TaskState::UpstreamFailed, |ti| {
                        ti.ended_at = Some(Utc::now());
                    })
                    .await?
                }
            }
        }

        let max_active = self.dag.spec().max_active_tasks;
        for task_id in &order {
            if self.running >= max_active {
                break;
            }
            if self.instances[task_id].state == TaskState::Queued {
                self.start(task_id).await?;
            }
        }
        Ok(())
    }

    async fn start(&mut self, task_id: &str) -> anyhow::Result<()> {
        let spec = self.dag.task(task_id).expect("task exists").clone();
        let try_number = self.instances[task_id].try_number + 1;
        let log_path = self
            .sched
            .logs_dir
            .join(&self.run_id)
            .join(task_id)
            .join(format!("attempt-{try_number}.log"));

        // Persist `running` before dispatching so a crash can never lose an
        // attempt that actually started.
        let lp = log_path.clone();
        self.transition(task_id, TaskState::Running, move |ti| {
            ti.try_number = try_number;
            ti.started_at = Some(Utc::now());
            ti.ended_at = None;
            ti.log_path = Some(lp);
        })
        .await?;
        tracing::info!(run = %self.run_id, task = %task_id, try_number, "task started");

        let ctx = TaskContext {
            run_id: self.run_id.clone(),
            task_id: task_id.to_owned(),
            try_number,
            timeout: spec
                .effective_timeout_secs(&self.dag.spec().defaults)
                .map(Duration::from_secs),
            log_path,
        };
        let runners = self.sched.runners.clone();
        let tx = self.tx.clone();
        self.running += 1;
        tokio::spawn(async move {
            let outcome = runners.execute(&spec.run, &ctx).await;
            let _ = tx.send(Event::TaskFinished {
                task_id: ctx.task_id,
                outcome,
            });
        });
        Ok(())
    }

    async fn finish_attempt(&mut self, task_id: &str, outcome: TaskOutcome) -> anyhow::Result<()> {
        let spec = self.dag.task(task_id).expect("task exists");
        let defaults = &self.dag.spec().defaults;
        let max_retries = spec.effective_retries(defaults);
        let delay = Duration::from_secs(spec.effective_retry_delay_secs(defaults));
        let try_number = self.instances[task_id].try_number;

        match outcome {
            TaskOutcome::Success => {
                tracing::info!(run = %self.run_id, task = %task_id, try_number, "task succeeded");
                self.transition(task_id, TaskState::Success, |ti| {
                    ti.ended_at = Some(Utc::now());
                    ti.last_error = None;
                })
                .await
            }
            TaskOutcome::Failed(reason) if try_number <= max_retries => {
                tracing::warn!(run = %self.run_id, task = %task_id, try_number, %reason,
                    retry_in = ?delay, "task failed; will retry");
                self.transition(task_id, TaskState::UpForRetry, |ti| {
                    ti.ended_at = Some(Utc::now());
                    ti.last_error = Some(reason);
                })
                .await?;
                self.retries_pending += 1;
                let tx = self.tx.clone();
                let task_id = task_id.to_owned();
                tokio::spawn(async move {
                    tokio::time::sleep(delay).await;
                    let _ = tx.send(Event::RetryDue { task_id });
                });
                Ok(())
            }
            TaskOutcome::Failed(reason) => {
                tracing::error!(run = %self.run_id, task = %task_id, try_number, %reason, "task failed");
                self.transition(task_id, TaskState::Failed, |ti| {
                    ti.ended_at = Some(Utc::now());
                    ti.last_error = Some(reason);
                })
                .await
            }
        }
    }

    async fn finalize(&mut self) -> anyhow::Result<RunState> {
        // Skipped tasks (e.g. an unneeded failure alert) don't fail the run;
        // any failed task does, even if cleanup tasks ran afterwards.
        let failed = self
            .instances
            .values()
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
        tracing::info!(run = %self.run_id, %state, "run finished");
        Ok(state)
    }

    /// Persists a transition, then mirrors it in memory.
    async fn transition(
        &mut self,
        task_id: &str,
        to: TaskState,
        update: impl FnOnce(&mut TaskInstance) + Send + 'static,
    ) -> anyhow::Result<()> {
        let (run_id, tid) = (self.run_id.clone(), task_id.to_owned());
        let ti = self
            .sched
            .blocking(move |s| s.transition(&run_id, &tid, to, update))
            .await?;
        self.instances.insert(task_id.to_owned(), ti);
        Ok(())
    }
}
