//! `sewers serve`: fires scheduled runs and resumes unfinished ones.
//!
//! Like the scheduler loop, the daemon is purely event-driven: it sleeps until
//! the earliest next cron fire time, a run finishing, or shutdown.
//!
//! Policies: at most one active run per DAG (a tick that lands while the
//! previous run is still going is skipped), and no catch-up of ticks missed
//! while the daemon was down.

use std::collections::HashSet;
use std::future::Future;
use std::time::Duration;

use anyhow::bail;
use chrono::{DateTime, Utc};
use tokio::task::JoinSet;

use crate::dag::Dag;
use crate::scheduler::Scheduler;
use crate::state::RunState;

pub struct Daemon {
    sched: Scheduler,
    dags: Vec<Dag>,
}

impl Daemon {
    pub fn new(sched: Scheduler, dags: Vec<Dag>) -> anyhow::Result<Self> {
        let mut names = HashSet::new();
        for dag in &dags {
            if !names.insert(dag.name()) {
                bail!("DAG `{}` is defined more than once", dag.name());
            }
        }
        Ok(Self { sched, dags })
    }

    /// Serves until `shutdown` completes. Runs still in flight are abandoned
    /// in their persisted state and resumed by the next `serve` or `resume`.
    pub async fn run(self, shutdown: impl Future<Output = ()>) -> anyhow::Result<()> {
        // DAG names with a run currently being driven.
        let mut active: HashSet<String> = HashSet::new();
        let mut drivers: JoinSet<(String, String, anyhow::Result<RunState>)> = JoinSet::new();

        // With the store's file lock held, any `running` run is orphaned.
        let store = self.sched.store().clone();
        let leftovers = tokio::task::spawn_blocking(move || store.list_runs()).await??;
        for run in leftovers.into_iter().filter(|r| !r.state.is_terminal()) {
            tracing::info!(run = %run.run_id, "resuming unfinished run");
            active.insert(run.dag.name.clone());
            self.spawn_driver(&mut drivers, run.dag.name, run.run_id);
        }

        let now = Utc::now();
        let mut next_fire: Vec<Option<DateTime<Utc>>> =
            self.dags.iter().map(|d| d.next_fire_after(now)).collect();

        tokio::pin!(shutdown);
        loop {
            let earliest = next_fire
                .iter()
                .enumerate()
                .filter_map(|(i, t)| t.map(|t| (i, t)))
                .min_by_key(|&(_, t)| t);
            let timer = async {
                match earliest {
                    Some((_, at)) => {
                        let wait = (at - Utc::now()).to_std().unwrap_or(Duration::ZERO);
                        tokio::time::sleep(wait).await
                    }
                    None => std::future::pending().await,
                }
            };

            tokio::select! {
                () = &mut shutdown => break,
                Some(joined) = drivers.join_next(), if !drivers.is_empty() => {
                    let (dag, run_id, result) = joined?;
                    active.remove(&dag);
                    match result {
                        Ok(state) => tracing::info!(run = %run_id, %state, "run finished"),
                        Err(e) => tracing::error!(run = %run_id, "run errored: {e:#}"),
                    }
                }
                () = timer => {
                    let (i, at) = earliest.expect("timer only fires when scheduled");
                    let dag = &self.dags[i];
                    // Never schedule in the past: missed ticks are dropped.
                    next_fire[i] = dag.next_fire_after(at.max(Utc::now()));
                    if active.contains(dag.name()) {
                        tracing::warn!(dag = %dag.name(), "previous run still active; skipping tick");
                        continue;
                    }
                    let run_id = self.sched.create_run(dag).await?;
                    tracing::info!(dag = %dag.name(), run = %run_id, "scheduled run started");
                    active.insert(dag.name().to_owned());
                    self.spawn_driver(&mut drivers, dag.name().to_owned(), run_id);
                }
            }
        }
        // Dropping the drivers cancels them; process tasks' groups are killed.
        drivers.shutdown().await;
        Ok(())
    }

    fn spawn_driver(
        &self,
        drivers: &mut JoinSet<(String, String, anyhow::Result<RunState>)>,
        dag: String,
        run_id: String,
    ) {
        let sched = self.sched.clone();
        drivers.spawn(async move {
            let result = sched.drive(&run_id).await;
            (dag, run_id, result)
        });
    }
}
