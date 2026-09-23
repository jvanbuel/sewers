//! `sewers serve`: fires scheduled runs and resumes unfinished ones.
//!
//! Like the scheduler loop, the daemon is purely event-driven: it sleeps until
//! the earliest next cron fire time, a run finishing, or shutdown.
//!
//! Policies: at most one active run per DAG (a tick that lands while the
//! previous run is still going is skipped), and no catch-up of ticks missed
//! while the daemon was down.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::time::Duration;

use chrono::{DateTime, Utc};
use sewers_core::{Dag, MetadataStore, RunState};
use tokio::task::JoinSet;

use crate::{Scheduler, SchedulerError};

type Driven = Result<RunState, SchedulerError>;

/// Fires runs of its DAGs on their `schedule` and resumes unfinished runs.
pub struct Daemon<S> {
    sched: Scheduler<S>,
    dags: Vec<Dag>,
}

impl<S: MetadataStore> Daemon<S> {
    pub fn new(sched: Scheduler<S>, dags: Vec<Dag>) -> Result<Self, SchedulerError> {
        let mut names = HashSet::new();
        for dag in &dags {
            if !names.insert(dag.name()) {
                return Err(SchedulerError::DuplicateDag(dag.name().to_owned()));
            }
        }
        Ok(Self { sched, dags })
    }

    /// Serves until `shutdown` completes. Runs still in flight are abandoned
    /// in their persisted state and resumed by the next `serve` or `resume`.
    pub async fn run(self, shutdown: impl Future<Output = ()>) -> Result<(), SchedulerError> {
        // DAG names with a run currently being driven.
        let mut active: HashSet<String> = HashSet::new();
        let mut drivers: JoinSet<Driven> = JoinSet::new();
        // Driver task -> (DAG name, run id), so even a panicked driver can be
        // attributed and its DAG freed for the next tick.
        let mut owners: HashMap<tokio::task::Id, (String, String)> = HashMap::new();

        // The daemon owns the store, so any unfinished run is orphaned.
        let leftovers = self.sched.store().active_runs().await?;
        for run in leftovers {
            tracing::info!(run = %run.run_id, "resuming unfinished run");
            active.insert(run.dag_name.clone());
            self.spawn_driver(&mut drivers, &mut owners, run.dag_name, run.run_id);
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
                Some(joined) = drivers.join_next_with_id(), if !drivers.is_empty() => {
                    let id = match &joined {
                        Ok((id, _)) => *id,
                        Err(e) => e.id(),
                    };
                    let (dag, run_id) = owners.remove(&id).expect("every driver is registered");
                    active.remove(&dag);
                    match joined {
                        Ok((_, Ok(state))) => tracing::info!(run = %run_id, %state, "run finished"),
                        Ok((_, Err(e))) => tracing::error!(run = %run_id, "run errored: {e}"),
                        // A scheduler bug; keep serving the other DAGs. The
                        // run stays unfinished and is resumed on restart.
                        Err(e) => tracing::error!(run = %run_id, "run driver panicked: {e}"),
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
                    self.spawn_driver(&mut drivers, &mut owners, dag.name().to_owned(), run_id);
                }
            }
        }
        // Dropping the drivers cancels them; process tasks' groups are killed.
        drivers.shutdown().await;
        Ok(())
    }

    fn spawn_driver(
        &self,
        drivers: &mut JoinSet<Driven>,
        owners: &mut HashMap<tokio::task::Id, (String, String)>,
        dag: String,
        run_id: String,
    ) {
        let sched = self.sched.clone();
        let id = run_id.clone();
        let handle = drivers.spawn(async move { sched.drive(&id).await });
        owners.insert(handle.id(), (dag, run_id));
    }
}
