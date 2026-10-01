//! `sewers serve`: fires scheduled runs and resumes unfinished ones.
//!
//! Like the scheduler loop, the daemon is purely event-driven: it sleeps until
//! the earliest next cron fire time, a run finishing, or shutdown.
//!
//! Runs are created `queued` and started by the store's
//! `start_queued_runs`, which enforces each DAG's `max_active_runs` across
//! every daemon. The daemon promotes a DAG's queued runs when it fires a
//! tick, when one of its runs finishes, and on its periodic scan (which
//! also picks up runs queued by other processes).
//!
//! Policies: a cron tick is skipped while the DAG already has
//! `max_active_runs` unfinished runs (so slow runs don't pile up a
//! backlog), and ticks missed while the daemon was down are not caught up.
//! With `catchup: true`, every tick gets a run instead: a busy DAG's runs
//! queue, and ticks missed while no daemon ran (or while the DAG was
//! paused) are queued at start (or at the first tick after unpausing),
//! back to the latest tick that has its run, at most
//! [`MAX_CATCHUP_TICKS`] of them. A DAG that never had a scheduled run
//! starts from its next tick.
//!
//! Partitions are different: with `schedule: partitions`, each closed
//! window gets a run (`<dag>__<key>`), queued however busy the DAG is, and
//! with `catchup: true`, windows that closed while no daemon ran (or while
//! the DAG was paused) are queued too, back to the newest one that has its
//! run. A DAG with static partitions on a cron schedule gets a run per
//! partition at each tick.
//!
//! Asset-scheduled DAGs (`schedule: { assets }`) run when their inputs
//! materialize: each `Materialized` change in the feed is mapped to the
//! partitions it may make due, which are evaluated (see `crate::assets`).
//! A paused DAG isn't evaluated; when it's unpaused, and at start, the
//! daemon reconciles it against materializations newer than what its
//! runs consumed, so repeated materializations meanwhile make one run.
//!
//! Besides its own timers, the daemon follows the store's change feed, so
//! runs queued by other processes (the API) start at once, as do queued
//! runs of a DAG whose slot another daemon's run just freed.
//!
//! The store's DAG registry says what to serve: the daemon registers the
//! DAGs it is given at start (making them current, like `sewers push`),
//! then serves the current version of every registered DAG, and switches
//! to a DAG's new version as soon as one is registered (pushed, or rolled
//! back). A version its runners can't run (a plugin this host lacks) isn't
//! served; the version before it keeps being served. An archived DAG isn't
//! served until it is restored (or registered again). A DAG paused in the
//! store (by any process) doesn't fire until it is unpaused.
//!
//! Several daemons may serve the same DAGs against one store. Scheduled runs
//! are named after their tick, so each tick creates one run whichever daemon
//! fires first; the one-active-run rule is checked against the store, not
//! just this process; and every lease TTL each daemon looks for unfinished
//! runs nobody holds a lease on (their scheduler died) and adopts them.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::time::Duration;

use chrono::{DateTime, Utc};
use sewers_core::{
    ChangeKind, Dag, DagRecord, MetadataStore, RunQuery, RunState, RunTrigger, StoreError,
};
use tokio::task::JoinSet;

use crate::{Evaluation, Scheduler, SchedulerError, scheduled_partition_run_id};

type Driven = Result<RunState, SchedulerError>;
type Nudgers = HashMap<String, tokio::sync::mpsc::UnboundedSender<()>>;

/// How long the change feed keeps changes; readers further behind than
/// this (e.g. a UI left open for a week) start over.
const CHANGE_RETENTION: chrono::TimeDelta = chrono::TimeDelta::days(7);

/// The most cron ticks one catch-up queues (the newest ones); older missed
/// ticks are dropped with a warning.
pub const MAX_CATCHUP_TICKS: usize = 1000;

/// The DAG whose queued runs a change may let start, if any: a run was
/// queued, a slot freed up (possibly by another daemon's run), the DAG was
/// unpaused, or its definition (and `max_active_runs`) changed.
fn startable(kind: ChangeKind) -> Option<String> {
    match kind {
        ChangeKind::RunCreated {
            dag,
            state: RunState::Queued,
            ..
        } => Some(dag),
        ChangeKind::RunState { dag, state, .. } if state.is_terminal() => Some(dag),
        // A finished run was cleared to run again.
        ChangeKind::RunState {
            dag,
            state: RunState::Queued,
            ..
        } => Some(dag),
        ChangeKind::DagPaused { dag, paused: false } => Some(dag),
        ChangeKind::DagRegistered { dag, .. } => Some(dag),
        _ => None,
    }
}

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
    /// in their persisted state (their leases released) and resumed by the
    /// next `serve` or `resume`, or adopted by another daemon.
    pub async fn run(mut self, shutdown: impl Future<Output = ()>) -> Result<(), SchedulerError> {
        let mut drivers: JoinSet<Driven> = JoinSet::new();
        // Driver task -> (DAG name, run id), so even a panicked driver can be
        // attributed.
        let mut owners: HashMap<tokio::task::Id, (String, String)> = HashMap::new();
        // Run id -> its driver's command nudge.
        let mut nudgers: Nudgers = HashMap::new();

        // Adopt unfinished runs now and then every lease TTL: at start these
        // are our own previous process's; later, runs whose scheduler died.
        let mut adopt = tokio::time::interval(self.sched.lease_ttl());
        adopt.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        // Push the DAGs this daemon was given; the store refuses one whose
        // outputs belong to another DAG. Then serve every registered DAG's
        // current version, and follow the change feed from here on, to
        // react to new versions and to work other processes create
        // (queued runs, freed slots, unpausing).
        self.push_dags().await?;
        let mut seen = self.sched.store().change_head().await?;
        self.dags.clear();
        let now = Utc::now();
        let mut next_fire: Vec<Option<DateTime<Utc>>> = Vec::new();
        // The latest tick with its run, of cron DAGs with `catchup`.
        let mut last_tick: HashMap<String, Option<DateTime<Utc>>> = HashMap::new();
        for record in self.sched.store().list_dags().await? {
            if record.archived {
                continue;
            }
            match self.load(&record).await {
                Ok(dag) => {
                    self.serve_dag(dag, now, &mut next_fire, &mut last_tick)
                        .await?
                }
                Err(e) => {
                    tracing::error!(dag = %record.name, version = %record.dag_hash, "not serving this DAG: {e}")
                }
            }
        }
        tracing::info!(dags = self.dags.len(), "serving");
        // Inputs materialized while no daemon ran.
        let all: BTreeSet<String> = self
            .dags
            .iter()
            .filter(|d| d.asset_schedule().is_some())
            .map(|d| d.name().to_owned())
            .collect();
        self.trigger_assets(&[], &all).await;
        let names: Vec<String> = self.dags.iter().map(|d| d.name().to_owned()).collect();
        for dag in names {
            self.promote(&mut drivers, &mut owners, &mut nudgers, &dag)
                .await;
        }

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

            let after = seen;
            tokio::select! {
                () = &mut shutdown => break,
                woken = self.sched.store().wait_for_changes(after.as_ref()) => {
                    if let Err(e) = woken {
                        tracing::warn!("cannot follow the change feed: {e}");
                        tokio::time::sleep(Duration::from_secs(1)).await;
                        continue;
                    }
                    let mut dags = BTreeSet::new();
                    let mut materialized = Vec::new();
                    let mut unpaused = BTreeSet::new();
                    let mut registered = BTreeSet::new();
                    loop {
                        let changes = match self.sched.store().changes_since(seen.as_ref(), 500).await {
                            Ok(changes) => changes,
                            Err(e) => {
                                tracing::warn!("cannot read the change feed: {e}");
                                break;
                            }
                        };
                        let Some(last) = changes.last() else { break };
                        seen = Some(last.cursor);
                        for change in changes {
                            if let ChangeKind::Command { run_id, .. } = &change.kind
                                && let Some(nudge) = nudgers.get(run_id)
                            {
                                let _ = nudge.send(());
                            }
                            match &change.kind {
                                ChangeKind::Materialized { asset, partition, .. } => {
                                    materialized.push((asset.clone(), partition.clone()));
                                }
                                ChangeKind::DagPaused { dag, paused: false } => {
                                    unpaused.insert(dag.clone());
                                }
                                // A new version, archived or restored: see
                                // what is current now.
                                ChangeKind::DagRegistered { dag, .. }
                                | ChangeKind::DagArchived { dag, .. } => {
                                    registered.insert(dag.clone());
                                }
                                _ => {}
                            }
                            dags.extend(startable(change.kind));
                        }
                    }
                    for dag in &registered {
                        self.reload(dag, &mut next_fire, &mut last_tick).await;
                    }
                    dags.extend(self.trigger_assets(&materialized, &unpaused).await);
                    let reconcile: BTreeSet<String> = registered
                        .into_iter()
                        .filter(|d| !unpaused.contains(d))
                        .collect();
                    dags.extend(self.trigger_assets(&[], &reconcile).await);
                    for dag in dags {
                        self.promote(&mut drivers, &mut owners, &mut nudgers, &dag).await;
                    }
                }
                Some(joined) = drivers.join_next_with_id(), if !drivers.is_empty() => {
                    let id = match &joined {
                        Ok((id, _)) => *id,
                        Err(e) => e.id(),
                    };
                    let (dag, run_id) = owners.remove(&id).expect("every driver is registered");
                    nudgers.remove(&run_id);
                    match joined {
                        Ok((_, Ok(state))) => tracing::info!(run = %run_id, %state, "run finished"),
                        Ok((_, Err(SchedulerError::RunLeased { owner, .. }))) => {
                            tracing::debug!(run = %run_id, %owner, "run is driven elsewhere");
                        }
                        Ok((_, Err(e))) => tracing::error!(run = %run_id, "run errored: {e}"),
                        // A scheduler bug; keep serving the other DAGs. The
                        // run stays unfinished and is adopted again later.
                        Err(e) => tracing::error!(run = %run_id, "run driver panicked: {e}"),
                    }
                    // A slot may have freed up.
                    self.promote(&mut drivers, &mut owners, &mut nudgers, &dag).await;
                }
                _ = adopt.tick() => {
                    let horizon = Utc::now() - CHANGE_RETENTION;
                    if let Err(e) = self.sched.store().prune_changes(horizon).await {
                        tracing::warn!("could not prune the change feed: {e}");
                    }
                    // Claims outlive the changes they were for.
                    if let Err(e) = self.sched.store().prune_notification_claims(horizon).await {
                        tracing::warn!("could not prune notification claims: {e}");
                    }
                    let driving: HashSet<&str> = owners.values().map(|(_, r)| r.as_str()).collect();
                    let mut orphans = Vec::new();
                    let mut with_queue = BTreeSet::new();
                    // A store blip is no reason to stop serving (and skip
                    // handing leases back): try again next time.
                    let active = match self.sched.store().active_runs().await {
                        Ok(active) => active,
                        Err(e) => {
                            tracing::warn!("could not look for runs to adopt, will retry: {e}");
                            continue;
                        }
                    };
                    for run in active {
                        match run.state {
                            RunState::Queued => {
                                with_queue.insert(run.dag_name);
                            }
                            _ if !driving.contains(run.run_id.as_str()) => orphans.push(run),
                            _ => {}
                        }
                    }
                    for run in orphans {
                        // Fails fast with RunLeased if a live scheduler has it.
                        self.spawn_driver(&mut drivers, &mut owners, &mut nudgers, run.dag_name, run.run_id);
                    }
                    for dag in with_queue {
                        self.promote(&mut drivers, &mut owners, &mut nudgers, &dag).await;
                    }
                }
                () = timer => {
                    let (i, at) = earliest.expect("timer only fires when scheduled");
                    let dag = &self.dags[i];
                    // Never schedule in the past: missed ticks are dropped.
                    next_fire[i] = dag.next_fire_after(at.max(Utc::now()));
                    let paused = match self.sched.store().get_dag(dag.name()).await {
                        Ok(record) => record.is_some_and(|d| d.paused),
                        Err(e) => {
                            tracing::warn!(dag = %dag.name(), "could not check for a pause; skipping tick: {e}");
                            continue;
                        }
                    };
                    if paused {
                        tracing::info!(dag = %dag.name(), "paused; skipping tick");
                        continue;
                    }
                    if dag.schedules_partitions() {
                        self.queue_closed_partitions(dag, at).await;
                        self.promote(&mut drivers, &mut owners, &mut nudgers, dag.name()).await;
                        continue;
                    }
                    if let Some(latest) = last_tick.get_mut(dag.name()) {
                        *latest = self.queue_missed_ticks(dag, *latest, at, true).await.or(*latest);
                        self.promote(&mut drivers, &mut owners, &mut nudgers, dag.name()).await;
                        continue;
                    }
                    if dag.partitions().is_some() {
                        match self.sched.queue_tick_partitions(dag, at).await {
                            Ok(created) if !created.is_empty() => {
                                tracing::info!(dag = %dag.name(), runs = created.len(), "scheduled runs queued, one per partition");
                            }
                            Ok(_) => tracing::debug!(dag = %dag.name(), "tick already fired by another daemon"),
                            Err(e) => tracing::warn!(dag = %dag.name(), "could not queue scheduled runs: {e}"),
                        }
                        self.promote(&mut drivers, &mut owners, &mut nudgers, dag.name()).await;
                        continue;
                    }
                    let active = match self.sched.store().active_runs().await {
                        Ok(active) => active,
                        Err(e) => {
                            tracing::warn!(dag = %dag.name(), "could not count active runs; skipping tick: {e}");
                            continue;
                        }
                    };
                    let unfinished = active.iter().filter(|r| r.dag_name == dag.name()).count();
                    if unfinished >= dag.spec().max_active_runs as usize {
                        tracing::warn!(dag = %dag.name(), unfinished, "previous runs still active; skipping tick");
                        continue;
                    }
                    match self.sched.create_run_at(dag, at).await {
                        Ok(run_id) => {
                            tracing::info!(dag = %dag.name(), run = %run_id, "scheduled run queued");
                            self.promote(&mut drivers, &mut owners, &mut nudgers, dag.name()).await;
                        }
                        Err(SchedulerError::Store(StoreError::DuplicateRun(run_id))) => {
                            tracing::debug!(run = %run_id, "tick already fired by another daemon");
                        }
                        Err(e) => {
                            tracing::warn!(dag = %dag.name(), "could not queue a scheduled run: {e}");
                        }
                    }
                }
            }
        }
        // Dropping the drivers cancels them (and their in-flight attempts);
        // hand their leases back so a restart can resume them immediately.
        drivers.shutdown().await;
        for (_, run_id) in owners.into_values() {
            if let Err(e) = self
                .sched
                .store()
                .release_lease(&run_id, self.sched.owner())
                .await
            {
                tracing::warn!(run = %run_id, "could not release lease: {e}");
            }
        }
        Ok(())
    }

    /// The logical time of the newest scheduled run of `dag`, if any.
    /// Scheduled runs are created in tick order, so it is among the most
    /// recently created ones.
    async fn latest_scheduled_tick(
        &self,
        dag: &Dag,
    ) -> Result<Option<DateTime<Utc>>, SchedulerError> {
        let mut query = RunQuery {
            dag: Some(dag.name().to_owned()),
            limit: 100,
            ..RunQuery::default()
        };
        loop {
            let page = self.sched.store().query_runs(query.clone()).await?;
            let latest = page
                .runs
                .iter()
                .filter(|r| r.trigger == RunTrigger::Schedule)
                .map(|r| r.logical_time)
                .max();
            if latest.is_some() || page.next.is_none() {
                return Ok(latest);
            }
            query.after = page.next;
        }
    }

    /// Queues a run for every cron tick of `dag` after `latest` (the latest
    /// tick that has its run) up to `until`, oldest first, keeping the
    /// newest [`MAX_CATCHUP_TICKS`]. Without `latest`, only `until` itself
    /// if `until_is_tick` (the daemon's first tick of a new DAG). Returns
    /// the newest tick queued; failures are logged.
    async fn queue_missed_ticks(
        &self,
        dag: &Dag,
        latest: Option<DateTime<Utc>>,
        until: DateTime<Utc>,
        until_is_tick: bool,
    ) -> Option<DateTime<Utc>> {
        let mut ticks: Vec<DateTime<Utc>> = match latest {
            Some(latest) => dag
                .fires_up_to(until)
                .take_while(|t| *t > latest)
                .take(MAX_CATCHUP_TICKS + 1)
                .collect(),
            None if until_is_tick => vec![until],
            None => Vec::new(),
        };
        if ticks.len() > MAX_CATCHUP_TICKS {
            ticks.truncate(MAX_CATCHUP_TICKS);
            tracing::warn!(
                dag = %dag.name(),
                since = %ticks.last().expect("not empty"),
                "more than {MAX_CATCHUP_TICKS} missed ticks; only catching up on the newest"
            );
        }
        let newest = ticks.first().copied();
        let mut queued = 0;
        for tick in ticks.into_iter().rev() {
            match self.sched.create_run_at(dag, tick).await {
                Ok(_) => queued += 1,
                Err(SchedulerError::Store(StoreError::DuplicateRun(run_id))) => {
                    tracing::debug!(run = %run_id, "tick already fired by another daemon");
                }
                Err(e) => {
                    tracing::warn!(dag = %dag.name(), %tick, "could not queue scheduled run: {e}");
                }
            }
        }
        if queued > 1 {
            tracing::info!(dag = %dag.name(), runs = queued, "caught up on missed ticks");
        } else if queued == 1 {
            tracing::info!(dag = %dag.name(), "scheduled run queued");
        }
        newest
    }

    /// Queues the scheduled run of the window of `dag` that closed last at
    /// `at`, and with `catchup`, of every earlier window back to the latest
    /// one that has its run (or the first). Failures are logged.
    async fn queue_closed_partitions(&self, dag: &Dag, at: DateTime<Utc>) {
        let Some(partitions) = dag.partitions() else {
            return;
        };
        let mut missing = Vec::new();
        let mut next = partitions.last_closed_at(at);
        while let Some(p) = next {
            let run_id = scheduled_partition_run_id(dag, &p.key);
            match self.sched.store().get_run(&run_id).await {
                Ok(None) => {}
                Ok(Some(_)) => break,
                Err(e) => {
                    tracing::warn!(dag = %dag.name(), "cannot look up scheduled runs: {e}");
                    return;
                }
            }
            next = if dag.spec().catchup {
                partitions.previous(&p)
            } else {
                None
            };
            missing.push(p);
        }
        for p in missing.iter().rev() {
            match self.sched.queue_scheduled_partition(dag, p).await {
                Ok(run_id) => {
                    tracing::info!(dag = %dag.name(), run = %run_id, partition = %p.key, "scheduled run queued");
                }
                Err(SchedulerError::Store(StoreError::DuplicateRun(run_id))) => {
                    tracing::debug!(run = %run_id, "partition already queued by another daemon");
                }
                Err(e) => {
                    tracing::warn!(dag = %dag.name(), partition = %p.key, "could not queue scheduled run: {e}");
                }
            }
        }
    }

    /// Queues the runs of asset-scheduled DAGs that `materialized` inputs
    /// (asset, partition) made due, and reconciles those in `reconcile`
    /// (just unpaused, or at start). Paused DAGs are left alone: they
    /// reconcile when unpaused, so repeated materializations meanwhile
    /// make one run. Returns the DAGs with new queued runs; failures are
    /// logged.
    async fn trigger_assets(
        &self,
        materialized: &[(String, Option<String>)],
        reconcile: &BTreeSet<String>,
    ) -> BTreeSet<String> {
        let mut queued = BTreeSet::new();
        for dag in &self.dags {
            let Some(schedule) = dag.asset_schedule() else {
                continue;
            };
            let relevant: Vec<_> = materialized
                .iter()
                .filter(|(asset, _)| schedule.assets.contains(asset))
                .collect();
            let reconciling = reconcile.contains(dag.name());
            if relevant.is_empty() && !reconciling {
                continue;
            }
            match self.sched.store().get_dag(dag.name()).await {
                Ok(Some(record)) if record.paused => continue,
                Ok(_) => {}
                Err(e) => {
                    tracing::warn!(dag = %dag.name(), "cannot check whether the DAG is paused: {e}");
                    continue;
                }
            }
            if reconciling {
                match self.sched.reconcile_asset_triggers(dag).await {
                    Ok(runs) => {
                        for run in &runs {
                            tracing::info!(dag = %dag.name(), %run, "asset-triggered run queued");
                        }
                        if !runs.is_empty() {
                            queued.insert(dag.name().to_owned());
                        }
                    }
                    Err(e) => {
                        tracing::warn!(dag = %dag.name(), "cannot reconcile asset triggers: {e}")
                    }
                }
            }
            let mut partitions = BTreeSet::new();
            for (asset, partition) in relevant {
                match self
                    .sched
                    .affected_partitions(dag, asset, partition.as_deref())
                    .await
                {
                    Ok(ps) => partitions.extend(ps),
                    Err(e) => {
                        tracing::warn!(dag = %dag.name(), %asset, "cannot map a materialization: {e}")
                    }
                }
            }
            for p in partitions {
                match self.sched.evaluate_asset_trigger(dag, p.as_deref()).await {
                    Ok(Evaluation::Queued(run)) => {
                        tracing::info!(dag = %dag.name(), %run, "asset-triggered run queued");
                        queued.insert(dag.name().to_owned());
                    }
                    Ok(Evaluation::AlreadyQueued(_)) => {}
                    Ok(Evaluation::Waiting { missing }) => {
                        tracing::debug!(dag = %dag.name(), partition = ?p, ?missing, "waiting for inputs");
                    }
                    Ok(Evaluation::Incompatible(why)) => {
                        tracing::error!(dag = %dag.name(), partition = ?p, "cannot trigger: {why}");
                    }
                    Err(e) => {
                        tracing::warn!(dag = %dag.name(), partition = ?p, "cannot evaluate asset trigger: {e}")
                    }
                }
            }
        }
        queued
    }

    /// Registers the DAGs this daemon was given, making them their names'
    /// current versions: producers before the DAGs scheduled on what they
    /// write. One the store refuses (another DAG writes one of its outputs,
    /// a pool it names doesn't exist, it is scheduled on an asset nobody
    /// writes or declares) is logged and skipped.
    async fn push_dags(&self) -> Result<(), SchedulerError> {
        let specs: Vec<&sewers_core::DagSpec> = self.dags.iter().map(|d| d.spec()).collect();
        for i in sewers_core::registration_order(&specs) {
            let dag = &self.dags[i];
            match self
                .sched
                .store()
                .register_dag(dag.spec(), self.sched.owner())
                .await
            {
                Ok(_) => {}
                Err(StoreError::AssetProducedElsewhere { asset, dag: other }) => {
                    tracing::error!(dag = %dag.name(), %asset, producer = %other,
                        "not registering this DAG: another DAG writes one of its outputs");
                }
                Err(e @ (StoreError::UnknownPool(_) | StoreError::UnknownInput(_))) => {
                    tracing::error!(dag = %dag.name(), error = %e, "not registering this DAG");
                }
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    /// The current version of a registered DAG, if this scheduler's runners
    /// can run it.
    async fn load(&self, record: &DagRecord) -> Result<Dag, String> {
        let spec = self
            .sched
            .store()
            .dag_snapshot(&record.dag_hash)
            .await
            .map_err(|e| e.to_string())?
            .ok_or_else(|| format!("its snapshot {} is missing", record.dag_hash))?;
        self.sched
            .runners()
            .check(&spec)
            .map_err(|e| e.to_string())?;
        Dag::from_spec(spec).map_err(|e| e.to_string())
    }

    /// Serves `dag` from `now` on, in place of the version of it served so
    /// far, if any. With `catchup`, first queues the runs it missed (unless
    /// it is paused).
    async fn serve_dag(
        &mut self,
        dag: Dag,
        now: DateTime<Utc>,
        next_fire: &mut Vec<Option<DateTime<Utc>>>,
        last_tick: &mut HashMap<String, Option<DateTime<Utc>>>,
    ) -> Result<(), SchedulerError> {
        let name = dag.name().to_owned();
        let paused = self
            .sched
            .store()
            .get_dag(&name)
            .await?
            .is_some_and(|d| d.paused);
        // Windows that closed while no daemon ran (a paused DAG catches up
        // at its first tick after unpausing).
        if dag.spec().catchup && !paused {
            self.queue_closed_partitions(&dag, now).await;
        }
        // Cron ticks missed while no daemon ran. Afterwards, the latest tick
        // with its run is tracked here rather than looked up again.
        if dag.spec().catchup && !dag.schedules_partitions() {
            let mut latest = match last_tick.get(&name) {
                Some(latest) => *latest,
                None => self.latest_scheduled_tick(&dag).await?,
            };
            if !paused {
                latest = self
                    .queue_missed_ticks(&dag, latest, now, false)
                    .await
                    .or(latest);
            }
            last_tick.insert(name.clone(), latest);
        } else {
            last_tick.remove(&name);
        }
        let fire = dag.next_fire_after(now);
        match self.dags.iter().position(|d| d.name() == name) {
            Some(i) => {
                self.dags[i] = dag;
                next_fire[i] = fire;
            }
            None => {
                self.dags.push(dag);
                next_fire.push(fire);
            }
        }
        Ok(())
    }

    /// Serves the current version of `name`, registered since this daemon
    /// last looked. If this scheduler can't run it, it keeps serving the
    /// version it had. Failures are logged.
    async fn reload(
        &mut self,
        name: &str,
        next_fire: &mut Vec<Option<DateTime<Utc>>>,
        last_tick: &mut HashMap<String, Option<DateTime<Utc>>>,
    ) {
        let record = match self.sched.store().get_dag(name).await {
            Ok(Some(record)) => record,
            Ok(None) => return,
            Err(e) => {
                tracing::warn!(dag = %name, "cannot read the DAG's new version: {e}");
                return;
            }
        };
        if record.archived {
            if let Some(i) = self.dags.iter().position(|d| d.name() == name) {
                self.dags.remove(i);
                next_fire.remove(i);
                last_tick.remove(name);
                tracing::info!(dag = %name, "archived; not serving it any more");
            }
            return;
        }
        let served = self.dags.iter().find(|d| d.name() == name);
        if served.is_some_and(|d| sewers_core::dag_hash(d.spec()) == record.dag_hash) {
            return;
        }
        match self.load(&record).await {
            Ok(dag) => match self.serve_dag(dag, Utc::now(), next_fire, last_tick).await {
                Ok(()) => {
                    tracing::info!(dag = %name, version = %record.dag_hash, by = %record.registered_by, "serving a new version")
                }
                Err(e) => tracing::warn!(dag = %name, "cannot serve the new version: {e}"),
            },
            Err(e) if served.is_some() => {
                tracing::error!(dag = %name, version = %record.dag_hash, "cannot serve this version, so serving the previous one: {e}")
            }
            Err(e) => {
                tracing::error!(dag = %name, version = %record.dag_hash, "not serving this DAG: {e}")
            }
        }
    }

    /// Starts whatever queued runs of `dag` fit under its `max_active_runs`
    /// and drives them. Failures are logged; the next scan retries.
    async fn promote(
        &self,
        drivers: &mut JoinSet<Driven>,
        owners: &mut HashMap<tokio::task::Id, (String, String)>,
        nudgers: &mut Nudgers,
        dag: &str,
    ) {
        match self.sched.start_queued(dag).await {
            Ok(started) => {
                for run_id in started {
                    tracing::info!(%dag, run = %run_id, "run started");
                    self.spawn_driver(drivers, owners, nudgers, dag.to_owned(), run_id);
                }
            }
            // Runs of a DAG nobody registered (e.g. `sewers run` against an
            // old store) never queue, so there's nothing to start.
            Err(SchedulerError::Store(StoreError::UnknownDag(_))) => {}
            Err(e) => tracing::warn!(%dag, "could not start queued runs: {e}"),
        }
    }

    fn spawn_driver(
        &self,
        drivers: &mut JoinSet<Driven>,
        owners: &mut HashMap<tokio::task::Id, (String, String)>,
        nudgers: &mut Nudgers,
        dag: String,
        run_id: String,
    ) {
        let sched = self.sched.clone();
        let id = run_id.clone();
        let (nudge, nudges) = tokio::sync::mpsc::unbounded_channel();
        let handle = drivers.spawn(async move {
            let report = sched.drive_nudged(&id, Some(nudges)).await?;
            Ok(report.state)
        });
        owners.insert(handle.id(), (dag, run_id.clone()));
        nudgers.insert(run_id, nudge);
    }
}
