//! Operations over any [`MetadataStore`] that the scheduler, the API and the
//! CLI share: queuing runs by hand, backfills, and partition status.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use chrono::{DateTime, Utc};

use crate::dag::Dag;
use crate::params::ParamError;
use crate::partition::{Partition, PartitionError};
use crate::store::{
    BackfillRecord, Materialization, MaterializationQuery, MetadataStore, NewRun, RunRecord,
    RunTrigger, StoreError, dag_outputs,
};

#[derive(Debug, thiserror::Error)]
pub enum OpsError {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Partition(#[from] PartitionError),
    #[error(transparent)]
    Params(#[from] ParamError),
    #[error("DAG `{0}` is not partitioned")]
    NotPartitioned(String),
    #[error("DAG `{0}` is partitioned: its runs need a partition")]
    PartitionRequired(String),
    #[error("DAG `{0}` has no outputs, so no partition can be missing")]
    NoOutputs(String),
}

/// A run id suffix for `t`, unique per microsecond.
pub fn stamp(t: DateTime<Utc>) -> String {
    t.format("%Y%m%dT%H%M%S%.6fZ").to_string()
}

/// The id of a run of `dag` created by hand at `now`, for `partition`.
pub fn manual_run_id(dag: &Dag, partition: Option<&str>, now: DateTime<Utc>) -> String {
    match partition {
        Some(key) => format!("{}__{key}__{}", dag.name(), stamp(now)),
        None => format!("{}__{}", dag.name(), stamp(now)),
    }
}

/// Partition `key` of `dag`, checking that `dag` is partitioned.
pub fn partition_of(dag: &Dag, key: &str) -> Result<Partition, OpsError> {
    let partitions = dag
        .partitions()
        .ok_or_else(|| OpsError::NotPartitioned(dag.name().to_owned()))?;
    Ok(partitions.partition(key)?)
}

/// Fails for partitioned DAGs, whose runs need a partition.
pub fn unpartitioned(dag: &Dag) -> Result<(), OpsError> {
    match dag.partitions() {
        Some(_) => Err(OpsError::PartitionRequired(dag.name().to_owned())),
        None => Ok(()),
    }
}

/// A new run of `dag` for partition `p`, its logical time the window start.
pub fn partition_run<'a>(run_id: &'a str, dag: &'a Dag, p: &Partition) -> NewRun<'a> {
    let new = NewRun::new(run_id, dag.spec()).partition(p.key.clone());
    match p.window {
        Some(w) => new.at(w.start),
        None => new,
    }
}

/// Queues a manual run of `dag` (for `partition`, which partitioned DAGs
/// need) with `params` (see [`Dag::resolve_params`]), for a scheduler to
/// start as `max_active_runs` allows.
pub async fn queue_manual_run<S: MetadataStore>(
    store: &S,
    dag: &Dag,
    partition: Option<&str>,
    params: &BTreeMap<String, String>,
) -> Result<RunRecord, OpsError> {
    let params = dag.resolve_params(params)?;
    let run_id = manual_run_id(dag, partition, Utc::now());
    let new = match partition {
        Some(key) => partition_run(&run_id, dag, &partition_of(dag, key)?),
        None => {
            unpartitioned(dag)?;
            NewRun::new(&run_id, dag.spec())
        }
    };
    Ok(store.create_run_with(new.params(params).queued()).await?)
}

/// What [`backfill`] did, as recorded in the store.
pub type Backfill = BackfillRecord;
pub use crate::store::BackfillSkip;

/// What a backfill is asked to do (see [`backfill`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BackfillRequest {
    /// First partition; with `to`, or neither for every static partition.
    pub from: Option<String>,
    /// Last partition, included.
    pub to: Option<String>,
    /// Skip partitions every output of the DAG has been materialised for.
    pub missing_only: bool,
    /// Params of every run (see [`Dag::resolve_params`]).
    pub params: BTreeMap<String, String>,
    /// Who asks, for the record.
    pub by: String,
}

/// Queues a run for each partition from `from` to `to` (both included;
/// all static partitions when both are `None`), except partitions that
/// have a queued or running run already and, with `missing_only`,
/// partitions every output of the DAG has been materialised for. Every run
/// gets `params`. A scheduler starts them as `max_active_runs` allows.
/// What it did is recorded ([`MetadataStore::record_backfill`]) once its
/// runs are queued.
pub async fn backfill<S: MetadataStore>(
    store: &S,
    dag: &Dag,
    request: &BackfillRequest,
) -> Result<Backfill, OpsError> {
    let BackfillRequest {
        from,
        to,
        missing_only,
        ..
    } = request;
    let (from, to, missing_only) = (from.as_deref(), to.as_deref(), *missing_only);
    let params = dag.resolve_params(&request.params)?;
    let partitions = dag
        .partitions()
        .ok_or_else(|| OpsError::NotPartitioned(dag.name().to_owned()))?;
    let range = match (from, to) {
        (Some(from), Some(to)) => partitions.range(from, to)?,
        (None, None) => partitions.all().ok_or(PartitionError::RangeNeeded)?,
        _ => return Err(PartitionError::RangeNeeded.into()),
    };
    let outputs = dag_outputs(dag.spec());
    if missing_only && outputs.is_empty() {
        return Err(OpsError::NoOutputs(dag.name().to_owned()));
    }

    // Partitions with a queued or running run.
    let mut active: HashMap<String, String> = HashMap::new();
    for run in store.active_runs().await? {
        if run.dag_name == dag.name()
            && let Some(p) = run.partition
        {
            active.entry(p).or_insert(run.run_id);
        }
    }
    // Partitions every output has been materialised for.
    let keys: Vec<String> = range.iter().map(|p| p.key.clone()).collect();
    let mut complete: Option<HashSet<String>> = None;
    if missing_only {
        for asset in &outputs {
            let done: HashSet<String> = store
                .latest_materializations(asset, &keys)
                .await?
                .into_keys()
                .collect();
            complete = Some(match complete {
                None => done,
                Some(c) => c.intersection(&done).cloned().collect(),
            });
        }
    }

    let now = Utc::now();
    let id = stamp(now);
    let mut backfill = Backfill {
        id: id.clone(),
        dag: dag.name().to_owned(),
        from: from.map(str::to_owned),
        to: to.map(str::to_owned),
        missing_only,
        params: params.clone(),
        by: request.by.clone(),
        created_at: now,
        queued: Vec::new(),
        skipped: Vec::new(),
    };
    // The plan first, then the record, then the runs: a failure part-way
    // leaves runs that belong to a backfill on record (so they can be
    // found and cancelled together), not orphans.
    let mut planned = Vec::new();
    for p in range {
        if let Some(run_id) = active.get(&p.key) {
            backfill
                .skipped
                .push((p.key, BackfillSkip::Active(run_id.clone())));
            continue;
        }
        if complete.as_ref().is_some_and(|c| c.contains(&p.key)) {
            backfill.skipped.push((p.key, BackfillSkip::Materialized));
            continue;
        }
        let run_id = format!("{}__{}__backfill-{id}", dag.name(), p.key);
        backfill.queued.push(run_id.clone());
        planned.push((run_id, p));
    }
    store.record_backfill(&backfill).await?;
    for (run_id, p) in planned {
        store
            .create_run_with(
                partition_run(&run_id, dag, &p)
                    .params(params.clone())
                    .trigger(RunTrigger::Backfill { id: id.clone() })
                    .queued(),
            )
            .await?;
    }
    Ok(backfill)
}

/// Whether a partition of an asset exists and is up to date.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PartitionStatus {
    /// Never materialized.
    Missing,
    /// Its latest materialization (`id`) is current.
    Materialized { id: u64 },
    /// Some inputs the run that built it consumed (`changed`) have been
    /// materialized again since.
    Stale { id: u64, changed: Vec<String> },
}

/// The status of `partition` of `asset` (`None` for an unpartitioned
/// asset).
pub async fn partition_status<S: MetadataStore>(
    store: &S,
    asset: &str,
    partition: Option<&str>,
) -> Result<PartitionStatus, StoreError> {
    let Some(latest) = latest_of(store, asset, partition).await? else {
        return Ok(PartitionStatus::Missing);
    };
    let id = latest.id;
    let Some(task) = latest.task() else {
        return Ok(PartitionStatus::Materialized { id });
    };
    let Some(run) = store.get_run(&task.run_id).await? else {
        return Ok(PartitionStatus::Materialized { id });
    };
    let mut changed = BTreeSet::new();
    for input in &run.inputs {
        // An unpartitioned run consumed the latest of each input, whatever
        // its partition; a partitioned one, specific partitions.
        let key = if run.partition.is_some() {
            input.partition.as_deref()
        } else {
            None
        };
        if let Some(now) = latest_of(store, &input.asset, key).await?
            && now.id > input.materialization
        {
            changed.insert(input.asset.clone());
        }
    }
    Ok(if changed.is_empty() {
        PartitionStatus::Materialized { id }
    } else {
        PartitionStatus::Stale {
            id,
            changed: changed.into_iter().collect(),
        }
    })
}

/// The latest materialization of `partition` of `asset`, or of any
/// partition when `None`.
pub async fn latest_of<S: MetadataStore>(
    store: &S,
    asset: &str,
    partition: Option<&str>,
) -> Result<Option<Materialization>, StoreError> {
    Ok(match partition {
        Some(key) => store
            .latest_materializations(asset, &[key.to_owned()])
            .await?
            .remove(key),
        None => store
            .materializations(MaterializationQuery::asset(asset).limit(1))
            .await?
            .into_iter()
            .next(),
    })
}
