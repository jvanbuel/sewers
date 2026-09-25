//! Asset-triggered runs (`schedule: { assets: [...] }`) and staleness.
//!
//! Triggering compares state, not an event queue. A partition `p` of a
//! consumer DAG is due when every input has what `p` needs (the same
//! partition, every input partition in `p`'s window, or for unpartitioned
//! consumers the latest of each input). The run is named after `p` and a
//! hash of the exact materializations it consumes, so evaluating the same
//! state twice, from one daemon or several, creates it once, and any new
//! materialization of an input makes a new name.

use std::collections::{BTreeSet, HashMap};

use sewers_core::{
    AssetRecord, ConsumedInput, Dag, Mapping, Materialization, MaterializationQuery, MetadataStore,
    NewRun, Partitions, RunQuery, RunTrigger, StoreError, inputs_hash,
};

use crate::{Scheduler, SchedulerError};

/// What [`Scheduler::evaluate_asset_trigger`] found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Evaluation {
    /// A run for these inputs was queued now.
    Queued(String),
    /// The run for these inputs exists already.
    AlreadyQueued(String),
    /// Some input partitions have never been materialized (asset, partition).
    Waiting {
        missing: Vec<(String, Option<String>)>,
    },
    /// The inputs' partitions can't be mapped onto the DAG's (why).
    Incompatible(String),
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

impl<S: MetadataStore> Scheduler<S> {
    /// The partitions of asset-scheduled `dag` a new materialization of
    /// `partition` of `asset` may make due (`None` for an unpartitioned
    /// DAG).
    pub async fn affected_partitions(
        &self,
        dag: &Dag,
        asset: &str,
        partition: Option<&str>,
    ) -> Result<Vec<Option<String>>, SchedulerError> {
        let Some(schedule) = dag.asset_schedule() else {
            return Ok(Vec::new());
        };
        if !schedule.assets.iter().any(|a| a == asset) {
            return Ok(Vec::new());
        }
        let Some(own) = dag.partitions() else {
            return Ok(vec![None]);
        };
        let Some(key) = partition else {
            return Ok(Vec::new());
        };
        let affected = match schedule.mapping {
            Mapping::Identity => own.partition(key).ok(),
            Mapping::Window => {
                let def = self
                    .store()
                    .assets(&[asset.to_owned()])
                    .await?
                    .into_iter()
                    .next()
                    .and_then(|a| a.partitions);
                def.and_then(|def| Partitions::new(&def).ok())
                    .and_then(|input| input.partition(key).ok())
                    .and_then(|p| p.window)
                    .and_then(|w| own.containing(w.start))
            }
        };
        Ok(affected.map(|p| Some(p.key)).into_iter().collect())
    }

    /// Queues the run of `partition` of asset-scheduled `dag` if its inputs
    /// are all there and it hasn't run on exactly these materializations.
    pub async fn evaluate_asset_trigger(
        &self,
        dag: &Dag,
        partition: Option<&str>,
    ) -> Result<Evaluation, SchedulerError> {
        let schedule = dag
            .asset_schedule()
            .ok_or_else(|| SchedulerError::NotAssetScheduled(dag.name().to_owned()))?;
        let target = match (dag.partitions(), partition) {
            (None, None) => None,
            (Some(own), Some(key)) => Some(own.partition(key)?),
            (None, Some(_)) => return Err(SchedulerError::NotPartitioned(dag.name().to_owned())),
            (Some(_), None) => {
                return Err(SchedulerError::PartitionRequired(dag.name().to_owned()));
            }
        };
        let records: HashMap<String, AssetRecord> = self
            .store()
            .assets(&schedule.assets)
            .await?
            .into_iter()
            .map(|a| (a.key.clone(), a))
            .collect();

        let mut consumed = Vec::new();
        let mut missing = Vec::new();
        for asset in &schedule.assets {
            let Some(record) = records.get(asset) else {
                // Nobody has registered it yet: nothing to consume.
                missing.push((asset.clone(), target.as_ref().map(|p| p.key.clone())));
                continue;
            };
            let Some(p) = &target else {
                // Unpartitioned: the latest of the asset, whatever partition.
                let latest = self
                    .store()
                    .materializations(MaterializationQuery::asset(asset.clone()).limit(1))
                    .await?;
                match latest.into_iter().next() {
                    Some(m) => consumed.push(ConsumedInput {
                        asset: asset.clone(),
                        partition: m.partition,
                        materialization: m.id,
                    }),
                    None => missing.push((asset.clone(), None)),
                }
                continue;
            };
            let Some(def) = &record.partitions else {
                return Ok(Evaluation::Incompatible(format!(
                    "input `{asset}` is not partitioned, so it can't be mapped onto partitions"
                )));
            };
            let needed: Vec<String> = match schedule.mapping {
                Mapping::Identity => {
                    if dag.spec().partitions.as_ref() != Some(def) {
                        return Ok(Evaluation::Incompatible(format!(
                            "`mapping: identity` needs input `{asset}` to have the same partitions as `{}`",
                            dag.name()
                        )));
                    }
                    vec![p.key.clone()]
                }
                Mapping::Window => {
                    let input = Partitions::new(def).map_err(SchedulerError::Partition)?;
                    let window = p
                        .window
                        .as_ref()
                        .expect("window mapping needs time partitions");
                    match input.within(window) {
                        Some(ps) => ps.into_iter().map(|p| p.key).collect(),
                        None => {
                            return Ok(Evaluation::Incompatible(format!(
                                "the partitions of input `{asset}` don't fill the window of `{}`",
                                p.key
                            )));
                        }
                    }
                }
            };
            let latest = self.store().latest_materializations(asset, &needed).await?;
            for key in needed {
                match latest.get(&key) {
                    Some(m) => consumed.push(ConsumedInput {
                        asset: asset.clone(),
                        partition: Some(key),
                        materialization: m.id,
                    }),
                    None => missing.push((asset.clone(), Some(key))),
                }
            }
        }
        if !missing.is_empty() {
            return Ok(Evaluation::Waiting { missing });
        }

        let hash = inputs_hash(&consumed);
        let run_id = match &target {
            Some(p) => format!("{}__{}__{hash}", dag.name(), p.key),
            None => format!("{}__{hash}", dag.name()),
        };
        let mut new = NewRun::new(&run_id, dag.spec())
            .trigger(RunTrigger::Asset)
            .inputs(consumed)
            .queued();
        if let Some(p) = &target {
            new = new.partition(p.key.clone());
            if let Some(w) = p.window {
                new = new.at(w.start);
            }
        }
        match self.store().create_run_with(new).await {
            Ok(_) => Ok(Evaluation::Queued(run_id)),
            Err(StoreError::DuplicateRun(_)) => Ok(Evaluation::AlreadyQueued(run_id)),
            Err(e) => Err(e.into()),
        }
    }

    /// Evaluates every partition of `dag` that input materializations newer
    /// than anything its recent runs consumed may have made due (after
    /// downtime, or when it's unpaused); returns the runs it queued. For a
    /// DAG that never ran on its inputs, that's materializations since its
    /// current definition was registered.
    pub async fn reconcile_asset_triggers(&self, dag: &Dag) -> Result<Vec<String>, SchedulerError> {
        const PAGE: usize = 500;
        let Some(schedule) = dag.asset_schedule() else {
            return Ok(Vec::new());
        };
        let recent = self
            .store()
            .query_runs(RunQuery {
                dag: Some(dag.name().to_owned()),
                limit: 50,
                ..RunQuery::default()
            })
            .await?;
        // Newer than anything the recent runs consumed; for a DAG that
        // never ran on its inputs, made since its definition was registered.
        let consumed = recent
            .runs
            .iter()
            .flat_map(|r| r.inputs.iter().map(|i| i.materialization))
            .max();
        let registered = match consumed {
            Some(_) => None,
            None => match self.store().get_dag(dag.name()).await? {
                Some(record) => Some(record.registered_at),
                None => return Ok(Vec::new()),
            },
        };
        let seen = |m: &Materialization| match (consumed, registered) {
            (Some(id), _) => m.id <= id,
            (None, Some(at)) => m.at < at,
            (None, None) => true,
        };

        let mut partitions = BTreeSet::new();
        for asset in &schedule.assets {
            let mut before = None;
            'pages: loop {
                let page = self
                    .store()
                    .materializations(MaterializationQuery {
                        asset: Some(asset.clone()),
                        partition: None,
                        before,
                        limit: PAGE,
                    })
                    .await?;
                for m in &page {
                    if seen(m) {
                        break 'pages;
                    }
                    partitions.extend(
                        self.affected_partitions(dag, asset, m.partition.as_deref())
                            .await?,
                    );
                }
                match page.last() {
                    Some(last) if page.len() == PAGE => before = Some(last.id),
                    _ => break,
                }
            }
        }

        let mut queued = Vec::new();
        for p in partitions {
            if let Evaluation::Queued(run_id) =
                self.evaluate_asset_trigger(dag, p.as_deref()).await?
            {
                queued.push(run_id);
            }
        }
        Ok(queued)
    }

    /// The status of `partition` of `asset` (`None` for an unpartitioned
    /// asset).
    pub async fn partition_status(
        &self,
        asset: &str,
        partition: Option<&str>,
    ) -> Result<PartitionStatus, SchedulerError> {
        let Some(latest) = self.latest_of(asset, partition).await? else {
            return Ok(PartitionStatus::Missing);
        };
        let id = latest.id;
        let Some(task) = latest.task() else {
            return Ok(PartitionStatus::Materialized { id });
        };
        let Some(run) = self.store().get_run(&task.run_id).await? else {
            return Ok(PartitionStatus::Materialized { id });
        };
        let mut changed = BTreeSet::new();
        for input in &run.inputs {
            // An unpartitioned run consumed the latest of each input,
            // whatever its partition; a partitioned one, specific partitions.
            let key = if run.partition.is_some() {
                input.partition.as_deref()
            } else {
                None
            };
            if let Some(now) = self.latest_of(&input.asset, key).await?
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
    async fn latest_of(
        &self,
        asset: &str,
        partition: Option<&str>,
    ) -> Result<Option<Materialization>, SchedulerError> {
        Ok(match partition {
            Some(key) => self
                .store()
                .latest_materializations(asset, &[key.to_owned()])
                .await?
                .remove(key),
            None => self
                .store()
                .materializations(MaterializationQuery::asset(asset).limit(1))
                .await?
                .into_iter()
                .next(),
        })
    }
}
