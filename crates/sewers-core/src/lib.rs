//! Core of the sewers scheduler: everything that is independent of *how*
//! tasks run and *where* state is stored.
//!
//! * [`dag`]: YAML definitions validated into a `petgraph` DAG.
//! * [`state`]: explicit task/run state machines.
//! * [`trigger`]: Airflow-style trigger rules.
//! * [`runner`]: the [`TaskRunner`] trait and the [`RunnerRegistry`] that
//!   maps a task's `type:` to a runner.
//! * [`store`]: persisted records and the [`MetadataStore`] trait, with an
//!   in-memory implementation ([`MemoryStore`]).
//!
//! This crate performs no async I/O and does not depend on tokio.

pub mod asset;
pub mod breaker;
pub mod dag;
pub mod diff;
pub mod duration;
pub mod environment;
pub mod identity;
pub mod location;
pub mod logs;
mod memory;
pub mod ops;
pub mod params;
pub mod partition;
pub mod runner;
pub mod schema;
pub mod secrets;
mod signal;
pub mod source;
pub mod state;
pub mod store;
pub mod trigger;

#[cfg(any(test, feature = "testing"))]
pub mod conformance;

pub use asset::{AssetDef, ConsumedInput, Definition, check_assets, inputs_hash};
pub use breaker::Breaker;
pub use dag::{
    AssetSchedule, Dag, DagError, DagSpec, Mapping, RunSpec, ScheduleSpec, TaskDefaults, TaskSpec,
};
pub use environment::{Environment, NotificationEvent, NotificationFormat, NotificationTarget};
pub use identity::{
    AttemptClaims, Credentials, IdentityConfig, IdentityKey, IssuedToken, KeyAddition, Refresher,
    SigningConfig, TokenSigner, VaultTransit,
};
pub use logs::{AttemptRef, LogError, LogFuture, LogStore, MemoryLogs};
pub use memory::MemoryStore;
pub use partition::{Partition, PartitionError, Partitions, PartitionsDef, Window};
pub use runner::{
    AssetLocation, AttemptAssets, CancelFuture, ConfigError, EmptyRunner, Failure, FailureKind,
    RunConfig, RunFuture, RunnerRegistry, Scratch, TaskContext, TaskOutcome, TaskRunner,
    dispatch_record,
};
pub use secrets::{SecretKind, SecretRef};
pub use signal::ChangeSignal;
pub use state::{RunState, TaskState};
pub use store::{
    AssetRecord, BUILT_IN_ROLES, BackfillRecord, BackfillSkip, BreakerSettings, BreakerState,
    Change, ChangeCursor, ChangeKind, CommandRecord, DagRecord, DagVersion, Fence, Lease,
    Materialization, MaterializationQuery, MetadataStore, NewMaterialization, NewRun, PolicyRule,
    Pool, PoolStatus, Producer, PurgeReport, RunCommand, RunCursor, RunPage, RunQuery, RunRecord,
    RunTrigger, SessionRevocation, SlotGrant, SlotRequest, StoreError, TaskInstance, TaskProducer,
    User, check_location_claims, check_materializations, check_pool, check_pool_name,
    check_user_name, dag_hash, dag_inputs, dag_locations, dag_outputs, dag_pools, lease_expiry,
    newest_first, registration_order, token_hash, with_identity_key,
};
pub use trigger::{Readiness, TriggerRule, UpstreamCounts};
