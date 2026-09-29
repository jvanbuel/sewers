//! Several schedulers sharing one store: each run is driven by at most one
//! of them at a time, and a dead scheduler's runs are taken over once its
//! lease expires.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::stealable::Stealable;
use common::{Entry, Env, task};
use sewers_core::{MetadataStore, RunState, StoreError, TaskInstance, TaskState};
use sewers_scheduler::{Scheduler, SchedulerError};

impl Env {
    fn one_task(&self, name: &str, cfg: &str) -> sewers_core::Dag {
        self.dag(&format!("name: {name}\ntasks:\n{}", task("t", &[], cfg)))
    }

    fn starts(&self, task: &str) -> usize {
        self.probe
            .journal()
            .iter()
            .filter(|e| **e == Entry::Start(task.into()))
            .count()
    }
}

const TTL: Duration = Duration::from_secs(30);

#[tokio::test]
async fn a_run_is_driven_by_one_scheduler_at_a_time() {
    let env = Env::new();
    let run_id = env
        .sched
        .create_run(&env.one_task("shared", "sleep_ms: 300"))
        .await
        .unwrap();
    let a = env.scheduler("a", TTL);
    let b = env.scheduler("b", TTL);

    let driving = tokio::spawn({
        let run_id = run_id.clone();
        async move { a.drive(&run_id).await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let err = b.drive(&run_id).await.unwrap_err();
    assert!(
        matches!(err, SchedulerError::RunLeased { ref owner, .. } if owner == "a"),
        "{err}"
    );
    assert_eq!(driving.await.unwrap().unwrap(), RunState::Success);
    assert_eq!(env.starts("t"), 1);
}

#[tokio::test]
async fn leases_are_renewed_while_driving() {
    let env = Env::new();
    let run_id = env
        .sched
        .create_run(&env.one_task("long", "sleep_ms: 800"))
        .await
        .unwrap();
    let a = env.scheduler("a", Duration::from_millis(150));
    let driving = tokio::spawn({
        let run_id = run_id.clone();
        async move { a.drive(&run_id).await }
    });
    // Well past the initial TTL: only renewal keeps the lease with `a`.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let err = env
        .store()
        .acquire_lease(&run_id, "b", TTL)
        .await
        .unwrap_err();
    assert!(
        matches!(err, StoreError::LeaseHeld { ref owner, .. } if owner == "a"),
        "{err}"
    );
    assert_eq!(driving.await.unwrap().unwrap(), RunState::Success);
}

#[tokio::test]
async fn finished_runs_release_their_lease() {
    let env = Env::new();
    let a = env.scheduler("a", TTL);
    let (run_id, state) = a.trigger(&env.one_task("done", "")).await.unwrap();
    assert_eq!(state, RunState::Success);
    // Nobody has to wait out the TTL.
    env.store().acquire_lease(&run_id, "b", TTL).await.unwrap();
}

#[tokio::test]
async fn refusing_a_run_releases_its_lease() {
    let env = Env::new();
    let run_id = env.sched.create_run(&env.one_task("x", "")).await.unwrap();
    // A binary without the `fake` runner refuses the run...
    let bare = Scheduler::new(
        env.store().clone(),
        Arc::new(sewers_core::RunnerRegistry::new()),
        "/logs",
    )
    .with_owner("bare");
    assert!(bare.drive(&run_id).await.is_err());
    // ...without leaving it leased.
    env.store().acquire_lease(&run_id, "b", TTL).await.unwrap();
}

#[tokio::test]
async fn a_dead_schedulers_run_is_taken_over_after_its_lease_expires() {
    let env = Env::new();
    let dag = env.dag(&format!(
        "name: orphan\ndefaults: {{ retries: 1 }}\ntasks:\n{}",
        task("t", &[], "")
    ));
    let run_id = env.sched.create_run(&dag).await.unwrap();
    // A scheduler that died mid-attempt, holding a short lease.
    env.store()
        .acquire_lease(&run_id, "dead", Duration::from_millis(300))
        .await
        .unwrap();
    let mut queued = TaskInstance::new("t");
    queued.state = TaskState::Queued;
    let mut running = queued.clone();
    running.state = TaskState::Running;
    running.try_number = 1;
    env.store()
        .commit_batch(&run_id, vec![(TaskState::Pending, queued)])
        .await
        .unwrap();
    env.store()
        .commit_batch(&run_id, vec![(TaskState::Queued, running)])
        .await
        .unwrap();

    let b = env.scheduler("b", TTL);
    let err = b.drive(&run_id).await.unwrap_err();
    assert!(
        matches!(err, SchedulerError::RunLeased { ref owner, .. } if owner == "dead"),
        "{err}"
    );
    assert_eq!(
        env.state_of(&run_id, "t").await,
        (TaskState::Running, 1),
        "untouched"
    );

    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(b.drive(&run_id).await.unwrap(), RunState::Success);
    assert_eq!(env.state_of(&run_id, "t").await, (TaskState::Success, 2));
}

#[tokio::test]
async fn losing_the_lease_stops_the_driver_and_cancels_attempts() {
    let env = Env::new();
    let store = Stealable::new(env.store().clone());
    let a = Scheduler::new(store.clone(), env.registry.clone(), "/logs")
        .with_owner("a")
        .with_lease_ttl(Duration::from_millis(150));
    let run_id = a
        .create_run(&env.one_task("stolen", "sleep_ms: 5000"))
        .await
        .unwrap();

    let driving = tokio::spawn({
        let run_id = run_id.clone();
        async move { a.drive(&run_id).await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(env.starts("t"), 1, "attempt started");
    store.steal();

    let err = tokio::time::timeout(Duration::from_secs(2), driving)
        .await
        .expect("driver kept going after losing its lease")
        .unwrap()
        .unwrap_err();
    assert!(
        matches!(err, SchedulerError::LeaseLost { ref owner, .. } if owner == "thief"),
        "{err}"
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !env.probe.journal().contains(&Entry::End("t".into())),
        "the in-flight attempt should have been cancelled: {:?}",
        env.probe.journal()
    );
    // Nothing more was written after the lease was lost.
    assert_eq!(env.state_of(&run_id, "t").await, (TaskState::Running, 1));
}

/// The A-B-A race fencing exists for: A's lease lapses while A keeps
/// running, B takes over and restarts the task (running again, attempt 2),
/// then A's attempt 1 finishes. A state-only check would let A write
/// "running -> success" over B's live attempt.
#[tokio::test]
async fn a_zombie_scheduler_cannot_overwrite_the_new_owners_attempt() {
    let env = Env::new();
    let store = Stealable::new(env.store().clone());
    let a = Scheduler::new(store.clone(), env.registry.clone(), "/logs")
        .with_owner("a")
        .with_lease_ttl(Duration::from_millis(200));
    let dag = env.dag(&format!(
        "name: aba\ndefaults: {{ retries: 1 }}\ntasks:\n{}",
        task("t", &[], "sleep_ms: 600")
    ));
    let run_id = a.create_run(&dag).await.unwrap();
    let zombie = tokio::spawn({
        let run_id = run_id.clone();
        async move { a.drive(&run_id).await }
    });

    tokio::time::sleep(Duration::from_millis(100)).await;
    store.fail_renewals(); // `a` carries on; its lease lapses at ~300ms.
    tokio::time::sleep(Duration::from_millis(300)).await;

    let b = env.scheduler("b", TTL);
    let heir = tokio::spawn({
        let run_id = run_id.clone();
        async move { b.drive(&run_id).await }
    });

    let zombie = zombie.await.unwrap();
    assert!(
        matches!(zombie, Err(SchedulerError::LeaseLost { .. })),
        "the zombie's late write must be refused: {zombie:?}"
    );
    assert_eq!(heir.await.unwrap().unwrap(), RunState::Success);
    // B's attempt 2 is the one on record.
    assert_eq!(env.state_of(&run_id, "t").await, (TaskState::Success, 2));
}

#[tokio::test]
async fn scheduled_run_ids_are_deterministic() {
    let env = Env::new();
    let dag = env.one_task("cron", "");
    let tick: chrono::DateTime<chrono::Utc> = "2026-09-24T12:00:00Z".parse().unwrap();
    let a = env.scheduler("a", TTL);
    let b = env.scheduler("b", TTL);
    let run_id = a.create_run_at(&dag, tick).await.unwrap();
    assert_eq!(run_id, "cron__20260924T120000Z");
    let err = b.create_run_at(&dag, tick).await.unwrap_err();
    assert!(
        matches!(err, SchedulerError::Store(StoreError::DuplicateRun(ref id)) if *id == run_id),
        "{err}"
    );
}

#[test]
fn schedulers_get_distinct_default_owners() {
    let env = Env::new();
    let a = Scheduler::new(env.store().clone(), env.registry.clone(), "/logs");
    let b = Scheduler::new(env.store().clone(), env.registry.clone(), "/logs");
    assert_ne!(a.owner(), b.owner());
    assert!(!a.owner().is_empty());
    assert_eq!(a.lease_ttl(), Duration::from_secs(30));
}
