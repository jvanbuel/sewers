//! The executable [`MetadataStore`] contract. Every store implementation
//! runs [`run_all`] from its own tests:
//!
//! ```ignore
//! #[tokio::test]
//! async fn conforms() {
//!     sewers_core::conformance::run_all(|| async { MyStore::open_temp().await }).await;
//! }
//! ```
//!
//! Each case gets a fresh, empty store from the (async) factory and panics on
//! violation.

pub mod access;
pub mod assets;
pub mod logs;
pub mod pools;

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use crate::dag::{Dag, DagSpec};
use crate::runner::RunnerRegistry;
use crate::state::{RunState, TaskState};
use crate::store::{
    BackfillRecord, BackfillSkip, Change, ChangeCursor, ChangeKind, DagRecord, Fence,
    MetadataStore, NewRun, RunCommand, RunQuery, RunRecord, RunTrigger, StoreError, TaskInstance,
    dag_hash,
};

/// Runs every conformance case, each against a fresh store from `fresh`.
pub async fn run_all<S, F, Fut>(mut fresh: F)
where
    S: MetadataStore,
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = S>,
{
    creates_and_reads_runs(fresh().await).await;
    rejects_duplicate_runs(fresh().await).await;
    identical_dags_share_one_snapshot(fresh().await).await;
    isolates_task_instances_per_run(fresh().await).await;
    keeps_what_attempts_were_dispatched_with(fresh().await).await;
    commit_batch_writes_all_or_nothing(fresh().await).await;
    commit_batch_rejects_unknown_tasks(fresh().await).await;
    tracks_active_runs(fresh().await).await;
    lists_runs_oldest_first(fresh().await).await;
    unknown_runs_are_reported(fresh().await).await;
    leases_are_exclusive_and_renewable(fresh().await).await;
    expired_leases_can_be_taken_over(fresh().await).await;
    released_leases_are_free(fresh().await).await;
    leases_need_a_known_run(fresh().await).await;
    fencing_tokens_increase_on_takeover_only(fresh().await).await;
    fenced_writes_need_the_current_lease(fresh().await).await;
    records_logical_time(fresh().await).await;
    registers_dags(fresh().await).await;
    reregistering_updates_the_current_version(fresh().await).await;
    keeps_a_history_of_versions(fresh().await).await;
    pausing_survives_reregistration(fresh().await).await;
    records_how_runs_were_created(fresh().await).await;
    records_run_params(fresh().await).await;
    records_backfills(fresh().await).await;
    purges_archived_dags(fresh().await).await;
    logs_issued_tokens(fresh().await).await;
    finds_the_runs_of_a_backfill(fresh().await).await;
    queued_runs_are_active_but_not_started(fresh().await).await;
    starts_queued_runs_up_to_max_active_runs(fresh().await).await;
    manual_runs_count_toward_max_active_runs(fresh().await).await;
    paused_and_unknown_dags_start_nothing(fresh().await).await;
    archives_and_restores_dags(fresh().await).await;
    queries_runs_newest_first_in_pages(fresh().await).await;
    filters_run_queries(fresh().await).await;
    reads_task_instances_of_many_runs(fresh().await).await;
    records_changes_in_order(fresh().await).await;
    pages_through_changes(fresh().await).await;
    rejected_writes_record_no_changes(fresh().await).await;
    records_registrations_only_when_the_definition_changes(fresh().await).await;
    records_promotions(fresh().await).await;
    waiting_returns_at_once_when_changes_are_there(fresh().await).await;
    prunes_old_changes(fresh().await).await;
    pruning_keeps_the_newest_change(fresh().await).await;
    materialization_ids_are_never_reused(fresh().await).await;
    claims_each_notification_once(fresh().await).await;
    clears_tasks_of_finished_runs(fresh().await).await;
    refuses_to_clear_active_runs_or_unknown_tasks(fresh().await).await;
    marks_tasks_of_finished_runs(fresh().await).await;
    queues_commands_for_active_runs(fresh().await).await;
    keeps_clear_and_mark_commands(fresh().await).await;
    acknowledging_commands_needs_the_lease(fresh().await).await;
    assets::run_all(&mut fresh).await;
    access::run_all(&mut fresh).await;
    pools::run_all(&mut fresh).await;
}

/// A two-task DAG (`a` -> `b`) of `empty` tasks named `name`.
pub fn two_task_dag(name: &str) -> DagSpec {
    let yaml = format!(
        "name: {name}\ntasks:\n  - {{ id: a, run: {{ type: empty }} }}\n  - {{ id: b, depends_on: [a], run: {{ type: empty }} }}\n"
    );
    Dag::from_yaml_str(&yaml, Path::new("/"), &RunnerRegistry::new())
        .expect("valid DAG")
        .spec()
        .clone()
}

/// [`two_task_dag`] with `max_active_runs: n`.
pub fn dag_with_max_active_runs(name: &str, n: u32) -> DagSpec {
    let mut spec = two_task_dag(name);
    spec.max_active_runs = n;
    spec
}

fn with_state(task: &str, state: TaskState, try_number: u32) -> TaskInstance {
    let mut ti = TaskInstance::new(task);
    ti.state = state;
    ti.try_number = try_number;
    ti
}

async fn creates_and_reads_runs(store: impl MetadataStore) {
    let dag = two_task_dag("one");
    let created = store.create_run("r1", &dag).await.unwrap();
    assert_eq!(created.run_id, "r1");
    assert_eq!(created.dag_name, "one");
    assert_eq!(created.dag_hash, dag_hash(&dag));
    assert_eq!(created.state, RunState::Running);
    assert_eq!(created.ended_at, None);
    assert_eq!(store.get_run("r1").await.unwrap(), Some(created));

    let tis = store.task_instances("r1").await.unwrap();
    assert_eq!(tis.keys().collect::<Vec<_>>(), ["a", "b"]);
    assert_eq!(tis["a"], TaskInstance::new("a"));
}

async fn rejects_duplicate_runs(store: impl MetadataStore) {
    store.create_run("r1", &two_task_dag("one")).await.unwrap();
    let err = store
        .create_run("r1", &two_task_dag("other"))
        .await
        .unwrap_err();
    assert!(
        matches!(err, StoreError::DuplicateRun(ref id) if id == "r1"),
        "{err}"
    );
    assert_eq!(store.get_run("r1").await.unwrap().unwrap().dag_name, "one");
}

async fn identical_dags_share_one_snapshot(store: impl MetadataStore) {
    let r1 = store.create_run("r1", &two_task_dag("one")).await.unwrap();
    let r2 = store.create_run("r2", &two_task_dag("one")).await.unwrap();
    let r3 = store
        .create_run("r3", &two_task_dag("other"))
        .await
        .unwrap();
    assert_eq!(r1.dag_hash, r2.dag_hash);
    assert_ne!(r1.dag_hash, r3.dag_hash);
    assert_eq!(
        store.dag_snapshot(&r1.dag_hash).await.unwrap(),
        Some(two_task_dag("one"))
    );
    assert_eq!(
        store.dag_snapshot(&r3.dag_hash).await.unwrap(),
        Some(two_task_dag("other"))
    );
    assert_eq!(store.dag_snapshot("no-such-hash").await.unwrap(), None);
}

async fn isolates_task_instances_per_run(store: impl MetadataStore) {
    // "r1" is a prefix of "r10": prefix/range scans must not bleed across.
    store.create_run("r1", &two_task_dag("one")).await.unwrap();
    store.create_run("r10", &two_task_dag("ten")).await.unwrap();
    store
        .commit_batch(
            "r10",
            vec![(TaskState::Pending, with_state("a", TaskState::Queued, 0))],
        )
        .await
        .unwrap();
    assert_eq!(
        store.task_instances("r1").await.unwrap()["a"].state,
        TaskState::Pending
    );
    assert_eq!(store.task_instances("r10").await.unwrap().len(), 2);
    assert!(store.task_instances("nope").await.unwrap().is_empty());
}

async fn keeps_what_attempts_were_dispatched_with(store: impl MetadataStore) {
    store.create_run("r1", &two_task_dag("one")).await.unwrap();
    let mut a = with_state("a", TaskState::Running, 1);
    a.dispatched_with = Some(serde_json::json!({
        "type": "k8s",
        "image": "etl:1.4",
        "context": "prod-eu",
        "namespace": "data",
        "env": { "REGION": "<redacted>" },
    }));
    store
        .commit_batch("r1", vec![(TaskState::Pending, a.clone())])
        .await
        .unwrap();
    assert_eq!(store.task_instances("r1").await.unwrap()["a"], a);
    // The next attempt's replaces it; a cleared task forgets it.
    let mut next = a.clone();
    next.try_number = 2;
    next.dispatched_with = Some(serde_json::json!({ "type": "k8s", "image": "etl:1.5" }));
    store
        .commit_batch("r1", vec![(TaskState::Running, next.clone())])
        .await
        .unwrap();
    assert_eq!(store.task_instances("r1").await.unwrap()["a"], next);
    let mut cleared = next.clone();
    cleared.state = TaskState::Queued;
    cleared.dispatched_with = None;
    store
        .commit_batch("r1", vec![(TaskState::Running, cleared.clone())])
        .await
        .unwrap();
    assert_eq!(store.task_instances("r1").await.unwrap()["a"], cleared);
}

async fn commit_batch_writes_all_or_nothing(store: impl MetadataStore) {
    store.create_run("r1", &two_task_dag("one")).await.unwrap();
    let a = with_state("a", TaskState::Running, 1);
    store
        .commit_batch(
            "r1",
            vec![
                (TaskState::Pending, a.clone()),
                (TaskState::Pending, with_state("b", TaskState::Queued, 0)),
            ],
        )
        .await
        .unwrap();
    let tis = store.task_instances("r1").await.unwrap();
    assert_eq!(tis["a"], a);
    assert_eq!(tis["b"].state, TaskState::Queued);

    // `b` is no longer pending, so the whole batch is rejected.
    let err = store
        .commit_batch(
            "r1",
            vec![
                (TaskState::Running, with_state("a", TaskState::Success, 1)),
                (TaskState::Pending, with_state("b", TaskState::Running, 1)),
            ],
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, StoreError::Conflict { ref task, expected: TaskState::Pending, actual: TaskState::Queued, .. } if task == "b"),
        "{err}"
    );
    let tis = store.task_instances("r1").await.unwrap();
    assert_eq!(
        tis["a"].state,
        TaskState::Running,
        "first write rolled back"
    );
    assert_eq!(tis["b"].state, TaskState::Queued);
}

async fn commit_batch_rejects_unknown_tasks(store: impl MetadataStore) {
    store.create_run("r1", &two_task_dag("one")).await.unwrap();
    let err = store
        .commit_batch(
            "r1",
            vec![
                (TaskState::Pending, with_state("a", TaskState::Queued, 0)),
                (TaskState::Pending, with_state("zzz", TaskState::Queued, 0)),
            ],
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, StoreError::UnknownTask { ref task, .. } if task == "zzz"),
        "{err}"
    );
    assert_eq!(
        store.task_instances("r1").await.unwrap()["a"].state,
        TaskState::Pending
    );
}

async fn tracks_active_runs(store: impl MetadataStore) {
    store.create_run("r1", &two_task_dag("one")).await.unwrap();
    store.create_run("r2", &two_task_dag("one")).await.unwrap();
    let ids = |runs: Vec<RunRecord>| runs.into_iter().map(|r| r.run_id).collect::<Vec<_>>();
    assert_eq!(ids(store.active_runs().await.unwrap()), ["r1", "r2"]);

    let done = store.set_run_state("r1", RunState::Success).await.unwrap();
    assert_eq!(done.state, RunState::Success);
    assert!(done.ended_at.is_some());
    assert_eq!(store.get_run("r1").await.unwrap(), Some(done));
    assert_eq!(ids(store.active_runs().await.unwrap()), ["r2"]);
    assert_eq!(store.list_runs().await.unwrap().len(), 2);
}

async fn lists_runs_oldest_first(store: impl MetadataStore) {
    for id in ["c", "a", "b"] {
        store.create_run(id, &two_task_dag("one")).await.unwrap();
        // Distinct creation timestamps.
        std::thread::sleep(std::time::Duration::from_millis(2));
    }
    let ids: Vec<_> = store
        .list_runs()
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.run_id)
        .collect();
    assert_eq!(ids, ["c", "a", "b"]);
}

async fn unknown_runs_are_reported(store: impl MetadataStore) {
    assert_eq!(store.get_run("nope").await.unwrap(), None);
    let err = store
        .set_run_state("nope", RunState::Failed)
        .await
        .unwrap_err();
    assert!(
        matches!(err, StoreError::UnknownRun(ref id) if id == "nope"),
        "{err}"
    );
    let err = store
        .commit_batch(
            "nope",
            vec![(TaskState::Pending, with_state("a", TaskState::Queued, 0))],
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, StoreError::UnknownRun(ref id) if id == "nope"),
        "commit_batch: {err}"
    );
}

const LONG: Duration = Duration::from_secs(60);

async fn leases_are_exclusive_and_renewable(store: impl MetadataStore) {
    store.create_run("r1", &two_task_dag("one")).await.unwrap();
    let first = store.acquire_lease("r1", "a", LONG).await.unwrap();
    assert_eq!((first.run_id.as_str(), first.owner.as_str()), ("r1", "a"));
    assert!(first.expires_at > chrono::Utc::now() + chrono::Duration::seconds(50));

    let err = store.acquire_lease("r1", "b", LONG).await.unwrap_err();
    assert!(
        matches!(err, StoreError::LeaseHeld { ref owner, expires_at, .. }
            if owner == "a" && expires_at == first.expires_at),
        "{err}"
    );

    // Re-acquiring as the holder renews (the expiry moves forward).
    std::thread::sleep(Duration::from_millis(5));
    let renewed = store.acquire_lease("r1", "a", LONG).await.unwrap();
    assert!(
        renewed.expires_at > first.expires_at,
        "{renewed:?} vs {first:?}"
    );

    // Leases are per run.
    store.create_run("r2", &two_task_dag("one")).await.unwrap();
    store.acquire_lease("r2", "b", LONG).await.unwrap();
}

async fn expired_leases_can_be_taken_over(store: impl MetadataStore) {
    store.create_run("r1", &two_task_dag("one")).await.unwrap();
    // Long enough that a busy machine can't let it lapse before the next
    // statement (200ms did on a CI runner).
    let ttl = Duration::from_secs(1);
    store.acquire_lease("r1", "dead", ttl).await.unwrap();
    assert!(matches!(
        store.acquire_lease("r1", "b", LONG).await,
        Err(StoreError::LeaseHeld { .. })
    ));
    std::thread::sleep(ttl + Duration::from_millis(500));
    let taken = store.acquire_lease("r1", "b", LONG).await.unwrap();
    assert_eq!(taken.owner, "b");
    // The old holder's renewal now fails: it has lost the run.
    let err = store.acquire_lease("r1", "dead", LONG).await.unwrap_err();
    assert!(
        matches!(err, StoreError::LeaseHeld { ref owner, .. } if owner == "b"),
        "{err}"
    );
}

async fn released_leases_are_free(store: impl MetadataStore) {
    store.create_run("r1", &two_task_dag("one")).await.unwrap();
    store.acquire_lease("r1", "a", LONG).await.unwrap();
    // Releasing someone else's lease does nothing.
    store.release_lease("r1", "b").await.unwrap();
    assert!(matches!(
        store.acquire_lease("r1", "b", LONG).await,
        Err(StoreError::LeaseHeld { .. })
    ));
    store.release_lease("r1", "a").await.unwrap();
    assert_eq!(
        store.acquire_lease("r1", "b", LONG).await.unwrap().owner,
        "b"
    );
    // Releasing an unleased or already-released run is fine too.
    store.release_lease("r1", "b").await.unwrap();
    store.release_lease("r1", "b").await.unwrap();
}

async fn leases_need_a_known_run(store: impl MetadataStore) {
    let err = store.acquire_lease("nope", "a", LONG).await.unwrap_err();
    assert!(
        matches!(err, StoreError::UnknownRun(ref id) if id == "nope"),
        "{err}"
    );
}

async fn fencing_tokens_increase_on_takeover_only(store: impl MetadataStore) {
    store.create_run("r1", &two_task_dag("one")).await.unwrap();
    let a = store.acquire_lease("r1", "a", LONG).await.unwrap();
    let renewed = store.acquire_lease("r1", "a", LONG).await.unwrap();
    assert_eq!(renewed.token, a.token, "renewal keeps the token");
    store.release_lease("r1", "a").await.unwrap();
    let b = store.acquire_lease("r1", "b", LONG).await.unwrap();
    assert!(
        b.token > a.token,
        "takeover after release: {} vs {}",
        b.token,
        a.token
    );

    store.create_run("r2", &two_task_dag("one")).await.unwrap();
    let x = store
        .acquire_lease("r2", "x", Duration::from_millis(200))
        .await
        .unwrap();
    std::thread::sleep(Duration::from_millis(400));
    let y = store.acquire_lease("r2", "y", LONG).await.unwrap();
    assert!(
        y.token > x.token,
        "takeover after expiry: {} vs {}",
        y.token,
        x.token
    );
}

async fn fenced_writes_need_the_current_lease(store: impl MetadataStore) {
    store.create_run("r1", &two_task_dag("one")).await.unwrap();
    let a = store
        .acquire_lease("r1", "a", Duration::from_millis(200))
        .await
        .unwrap();
    store
        .commit_batch_fenced(
            "r1",
            Some(&a.fence()),
            vec![(TaskState::Pending, with_state("a", TaskState::Queued, 0))],
        )
        .await
        .unwrap();
    // Expired but not taken over: the holder may still write.
    std::thread::sleep(Duration::from_millis(400));
    store
        .commit_batch_fenced(
            "r1",
            Some(&a.fence()),
            vec![(TaskState::Queued, with_state("a", TaskState::Running, 1))],
        )
        .await
        .unwrap();

    // Taken over: the old holder's writes are rejected and change nothing,
    // even though the task is still in the state it expects.
    let b = store.acquire_lease("r1", "b", LONG).await.unwrap();
    let err = store
        .commit_batch_fenced(
            "r1",
            Some(&a.fence()),
            vec![(TaskState::Running, with_state("a", TaskState::Success, 1))],
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, StoreError::StaleLease { ref owner, token, .. } if owner == "a" && token == a.token),
        "{err}"
    );
    let err = store
        .set_run_state_fenced("r1", Some(&a.fence()), RunState::Success)
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::StaleLease { .. }), "{err}");
    assert_eq!(
        store.task_instances("r1").await.unwrap()["a"].state,
        TaskState::Running
    );
    assert_eq!(
        store.get_run("r1").await.unwrap().unwrap().state,
        RunState::Running
    );

    // The new holder writes normally.
    store
        .commit_batch_fenced(
            "r1",
            Some(&b.fence()),
            vec![(TaskState::Running, with_state("a", TaskState::Success, 1))],
        )
        .await
        .unwrap();
    store
        .set_run_state_fenced("r1", Some(&b.fence()), RunState::Success)
        .await
        .unwrap();

    // A released lease fences out its last holder too, and a run that was
    // never leased accepts no fenced writes.
    store.create_run("r2", &two_task_dag("one")).await.unwrap();
    let c = store.acquire_lease("r2", "c", LONG).await.unwrap();
    store.release_lease("r2", "c").await.unwrap();
    let pending_to_queued = || vec![(TaskState::Pending, with_state("a", TaskState::Queued, 0))];
    assert!(matches!(
        store
            .commit_batch_fenced("r2", Some(&c.fence()), pending_to_queued())
            .await,
        Err(StoreError::StaleLease { .. })
    ));
    store.create_run("r3", &two_task_dag("one")).await.unwrap();
    let never = Fence {
        owner: "z".into(),
        token: 0,
    };
    assert!(matches!(
        store
            .commit_batch_fenced("r3", Some(&never), pending_to_queued())
            .await,
        Err(StoreError::StaleLease { .. })
    ));
}

async fn records_logical_time(store: impl MetadataStore) {
    let manual = store
        .create_run("manual", &two_task_dag("one"))
        .await
        .unwrap();
    assert_eq!(
        manual.logical_time, manual.created_at,
        "manual runs are for 'now'"
    );

    let tick: chrono::DateTime<chrono::Utc> = "2026-09-24T12:00:00Z".parse().unwrap();
    let scheduled = store
        .create_run_with(NewRun::new("scheduled", &two_task_dag("one")).at(tick))
        .await
        .unwrap();
    assert_eq!(scheduled.logical_time, tick);
    assert_ne!(scheduled.created_at, tick);

    // Every read path returns it.
    assert_eq!(
        store
            .get_run("scheduled")
            .await
            .unwrap()
            .unwrap()
            .logical_time,
        tick
    );
    let listed = store.list_runs().await.unwrap();
    assert_eq!(
        listed
            .iter()
            .find(|r| r.run_id == "scheduled")
            .unwrap()
            .logical_time,
        tick
    );
    let active = store.active_runs().await.unwrap();
    assert_eq!(
        active
            .iter()
            .find(|r| r.run_id == "scheduled")
            .unwrap()
            .logical_time,
        tick
    );
    let done = store
        .set_run_state("scheduled", RunState::Success)
        .await
        .unwrap();
    assert_eq!(done.logical_time, tick);
}

async fn registers_dags(store: impl MetadataStore) {
    assert!(store.list_dags().await.unwrap().is_empty());
    assert_eq!(store.get_dag("b").await.unwrap(), None);

    let before = chrono::Utc::now() - chrono::Duration::seconds(1);
    let b = store
        .register_dag(&dag_with_max_active_runs("b", 3), "sched-1")
        .await
        .unwrap();
    assert_eq!(b.name, "b");
    assert_eq!(b.dag_hash, dag_hash(&dag_with_max_active_runs("b", 3)));
    assert!(!b.paused);
    assert_eq!(b.max_active_runs, 3);
    assert_eq!(b.registered_by, "sched-1");
    assert!(b.registered_at >= before && b.last_seen_at >= b.registered_at);
    // The snapshot is stored, so runs can be created from the registry alone.
    assert_eq!(
        store.dag_snapshot(&b.dag_hash).await.unwrap(),
        Some(dag_with_max_active_runs("b", 3))
    );

    store
        .register_dag(&two_task_dag("a"), "sched-1")
        .await
        .unwrap();
    assert_eq!(store.get_dag("b").await.unwrap(), Some(b));
    let names: Vec<_> = store
        .list_dags()
        .await
        .unwrap()
        .into_iter()
        .map(|d: DagRecord| d.name)
        .collect();
    assert_eq!(names, ["a", "b"], "sorted by name");
}

async fn reregistering_updates_the_current_version(store: impl MetadataStore) {
    let first = store.register_dag(&two_task_dag("d"), "s1").await.unwrap();
    std::thread::sleep(Duration::from_millis(5));

    // Same definition: only the heartbeat moves.
    let again = store.register_dag(&two_task_dag("d"), "s2").await.unwrap();
    assert_eq!(again.dag_hash, first.dag_hash);
    assert_eq!(again.registered_at, first.registered_at);
    assert!(again.last_seen_at > first.last_seen_at);
    assert_eq!(again.registered_by, "s2");

    // A new definition becomes current.
    std::thread::sleep(Duration::from_millis(5));
    let changed = dag_with_max_active_runs("d", 2);
    let new = store.register_dag(&changed, "s1").await.unwrap();
    assert_eq!(new.dag_hash, dag_hash(&changed));
    assert_eq!(new.max_active_runs, 2);
    assert!(new.registered_at > first.registered_at);
    assert_eq!(store.get_dag("d").await.unwrap(), Some(new));
    // Old snapshots stay, for the runs that use them.
    assert!(store.dag_snapshot(&first.dag_hash).await.unwrap().is_some());
}

async fn keeps_a_history_of_versions(store: impl MetadataStore) {
    assert_eq!(store.dag_versions("v", 10).await.unwrap(), vec![]);
    let a = two_task_dag("v");
    let b = dag_with_max_active_runs("v", 2);
    store.register_dag(&a, "s1").await.unwrap();
    std::thread::sleep(Duration::from_millis(5));
    // The same definition again is no new version.
    store.register_dag(&a, "s2").await.unwrap();
    store.register_dag(&b, "alice").await.unwrap();
    std::thread::sleep(Duration::from_millis(5));
    // Going back to an earlier definition is a new version.
    let back = store.register_dag(&a, "bob").await.unwrap();

    let versions = store.dag_versions("v", 10).await.unwrap();
    let seen: Vec<(&str, &str)> = versions
        .iter()
        .map(|v| (v.dag_hash.as_str(), v.registered_by.as_str()))
        .collect();
    let (ha, hb) = (dag_hash(&a), dag_hash(&b));
    assert_eq!(
        seen,
        [
            (ha.as_str(), "bob"),
            (hb.as_str(), "alice"),
            (ha.as_str(), "s1")
        ],
        "newest first"
    );
    assert_eq!(versions[0].registered_at, back.registered_at);
    assert!(versions[0].registered_at > versions[1].registered_at);
    assert!(versions[1].registered_at > versions[2].registered_at);
    assert_eq!(store.dag_versions("v", 2).await.unwrap(), versions[..2]);
    // Each version's snapshot stays readable.
    for v in &versions {
        assert!(store.dag_snapshot(&v.dag_hash).await.unwrap().is_some());
    }
    // Other DAGs have their own history.
    store.register_dag(&two_task_dag("w"), "s1").await.unwrap();
    assert_eq!(store.dag_versions("w", 10).await.unwrap().len(), 1);
    assert_eq!(store.dag_versions("v", 10).await.unwrap().len(), 3);
}

async fn pausing_survives_reregistration(store: impl MetadataStore) {
    let err = store.set_dag_paused("nope", true).await.unwrap_err();
    assert!(
        matches!(err, StoreError::UnknownDag(ref n) if n == "nope"),
        "{err}"
    );

    store.register_dag(&two_task_dag("p"), "s").await.unwrap();
    let paused = store.set_dag_paused("p", true).await.unwrap();
    assert!(paused.paused);
    let re = store
        .register_dag(&dag_with_max_active_runs("p", 5), "s")
        .await
        .unwrap();
    assert!(re.paused, "re-registering must not unpause");
    assert!(!store.set_dag_paused("p", false).await.unwrap().paused);
    assert!(!store.get_dag("p").await.unwrap().unwrap().paused);
}

fn ids(runs: Vec<RunRecord>) -> Vec<String> {
    runs.into_iter().map(|r| r.run_id).collect()
}

/// Creates queued runs of `dag` with distinct creation times, oldest first.
async fn queue(store: &impl MetadataStore, dag: &DagSpec, run_ids: &[&str]) {
    for id in run_ids {
        let run = store
            .create_run_with(NewRun::new(id, dag).queued())
            .await
            .unwrap();
        assert_eq!(run.state, RunState::Queued);
        std::thread::sleep(Duration::from_millis(2));
    }
}

async fn records_how_runs_were_created(store: impl MetadataStore) {
    let manual = store.create_run("m", &two_task_dag("one")).await.unwrap();
    assert_eq!(manual.trigger, RunTrigger::Manual);
    assert_eq!(manual.partition, None);
    assert_eq!(manual.started_at, Some(manual.created_at));

    let tick: chrono::DateTime<chrono::Utc> = "2026-09-24T00:00:00Z".parse().unwrap();
    let sched = store
        .create_run_with(
            NewRun::new("s", &two_task_dag("one"))
                .at(tick)
                .trigger(RunTrigger::Schedule)
                .partition("2026-09-24")
                .queued(),
        )
        .await
        .unwrap();
    assert_eq!(sched.trigger, RunTrigger::Schedule);
    assert_eq!(sched.partition.as_deref(), Some("2026-09-24"));
    assert_eq!(sched.logical_time, tick);
    assert_eq!(sched.started_at, None);
    // Every read path returns the same record.
    assert_eq!(store.get_run("s").await.unwrap().as_ref(), Some(&sched));
    let listed = store.list_runs().await.unwrap();
    assert_eq!(listed.iter().find(|r| r.run_id == "s"), Some(&sched));
    let active = store.active_runs().await.unwrap();
    assert_eq!(active.iter().find(|r| r.run_id == "s"), Some(&sched));
}

async fn records_run_params(store: impl MetadataStore) {
    let yaml = "name: p\nparams:\n  days: { default: 7 }\n  mode: { default: a, allowed: [a, b] }\ntasks:\n  - { id: a, run: { type: empty } }\n";
    let dag = Dag::from_yaml_str(yaml, Path::new("/"), &RunnerRegistry::new())
        .expect("valid DAG")
        .spec()
        .clone();
    let given = BTreeMap::from([("mode".to_owned(), "b".to_owned())]);
    let run = store
        .create_run_with(NewRun::new("p1", &dag).params(given).queued())
        .await
        .unwrap();
    // Given values, and the defaults of the rest, as they were at creation.
    let expected = BTreeMap::from([
        ("days".to_owned(), "7".to_owned()),
        ("mode".to_owned(), "b".to_owned()),
    ]);
    assert_eq!(run.params, expected);
    assert_eq!(store.get_run("p1").await.unwrap().as_ref(), Some(&run));
    let listed = store.list_runs().await.unwrap();
    assert_eq!(listed.iter().find(|r| r.run_id == "p1"), Some(&run));
    let active = store.active_runs().await.unwrap();
    assert_eq!(active.iter().find(|r| r.run_id == "p1"), Some(&run));
    let failed = store.set_run_state("p1", RunState::Failed).await.unwrap();
    assert_eq!(failed.params, expected);

    let plain = store
        .create_run("p2", &two_task_dag("plain"))
        .await
        .unwrap();
    assert!(plain.params.is_empty());
    assert!(
        store
            .get_run("p2")
            .await
            .unwrap()
            .unwrap()
            .params
            .is_empty()
    );
}

fn backfill_record(id: &str, dag: &str, at: &str) -> BackfillRecord {
    BackfillRecord {
        id: id.into(),
        dag: dag.into(),
        from: Some("2026-09-01".into()),
        to: Some("2026-09-03".into()),
        missing_only: true,
        params: BTreeMap::from([("mode".to_owned(), "full".to_owned())]),
        by: "alice".into(),
        created_at: at.parse().unwrap(),
        queued: vec![format!("{dag}__2026-09-01__backfill-{id}")],
        skipped: vec![
            ("2026-09-02".into(), BackfillSkip::Active("busy".into())),
            ("2026-09-03".into(), BackfillSkip::Materialized),
        ],
    }
}

async fn records_backfills(store: impl MetadataStore) {
    let b1 = backfill_record("b1", "d", "2026-09-24T10:00:00Z");
    let b2 = backfill_record("b2", "d", "2026-09-24T11:00:00Z");
    let e1 = backfill_record("e1", "e", "2026-09-24T10:30:00Z");
    for b in [&b1, &b2, &e1] {
        store.record_backfill(b).await.unwrap();
    }
    assert_eq!(store.get_backfill("b1").await.unwrap(), Some(b1.clone()));
    assert_eq!(store.get_backfill("nope").await.unwrap(), None);
    // Newest first, of one DAG or all.
    assert_eq!(
        store.list_backfills(Some("d"), 10).await.unwrap(),
        [b2.clone(), b1.clone()]
    );
    assert_eq!(
        store.list_backfills(None, 10).await.unwrap(),
        [b2.clone(), e1.clone(), b1.clone()]
    );
    assert_eq!(
        store.list_backfills(None, 1).await.unwrap(),
        std::slice::from_ref(&b2)
    );
    assert!(
        store
            .list_backfills(Some("x"), 10)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(matches!(
        store.record_backfill(&b1).await,
        Err(StoreError::DuplicateBackfill(id)) if id == "b1"
    ));
}

pub(crate) fn issued(jti: &str, run: &str, task: &str, at: &str) -> crate::identity::IssuedToken {
    let at: chrono::DateTime<chrono::Utc> = at.parse().unwrap();
    crate::identity::IssuedToken {
        jti: jti.into(),
        run_id: run.into(),
        task_id: task.into(),
        try_number: 1,
        attempt: "sewers-0123456789abcdef".into(),
        subject: format!("dag:d:task:{task}"),
        audience: "sts.amazonaws.com".into(),
        kid: "k1".into(),
        issued_at: at,
        expires_at: at + chrono::Duration::minutes(15),
    }
}

async fn logs_issued_tokens(store: impl MetadataStore) {
    let dag = two_task_dag("d");
    store.create_run("r1", &dag).await.unwrap();
    store.create_run("r2", &dag).await.unwrap();
    assert!(store.issued_tokens("r1").await.unwrap().is_empty());
    let first = issued("j-b", "r1", "a", "2026-09-24T10:00:00Z");
    let mut same_time = issued("j-a", "r1", "b", "2026-09-24T10:00:00Z");
    same_time.audience = "vault".into();
    same_time.try_number = 2;
    let later = issued("j-c", "r1", "a", "2026-09-24T10:07:30Z");
    store
        .record_issued_tokens(&[later.clone(), first.clone()])
        .await
        .unwrap();
    store
        .record_issued_tokens(&[same_time.clone()])
        .await
        .unwrap();
    store
        .record_issued_tokens(&[issued("j-r2", "r2", "a", "2026-09-24T10:00:00Z")])
        .await
        .unwrap();
    // Logged again (a retried write), it's still one.
    let mut again = first.clone();
    again.audience = "changed".into();
    store.record_issued_tokens(&[again]).await.unwrap();
    store.record_issued_tokens(&[]).await.unwrap();
    assert_eq!(
        store.issued_tokens("r1").await.unwrap(),
        [same_time, first, later]
    );
    assert_eq!(store.issued_tokens("r2").await.unwrap().len(), 1);
    assert!(store.issued_tokens("nope").await.unwrap().is_empty());
}

async fn purges_archived_dags(store: impl MetadataStore) {
    let spec = |name: &str| {
        Dag::from_yaml_str(
            &format!(
                "name: {name}\ntasks:\n  - {{ id: a, outputs: [lake/gone], run: {{ type: empty }} }}\n"
            ),
            Path::new("/"),
            &RunnerRegistry::new(),
        )
        .expect("valid DAG")
        .spec()
        .clone()
    };
    let gone = spec("gone");
    let kept = two_task_dag("kept");
    store.register_dag(&gone, "t").await.unwrap();
    store.register_dag(&kept, "t").await.unwrap();
    // A finished run of each; `gone`'s wrote its asset.
    store.create_run("g1", &gone).await.unwrap();
    let mut a = TaskInstance::new("a");
    a.state = TaskState::Success;
    a.try_number = 1;
    store
        .commit_tasks(
            "g1",
            None,
            vec![(TaskState::Pending, a)],
            vec![crate::store::NewMaterialization {
                task_id: "a".into(),
                asset: "lake/gone".into(),
            }],
        )
        .await
        .unwrap();
    store.set_run_state("g1", RunState::Success).await.unwrap();
    store.create_run("k1", &kept).await.unwrap();
    store.set_run_state("k1", RunState::Success).await.unwrap();
    store
        .record_issued_tokens(&[
            issued("tg", "g1", "a", "2026-09-24T10:00:00Z"),
            issued("tk", "k1", "a", "2026-09-24T10:00:00Z"),
        ])
        .await
        .unwrap();
    store
        .record_backfill(&backfill_record("bg", "gone", "2026-09-24T10:00:00Z"))
        .await
        .unwrap();
    store
        .record_backfill(&backfill_record("bk", "kept", "2026-09-24T10:00:00Z"))
        .await
        .unwrap();

    // Only archived DAGs, and only once nothing of theirs runs.
    assert!(matches!(
        store.purge_dag("gone").await,
        Err(StoreError::NotArchived(d)) if d == "gone"
    ));
    store.set_dag_archived("gone", true).await.unwrap();
    store.create_run("g2", &gone).await.unwrap();
    assert!(matches!(
        store.purge_dag("gone").await,
        Err(StoreError::RunActive(r)) if r == "g2"
    ));
    store.set_run_state("g2", RunState::Failed).await.unwrap();
    assert!(matches!(
        store.purge_dag("nope").await,
        Err(StoreError::UnknownDag(d)) if d == "nope"
    ));

    let head = store.change_head().await.unwrap();
    let report = store.purge_dag("gone").await.unwrap();
    assert_eq!(
        report,
        crate::store::PurgeReport {
            runs: 2,
            versions: 1,
            backfills: 1,
            materializations: 1,
            assets: vec!["lake/gone".into()],
        }
    );
    assert_eq!(store.get_dag("gone").await.unwrap(), None);
    assert!(store.dag_versions("gone", 10).await.unwrap().is_empty());
    assert_eq!(store.get_run("g1").await.unwrap(), None);
    assert_eq!(store.get_run("g2").await.unwrap(), None);
    assert_eq!(ids(store.list_runs().await.unwrap()), ["k1"]);
    assert!(
        store
            .task_instances_for(&["g1".into()])
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(store.get_backfill("bg").await.unwrap(), None);
    assert!(store.get_backfill("bk").await.unwrap().is_some());
    assert!(store.issued_tokens("g1").await.unwrap().is_empty());
    assert_eq!(store.issued_tokens("k1").await.unwrap().len(), 1);
    assert!(
        store
            .materializations(crate::store::MaterializationQuery::asset("lake/gone"))
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .assets(&["lake/gone".into()])
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        kinds(&all_changes(&store, head.as_ref()).await)
            .contains(&ChangeKind::DagPurged { dag: "gone".into() })
    );
    // Its asset is free for another DAG to write, and the name to reuse.
    store.register_dag(&spec("heir"), "t").await.unwrap();
    store
        .register_dag(&two_task_dag("gone"), "t")
        .await
        .unwrap();
    assert_eq!(store.dag_versions("gone", 10).await.unwrap().len(), 1);
}

async fn finds_the_runs_of_a_backfill(store: impl MetadataStore) {
    let dag = two_task_dag("d");
    for (run, id) in [("r1", "bf1"), ("r2", "bf2"), ("r3", "bf1")] {
        store
            .create_run_with(
                NewRun::new(run, &dag)
                    .trigger(RunTrigger::Backfill { id: id.into() })
                    .queued(),
            )
            .await
            .unwrap();
        std::thread::sleep(Duration::from_millis(2));
    }
    store.create_run("m", &dag).await.unwrap();
    let page = store
        .query_runs(RunQuery {
            backfill: Some("bf1".into()),
            limit: 10,
            ..RunQuery::default()
        })
        .await
        .unwrap();
    assert_eq!(ids(page.runs), ["r3", "r1"]);
}

async fn queued_runs_are_active_but_not_started(store: impl MetadataStore) {
    let dag = two_task_dag("q");
    queue(&store, &dag, &["q1"]).await;
    assert_eq!(ids(store.active_runs().await.unwrap()), ["q1"]);
    let tis = store.task_instances("q1").await.unwrap();
    assert!(tis.values().all(|ti| ti.state == TaskState::Pending));
    // A queued run can be cancelled (failed) without ever starting.
    let failed = store.set_run_state("q1", RunState::Failed).await.unwrap();
    assert!(failed.ended_at.is_some());
    assert!(store.active_runs().await.unwrap().is_empty());
}

async fn starts_queued_runs_up_to_max_active_runs(store: impl MetadataStore) {
    let dag = dag_with_max_active_runs("lim", 2);
    store.register_dag(&dag, "s").await.unwrap();
    queue(&store, &dag, &["r3", "r1", "r2"]).await;
    // Another DAG's queue is separate.
    let other = two_task_dag("other");
    store.register_dag(&other, "s").await.unwrap();
    queue(&store, &other, &["o1"]).await;

    let before = chrono::Utc::now() - chrono::Duration::seconds(1);
    let started = store.start_queued_runs("lim").await.unwrap();
    assert_eq!(ids(started.clone()), ["r3", "r1"], "oldest first, up to 2");
    for run in &started {
        assert_eq!(run.state, RunState::Running);
        assert!(run.started_at.is_some_and(|t| t >= before), "{run:?}");
        assert_eq!(
            store.get_run(&run.run_id).await.unwrap().as_ref(),
            Some(run)
        );
    }
    assert!(store.start_queued_runs("lim").await.unwrap().is_empty());
    assert_eq!(
        store.get_run("r2").await.unwrap().unwrap().state,
        RunState::Queued
    );

    // A finished run frees a slot.
    store.set_run_state("r3", RunState::Success).await.unwrap();
    assert_eq!(ids(store.start_queued_runs("lim").await.unwrap()), ["r2"]);
    assert!(store.start_queued_runs("lim").await.unwrap().is_empty());
    assert_eq!(ids(store.start_queued_runs("other").await.unwrap()), ["o1"]);
}

async fn manual_runs_count_toward_max_active_runs(store: impl MetadataStore) {
    let dag = two_task_dag("m");
    store.register_dag(&dag, "s").await.unwrap();
    store.create_run("manual", &dag).await.unwrap();
    queue(&store, &dag, &["q"]).await;
    assert!(store.start_queued_runs("m").await.unwrap().is_empty());
    store
        .set_run_state("manual", RunState::Failed)
        .await
        .unwrap();
    assert_eq!(ids(store.start_queued_runs("m").await.unwrap()), ["q"]);
}

async fn paused_and_unknown_dags_start_nothing(store: impl MetadataStore) {
    let err = store.start_queued_runs("nope").await.unwrap_err();
    assert!(
        matches!(err, StoreError::UnknownDag(ref n) if n == "nope"),
        "{err}"
    );
    let dag = two_task_dag("p");
    store.register_dag(&dag, "s").await.unwrap();
    queue(&store, &dag, &["p1"]).await;
    store.set_dag_paused("p", true).await.unwrap();
    assert!(store.start_queued_runs("p").await.unwrap().is_empty());
    store.set_dag_paused("p", false).await.unwrap();
    assert_eq!(ids(store.start_queued_runs("p").await.unwrap()), ["p1"]);
}

async fn archives_and_restores_dags(store: impl MetadataStore) {
    let err = store.set_dag_archived("nope", true).await.unwrap_err();
    assert!(
        matches!(err, StoreError::UnknownDag(ref n) if n == "nope"),
        "{err}"
    );
    let dag = two_task_dag("x");
    let registered = store.register_dag(&dag, "s").await.unwrap();
    assert!(!registered.archived);
    queue(&store, &dag, &["x1"]).await;
    let head = store.change_head().await.unwrap();
    let archived = store.set_dag_archived("x", true).await.unwrap();
    assert!(archived.archived);
    assert_eq!(archived.dag_hash, registered.dag_hash);
    assert!(store.get_dag("x").await.unwrap().unwrap().archived);
    let changes = store.changes_since(head.as_ref(), 10).await.unwrap();
    assert_eq!(
        changes.last().unwrap().kind,
        ChangeKind::DagArchived {
            dag: "x".into(),
            archived: true
        }
    );
    // Still listed (callers filter), but its queued runs don't start.
    assert!(store.list_dags().await.unwrap()[0].archived);
    assert!(store.start_queued_runs("x").await.unwrap().is_empty());

    // Registering it again, even unchanged, brings it back, and says so.
    let head = store.change_head().await.unwrap();
    assert!(!store.register_dag(&dag, "s").await.unwrap().archived);
    let changes = store.changes_since(head.as_ref(), 10).await.unwrap();
    let kinds: Vec<_> = changes.into_iter().map(|c| c.kind).collect();
    assert_eq!(
        kinds,
        [ChangeKind::DagArchived {
            dag: "x".into(),
            archived: false
        }]
    );
    assert_eq!(ids(store.start_queued_runs("x").await.unwrap()), ["x1"]);
    store.set_dag_archived("x", true).await.unwrap();
    assert!(!store.set_dag_archived("x", false).await.unwrap().archived);
    // The version history isn't touched by either.
    assert_eq!(store.dag_versions("x", 10).await.unwrap().len(), 1);
}

/// Pages through `query` with `limit`, returning each page's run ids.
async fn pages(store: &impl MetadataStore, mut query: RunQuery) -> Vec<Vec<String>> {
    let mut out = Vec::new();
    loop {
        let page = store.query_runs(query.clone()).await.unwrap();
        out.push(ids(page.runs));
        match page.next {
            Some(cursor) => query.after = Some(cursor),
            None => return out,
        }
        assert!(out.len() < 100, "pagination does not terminate");
    }
}

async fn queries_runs_newest_first_in_pages(store: impl MetadataStore) {
    for id in ["r1", "r2", "r3", "r4", "r5"] {
        store.create_run(id, &two_task_dag("one")).await.unwrap();
        std::thread::sleep(Duration::from_millis(2));
    }
    let all = RunQuery {
        limit: 2,
        ..RunQuery::default()
    };
    assert_eq!(
        pages(&store, all.clone()).await,
        [vec!["r5", "r4"], vec!["r3", "r2"], vec!["r1"]]
    );
    // An exact multiple of the limit ends without an empty page.
    let four = RunQuery {
        limit: 5,
        ..RunQuery::default()
    };
    assert_eq!(
        pages(&store, four).await,
        [vec!["r5", "r4", "r3", "r2", "r1"]]
    );
    // Runs created after a cursor was issued don't disturb later pages.
    let first = store.query_runs(all.clone()).await.unwrap();
    store.create_run("r6", &two_task_dag("one")).await.unwrap();
    let second = store
        .query_runs(RunQuery {
            after: first.next,
            ..all
        })
        .await
        .unwrap();
    assert_eq!(ids(second.runs), ["r3", "r2"]);
    // Records are complete.
    let one = store
        .query_runs(RunQuery {
            limit: 1,
            ..RunQuery::default()
        })
        .await
        .unwrap();
    assert_eq!(one.runs, [store.get_run("r6").await.unwrap().unwrap()]);
}

async fn filters_run_queries(store: impl MetadataStore) {
    let (a, b) = (two_task_dag("a"), two_task_dag("b"));
    store.create_run("a1", &a).await.unwrap();
    std::thread::sleep(Duration::from_millis(2));
    store
        .create_run_with(NewRun::new("b1", &b).partition("eu").queued())
        .await
        .unwrap();
    std::thread::sleep(Duration::from_millis(2));
    store
        .create_run_with(NewRun::new("a2", &a).partition("eu"))
        .await
        .unwrap();
    std::thread::sleep(Duration::from_millis(2));
    store.create_run("a3", &a).await.unwrap();
    store.set_run_state("a3", RunState::Failed).await.unwrap();
    store.set_run_state("a1", RunState::Success).await.unwrap();

    let q = |f: fn(&mut RunQuery)| {
        let mut query = RunQuery {
            limit: 10,
            ..RunQuery::default()
        };
        f(&mut query);
        query
    };
    let run_ids = async |query| ids(store.query_runs(query).await.unwrap().runs);
    assert_eq!(
        run_ids(q(|q| q.dag = Some("a".into()))).await,
        ["a3", "a2", "a1"]
    );
    assert_eq!(
        run_ids(q(|q| q.states = vec![RunState::Queued, RunState::Running])).await,
        ["a2", "b1"]
    );
    assert_eq!(
        run_ids(q(|q| q.states = vec![RunState::Failed])).await,
        ["a3"]
    );
    assert_eq!(
        run_ids(q(|q| q.partition = Some("eu".into()))).await,
        ["a2", "b1"]
    );
    assert_eq!(
        run_ids(q(|q| {
            q.dag = Some("a".into());
            q.partition = Some("eu".into());
        }))
        .await,
        ["a2"]
    );
    assert!(run_ids(q(|q| q.dag = Some("nope".into()))).await.is_empty());
    // By the kind of a task's failure: a3's `b` was a user error, a1's `a`
    // an outage it recovered from (the kind stays until cleared).
    let failed = |task: &str, kind| {
        let mut ti = with_state(task, TaskState::Failed, 1);
        ti.failure = Some(kind);
        (TaskState::Pending, ti)
    };
    use crate::runner::FailureKind::{External, Timeout, User};
    store
        .commit_batch("a3", vec![failed("b", User)])
        .await
        .unwrap();
    store
        .commit_batch("a1", vec![failed("a", External)])
        .await
        .unwrap();
    assert_eq!(run_ids(q(|q| q.failure = Some(User))).await, ["a3"]);
    assert_eq!(run_ids(q(|q| q.failure = Some(External))).await, ["a1"]);
    assert!(run_ids(q(|q| q.failure = Some(Timeout))).await.is_empty());
    assert!(
        run_ids(q(|q| {
            q.failure = Some(User);
            q.dag = Some("b".into());
        }))
        .await
        .is_empty()
    );
    // Paging within a filter.
    let mut first = q(|q| q.dag = Some("a".into()));
    first.limit = 2;
    assert_eq!(pages(&store, first).await, [vec!["a3", "a2"], vec!["a1"]]);
    let none = store
        .query_runs(RunQuery {
            limit: 0,
            ..RunQuery::default()
        })
        .await
        .unwrap();
    assert!(none.runs.is_empty() && none.next.is_none());
}

async fn reads_task_instances_of_many_runs(store: impl MetadataStore) {
    store.create_run("r1", &two_task_dag("one")).await.unwrap();
    store.create_run("r10", &two_task_dag("ten")).await.unwrap();
    store.create_run("r2", &two_task_dag("two")).await.unwrap();
    store
        .commit_batch(
            "r10",
            vec![(TaskState::Pending, with_state("a", TaskState::Queued, 0))],
        )
        .await
        .unwrap();
    let wanted = ["r1".to_owned(), "r10".to_owned(), "nope".to_owned()];
    let got = store.task_instances_for(&wanted).await.unwrap();
    assert_eq!(got.keys().collect::<Vec<_>>(), ["r1", "r10"]);
    assert_eq!(got["r1"], store.task_instances("r1").await.unwrap());
    assert_eq!(got["r10"]["a"].state, TaskState::Queued);
    assert!(store.task_instances_for(&[]).await.unwrap().is_empty());
}

async fn all_changes(store: &impl MetadataStore, after: Option<&ChangeCursor>) -> Vec<Change> {
    store.changes_since(after, 1000).await.unwrap()
}

fn kinds(changes: &[Change]) -> Vec<ChangeKind> {
    changes.iter().map(|c| c.kind.clone()).collect()
}

async fn records_changes_in_order(store: impl MetadataStore) {
    assert!(all_changes(&store, None).await.is_empty());
    assert_eq!(store.change_head().await.unwrap(), None);

    let dag = two_task_dag("d");
    let hash = dag_hash(&dag);
    let before = chrono::Utc::now() - chrono::Duration::seconds(1);
    store.register_dag(&dag, "s").await.unwrap();
    store.set_dag_paused("d", true).await.unwrap();
    store.create_run("r1", &dag).await.unwrap();
    store
        .commit_batch(
            "r1",
            vec![
                (TaskState::Pending, with_state("a", TaskState::Queued, 0)),
                (TaskState::Pending, with_state("b", TaskState::Skipped, 0)),
            ],
        )
        .await
        .unwrap();
    store.set_run_state("r1", RunState::Success).await.unwrap();

    let changes = all_changes(&store, None).await;
    let mut got = kinds(&changes);
    // The two task writes of one batch may come in either order.
    got[3..5].sort_by_key(|k| format!("{k:?}"));
    assert_eq!(
        got,
        [
            ChangeKind::DagRegistered {
                dag: "d".into(),
                dag_hash: hash
            },
            ChangeKind::DagPaused {
                dag: "d".into(),
                paused: true
            },
            ChangeKind::RunCreated {
                run_id: "r1".into(),
                dag: "d".into(),
                state: RunState::Running
            },
            ChangeKind::TaskState {
                run_id: "r1".into(),
                dag: "d".into(),
                task_id: "a".into(),
                state: TaskState::Queued,
                try_number: 0
            },
            ChangeKind::TaskState {
                run_id: "r1".into(),
                dag: "d".into(),
                task_id: "b".into(),
                state: TaskState::Skipped,
                try_number: 0
            },
            ChangeKind::RunState {
                run_id: "r1".into(),
                dag: "d".into(),
                state: RunState::Success
            },
        ]
    );
    for pair in changes.windows(2) {
        assert!(pair[0].cursor < pair[1].cursor, "{pair:?}");
    }
    assert!(changes.iter().all(|c| c.at >= before));
    assert_eq!(
        store.change_head().await.unwrap().as_ref(),
        Some(&changes[5].cursor)
    );
}

async fn pages_through_changes(store: impl MetadataStore) {
    for i in 0..5 {
        store
            .create_run(&format!("r{i}"), &two_task_dag("d"))
            .await
            .unwrap();
    }
    let first = store.changes_since(None, 2).await.unwrap();
    assert_eq!(first.len(), 2);
    let rest = all_changes(&store, Some(&first[1].cursor)).await;
    let runs: Vec<_> = first
        .iter()
        .chain(&rest)
        .map(|c| match &c.kind {
            ChangeKind::RunCreated { run_id, .. } => run_id.clone(),
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(runs, ["r0", "r1", "r2", "r3", "r4"]);
    let head = store.change_head().await.unwrap();
    assert!(all_changes(&store, head.as_ref()).await.is_empty());
}

async fn rejected_writes_record_no_changes(store: impl MetadataStore) {
    let dag = two_task_dag("d");
    store.create_run("r1", &dag).await.unwrap();
    let head = store.change_head().await.unwrap();

    assert!(store.create_run("r1", &dag).await.is_err());
    assert!(
        store
            .commit_batch(
                "r1",
                vec![
                    (TaskState::Pending, with_state("a", TaskState::Queued, 0)),
                    (TaskState::Queued, with_state("b", TaskState::Running, 1)),
                ],
            )
            .await
            .is_err()
    );
    let lease = store.acquire_lease("r1", "x", LONG).await.unwrap();
    store.release_lease("r1", "x").await.unwrap();
    assert!(
        store
            .set_run_state_fenced("r1", Some(&lease.fence()), RunState::Failed)
            .await
            .is_err()
    );
    assert!(store.set_dag_paused("nope", true).await.is_err());
    assert!(all_changes(&store, head.as_ref()).await.is_empty());
    assert_eq!(store.change_head().await.unwrap(), head);
}

async fn records_registrations_only_when_the_definition_changes(store: impl MetadataStore) {
    store.register_dag(&two_task_dag("d"), "s").await.unwrap();
    let head = store.change_head().await.unwrap();
    // Heartbeats don't flood the feed.
    store.register_dag(&two_task_dag("d"), "s").await.unwrap();
    assert!(all_changes(&store, head.as_ref()).await.is_empty());
    let changed = dag_with_max_active_runs("d", 3);
    store.register_dag(&changed, "s").await.unwrap();
    assert_eq!(
        kinds(&all_changes(&store, head.as_ref()).await),
        [ChangeKind::DagRegistered {
            dag: "d".into(),
            dag_hash: dag_hash(&changed)
        }]
    );
}

async fn records_promotions(store: impl MetadataStore) {
    let dag = two_task_dag("d");
    store.register_dag(&dag, "s").await.unwrap();
    store
        .create_run_with(NewRun::new("q", &dag).queued())
        .await
        .unwrap();
    let head = store.change_head().await.unwrap();
    store.start_queued_runs("d").await.unwrap();
    assert_eq!(
        kinds(&all_changes(&store, head.as_ref()).await),
        [ChangeKind::RunState {
            run_id: "q".into(),
            dag: "d".into(),
            state: RunState::Running
        }]
    );
    // Nothing to start: nothing recorded.
    let head = store.change_head().await.unwrap();
    store.start_queued_runs("d").await.unwrap();
    assert!(all_changes(&store, head.as_ref()).await.is_empty());
}

async fn waiting_returns_at_once_when_changes_are_there(store: impl MetadataStore) {
    store.create_run("r1", &two_task_dag("d")).await.unwrap();
    // Changes exist after "the beginning" and after an older cursor.
    store.wait_for_changes(None).await.unwrap();
    let first = store.change_head().await.unwrap().unwrap();
    store.create_run("r2", &two_task_dag("d")).await.unwrap();
    store.wait_for_changes(Some(&first)).await.unwrap();
}

async fn claims_each_notification_once(store: impl MetadataStore) {
    assert!(store.claim_notification("slack:42").await.unwrap());
    assert!(!store.claim_notification("slack:42").await.unwrap());
    assert!(store.claim_notification("email:42").await.unwrap());
    std::thread::sleep(Duration::from_millis(20));
    let cutoff = chrono::Utc::now();
    std::thread::sleep(Duration::from_millis(20));
    assert!(store.claim_notification("slack:43").await.unwrap());
    // Claims older than the feed's changes are no longer needed.
    assert_eq!(store.prune_notification_claims(cutoff).await.unwrap(), 2);
    assert!(!store.claim_notification("slack:43").await.unwrap());
    assert!(store.claim_notification("slack:42").await.unwrap());
}

async fn prunes_old_changes(store: impl MetadataStore) {
    store.create_run("old", &two_task_dag("d")).await.unwrap();
    std::thread::sleep(Duration::from_millis(20));
    let cutoff = chrono::Utc::now();
    std::thread::sleep(Duration::from_millis(20));
    store.create_run("new", &two_task_dag("d")).await.unwrap();
    assert_eq!(store.prune_changes(cutoff).await.unwrap(), 1);
    let left = all_changes(&store, None).await;
    assert_eq!(left.len(), 1);
    assert!(
        matches!(&left[0].kind, ChangeKind::RunCreated { run_id, .. } if run_id == "new"),
        "{left:?}"
    );
}

async fn pruning_keeps_the_newest_change(store: impl MetadataStore) {
    store.create_run("r1", &two_task_dag("d")).await.unwrap();
    store.create_run("r2", &two_task_dag("d")).await.unwrap();
    let head = store.change_head().await.unwrap().expect("a head");
    // Everything is old: all but the newest go, so the head stays where
    // followers are.
    let later = chrono::Utc::now() + chrono::TimeDelta::hours(1);
    assert_eq!(store.prune_changes(later).await.unwrap(), 1);
    assert_eq!(store.change_head().await.unwrap(), Some(head));
    assert_eq!(store.prune_changes(later).await.unwrap(), 0);
    // Nothing new: waiting for news waits.
    let waited = tokio_free_timeout(store.wait_for_changes(Some(&head))).await;
    assert!(waited.is_none(), "woke without a change");
    // And the next change comes after it.
    store.create_run("r3", &two_task_dag("d")).await.unwrap();
    let news = all_changes(&store, Some(&head)).await;
    assert_eq!(news.len(), 1, "{news:?}");
    assert!(news[0].cursor > head);
}

/// `fut`'s output, or `None` if it takes more than 200ms (without an
/// async runtime of its own: a thread tells it the time is up).
async fn tokio_free_timeout<F: std::future::Future>(fut: F) -> Option<F::Output> {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::task::{Poll, Waker};

    type Alarm = Arc<(AtomicBool, Mutex<Option<Waker>>)>;
    let alarm: Alarm = Arc::default();
    let ringer = alarm.clone();
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(200));
        ringer.0.store(true, Ordering::SeqCst);
        if let Some(w) = ringer.1.lock().unwrap().take() {
            w.wake();
        }
    });
    let mut fut = std::pin::pin!(fut);
    std::future::poll_fn(move |cx| {
        if let Poll::Ready(out) = fut.as_mut().poll(cx) {
            return Poll::Ready(Some(out));
        }
        *alarm.1.lock().unwrap() = Some(cx.waker().clone());
        if alarm.0.load(Ordering::SeqCst) {
            return Poll::Ready(None);
        }
        Poll::Pending
    })
    .await
}

async fn materialization_ids_are_never_reused(store: impl MetadataStore) {
    let spec = |name: &str, asset: &str| {
        Dag::from_yaml_str(
            &format!(
                "name: {name}\ntasks:\n  - {{ id: a, outputs: [{asset}], run: {{ type: empty }} }}\n"
            ),
            Path::new("/"),
            &RunnerRegistry::new(),
        )
        .expect("valid DAG")
        .spec()
        .clone()
    };
    let materialize = async |run: &str, dag: &crate::DagSpec| {
        store.register_dag(dag, "t").await.unwrap();
        store.create_run(run, dag).await.unwrap();
        let mut a = TaskInstance::new("a");
        a.state = TaskState::Success;
        a.try_number = 1;
        let asset = dag.tasks[0].outputs[0].key.clone();
        store
            .commit_tasks(
                run,
                None,
                vec![(TaskState::Pending, a)],
                vec![crate::store::NewMaterialization {
                    task_id: "a".into(),
                    asset: asset.clone(),
                }],
            )
            .await
            .unwrap();
        store.set_run_state(run, RunState::Success).await.unwrap();
        store
            .materializations(crate::store::MaterializationQuery::asset(&asset))
            .await
            .unwrap()[0]
            .id
    };
    let first = materialize("g1", &spec("gone", "lake/gone")).await;
    // The newest materialization goes with its DAG...
    store.set_dag_archived("gone", true).await.unwrap();
    store.purge_dag("gone").await.unwrap();
    // ...but its id isn't handed out again: consumers remember it.
    let next = materialize("h1", &spec("heir", "lake/heir")).await;
    assert!(next > first, "{next} after {first}");
}

/// A finished two-task run: `a` succeeded on its second try, `b` failed.
async fn finished_run(store: &impl MetadataStore, run_id: &str) {
    store.create_run(run_id, &two_task_dag("d")).await.unwrap();
    let mut a = with_state("a", TaskState::Success, 2);
    a.started_at = Some(chrono::Utc::now());
    a.ended_at = Some(chrono::Utc::now());
    let mut b = with_state("b", TaskState::Failed, 1);
    b.ended_at = Some(chrono::Utc::now());
    b.last_error = Some("boom".into());
    b.failure = Some(crate::runner::FailureKind::External);
    b.dispatched_with = Some(serde_json::json!({ "type": "process", "command": ["false"] }));
    store
        .commit_batch(
            run_id,
            vec![(TaskState::Pending, a), (TaskState::Pending, b)],
        )
        .await
        .unwrap();
    store.set_run_state(run_id, RunState::Failed).await.unwrap();
}

async fn clears_tasks_of_finished_runs(store: impl MetadataStore) {
    finished_run(&store, "r1").await;
    let before = store.task_instances("r1").await.unwrap();
    assert_eq!(
        before["b"].failure,
        Some(crate::runner::FailureKind::External),
        "the failure's kind is stored"
    );
    let head = store.change_head().await.unwrap();

    let run = store.clear_tasks("r1", &["b".to_owned()]).await.unwrap();
    assert_eq!(
        run.state,
        RunState::Queued,
        "waits for a slot like a new run"
    );
    assert_eq!((run.started_at, run.ended_at), (None, None));
    assert_eq!(store.get_run("r1").await.unwrap().as_ref(), Some(&run));
    assert_eq!(ids(store.active_runs().await.unwrap()), ["r1"]);

    let tis = store.task_instances("r1").await.unwrap();
    assert_eq!(tis["a"], before["a"], "untouched");
    let b = &tis["b"];
    assert_eq!(b.state, TaskState::Pending);
    assert_eq!(b.try_number, 1, "kept, so the next attempt is number 2");
    assert_eq!((b.ended_at, b.last_error.as_deref()), (None, None));
    assert_eq!(b.failure, None);
    assert_eq!(b.dispatched_with, None, "a cleared task has no attempt yet");

    let changes = kinds(&all_changes(&store, head.as_ref()).await);
    assert!(changes.contains(&ChangeKind::RunState {
        run_id: "r1".into(),
        dag: "d".into(),
        state: RunState::Queued
    }));
    assert!(changes.contains(&ChangeKind::TaskState {
        run_id: "r1".into(),
        dag: "d".into(),
        task_id: "b".into(),
        state: TaskState::Pending,
        try_number: 1
    }));
}

async fn refuses_to_clear_active_runs_or_unknown_tasks(store: impl MetadataStore) {
    store.create_run("live", &two_task_dag("d")).await.unwrap();
    let err = store
        .clear_tasks("live", &["a".to_owned()])
        .await
        .unwrap_err();
    assert!(
        matches!(err, StoreError::RunActive(ref r) if r == "live"),
        "{err}"
    );
    let err = store
        .clear_tasks("nope", &["a".to_owned()])
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::UnknownRun(_)), "{err}");

    finished_run(&store, "done").await;
    let head = store.change_head().await.unwrap();
    let err = store
        .clear_tasks("done", &["b".to_owned(), "zzz".to_owned()])
        .await
        .unwrap_err();
    assert!(
        matches!(err, StoreError::UnknownTask { ref task, .. } if task == "zzz"),
        "{err}"
    );
    // Nothing changed.
    assert_eq!(
        store.get_run("done").await.unwrap().unwrap().state,
        RunState::Failed
    );
    assert_eq!(
        store.task_instances("done").await.unwrap()["b"].state,
        TaskState::Failed
    );
    assert!(all_changes(&store, head.as_ref()).await.is_empty());
}

async fn marks_tasks_of_finished_runs(store: impl MetadataStore) {
    finished_run(&store, "r1").await;
    let run = store
        .mark_tasks("r1", &["b".to_owned()], TaskState::Success)
        .await
        .unwrap();
    assert_eq!(run.state, RunState::Success, "no failed task left");
    assert!(run.ended_at.is_some());
    let b = &store.task_instances("r1").await.unwrap()["b"];
    assert_eq!((b.state, b.try_number), (TaskState::Success, 1));

    let run = store
        .mark_tasks("r1", &["a".to_owned()], TaskState::Failed)
        .await
        .unwrap();
    assert_eq!(run.state, RunState::Failed);

    let err = store
        .mark_tasks("r1", &["a".to_owned()], TaskState::Running)
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::Invalid(_)), "{err}");
    store.create_run("live", &two_task_dag("d")).await.unwrap();
    let err = store
        .mark_tasks("live", &["a".to_owned()], TaskState::Success)
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::RunActive(_)), "{err}");
}

async fn keeps_clear_and_mark_commands(store: impl MetadataStore) {
    store.create_run("r1", &two_task_dag("d")).await.unwrap();
    let clear = store
        .push_command(
            "r1",
            RunCommand::Clear {
                tasks: vec!["a".into(), "b".into()],
            },
            "api",
        )
        .await
        .unwrap();
    let mark = store
        .push_command(
            "r1",
            RunCommand::Mark {
                tasks: vec!["b".into()],
                state: TaskState::Success,
            },
            "api",
        )
        .await
        .unwrap();
    assert_eq!(store.pending_commands("r1").await.unwrap(), [clear, mark]);
}

async fn queues_commands_for_active_runs(store: impl MetadataStore) {
    let dag = two_task_dag("d");
    store.create_run("r1", &dag).await.unwrap();
    store
        .create_run_with(NewRun::new("q", &dag).queued())
        .await
        .unwrap();
    let head = store.change_head().await.unwrap();

    let first = store
        .push_command(
            "r1",
            RunCommand::CancelTasks {
                tasks: vec!["a".into()],
            },
            "api",
        )
        .await
        .unwrap();
    let second = store
        .push_command("r1", RunCommand::Cancel, "cli")
        .await
        .unwrap();
    assert!(second.id > first.id);
    assert_eq!((first.run_id.as_str(), first.by.as_str()), ("r1", "api"));
    // Queued runs take commands too; they apply once the run starts.
    store
        .push_command("q", RunCommand::Cancel, "api")
        .await
        .unwrap();

    let pending = store.pending_commands("r1").await.unwrap();
    assert_eq!(pending, [first.clone(), second.clone()]);
    assert_eq!(store.pending_commands("q").await.unwrap().len(), 1);
    assert!(store.pending_commands("nope").await.unwrap().is_empty());
    assert!(
        kinds(&all_changes(&store, head.as_ref()).await).contains(&ChangeKind::Command {
            run_id: "r1".into(),
            dag: "d".into(),
            id: second.id
        })
    );

    store.set_run_state("r1", RunState::Failed).await.unwrap();
    let err = store
        .push_command("r1", RunCommand::Cancel, "api")
        .await
        .unwrap_err();
    assert!(
        matches!(err, StoreError::RunFinished(ref r) if r == "r1"),
        "{err}"
    );
    let err = store
        .push_command("nope", RunCommand::Cancel, "api")
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::UnknownRun(_)), "{err}");
}

async fn acknowledging_commands_needs_the_lease(store: impl MetadataStore) {
    store.create_run("r1", &two_task_dag("d")).await.unwrap();
    let a = store
        .push_command("r1", RunCommand::Cancel, "api")
        .await
        .unwrap();
    let b = store
        .push_command("r1", RunCommand::Cancel, "api")
        .await
        .unwrap();
    let lease = store.acquire_lease("r1", "x", LONG).await.unwrap();
    store
        .ack_commands("r1", Some(&lease.fence()), &[a.id])
        .await
        .unwrap();
    assert_eq!(
        store.pending_commands("r1").await.unwrap(),
        std::slice::from_ref(&b)
    );

    let stale = Fence {
        owner: "x".into(),
        token: lease.token + 1,
    };
    let err = store
        .ack_commands("r1", Some(&stale), &[b.id])
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::StaleLease { .. }), "{err}");
    assert_eq!(store.pending_commands("r1").await.unwrap(), [b]);
    // Acknowledging twice, or an unknown id, is harmless.
    store
        .ack_commands("r1", Some(&lease.fence()), &[a.id, 999])
        .await
        .unwrap();
}
