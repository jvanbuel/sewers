//! Conformance cases for pools: shared limits on running tasks, granted
//! by priority and then first come, first served.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use crate::dag::{Dag, DagSpec};
use crate::runner::{FailureKind, RunnerRegistry};
use crate::state::{RunState, TaskState};
use crate::store::{
    BreakerSettings, BreakerState, ChangeKind, MetadataStore, Pool, PoolStatus, SlotGrant,
    SlotRequest, StoreError, TaskInstance,
};

use super::{LONG, all_changes, kinds};

/// Runs every pool case, each against a fresh store from `fresh`.
pub async fn run_all<S, F, Fut>(mut fresh: F)
where
    S: MetadataStore,
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = S>,
{
    sets_lists_and_deletes_pools(fresh().await).await;
    grants_slots_up_to_the_pool_size(fresh().await).await;
    releases_slots_when_tasks_stop_running(fresh().await).await;
    higher_priority_goes_first_then_first_come(fresh().await).await;
    waiters_of_dead_schedulers_do_not_block(fresh().await).await;
    reports_unknown_pools(fresh().await).await;
    refuses_dags_naming_pools_that_dont_exist(fresh().await).await;
    claims_need_the_lease_and_queued_tasks(fresh().await).await;
    finished_runs_give_up_slots_and_places(fresh().await).await;
    breakers_trip_on_failures_of_what_the_pool_guards(fresh().await).await;
    timeouts_trip_a_breaker_only_across_dags(fresh().await).await;
    breakers_forget_failures_outside_their_window(fresh().await).await;
    after_the_cooldown_the_quickest_task_probes(fresh().await).await;
    a_failed_or_slow_probe_reopens_the_breaker_for_longer(fresh().await).await;
    pools_without_a_breaker_never_trip(fresh().await).await;
}

async fn refuses_dags_naming_pools_that_dont_exist(store: impl MetadataStore) {
    let dag = Dag::from_yaml_str(
        "name: d\ndefaults: { pool: warehouse }\ntasks:\n  - { id: a, run: { type: empty } }\n  - { id: b, pool: api, run: { type: empty } }\n",
        Path::new("/"),
        &RunnerRegistry::new(),
    )
    .expect("valid DAG")
    .spec()
    .clone();
    // The first missing pool, by name; nothing is registered.
    assert!(matches!(
        store.register_dag(&dag, "s").await,
        Err(StoreError::UnknownPool(ref p)) if p == "api"
    ));
    store.set_pool(&pool("api", 1)).await.unwrap();
    assert!(matches!(
        store.register_dag(&dag, "s").await,
        Err(StoreError::UnknownPool(ref p)) if p == "warehouse"
    ));
    assert!(store.get_dag("d").await.unwrap().is_none());
    store.set_pool(&pool("warehouse", 1)).await.unwrap();
    store.register_dag(&dag, "s").await.unwrap();
}

fn pool(name: &str, slots: u32) -> Pool {
    Pool {
        name: name.into(),
        slots,
        description: None,
        breaker: None,
    }
}

/// A DAG of `n` independent `empty` tasks `t0`, `t1`, ….
fn wide_dag(name: &str, n: usize) -> DagSpec {
    let mut yaml = format!("name: {name}\ntasks:\n");
    for i in 0..n {
        yaml += &format!("  - {{ id: t{i}, run: {{ type: empty }} }}\n");
    }
    Dag::from_yaml_str(&yaml, Path::new("/"), &RunnerRegistry::new())
        .expect("valid DAG")
        .spec()
        .clone()
}

fn with_state(task: &str, state: TaskState) -> TaskInstance {
    let mut ti = TaskInstance::new(task);
    ti.state = state;
    ti
}

/// A run of `n` tasks, all queued, leased by `run_id`'s own owner.
async fn queued_run(store: &impl MetadataStore, run_id: &str, n: usize) {
    queued_run_of(store, run_id, "d", n).await;
}

async fn queued_run_of(store: &impl MetadataStore, run_id: &str, dag: &str, n: usize) {
    store.create_run(run_id, &wide_dag(dag, n)).await.unwrap();
    store.acquire_lease(run_id, run_id, LONG).await.unwrap();
    let writes = (0..n)
        .map(|i| {
            (
                TaskState::Pending,
                with_state(&format!("t{i}"), TaskState::Queued),
            )
        })
        .collect();
    store.commit_batch(run_id, writes).await.unwrap();
}

fn ask(tasks: &[&str], pool: &str, priority: i32) -> Vec<SlotRequest> {
    tasks
        .iter()
        .map(|t| SlotRequest {
            task_id: (*t).to_owned(),
            pool: pool.to_owned(),
            priority,
            expected_secs: None,
        })
        .collect()
}

async fn claim(
    store: &impl MetadataStore,
    run_id: &str,
    requests: Vec<SlotRequest>,
) -> BTreeMap<String, SlotGrant> {
    store
        .claim_pool_slots(run_id, None, requests)
        .await
        .unwrap()
}

fn grants(pairs: &[(&str, SlotGrant)]) -> BTreeMap<String, SlotGrant> {
    pairs.iter().map(|(t, g)| ((*t).to_owned(), *g)).collect()
}

/// Moves a task on, as a scheduler's commit would.
async fn set(store: &impl MetadataStore, run_id: &str, task: &str, from: TaskState, to: TaskState) {
    store
        .commit_batch(run_id, vec![(from, with_state(task, to))])
        .await
        .unwrap();
}

async fn status(store: &impl MetadataStore, name: &str) -> PoolStatus {
    store
        .pools()
        .await
        .unwrap()
        .into_iter()
        .find(|p| p.pool.name == name)
        .unwrap_or_else(|| panic!("no pool {name}"))
}

async fn sets_lists_and_deletes_pools(store: impl MetadataStore) {
    let head = store.change_head().await.unwrap();
    store.set_pool(&pool("warehouse", 4)).await.unwrap();
    store
        .set_pool(&Pool {
            description: Some("the API everyone shares".into()),
            breaker: None,
            ..pool("api", 2)
        })
        .await
        .unwrap();
    // Setting again resizes.
    store.set_pool(&pool("warehouse", 10)).await.unwrap();
    let listed = store.pools().await.unwrap();
    assert_eq!(
        listed,
        [
            PoolStatus {
                pool: Pool {
                    description: Some("the API everyone shares".into()),
                    breaker: None,
                    ..pool("api", 2)
                },
                running: 0,
                waiting: 0,
                breaker: BreakerState::Closed,
            },
            PoolStatus {
                pool: pool("warehouse", 10),
                running: 0,
                waiting: 0,
                breaker: BreakerState::Closed,
            },
        ]
    );
    assert!(matches!(
        store.set_pool(&pool("no spaces", 1)).await,
        Err(StoreError::Invalid(_))
    ));
    // Breaker times beyond any calendar ("forever") are refused, not left
    // to overflow when the breaker trips.
    for too_long in [
        |b: &mut BreakerSettings| b.window_secs = 10_000_000_000_000,
        |b: &mut BreakerSettings| b.cooldown_secs = u64::MAX,
        |b: &mut BreakerSettings| b.probe_timeout_secs = 400 * 365 * 86_400,
    ] {
        let mut settings = BreakerSettings {
            failures: 1,
            window_secs: 60,
            cooldown_secs: 60,
            probe_timeout_secs: 60,
        };
        too_long(&mut settings);
        let mut p = pool("forever", 1);
        p.breaker = Some(settings);
        assert!(
            matches!(store.set_pool(&p).await, Err(StoreError::Invalid(_))),
            "{p:?}"
        );
    }
    assert!(store.delete_pool("api").await.unwrap());
    assert!(!store.delete_pool("api").await.unwrap());
    assert_eq!(store.pools().await.unwrap().len(), 1);
    let changes = kinds(&all_changes(&store, head.as_ref()).await);
    let pool_changes: Vec<_> = changes
        .into_iter()
        .filter(|c| matches!(c, ChangeKind::PoolChanged { .. }))
        .collect();
    assert_eq!(
        pool_changes,
        ["warehouse", "api", "warehouse", "api"]
            .map(|p| ChangeKind::PoolChanged { pool: p.into() })
    );
}

async fn grants_slots_up_to_the_pool_size(store: impl MetadataStore) {
    store.set_pool(&pool("p", 2)).await.unwrap();
    queued_run(&store, "r1", 3).await;
    use SlotGrant::*;
    assert_eq!(
        claim(&store, "r1", ask(&["t0", "t1", "t2"], "p", 0)).await,
        grants(&[("t0", Granted), ("t1", Granted), ("t2", Waiting)])
    );
    let s = status(&store, "p").await;
    assert_eq!((s.running, s.waiting), (2, 1));
    // Asking again changes nothing: holders keep their slots, the line
    // its order.
    assert_eq!(
        claim(&store, "r1", ask(&["t2", "t0"], "p", 0)).await,
        grants(&[("t0", Granted), ("t2", Waiting)])
    );
    let s = status(&store, "p").await;
    assert_eq!((s.running, s.waiting), (2, 1));
    // A bigger pool lets the waiting task in.
    store.set_pool(&pool("p", 3)).await.unwrap();
    assert_eq!(
        claim(&store, "r1", ask(&["t2"], "p", 0)).await,
        grants(&[("t2", Granted)])
    );
    // A pool of size 0 grants nothing.
    store.set_pool(&pool("closed", 0)).await.unwrap();
    queued_run(&store, "r2", 1).await;
    assert_eq!(
        claim(&store, "r2", ask(&["t0"], "closed", 0)).await,
        grants(&[("t0", Waiting)])
    );
}

async fn releases_slots_when_tasks_stop_running(store: impl MetadataStore) {
    store.set_pool(&pool("p", 1)).await.unwrap();
    queued_run(&store, "r1", 3).await;
    use SlotGrant::*;
    assert_eq!(
        claim(&store, "r1", ask(&["t0", "t1", "t2"], "p", 0)).await,
        grants(&[("t0", Granted), ("t1", Waiting), ("t2", Waiting)])
    );
    set(&store, "r1", "t0", TaskState::Queued, TaskState::Running).await;
    // Still running: still holding.
    assert_eq!(status(&store, "p").await.running, 1);

    let head = store.change_head().await.unwrap();
    set(
        &store,
        "r1",
        "t0",
        TaskState::Running,
        TaskState::UpForRetry,
    )
    .await;
    assert_eq!(status(&store, "p").await.running, 0);
    assert!(
        kinds(&all_changes(&store, head.as_ref()).await)
            .contains(&ChangeKind::PoolChanged { pool: "p".into() })
    );
    assert_eq!(
        claim(&store, "r1", ask(&["t1", "t2"], "p", 0)).await,
        grants(&[("t1", Granted), ("t2", Waiting)])
    );
    // A granted task that never starts gives its slot back when it leaves
    // `queued` (e.g. a restarted scheduler requeues it).
    set(&store, "r1", "t1", TaskState::Queued, TaskState::Pending).await;
    assert_eq!(status(&store, "p").await.running, 0);
    // So does a waiting one: it leaves the line.
    set(&store, "r1", "t2", TaskState::Queued, TaskState::Pending).await;
    assert_eq!(status(&store, "p").await.waiting, 0);
}

async fn higher_priority_goes_first_then_first_come(store: impl MetadataStore) {
    store.set_pool(&pool("p", 1)).await.unwrap();
    for run in ["holder", "early", "late", "urgent"] {
        queued_run(&store, run, 1).await;
    }
    use SlotGrant::*;
    assert_eq!(
        claim(&store, "holder", ask(&["t0"], "p", 0)).await["t0"],
        Granted
    );
    assert_eq!(
        claim(&store, "early", ask(&["t0"], "p", 0)).await["t0"],
        Waiting
    );
    assert_eq!(
        claim(&store, "late", ask(&["t0"], "p", 0)).await["t0"],
        Waiting
    );
    assert_eq!(
        claim(&store, "urgent", ask(&["t0"], "p", 5)).await["t0"],
        Waiting
    );
    let free_the_slot = async |run: &str| {
        set(&store, run, "t0", TaskState::Queued, TaskState::Running).await;
        set(&store, run, "t0", TaskState::Running, TaskState::Success).await;
    };

    free_the_slot("holder").await;
    // Asked first, but lower priority: the slot is owed to `urgent`.
    assert_eq!(
        claim(&store, "early", ask(&["t0"], "p", 0)).await["t0"],
        Waiting
    );
    assert_eq!(
        claim(&store, "urgent", ask(&["t0"], "p", 5)).await["t0"],
        Granted
    );
    free_the_slot("urgent").await;
    // Equal priorities: first come, first served.
    assert_eq!(
        claim(&store, "late", ask(&["t0"], "p", 0)).await["t0"],
        Waiting
    );
    assert_eq!(
        claim(&store, "early", ask(&["t0"], "p", 0)).await["t0"],
        Granted
    );
}

async fn waiters_of_dead_schedulers_do_not_block(store: impl MetadataStore) {
    store.set_pool(&pool("p", 1)).await.unwrap();
    queued_run(&store, "gone", 1).await;
    queued_run(&store, "alive", 1).await;
    use SlotGrant::*;
    // `gone` is first in line with a higher priority...
    store.set_pool(&pool("p", 0)).await.unwrap();
    assert_eq!(
        claim(&store, "gone", ask(&["t0"], "p", 9)).await["t0"],
        Waiting
    );
    assert_eq!(
        claim(&store, "alive", ask(&["t0"], "p", 0)).await["t0"],
        Waiting
    );
    store.set_pool(&pool("p", 1)).await.unwrap();
    // ...but its scheduler stopped (its lease is gone), so it isn't owed
    // the slot.
    store.release_lease("gone", "gone").await.unwrap();
    assert_eq!(status(&store, "p").await.waiting, 1);
    assert_eq!(
        claim(&store, "alive", ask(&["t0"], "p", 0)).await["t0"],
        Granted
    );

    // An expired lease counts as gone too.
    store.set_pool(&pool("q", 0)).await.unwrap();
    queued_run(&store, "stalled", 1).await;
    queued_run(&store, "next", 1).await;
    store
        .acquire_lease("stalled", "stalled", Duration::from_millis(100))
        .await
        .unwrap();
    assert_eq!(
        claim(&store, "stalled", ask(&["t0"], "q", 9)).await["t0"],
        Waiting
    );
    assert_eq!(
        claim(&store, "next", ask(&["t0"], "q", 0)).await["t0"],
        Waiting
    );
    std::thread::sleep(Duration::from_millis(300));
    store.set_pool(&pool("q", 1)).await.unwrap();
    assert_eq!(
        claim(&store, "next", ask(&["t0"], "q", 0)).await["t0"],
        Granted
    );
}

async fn reports_unknown_pools(store: impl MetadataStore) {
    store.set_pool(&pool("p", 1)).await.unwrap();
    queued_run(&store, "r1", 2).await;
    let mut requests = ask(&["t0"], "p", 0);
    requests.extend(ask(&["t1"], "nope", 0));
    use SlotGrant::*;
    assert_eq!(
        claim(&store, "r1", requests).await,
        grants(&[("t0", Granted), ("t1", NoSuchPool)])
    );
    // A deleted pool's waiting line goes with it.
    queued_run(&store, "r2", 1).await;
    assert_eq!(
        claim(&store, "r2", ask(&["t0"], "p", 0)).await["t0"],
        Waiting
    );
    assert!(store.delete_pool("p").await.unwrap());
    assert_eq!(
        claim(&store, "r2", ask(&["t0"], "p", 0)).await["t0"],
        NoSuchPool
    );
}

async fn claims_need_the_lease_and_queued_tasks(store: impl MetadataStore) {
    store.set_pool(&pool("p", 5)).await.unwrap();
    store.create_run("r1", &wide_dag("d", 2)).await.unwrap();
    let old = store
        .acquire_lease("r1", "old", Duration::from_millis(100))
        .await
        .unwrap();
    std::thread::sleep(Duration::from_millis(300));
    store.acquire_lease("r1", "new", LONG).await.unwrap();
    set(&store, "r1", "t0", TaskState::Pending, TaskState::Queued).await;
    let err = store
        .claim_pool_slots("r1", Some(&old.fence()), ask(&["t0"], "p", 0))
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::StaleLease { .. }), "{err}");
    // Only queued tasks ask for slots.
    let err = store
        .claim_pool_slots("r1", None, ask(&["t1"], "p", 0))
        .await
        .unwrap_err();
    assert!(
        matches!(err, StoreError::Conflict { ref task, actual: TaskState::Pending, .. } if task == "t1"),
        "{err}"
    );
    let err = store
        .claim_pool_slots("r1", None, ask(&["zz"], "p", 0))
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::UnknownTask { .. }), "{err}");
    let err = store
        .claim_pool_slots("nope", None, ask(&["t0"], "p", 0))
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::UnknownRun(_)), "{err}");
    // Nothing was granted or queued by the refused claims.
    let s = status(&store, "p").await;
    assert_eq!((s.running, s.waiting), (0, 0));
}

async fn finished_runs_give_up_slots_and_places(store: impl MetadataStore) {
    store.set_pool(&pool("p", 1)).await.unwrap();
    queued_run(&store, "r1", 2).await;
    use SlotGrant::*;
    assert_eq!(
        claim(&store, "r1", ask(&["t0", "t1"], "p", 0)).await,
        grants(&[("t0", Granted), ("t1", Waiting)])
    );
    set(&store, "r1", "t0", TaskState::Queued, TaskState::Running).await;
    let head = store.change_head().await.unwrap();
    store.set_run_state("r1", RunState::Failed).await.unwrap();
    let s = status(&store, "p").await;
    assert_eq!((s.running, s.waiting), (0, 0));
    assert!(
        kinds(&all_changes(&store, head.as_ref()).await)
            .contains(&ChangeKind::PoolChanged { pool: "p".into() })
    );
}

fn breaker(failures: u32, window_secs: u64) -> Option<BreakerSettings> {
    Some(BreakerSettings {
        failures,
        window_secs,
        cooldown_secs: 1,
        probe_timeout_secs: 1,
    })
}

fn guarded(name: &str, slots: u32, settings: Option<BreakerSettings>) -> Pool {
    Pool {
        breaker: settings,
        ..pool(name, slots)
    }
}

/// Runs a granted task of `run_id` and fails it with `kind`.
async fn fail(store: &impl MetadataStore, run_id: &str, task: &str, kind: FailureKind) {
    set(store, run_id, task, TaskState::Queued, TaskState::Running).await;
    let mut ti = with_state(task, TaskState::UpForRetry);
    ti.try_number = 1;
    ti.failure = Some(kind);
    store
        .commit_batch(run_id, vec![(TaskState::Running, ti)])
        .await
        .unwrap();
}

async fn breaker_state(store: &impl MetadataStore, name: &str) -> BreakerState {
    status(store, name).await.breaker
}

fn is_open(state: &BreakerState) -> bool {
    matches!(state, BreakerState::Open { .. })
}

fn ask_expecting(task: &str, pool: &str, secs: Option<u64>) -> Vec<SlotRequest> {
    vec![SlotRequest {
        task_id: task.to_owned(),
        pool: pool.to_owned(),
        priority: 0,
        expected_secs: secs,
    }]
}

async fn breakers_trip_on_failures_of_what_the_pool_guards(store: impl MetadataStore) {
    store
        .set_pool(&guarded("p", 5, breaker(2, 60)))
        .await
        .unwrap();
    queued_run(&store, "r1", 4).await;
    use SlotGrant::*;
    assert_eq!(
        claim(&store, "r1", ask(&["t0", "t1", "t2"], "p", 0)).await,
        grants(&[("t0", Granted), ("t1", Granted), ("t2", Granted)])
    );
    fail(&store, "r1", "t0", FailureKind::External).await;
    assert_eq!(breaker_state(&store, "p").await, BreakerState::Closed);
    // The task's own fault says nothing about what the pool guards.
    fail(&store, "r1", "t1", FailureKind::User).await;
    assert_eq!(breaker_state(&store, "p").await, BreakerState::Closed);
    let head = store.change_head().await.unwrap();
    fail(&store, "r1", "t2", FailureKind::External).await;
    let state = breaker_state(&store, "p").await;
    assert!(
        matches!(
            state,
            BreakerState::Open {
                cooldown_secs: 1,
                ..
            }
        ),
        "{state:?}"
    );
    assert!(
        kinds(&all_changes(&store, head.as_ref()).await)
            .contains(&ChangeKind::PoolChanged { pool: "p".into() })
    );
    // Open: nothing gets a slot, though there are free ones.
    assert_eq!(
        claim(&store, "r1", ask(&["t3"], "p", 0)).await["t3"],
        Waiting
    );
}

async fn timeouts_trip_a_breaker_only_across_dags(store: impl MetadataStore) {
    store
        .set_pool(&guarded("p", 5, breaker(2, 60)))
        .await
        .unwrap();
    queued_run_of(&store, "a1", "a", 3).await;
    queued_run_of(&store, "b1", "b", 1).await;
    claim(&store, "a1", ask(&["t0", "t1", "t2"], "p", 0)).await;
    claim(&store, "b1", ask(&["t0"], "p", 0)).await;
    // One DAG timing out over and over may just be slow itself.
    fail(&store, "a1", "t0", FailureKind::Timeout).await;
    fail(&store, "a1", "t1", FailureKind::Timeout).await;
    fail(&store, "a1", "t2", FailureKind::Timeout).await;
    assert_eq!(breaker_state(&store, "p").await, BreakerState::Closed);
    // Unrelated DAGs timing out together point at what they share.
    fail(&store, "b1", "t0", FailureKind::Timeout).await;
    assert!(is_open(&breaker_state(&store, "p").await));
}

async fn breakers_forget_failures_outside_their_window(store: impl MetadataStore) {
    store
        .set_pool(&guarded("p", 5, breaker(2, 1)))
        .await
        .unwrap();
    queued_run(&store, "r1", 2).await;
    claim(&store, "r1", ask(&["t0", "t1"], "p", 0)).await;
    fail(&store, "r1", "t0", FailureKind::External).await;
    std::thread::sleep(Duration::from_millis(1300));
    fail(&store, "r1", "t1", FailureKind::External).await;
    assert_eq!(breaker_state(&store, "p").await, BreakerState::Closed);
}

/// Trips `p` (2 failures) with run `tripper`'s tasks.
async fn trip(store: &impl MetadataStore) {
    store
        .set_pool(&guarded("p", 5, breaker(2, 60)))
        .await
        .unwrap();
    queued_run(store, "tripper", 2).await;
    claim(store, "tripper", ask(&["t0", "t1"], "p", 0)).await;
    fail(store, "tripper", "t0", FailureKind::External).await;
    fail(store, "tripper", "t1", FailureKind::External).await;
    assert!(is_open(&breaker_state(store, "p").await));
}

async fn after_the_cooldown_the_quickest_task_probes(store: impl MetadataStore) {
    trip(&store).await;
    for run in ["slow", "quick", "unknown"] {
        queued_run(&store, run, 1).await;
    }
    use SlotGrant::*;
    // While open, they all wait.
    assert_eq!(
        claim(&store, "slow", ask_expecting("t0", "p", Some(300))).await["t0"],
        Waiting
    );
    assert_eq!(
        claim(&store, "quick", ask_expecting("t0", "p", Some(20))).await["t0"],
        Waiting
    );
    assert_eq!(
        claim(&store, "unknown", ask_expecting("t0", "p", None)).await["t0"],
        Waiting
    );
    std::thread::sleep(Duration::from_millis(1200));

    // After the cooldown, the task expected to finish soonest probes,
    // whoever asks first.
    assert_eq!(
        claim(&store, "slow", ask_expecting("t0", "p", Some(300))).await["t0"],
        Waiting
    );
    let state = breaker_state(&store, "p").await;
    assert!(
        matches!(&state, BreakerState::HalfOpen { probe_run, probe_task, .. }
            if probe_run == "quick" && probe_task == "t0"),
        "{state:?}"
    );
    assert_eq!(
        claim(&store, "unknown", ask_expecting("t0", "p", None)).await["t0"],
        Waiting
    );
    assert_eq!(
        claim(&store, "quick", ask_expecting("t0", "p", Some(20))).await["t0"],
        Granted
    );

    // It succeeds: the breaker closes and the others get slots.
    let head = store.change_head().await.unwrap();
    set(&store, "quick", "t0", TaskState::Queued, TaskState::Running).await;
    set(
        &store,
        "quick",
        "t0",
        TaskState::Running,
        TaskState::Success,
    )
    .await;
    assert_eq!(breaker_state(&store, "p").await, BreakerState::Closed);
    assert!(
        kinds(&all_changes(&store, head.as_ref()).await)
            .contains(&ChangeKind::PoolChanged { pool: "p".into() })
    );
    assert_eq!(
        claim(&store, "slow", ask_expecting("t0", "p", Some(300))).await["t0"],
        Granted
    );
}

async fn a_failed_or_slow_probe_reopens_the_breaker_for_longer(store: impl MetadataStore) {
    trip(&store).await;
    queued_run(&store, "probe", 2).await;
    std::thread::sleep(Duration::from_millis(1200));
    use SlotGrant::*;
    assert_eq!(
        claim(&store, "probe", ask_expecting("t0", "p", Some(5))).await["t0"],
        Granted
    );
    fail(&store, "probe", "t0", FailureKind::External).await;
    let state = breaker_state(&store, "p").await;
    assert!(
        matches!(
            state,
            BreakerState::Open {
                cooldown_secs: 2,
                ..
            }
        ),
        "a failed probe doubles the cooldown: {state:?}"
    );

    // A probe that doesn't succeed in time counts as failed too.
    std::thread::sleep(Duration::from_millis(2200));
    assert_eq!(
        claim(&store, "probe", ask_expecting("t1", "p", Some(5))).await["t1"],
        Granted
    );
    set(&store, "probe", "t1", TaskState::Queued, TaskState::Running).await;
    std::thread::sleep(Duration::from_millis(1200));
    queued_run(&store, "next", 1).await;
    assert_eq!(
        claim(&store, "next", ask(&["t0"], "p", 0)).await["t0"],
        Waiting
    );
    let state = breaker_state(&store, "p").await;
    assert!(
        matches!(
            state,
            BreakerState::Open {
                cooldown_secs: 4,
                ..
            }
        ),
        "{state:?}"
    );
    // It still runs, but its success comes too late to count.
    set(
        &store,
        "probe",
        "t1",
        TaskState::Running,
        TaskState::Success,
    )
    .await;
    assert!(is_open(&breaker_state(&store, "p").await));
}

async fn pools_without_a_breaker_never_trip(store: impl MetadataStore) {
    store.set_pool(&pool("p", 5)).await.unwrap();
    queued_run(&store, "r1", 4).await;
    claim(&store, "r1", ask(&["t0", "t1", "t2"], "p", 0)).await;
    for t in ["t0", "t1", "t2"] {
        fail(&store, "r1", t, FailureKind::External).await;
    }
    assert_eq!(breaker_state(&store, "p").await, BreakerState::Closed);
    assert_eq!(
        claim(&store, "r1", ask(&["t3"], "p", 0)).await["t3"],
        SlotGrant::Granted
    );
    // Removing a breaker closes it.
    trip(&store).await;
    store.set_pool(&pool("p", 5)).await.unwrap();
    assert_eq!(breaker_state(&store, "p").await, BreakerState::Closed);
}
