//! Conformance cases for pools: shared limits on running tasks, granted
//! by priority and then first come, first served.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use crate::dag::{Dag, DagSpec};
use crate::runner::RunnerRegistry;
use crate::state::{RunState, TaskState};
use crate::store::{
    ChangeKind, MetadataStore, Pool, PoolStatus, SlotGrant, SlotRequest, StoreError, TaskInstance,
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
    claims_need_the_lease_and_queued_tasks(fresh().await).await;
    finished_runs_give_up_slots_and_places(fresh().await).await;
}

fn pool(name: &str, slots: u32) -> Pool {
    Pool {
        name: name.into(),
        slots,
        description: None,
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
    store.create_run(run_id, &wide_dag("d", n)).await.unwrap();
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
                    ..pool("api", 2)
                },
                running: 0,
                waiting: 0,
            },
            PoolStatus {
                pool: pool("warehouse", 10),
                running: 0,
                waiting: 0,
            },
        ]
    );
    assert!(matches!(
        store.set_pool(&pool("no spaces", 1)).await,
        Err(StoreError::Invalid(_))
    ));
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
