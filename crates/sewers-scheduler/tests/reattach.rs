//! Runners whose attempts run elsewhere (a Kubernetes Job, a batch
//! service): a scheduler taking a run over reattaches to them instead of
//! starting them again, and cancelling a task stops its remote attempt.

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::Deserialize;
use sewers_core::runner::parse_config;
use sewers_core::{
    CancelFuture, ConfigError, Dag, MemoryStore, MetadataStore, RunCommand, RunConfig, RunFuture,
    RunState, RunnerRegistry, TaskContext, TaskOutcome, TaskRunner, TaskState,
};
use sewers_scheduler::Scheduler;

/// A remote job: it runs on its own clock, whoever is watching.
#[derive(Default)]
struct Job {
    done: bool,
    cancelled: bool,
    /// How many schedulers attached to it (the first one submitted it).
    attaches: u32,
}

/// Jobs by attempt id, shared with the test.
#[derive(Clone, Default)]
struct Cluster(Arc<Mutex<HashMap<String, Job>>>);

impl Cluster {
    fn jobs(&self) -> usize {
        self.0.lock().unwrap().len()
    }
    fn with<T>(&self, id: &str, f: impl FnOnce(&mut Job) -> T) -> T {
        f(self.0.lock().unwrap().get_mut(id).expect("job exists"))
    }
    fn only(&self) -> String {
        let jobs = self.0.lock().unwrap();
        assert_eq!(jobs.len(), 1, "one job");
        jobs.keys().next().unwrap().clone()
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RemoteConfig {
    sleep_ms: u64,
}

/// `type: remote`: submits a job named after the attempt, or attaches to
/// the one already submitted, and waits for it.
struct RemoteRunner(Cluster);

impl TaskRunner for RemoteRunner {
    fn kind(&self) -> &str {
        "remote"
    }

    fn reattaches(&self) -> bool {
        true
    }

    fn prepare(&self, config: &mut RunConfig, _: &Path) -> Result<(), ConfigError> {
        parse_config::<RemoteConfig>(config).map(|_| ())
    }

    fn run<'a>(&'a self, config: &'a RunConfig, ctx: &'a TaskContext) -> RunFuture<'a> {
        Box::pin(async move {
            let cfg: RemoteConfig = parse_config(config).unwrap();
            let id = ctx.attempt_id();
            let submit = {
                let mut jobs = self.0.0.lock().unwrap();
                let job = jobs.entry(id.clone()).or_default();
                job.attaches += 1;
                job.attaches == 1
            };
            if submit {
                // The job runs on the cluster, not in this future.
                let cluster = self.0.clone();
                let id = id.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(cfg.sleep_ms)).await;
                    cluster.with(&id, |j| j.done = true);
                });
            }
            loop {
                let (done, cancelled) = self.0.with(&id, |j| (j.done, j.cancelled));
                if cancelled {
                    return TaskOutcome::failed("job deleted");
                }
                if done {
                    return TaskOutcome::Success;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
    }

    fn cancel<'a>(&'a self, _: &'a RunConfig, ctx: &'a TaskContext) -> CancelFuture<'a> {
        Box::pin(async move {
            self.0.with(&ctx.attempt_id(), |j| j.cancelled = true);
        })
    }
}

struct Env {
    store: MemoryStore,
    cluster: Cluster,
    registry: Arc<RunnerRegistry>,
}

impl Env {
    fn new() -> Self {
        let cluster = Cluster::default();
        let mut registry = RunnerRegistry::new();
        registry.register(RemoteRunner(cluster.clone()));
        Self {
            store: MemoryStore::new(),
            cluster,
            registry: Arc::new(registry),
        }
    }

    fn scheduler(&self, owner: &str) -> Scheduler<MemoryStore> {
        Scheduler::new(self.store.clone(), self.registry.clone(), "/logs")
            .with_owner(owner)
            .with_lease_ttl(Duration::from_millis(300))
    }

    fn dag(&self, sleep_ms: u64) -> Dag {
        let yaml = format!(
            "name: remote\ndefaults: {{ retries: 2 }}\ntasks:\n  - {{ id: t, run: {{ type: remote, sleep_ms: {sleep_ms} }} }}\n"
        );
        Dag::from_yaml_str(&yaml, Path::new("/dags"), &self.registry).unwrap()
    }

    async fn task(&self, run_id: &str) -> (TaskState, u32) {
        let ti = &self.store.task_instances(run_id).await.unwrap()["t"];
        (ti.state, ti.try_number)
    }

    async fn wait_for_job(&self) {
        for _ in 0..200 {
            if self.cluster.jobs() == 1 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the job was never submitted");
    }
}

#[tokio::test]
async fn a_scheduler_taking_over_reattaches_to_a_remote_attempt() {
    let env = Env::new();
    let a = env.scheduler("a");
    let run_id = a.create_run(&env.dag(1500)).await.unwrap();
    let driving = tokio::spawn({
        let run_id = run_id.clone();
        async move { a.drive(&run_id).await }
    });
    env.wait_for_job().await;
    // Scheduler `a` dies mid-attempt. Its job keeps running.
    driving.abort();
    let _ = driving.await;
    let job = env.cluster.only();
    assert!(
        !env.cluster.with(&job, |j| j.cancelled),
        "dying only detaches"
    );
    assert_eq!(env.task(&run_id).await, (TaskState::Running, 1));

    tokio::time::sleep(Duration::from_millis(400)).await;
    let b = env.scheduler("b");
    assert_eq!(b.drive(&run_id).await.unwrap(), RunState::Success);
    // The same attempt, attached to rather than run again.
    assert_eq!(env.task(&run_id).await, (TaskState::Success, 1));
    assert_eq!(env.cluster.only(), job);
    assert_eq!(env.cluster.with(&job, |j| j.attaches), 2);
    let ti = &env.store.task_instances(&run_id).await.unwrap()["t"];
    assert!(ti.last_error.is_none(), "{:?}", ti.last_error);
}

#[tokio::test]
async fn cancelling_a_task_stops_its_remote_attempt() {
    let env = Env::new();
    let a = env.scheduler("a");
    let run_id = a.create_run(&env.dag(60_000)).await.unwrap();
    let driving = tokio::spawn({
        let run_id = run_id.clone();
        async move { a.drive(&run_id).await }
    });
    env.wait_for_job().await;
    env.store
        .push_command(&run_id, RunCommand::Cancel, "tester")
        .await
        .unwrap();
    let state = tokio::time::timeout(Duration::from_secs(5), driving)
        .await
        .expect("the cancel is applied")
        .unwrap()
        .unwrap();
    assert_eq!(state, RunState::Failed);
    let job = env.cluster.only();
    // Cancelling is sent off as the task fails; give it a moment.
    for _ in 0..100 {
        if env.cluster.with(&job, |j| j.cancelled) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the remote job was left running");
}
