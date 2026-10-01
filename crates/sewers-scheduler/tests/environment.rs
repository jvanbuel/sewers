//! Environment-wide settings are filled in when a task is dispatched, from
//! the environment then: a run created before the environment changed
//! uses the new one.

use std::path::Path;
use std::sync::{Arc, Mutex};

use sewers_core::{
    ConfigError, Dag, Environment, MemoryStore, MetadataStore, RunConfig, RunFuture, RunState,
    RunnerRegistry, TaskContext, TaskOutcome, TaskRunner,
};
use sewers_scheduler::Scheduler;

/// Needs a `zone`; records the one each attempt got.
struct Zoned(Arc<Mutex<Vec<String>>>);

impl TaskRunner for Zoned {
    fn kind(&self) -> &str {
        "zoned"
    }
    fn prepare(&self, config: &mut RunConfig, _: &Path) -> Result<(), ConfigError> {
        match config.contains_key("zone") {
            true => Ok(()),
            false => Err(ConfigError::new("`zone` is required")),
        }
    }
    fn run<'a>(&'a self, config: &'a RunConfig, _: &'a TaskContext) -> RunFuture<'a> {
        let zone = config.get("zone").and_then(|z| z.as_str()).unwrap_or("?");
        self.0.lock().unwrap().push(zone.to_owned());
        Box::pin(std::future::ready(TaskOutcome::Success))
    }
}

fn registry(zones: &Arc<Mutex<Vec<String>>>, zone: &str) -> Arc<RunnerRegistry> {
    let mut r = RunnerRegistry::new();
    r.register(Zoned(zones.clone()));
    let env: Environment =
        serde_yaml_ng::from_str(&format!("runners:\n  zoned: {{ zone: {zone} }}\n")).unwrap();
    r.set_environment(&env).unwrap();
    Arc::new(r)
}

#[tokio::test]
async fn tasks_use_the_environment_they_are_dispatched_in() {
    let zones = Arc::new(Mutex::new(Vec::new()));
    let store = MemoryStore::new();
    let yaml = "name: z\ntasks:\n\
        - { id: here, run: { type: zoned } }\n\
        - { id: there, depends_on: [here], run: { type: zoned, zone: us-east } }\n";

    // Created under one environment...
    let before = registry(&zones, "eu-west");
    let dag = Dag::from_yaml_str(yaml, Path::new("/dags"), &before).unwrap();
    let old = Scheduler::new(store.clone(), before, "/logs");
    let run_id = old.create_run(&dag).await.unwrap();

    // ...run after it changed (say, a restart with a new environment file).
    let after = registry(&zones, "eu-north");
    let new = Scheduler::new(store.clone(), after, "/logs");
    assert_eq!(new.drive(&run_id).await.unwrap(), RunState::Success);
    assert_eq!(*zones.lock().unwrap(), ["eu-north", "us-east"]);
}

#[tokio::test]
async fn each_task_records_what_it_was_dispatched_with() {
    let zones = Arc::new(Mutex::new(Vec::new()));
    let store = MemoryStore::new();
    let yaml = "name: z\ntasks:\n\
        - { id: here, run: { type: zoned } }\n\
        - { id: there, depends_on: [here], run: { type: zoned, zone: us-east, env: { TOKEN: t } } }\n";
    let registry = registry(&zones, "eu-north");
    let dag = Dag::from_yaml_str(yaml, Path::new("/dags"), &registry).unwrap();
    let sched = Scheduler::new(store.clone(), registry, "/logs");
    let run_id = sched.create_run(&dag).await.unwrap();
    assert_eq!(sched.drive(&run_id).await.unwrap(), RunState::Success);

    let tasks = store.task_instances(&run_id).await.unwrap();
    // The environment's zone, as it was when the task started...
    assert_eq!(
        tasks["here"].dispatched_with,
        Some(serde_json::json!({ "type": "zoned", "zone": "eu-north" }))
    );
    // ...or the task's own, which wins; variables by name only.
    assert_eq!(
        tasks["there"].dispatched_with,
        Some(serde_json::json!({
            "type": "zoned",
            "zone": "us-east",
            "env": { "TOKEN": "<redacted>" },
        }))
    );
}
