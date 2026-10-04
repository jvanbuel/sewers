//! Test harness: an in-memory store plus a scripted runner that journals
//! what the scheduler asked it to do.

#![allow(dead_code)]

pub mod stealable;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use sewers_core::runner::parse_config;
use sewers_core::{
    ConfigError, Dag, FailureKind, MemoryStore, MetadataStore, RunConfig, RunFuture,
    RunnerRegistry, TaskContext, TaskOutcome, TaskRunner, TaskState,
};
use sewers_scheduler::Scheduler;

/// `type: fake` settings.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
struct FakeConfig {
    /// Fail this many attempts before succeeding.
    fail_times: u32,
    /// What kind of failure those are (default: unknown).
    fail_as: FailureKind,
    sleep_ms: u64,
    /// Panic instead of returning an outcome (a buggy runner).
    panic: bool,
    /// Lines written to the attempt's log file, before `sleep_ms`.
    output: Vec<String>,
    /// Pause after each output line.
    output_every_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Entry {
    Start(String),
    End(String),
}

/// What the fake runner observed; shared with the test.
#[derive(Clone, Default)]
pub struct Probe {
    journal: Arc<Mutex<Vec<Entry>>>,
    running: Arc<AtomicUsize>,
    peak: Arc<AtomicUsize>,
    attempts: Arc<Mutex<HashMap<(String, String), u32>>>,
    contexts: Arc<Mutex<Vec<TaskContext>>>,
    /// When each attempt started: (task, try number, when).
    starts: Arc<Mutex<Vec<(String, u32, std::time::Instant)>>>,
}

impl Probe {
    pub fn journal(&self) -> Vec<Entry> {
        self.journal.lock().unwrap().clone()
    }

    pub fn position(&self, entry: Entry) -> usize {
        self.journal()
            .iter()
            .position(|e| *e == entry)
            .unwrap_or_else(|| panic!("{entry:?} not in journal {:?}", self.journal()))
    }

    pub fn peak_concurrency(&self) -> usize {
        self.peak.load(Ordering::SeqCst)
    }

    pub fn contexts(&self) -> Vec<TaskContext> {
        self.contexts.lock().unwrap().clone()
    }

    pub fn start_times(&self) -> Vec<(String, u32, std::time::Instant)> {
        self.starts.lock().unwrap().clone()
    }
}

pub struct FakeRunner(pub Probe);

impl TaskRunner for FakeRunner {
    fn kind(&self) -> &str {
        "fake"
    }

    fn prepare(&self, config: &mut RunConfig, _: &Path) -> Result<(), ConfigError> {
        parse_config::<FakeConfig>(config).map(|_| ())
    }

    fn secret_kinds(&self) -> &[sewers_core::SecretKind] {
        &[sewers_core::SecretKind::K8s, sewers_core::SecretKind::Vault]
    }

    fn run<'a>(&'a self, config: &'a RunConfig, ctx: &'a TaskContext) -> RunFuture<'a> {
        Box::pin(async move {
            let cfg: FakeConfig = parse_config(config).expect("validated by prepare");
            let p = &self.0;
            p.contexts.lock().unwrap().push(ctx.clone());
            p.starts.lock().unwrap().push((
                ctx.task_id.clone(),
                ctx.try_number,
                std::time::Instant::now(),
            ));
            p.journal
                .lock()
                .unwrap()
                .push(Entry::Start(ctx.task_id.clone()));
            let now = p.running.fetch_add(1, Ordering::SeqCst) + 1;
            p.peak.fetch_max(now, Ordering::SeqCst);

            if !cfg.output.is_empty() {
                use std::io::Write;
                let mut log = ctx.create_log_file().expect("log file");
                for line in &cfg.output {
                    writeln!(log, "{line}").unwrap();
                    log.flush().unwrap();
                    tokio::time::sleep(Duration::from_millis(cfg.output_every_ms)).await;
                }
            }

            tokio::time::sleep(Duration::from_millis(cfg.sleep_ms)).await;
            if cfg.panic {
                p.running.fetch_sub(1, Ordering::SeqCst);
                panic!("fake runner told to panic");
            }

            p.running.fetch_sub(1, Ordering::SeqCst);
            p.journal
                .lock()
                .unwrap()
                .push(Entry::End(ctx.task_id.clone()));
            let attempt = {
                let mut attempts = p.attempts.lock().unwrap();
                let n = attempts
                    .entry((ctx.run_id.clone(), ctx.task_id.clone()))
                    .or_default();
                *n += 1;
                *n
            };
            if attempt <= cfg.fail_times {
                TaskOutcome::failed_as(cfg.fail_as, format!("scripted failure {attempt}"))
            } else {
                TaskOutcome::Success
            }
        })
    }
}

pub struct Env {
    pub sched: Scheduler<MemoryStore>,
    pub probe: Probe,
    pub registry: Arc<RunnerRegistry>,
}

impl Env {
    pub fn new() -> Self {
        let probe = Probe::default();
        let mut registry = RunnerRegistry::new();
        registry.register(FakeRunner(probe.clone()));
        let registry = Arc::new(registry);
        Self {
            sched: Scheduler::new(MemoryStore::new(), registry.clone(), "/logs"),
            probe,
            registry,
        }
    }

    pub fn dag(&self, yaml: &str) -> Dag {
        Dag::from_yaml_str(yaml, Path::new("/dags"), &self.registry).unwrap()
    }

    /// Another scheduler on the same store, with its own lease identity.
    pub fn scheduler(&self, owner: &str, ttl: Duration) -> Scheduler<MemoryStore> {
        Scheduler::new(self.store().clone(), self.registry.clone(), "/logs")
            .with_owner(owner)
            .with_lease_ttl(ttl)
    }

    /// How many attempts were started per run id.
    pub fn starts_per_run(&self) -> HashMap<String, usize> {
        let mut starts = HashMap::new();
        for ctx in self.probe.contexts() {
            *starts.entry(ctx.run_id).or_default() += 1;
        }
        starts
    }

    pub fn store(&self) -> &MemoryStore {
        self.sched.store()
    }

    pub async fn state_of(&self, run_id: &str, task: &str) -> (TaskState, u32) {
        let ti = &self.store().task_instances(run_id).await.unwrap()[task];
        (ti.state, ti.try_number)
    }

    pub async fn last_error(&self, run_id: &str, task: &str) -> Option<String> {
        self.store().task_instances(run_id).await.unwrap()[task]
            .last_error
            .clone()
    }
}

/// One `type: fake` task line; `cfg` is extra flow-map entries, e.g. `sleep_ms: 50`.
pub fn task(id: &str, deps: &[&str], cfg: &str) -> String {
    ruled(id, deps, "all_success", cfg)
}

pub fn ruled(id: &str, deps: &[&str], rule: &str, cfg: &str) -> String {
    let cfg = if cfg.is_empty() {
        String::new()
    } else {
        format!(", {cfg}")
    };
    format!(
        "  - {{ id: {id}, depends_on: [{}], trigger_rule: {rule}, run: {{ type: fake{cfg} }} }}\n",
        deps.join(", ")
    )
}

pub fn empty(id: &str, deps: &[String]) -> String {
    format!(
        "  - {{ id: {id}, depends_on: [{}], run: {{ type: empty }} }}\n",
        deps.join(", ")
    )
}

pub fn logs_dir() -> PathBuf {
    PathBuf::from("/logs")
}
