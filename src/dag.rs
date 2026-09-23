//! DAG definitions: the YAML schema and its validated `petgraph` representation.
//!
//! A [`DagSpec`] is the serialisable form (what users write and what the store
//! snapshots with every run). A [`Dag`] is a validated spec plus a directed
//! graph whose edges point from an upstream task to its downstream tasks.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};

use chrono::{DateTime, Utc};
use croner::Cron;
use petgraph::Direction;
use petgraph::algo::toposort;
use petgraph::dot::{Config, Dot};
use petgraph::graph::{DiGraph, NodeIndex};
use serde::{Deserialize, Serialize};

use crate::trigger::TriggerRule;

fn is_default<T: Default + PartialEq>(v: &T) -> bool {
    *v == T::default()
}

fn default_max_active_tasks() -> usize {
    16
}

/// A workflow definition as written in YAML.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DagSpec {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Cron expression (UTC) for `sewers serve`; 5 fields, or 6 with seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<String>,
    /// Upper bound on the number of tasks of a single run executing at once.
    #[serde(default = "default_max_active_tasks")]
    pub max_active_tasks: usize,
    /// Values inherited by every task that does not override them.
    #[serde(default)]
    pub defaults: TaskDefaults,
    pub tasks: Vec<TaskSpec>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskDefaults {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retries: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_delay_secs: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_secs: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskSpec {
    pub id: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub depends_on: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retries: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_delay_secs: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_secs: Option<u64>,
    /// When the task may run given its upstreams' outcomes.
    #[serde(default, skip_serializing_if = "is_default")]
    pub trigger_rule: TriggerRule,
    pub run: RunnerSpec,
}

/// How a task is executed.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RunnerSpec {
    /// Spawn an OS process.
    Process(ProcessSpec),
    /// Run a WASI (preview 1) command module inside wasmtime.
    Wasm(WasmSpec),
    /// Does nothing and succeeds; useful as a join point or placeholder.
    Empty,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProcessSpec {
    /// Program followed by its arguments. Not interpreted by a shell.
    pub command: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<PathBuf>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WasmSpec {
    /// Path to a `.wasm` binary or `.wat` text module.
    pub module: PathBuf,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub args: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    /// Instruction budget; the task traps once it is exhausted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fuel: Option<u64>,
    /// Maximum size of any linear memory, in MiB.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_memory_mb: Option<u64>,
    /// Host directories exposed to the guest. Nothing else is reachable.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub preopens: Vec<Preopen>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Preopen {
    pub host: PathBuf,
    pub guest: String,
    #[serde(default)]
    pub read_only: bool,
}

impl TaskSpec {
    pub fn effective_retries(&self, defaults: &TaskDefaults) -> u32 {
        self.retries.or(defaults.retries).unwrap_or(0)
    }

    pub fn effective_retry_delay_secs(&self, defaults: &TaskDefaults) -> u64 {
        self.retry_delay_secs
            .or(defaults.retry_delay_secs)
            .unwrap_or(0)
    }

    pub fn effective_timeout_secs(&self, defaults: &TaskDefaults) -> Option<u64> {
        self.timeout_secs.or(defaults.timeout_secs)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum DagError {
    #[error("failed to read {path}: {source}")]
    Io {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("invalid DAG YAML: {0}")]
    Yaml(serde_yaml_ng::Error),
    #[error("DAG name must not be empty")]
    EmptyName,
    #[error("DAG `{0}` has no tasks")]
    NoTasks(String),
    #[error("max_active_tasks must be at least 1")]
    ZeroConcurrency,
    #[error("invalid task id `{0}`: use only ASCII letters, digits, `_`, `-` and `.`")]
    InvalidTaskId(String),
    #[error("task `{0}` is defined more than once")]
    DuplicateTask(String),
    #[error("task `{task}` depends on unknown task `{dependency}`")]
    UnknownDependency { task: String, dependency: String },
    #[error("task `{task}` lists `{dependency}` more than once in depends_on")]
    DuplicateDependency { task: String, dependency: String },
    #[error("dependency cycle detected involving task `{0}`")]
    Cycle(String),
    #[error("task `{0}` has an empty process command")]
    EmptyCommand(String),
    #[error("invalid schedule `{schedule}`: {reason}")]
    InvalidSchedule { schedule: String, reason: String },
}

/// A validated DAG.
#[derive(Debug, Clone)]
pub struct Dag {
    spec: DagSpec,
    /// Node weights are indices into `spec.tasks`; edges run upstream -> downstream.
    graph: DiGraph<usize, ()>,
    index: HashMap<String, NodeIndex>,
    topo: Vec<NodeIndex>,
    cron: Option<Cron>,
}

impl Dag {
    /// Loads a DAG from a YAML file. Relative paths inside the definition
    /// (Wasm modules, preopens, process working directories) are resolved
    /// against the file's directory so the stored snapshot is location-independent.
    pub fn from_yaml_file(path: impl AsRef<Path>) -> Result<Self, DagError> {
        let path = path.as_ref();
        let text = std::fs::read_to_string(path).map_err(|source| DagError::Io {
            path: path.to_owned(),
            source,
        })?;
        let base = path
            .parent()
            .map(Path::to_owned)
            .unwrap_or_else(|| PathBuf::from("."));
        let base = std::path::absolute(&base).unwrap_or(base);
        Self::from_yaml_str(&text, &base)
    }

    pub fn from_yaml_str(text: &str, base_dir: &Path) -> Result<Self, DagError> {
        let mut spec: DagSpec = serde_yaml_ng::from_str(text).map_err(DagError::Yaml)?;
        resolve_paths(&mut spec, base_dir);
        Self::from_spec(spec)
    }

    pub fn from_spec(spec: DagSpec) -> Result<Self, DagError> {
        if spec.name.trim().is_empty() {
            return Err(DagError::EmptyName);
        }
        if spec.tasks.is_empty() {
            return Err(DagError::NoTasks(spec.name.clone()));
        }
        if spec.max_active_tasks == 0 {
            return Err(DagError::ZeroConcurrency);
        }
        let cron = spec
            .schedule
            .as_deref()
            .map(|expr| {
                expr.parse::<Cron>().map_err(|e| DagError::InvalidSchedule {
                    schedule: expr.to_owned(),
                    reason: e.to_string(),
                })
            })
            .transpose()?;

        let mut graph = DiGraph::with_capacity(spec.tasks.len(), spec.tasks.len());
        let mut index = HashMap::with_capacity(spec.tasks.len());
        for (i, task) in spec.tasks.iter().enumerate() {
            if !is_valid_task_id(&task.id) {
                return Err(DagError::InvalidTaskId(task.id.clone()));
            }
            if let RunnerSpec::Process(p) = &task.run
                && p.command.is_empty()
            {
                return Err(DagError::EmptyCommand(task.id.clone()));
            }
            let node = graph.add_node(i);
            if index.insert(task.id.clone(), node).is_some() {
                return Err(DagError::DuplicateTask(task.id.clone()));
            }
        }

        for task in &spec.tasks {
            let downstream = index[&task.id];
            for dep in &task.depends_on {
                let upstream = *index.get(dep).ok_or_else(|| DagError::UnknownDependency {
                    task: task.id.clone(),
                    dependency: dep.clone(),
                })?;
                if graph.contains_edge(upstream, downstream) {
                    return Err(DagError::DuplicateDependency {
                        task: task.id.clone(),
                        dependency: dep.clone(),
                    });
                }
                graph.add_edge(upstream, downstream, ());
            }
        }

        let topo = toposort(&graph, None)
            .map_err(|cycle| DagError::Cycle(spec.tasks[graph[cycle.node_id()]].id.clone()))?;

        Ok(Self {
            spec,
            graph,
            index,
            topo,
            cron,
        })
    }

    pub fn name(&self) -> &str {
        &self.spec.name
    }

    /// First scheduled time strictly after `t`, or `None` for unscheduled DAGs.
    pub fn next_fire_after(&self, t: DateTime<Utc>) -> Option<DateTime<Utc>> {
        self.cron.as_ref()?.find_next_occurrence(&t, false).ok()
    }

    pub fn spec(&self) -> &DagSpec {
        &self.spec
    }

    pub fn len(&self) -> usize {
        self.spec.tasks.len()
    }

    pub fn is_empty(&self) -> bool {
        self.spec.tasks.is_empty()
    }

    pub fn task(&self, id: &str) -> Option<&TaskSpec> {
        self.index.get(id).map(|&n| &self.spec.tasks[self.graph[n]])
    }

    /// Task ids in a topological order (every task after all of its upstreams).
    pub fn topological_order(&self) -> impl Iterator<Item = &str> + '_ {
        self.topo
            .iter()
            .map(|&n| self.spec.tasks[self.graph[n]].id.as_str())
    }

    /// Direct upstream dependencies of `id`.
    pub fn upstream(&self, id: &str) -> impl Iterator<Item = &str> + '_ {
        self.neighbors(id, Direction::Incoming)
    }

    /// Tasks that directly depend on `id`.
    pub fn downstream(&self, id: &str) -> impl Iterator<Item = &str> + '_ {
        self.neighbors(id, Direction::Outgoing)
    }

    fn neighbors(&self, id: &str, dir: Direction) -> impl Iterator<Item = &str> + '_ {
        self.index.get(id).into_iter().flat_map(move |&n| {
            self.graph
                .neighbors_directed(n, dir)
                .map(|m| self.spec.tasks[self.graph[m]].id.as_str())
        })
    }

    /// Position of `id` in `spec().tasks`; the index-based accessors below
    /// use these positions so hot loops can work on `Vec`s instead of maps.
    pub fn position(&self, id: &str) -> Option<usize> {
        self.index.get(id).map(|&n| self.graph[n])
    }

    /// Positions of the direct upstreams of the task at `pos`.
    pub fn upstream_positions(&self, pos: usize) -> impl Iterator<Item = usize> + '_ {
        self.neighbor_positions(pos, Direction::Incoming)
    }

    /// Positions of the direct downstreams of the task at `pos`.
    pub fn downstream_positions(&self, pos: usize) -> impl Iterator<Item = usize> + '_ {
        self.neighbor_positions(pos, Direction::Outgoing)
    }

    fn neighbor_positions(&self, pos: usize, dir: Direction) -> impl Iterator<Item = usize> + '_ {
        // Nodes are added in spec order, so node index == position.
        self.graph
            .neighbors_directed(NodeIndex::new(pos), dir)
            .map(|n| self.graph[n])
    }

    /// Graphviz rendering of the dependency graph.
    pub fn to_dot(&self) -> String {
        let labelled = self
            .graph
            .map(|_, &i| self.spec.tasks[i].id.as_str(), |_, _| "");
        format!("{}", Dot::with_config(&labelled, &[Config::EdgeNoLabel]))
    }
}

fn is_valid_task_id(id: &str) -> bool {
    !id.is_empty()
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
}

fn resolve_paths(spec: &mut DagSpec, base: &Path) {
    let resolve = |p: &mut PathBuf| {
        if p.is_relative() {
            *p = base.join(&*p);
        }
    };
    for task in &mut spec.tasks {
        match &mut task.run {
            RunnerSpec::Process(p) => {
                if let Some(cwd) = &mut p.cwd {
                    resolve(cwd);
                }
            }
            RunnerSpec::Empty => {}
            RunnerSpec::Wasm(w) => {
                resolve(&mut w.module);
                for pre in &mut w.preopens {
                    resolve(&mut pre.host);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(yaml: &str) -> Result<Dag, DagError> {
        Dag::from_yaml_str(yaml, Path::new("/base"))
    }

    const DIAMOND: &str = r#"
name: diamond
defaults:
  retries: 2
tasks:
  - id: a
    run: { type: process, command: ["true"] }
  - id: b
    depends_on: [a]
    retries: 0
    run: { type: process, command: ["true"] }
  - id: c
    depends_on: [a]
    run: { type: wasm, module: mods/c.wat, fuel: 1000, preopens: [{ host: data, guest: /data }] }
  - id: d
    depends_on: [b, c]
    run: { type: process, command: ["true"], cwd: work }
"#;

    #[test]
    fn parses_and_orders_diamond() {
        let dag = parse(DIAMOND).unwrap();
        let order: Vec<_> = dag.topological_order().collect();
        let pos = |id| order.iter().position(|t| *t == id).unwrap();
        assert!(pos("a") < pos("b") && pos("a") < pos("c"));
        assert!(pos("b") < pos("d") && pos("c") < pos("d"));

        let mut up: Vec<_> = dag.upstream("d").collect();
        up.sort();
        assert_eq!(up, ["b", "c"]);
        let mut down: Vec<_> = dag.downstream("a").collect();
        down.sort();
        assert_eq!(down, ["b", "c"]);
    }

    #[test]
    fn applies_defaults_and_overrides() {
        let dag = parse(DIAMOND).unwrap();
        let d = &dag.spec().defaults;
        assert_eq!(dag.task("a").unwrap().effective_retries(d), 2);
        assert_eq!(dag.task("b").unwrap().effective_retries(d), 0);
        assert_eq!(dag.task("a").unwrap().effective_timeout_secs(d), None);
    }

    #[test]
    fn resolves_relative_paths() {
        let dag = parse(DIAMOND).unwrap();
        let RunnerSpec::Wasm(w) = &dag.task("c").unwrap().run else {
            panic!()
        };
        assert_eq!(w.module, Path::new("/base/mods/c.wat"));
        assert_eq!(w.preopens[0].host, Path::new("/base/data"));
        let RunnerSpec::Process(p) = &dag.task("d").unwrap().run else {
            panic!()
        };
        assert_eq!(p.cwd.as_deref(), Some(Path::new("/base/work")));
    }

    #[test]
    fn rejects_cycles() {
        let err = parse(
            r#"
name: cyclic
tasks:
  - { id: a, depends_on: [c], run: { type: process, command: ["true"] } }
  - { id: b, depends_on: [a], run: { type: process, command: ["true"] } }
  - { id: c, depends_on: [b], run: { type: process, command: ["true"] } }
"#,
        )
        .unwrap_err();
        assert!(matches!(err, DagError::Cycle(_)), "{err}");
    }

    #[test]
    fn rejects_self_dependency() {
        let err = parse(
            r#"
name: selfdep
tasks:
  - { id: a, depends_on: [a], run: { type: process, command: ["true"] } }
"#,
        )
        .unwrap_err();
        assert!(matches!(err, DagError::Cycle(ref t) if t == "a"), "{err}");
    }

    #[test]
    fn rejects_structural_errors() {
        let unknown = parse(
            r#"
name: x
tasks:
  - { id: a, depends_on: [nope], run: { type: process, command: ["true"] } }
"#,
        );
        assert!(matches!(unknown, Err(DagError::UnknownDependency { .. })));

        let dup = parse(
            r#"
name: x
tasks:
  - { id: a, run: { type: process, command: ["true"] } }
  - { id: a, run: { type: process, command: ["true"] } }
"#,
        );
        assert!(matches!(dup, Err(DagError::DuplicateTask(_))));

        let bad_id = parse(
            r#"
name: x
tasks:
  - { id: "a b", run: { type: process, command: ["true"] } }
"#,
        );
        assert!(matches!(bad_id, Err(DagError::InvalidTaskId(_))));

        let empty_cmd = parse(
            r#"
name: x
tasks:
  - { id: a, run: { type: process, command: [] } }
"#,
        );
        assert!(matches!(empty_cmd, Err(DagError::EmptyCommand(_))));

        let unknown_field = parse(
            r#"
name: x
tasks:
  - { id: a, dependson: [b], run: { type: process, command: ["true"] } }
"#,
        );
        assert!(matches!(unknown_field, Err(DagError::Yaml(_))));
    }

    #[test]
    fn spec_round_trips_through_json() {
        let dag = parse(DIAMOND).unwrap();
        let json = serde_json::to_string(dag.spec()).unwrap();
        let back: DagSpec = serde_json::from_str(&json).unwrap();
        assert_eq!(&back, dag.spec());
    }

    #[test]
    fn renders_dot() {
        let dot = parse(DIAMOND).unwrap().to_dot();
        assert!(dot.starts_with("digraph"));
        assert!(dot.contains("\"d\""));
    }

    #[test]
    fn parses_trigger_rules() {
        let dag = parse(
            r#"
name: rules
tasks:
  - { id: a, run: { type: process, command: ["true"] } }
  - { id: cleanup, depends_on: [a], trigger_rule: all_done, run: { type: process, command: ["true"] } }
  - { id: alert, depends_on: [a], trigger_rule: one_failed, run: { type: process, command: ["true"] } }
"#,
        )
        .unwrap();
        assert_eq!(dag.task("a").unwrap().trigger_rule, TriggerRule::AllSuccess);
        assert_eq!(
            dag.task("cleanup").unwrap().trigger_rule,
            TriggerRule::AllDone
        );
        assert_eq!(
            dag.task("alert").unwrap().trigger_rule,
            TriggerRule::OneFailed
        );

        let bad = parse(
            r#"
name: rules
tasks:
  - { id: a, trigger_rule: sometimes, run: { type: process, command: ["true"] } }
"#,
        );
        assert!(matches!(bad, Err(DagError::Yaml(_))));
    }

    fn scheduled(schedule: &str) -> Result<Dag, DagError> {
        parse(&format!(
            "name: s\nschedule: \"{schedule}\"\ntasks:\n  - {{ id: a, run: {{ type: process, command: [\"true\"] }} }}\n"
        ))
    }

    fn utc(s: &str) -> DateTime<Utc> {
        s.parse().unwrap()
    }

    #[test]
    fn computes_next_fire_times() {
        let daily = scheduled("0 0 * * *").unwrap();
        assert_eq!(
            daily.next_fire_after(utc("2026-01-01T12:00:00Z")),
            Some(utc("2026-01-02T00:00:00Z"))
        );
        // Strictly after: firing exactly on a boundary moves to the next one.
        assert_eq!(
            daily.next_fire_after(utc("2026-01-02T00:00:00Z")),
            Some(utc("2026-01-03T00:00:00Z"))
        );
        let every_10s = scheduled("*/10 * * * * *").unwrap();
        assert_eq!(
            every_10s.next_fire_after(utc("2026-01-01T12:00:05Z")),
            Some(utc("2026-01-01T12:00:10Z"))
        );
        assert_eq!(parse(DIAMOND).unwrap().next_fire_after(Utc::now()), None);
    }

    #[test]
    fn rejects_invalid_schedules() {
        for bad in ["every day", "61 * * * *", ""] {
            assert!(
                matches!(scheduled(bad), Err(DagError::InvalidSchedule { .. })),
                "{bad:?} was accepted"
            );
        }
    }

    #[test]
    fn parses_empty_tasks() {
        let dag = parse("name: e\ntasks:\n  - { id: join, run: { type: empty } }\n").unwrap();
        assert_eq!(dag.task("join").unwrap().run, RunnerSpec::Empty);
    }

    #[test]
    fn index_accessors_agree_with_ids() {
        let dag = parse(DIAMOND).unwrap();
        let ids = |ps: Vec<usize>| {
            let mut v: Vec<_> = ps
                .into_iter()
                .map(|p| dag.spec().tasks[p].id.as_str())
                .collect();
            v.sort();
            v
        };
        let d = dag.position("d").unwrap();
        assert_eq!(dag.spec().tasks[d].id, "d");
        assert_eq!(ids(dag.upstream_positions(d).collect()), ["b", "c"]);
        let a = dag.position("a").unwrap();
        assert_eq!(ids(dag.downstream_positions(a).collect()), ["b", "c"]);
        assert_eq!(dag.upstream_positions(a).count(), 0);
        assert_eq!(dag.position("nope"), None);
    }
}
