//! Settings that differ between environments but not between tasks: which
//! Kubernetes context and namespace, which Docker network, which service
//! account. A DAG names the runner each task uses (`type: k8s`); the
//! environment file fills in that runner's settings for every such task.
//! A task's own settings win.
//!
//! ```yaml
//! runners:
//!   k8s: { context: prod-eu, namespace: data, service_account: etl }
//!   docker: { network: host }
//! ```
//!
//! Task-specific settings live in the DAG and are frozen in the stored
//! snapshot; the environment's are environment-wide, and are filled in
//! from the current environment each time a task is dispatched. So
//! rotating a service account applies to re-runs of old runs too, and
//! editing the environment doesn't change any DAG's version. Loading a DAG
//! still checks each task with the environment filled in.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::runner::RunConfig;

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Environment {
    /// Default settings by runner type.
    #[serde(default)]
    pub runners: BTreeMap<String, RunConfig>,
}

impl Environment {
    /// Reads an environment file (YAML).
    pub fn from_yaml_file(path: &std::path::Path) -> Result<Self, String> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| format!("cannot read {}: {e}", path.display()))?;
        serde_yaml_ng::from_str(&text).map_err(|e| format!("{}: {e}", path.display()))
    }
}

/// A task's settings with `defaults` filled in: the task's own settings
/// win; maps (like `env` or `labels`) are merged key by key, the task's
/// keys winning; anything else (a list, a string) is the task's if it has
/// one.
/// What of a `prepared` config is the task's own: the keys its `raw`
/// settings had (with the values `prepare` made of them), and of maps only
/// the task's own entries. The rest came from the environment, which is
/// applied again when the task is dispatched.
pub fn own_part(prepared: &RunConfig, raw: &RunConfig) -> RunConfig {
    use serde_json::Value;
    let mut own = RunConfig::new();
    for (key, mine) in raw {
        let Some(value) = prepared.get(key) else {
            continue;
        };
        let value = match (value, mine) {
            (Value::Object(all), Value::Object(mine)) => Value::Object(
                all.iter()
                    .filter(|(k, _)| mine.contains_key(*k))
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
            ),
            _ => value.clone(),
        };
        own.insert(key.clone(), value);
    }
    own
}

pub fn with_defaults(defaults: &RunConfig, config: RunConfig) -> RunConfig {
    use serde_json::Value;
    let mut out = defaults.clone();
    for (key, value) in config {
        match (out.get_mut(&key), value) {
            (Some(Value::Object(base)), Value::Object(task)) => base.extend(task),
            (_, value) => {
                out.insert(key, value);
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::Arc;

    use super::*;
    use crate::dag::{Dag, DagError};
    use crate::runner::{
        ConfigError, RunFuture, RunnerRegistry, TaskContext, TaskOutcome, TaskRunner,
    };

    fn cfg(json: &str) -> RunConfig {
        serde_json::from_str(json).unwrap()
    }

    #[test]
    fn the_task_wins_and_maps_are_merged() {
        let defaults = cfg(
            r#"{"namespace":"data","env":{"TIER":"batch","REGION":"eu"},"args":["--x"],"sa":"etl"}"#,
        );
        let task = cfg(r#"{"namespace":"finance","env":{"REGION":"us"},"args":[],"image":"i"}"#);
        assert_eq!(
            with_defaults(&defaults, task),
            cfg(
                r#"{"namespace":"finance","env":{"TIER":"batch","REGION":"us"},
                    "args":[],"image":"i","sa":"etl"}"#
            )
        );
        assert_eq!(
            with_defaults(&RunConfig::new(), cfg(r#"{"a":1}"#)),
            cfg(r#"{"a":1}"#)
        );
    }

    /// Runs tasks in a `zone`, which it requires.
    struct Zoned;

    impl TaskRunner for Zoned {
        fn kind(&self) -> &str {
            "zoned"
        }
        fn prepare(&self, config: &mut RunConfig, _: &Path) -> Result<(), ConfigError> {
            if config.contains_key("zone") {
                Ok(())
            } else {
                Err(ConfigError::new("`zone` is required"))
            }
        }
        fn run<'a>(&'a self, _: &'a RunConfig, _: &'a TaskContext) -> RunFuture<'a> {
            Box::pin(std::future::ready(TaskOutcome::Success))
        }
    }

    fn registry() -> RunnerRegistry {
        let mut r = RunnerRegistry::new();
        r.register_arc(Arc::new(Zoned));
        r
    }

    const DAG: &str = "name: d\ntasks:\n\
        - { id: a, run: { type: zoned } }\n\
        - { id: b, run: { type: zoned, zone: us } }\n\
        - { id: c, run: { type: empty } }\n";

    #[test]
    fn the_environment_is_checked_at_load_and_applied_at_dispatch() {
        // Without it, the task is incomplete.
        let err = Dag::from_yaml_str(DAG, Path::new("/"), &registry()).unwrap_err();
        assert!(
            matches!(err, DagError::InvalidRunConfig { ref task, .. } if task == "a"),
            "{err}"
        );

        let mut r = registry();
        let env: Environment =
            serde_yaml_ng::from_str("runners:\n  zoned: { zone: eu-west }\n").unwrap();
        r.set_environment(&env).unwrap();
        let dag = Dag::from_yaml_str(DAG, Path::new("/"), &r).unwrap();
        let own = |i: usize| dag.spec().tasks[i].run.config.get("zone").cloned();
        // The snapshot holds each task's own settings only...
        assert_eq!(own(0), None);
        assert_eq!(own(1), Some("us".into()));
        // ...and the environment's are filled in when a task is dispatched,
        // from whatever the environment is then.
        let zone = |r: &RunnerRegistry, i: usize| {
            let run = &dag.spec().tasks[i].run;
            r.resolve(&run.kind, &run.config).get("zone").cloned()
        };
        assert_eq!(zone(&r, 0), Some("eu-west".into()));
        assert_eq!(zone(&r, 1), Some("us".into()), "the task's own wins");
        let mut moved = registry();
        moved
            .set_environment(
                &serde_yaml_ng::from_str("runners:\n  zoned: { zone: eu-north }\n").unwrap(),
            )
            .unwrap();
        assert_eq!(zone(&moved, 0), Some("eu-north".into()));
        assert_eq!(
            r.resolve("empty", &RunConfig::new()),
            RunConfig::new(),
            "other runners are left alone"
        );
    }

    #[test]
    fn a_tasks_own_part_keeps_what_prepare_made_of_it() {
        let raw = cfg(r#"{"path":"./data","env":{"A":"1"}}"#);
        // As prepared, with the environment filled in and a path resolved.
        let prepared =
            cfg(r#"{"path":"/dags/data","env":{"A":"1","B":"2"},"zone":"eu","extra":true}"#);
        assert_eq!(
            own_part(&prepared, &raw),
            cfg(r#"{"path":"/dags/data","env":{"A":"1"}}"#)
        );
    }

    #[test]
    fn an_environment_names_runners_that_exist() {
        let env: Environment =
            serde_yaml_ng::from_str("runners:\n  nomad: { region: eu }\n").unwrap();
        let err = registry().set_environment(&env).unwrap_err();
        assert!(err.0.contains("nomad"), "{err}");
        assert!(serde_yaml_ng::from_str::<Environment>("runner: {}\n").is_err());
    }
}
