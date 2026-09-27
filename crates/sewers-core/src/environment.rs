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
//! The defaults are applied when the DAG is loaded, so the stored snapshot
//! holds each task's complete settings: a run is re-run as it ran.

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
    fn the_environment_fills_in_each_runners_settings() {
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
        let zone = |i: usize| dag.spec().tasks[i].run.config.get("zone").cloned();
        // In the snapshot: each task's complete settings.
        assert_eq!(zone(0), Some("eu-west".into()));
        assert_eq!(zone(1), Some("us".into()), "the task's own wins");
        assert_eq!(zone(2), None, "other runners are left alone");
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
