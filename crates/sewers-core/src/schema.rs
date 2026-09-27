//! The JSON Schema of a DAG: the one spec every SDK is generated from.
//!
//! It is derived from the Rust types that load DAGs (so it can't drift from
//! what sewers accepts), with each task's `run` being one of the registered
//! runners' settings, told apart by `type`. Runners describe their settings
//! with [`crate::TaskRunner::config_schema`]; plugins with their
//! `describe` answer.

use serde_json::Value;

use crate::runner::RunnerRegistry;

/// The schema of a DAG file for the runners in `runners`.
pub fn dag_schema(runners: &RunnerRegistry) -> Value {
    dag_schema_for(runners.kinds().into_iter().map(|kind| {
        let runner = runners.get(kind).expect("listed");
        (kind.to_owned(), runner.config_schema())
    }))
}

/// The schema of a DAG file for runners given by their `type` and their
/// settings' schema (`None`: any settings), in that order.
pub fn dag_schema_for(runners: impl IntoIterator<Item = (String, Option<Value>)>) -> Value {
    let generator = schemars::generate::SchemaSettings::draft2020_12().into_generator();
    let mut schema = generator
        .into_root_schema_for::<crate::dag::DagSpec>()
        .to_value();
    let variants: Vec<Value> = runners
        .into_iter()
        .map(|(kind, config)| run_variant(&kind, config))
        .collect();
    schema["$defs"]["Run"] = serde_json::json!({
        "description": "How the task runs: a runner `type`, and that runner's settings.",
        "oneOf": variants,
    });
    schema
}

/// `{ type: <kind>, ...settings }`.
fn run_variant(kind: &str, config: Option<Value>) -> Value {
    let mut v = match config {
        Some(Value::Object(m)) => m,
        _ => serde_json::Map::from_iter([("additionalProperties".into(), Value::Bool(true))]),
    };
    v.remove("$schema");
    v.insert("type".into(), "object".into());
    v.insert("title".into(), title(kind).into());
    let props = v
        .entry("properties")
        .or_insert_with(|| Value::Object(Default::default()));
    props
        .as_object_mut()
        .expect("properties is an object")
        .insert("type".into(), serde_json::json!({ "const": kind }));
    let mut required = vec![Value::from("type")];
    if let Some(Value::Array(r)) = v.get("required") {
        required.extend(r.iter().cloned());
    }
    v.insert("required".into(), Value::Array(required));
    Value::Object(v)
}

/// `k8s` -> `K8s`, `object-store` -> `ObjectStore`.
fn title(kind: &str) -> String {
    kind.split(['-', '_'])
        .map(|w| {
            let mut c = w.chars();
            c.next()
                .map(|f| f.to_uppercase().chain(c).collect::<String>())
                .unwrap_or_default()
        })
        .collect()
}

/// The schema of a runner's settings, from its Rust type: self-contained
/// (no `$ref`s), for [`crate::TaskRunner::config_schema`].
pub fn config_schema_of<T: schemars::JsonSchema>() -> Value {
    let mut schema = schemars::generate::SchemaSettings::draft2020_12()
        .with(|s| s.inline_subschemas = true)
        .into_generator()
        .into_root_schema_for::<T>()
        .to_value();
    if let Some(m) = schema.as_object_mut() {
        m.remove("$schema");
        m.remove("title");
    }
    schema
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::Arc;

    use serde::Deserialize;
    use serde_json::json;

    use super::*;
    use crate::runner::{ConfigError, RunConfig, RunFuture, TaskContext, TaskOutcome, TaskRunner};

    /// A runner with typed settings.
    #[derive(Deserialize, schemars::JsonSchema)]
    #[serde(deny_unknown_fields)]
    #[allow(dead_code)]
    struct ShellConfig {
        /// The command line.
        script: String,
        #[serde(default)]
        env: std::collections::BTreeMap<String, String>,
        #[serde(default)]
        limits: Option<Limits>,
    }

    #[derive(Deserialize, schemars::JsonSchema)]
    #[allow(dead_code)]
    struct Limits {
        cpu: u32,
    }

    struct Shell;
    struct Opaque;

    impl TaskRunner for Shell {
        fn kind(&self) -> &str {
            "shell"
        }
        fn config_schema(&self) -> Option<Value> {
            Some(config_schema_of::<ShellConfig>())
        }
        fn prepare(&self, _: &mut RunConfig, _: &Path) -> Result<(), ConfigError> {
            Ok(())
        }
        fn run<'a>(&'a self, _: &'a RunConfig, _: &'a TaskContext) -> RunFuture<'a> {
            Box::pin(std::future::ready(TaskOutcome::Success))
        }
    }

    impl TaskRunner for Opaque {
        fn kind(&self) -> &str {
            "opaque"
        }
        fn prepare(&self, _: &mut RunConfig, _: &Path) -> Result<(), ConfigError> {
            Ok(())
        }
        fn run<'a>(&'a self, _: &'a RunConfig, _: &'a TaskContext) -> RunFuture<'a> {
            Box::pin(std::future::ready(TaskOutcome::Success))
        }
    }

    fn schema() -> Value {
        let mut r = RunnerRegistry::new();
        r.register_arc(Arc::new(Shell));
        r.register_arc(Arc::new(Opaque));
        dag_schema(&r)
    }

    fn def<'a>(s: &'a Value, name: &str) -> &'a Value {
        &s["$defs"][name]
    }

    #[test]
    fn the_schema_is_the_dag_spec() {
        let s = schema();
        assert_eq!(s["$schema"], "https://json-schema.org/draft/2020-12/schema");
        assert_eq!(s["title"], "Dag");
        assert_eq!(s["required"], json!(["name", "tasks"]));
        assert_eq!(s["additionalProperties"], false);
        assert_eq!(s["properties"]["tasks"]["items"]["$ref"], "#/$defs/Task");
        let task = def(&s, "Task");
        assert_eq!(task["required"], json!(["id", "run"]));
        assert_eq!(task["properties"]["run"]["$ref"], "#/$defs/Run");
        // Doc comments become descriptions.
        assert!(
            task["properties"]["outputs"]["description"]
                .as_str()
                .unwrap()
                .contains("Assets this task writes")
        );
        // Enums are one of their spellings, each with its description.
        let rule = def(&s, "TriggerRule");
        let rules: Vec<&str> = rule["oneOf"]
            .as_array()
            .map(|a| a.iter().map(|v| v["const"].as_str().unwrap()).collect())
            .unwrap_or_default();
        assert!(
            rules.contains(&"all_success") && rules.contains(&"one_failed"),
            "{rule}"
        );
        // Partitions are one of their kinds, each a single key.
        let parts = def(&s, "Partitions");
        let kinds: Vec<&Value> = parts["oneOf"].as_array().unwrap().iter().collect();
        assert_eq!(kinds.len(), 4, "{parts}");
        for k in kinds {
            assert_eq!(k["required"].as_array().unwrap().len(), 1, "{k}");
        }
    }

    #[test]
    fn a_tasks_run_is_one_of_the_runners_settings() {
        let s = schema();
        let runs = def(&s, "Run")["oneOf"].as_array().unwrap();
        let by_type = |t: &str| {
            runs.iter()
                .find(|r| r["properties"]["type"]["const"] == t)
                .unwrap_or_else(|| panic!("no `{t}` in {runs:?}"))
        };
        let shell = by_type("shell");
        assert_eq!(shell["title"], "Shell");
        assert_eq!(shell["required"], json!(["type", "script"]));
        assert_eq!(shell["additionalProperties"], false);
        assert_eq!(
            shell["properties"]["script"]["description"],
            "The command line."
        );
        // Self-contained: nested types are inlined, not referenced.
        assert_eq!(
            shell["properties"]["limits"]["type"],
            json!(["object", "null"]),
            "{shell}"
        );
        assert_eq!(
            shell["properties"]["limits"]["required"],
            json!(["cpu"]),
            "{shell}"
        );
        assert!(!shell.to_string().contains("$ref"), "{shell}");
        // A runner that doesn't describe its settings takes any.
        let opaque = by_type("opaque");
        assert_eq!(opaque["required"], json!(["type"]));
        assert_eq!(opaque["additionalProperties"], true);
        // `empty` is always there, and takes nothing.
        assert_eq!(by_type("empty")["additionalProperties"], false);
    }
}
