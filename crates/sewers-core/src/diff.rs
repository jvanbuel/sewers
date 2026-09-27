//! What changed between two definitions of a DAG, for people: its own
//! settings, and its tasks added, removed or changed, down to the setting
//! (`run.image`, `defaults.retries`) with the old and new values.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::dag::DagSpec;

/// A setting that differs; `old` or `new` is missing if it was added or
/// removed.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FieldChange {
    /// Dotted path, e.g. `run.image`; lists are compared whole.
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub old: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub new: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskChange {
    pub task_id: String,
    pub fields: Vec<FieldChange>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DagDiff {
    /// The DAG's own settings (everything but `tasks`).
    pub fields: Vec<FieldChange>,
    /// In the new definition's order.
    pub tasks_added: Vec<String>,
    /// In the old definition's order.
    pub tasks_removed: Vec<String>,
    /// In the new definition's order.
    pub tasks_changed: Vec<TaskChange>,
}

impl DagDiff {
    pub fn is_empty(&self) -> bool {
        self.fields.is_empty()
            && self.tasks_added.is_empty()
            && self.tasks_removed.is_empty()
            && self.tasks_changed.is_empty()
    }
}

/// What changed from `old` (none: the first definition) to `new`.
pub fn diff(old: Option<&DagSpec>, new: &DagSpec) -> DagDiff {
    let json = |spec: &DagSpec| serde_json::to_value(spec).expect("serialisable");
    let (old, new) = (old.map(json).unwrap_or(Value::Null), json(new));
    let tasks = |dag: &Value| -> Vec<(String, Value)> {
        dag.get("tasks")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .map(|t| (t["id"].as_str().unwrap_or_default().to_owned(), t.clone()))
            .collect()
    };
    let (old_tasks, new_tasks) = (tasks(&old), tasks(&new));
    let find = |tasks: &[(String, Value)], id: &str| {
        tasks.iter().find(|(t, _)| t == id).map(|(_, v)| v.clone())
    };
    let mut d = DagDiff {
        fields: changes(&old, &new, &["name", "tasks"]),
        ..DagDiff::default()
    };
    for (id, task) in &new_tasks {
        match find(&old_tasks, id) {
            None => d.tasks_added.push(id.clone()),
            Some(before) => {
                let fields = changes(&before, task, &["id"]);
                if !fields.is_empty() {
                    d.tasks_changed.push(TaskChange {
                        task_id: id.clone(),
                        fields,
                    });
                }
            }
        }
    }
    for (id, _) in &old_tasks {
        if find(&new_tasks, id).is_none() {
            d.tasks_removed.push(id.clone());
        }
    }
    d
}

/// The settings that differ between two objects, by path, leaving out the
/// top-level keys in `skip`.
fn changes(old: &Value, new: &Value, skip: &[&str]) -> Vec<FieldChange> {
    let mut before = std::collections::BTreeMap::new();
    let mut after = std::collections::BTreeMap::new();
    flatten("", old, skip, &mut before);
    flatten("", new, skip, &mut after);
    let paths: std::collections::BTreeSet<&String> = before.keys().chain(after.keys()).collect();
    paths
        .into_iter()
        .filter(|p| before.get(*p) != after.get(*p))
        .map(|p| FieldChange {
            path: p.clone(),
            old: before.get(p).cloned(),
            new: after.get(p).cloned(),
        })
        .collect()
}

/// Objects become dotted paths; anything else (lists too) is a value.
fn flatten(
    prefix: &str,
    v: &Value,
    skip: &[&str],
    out: &mut std::collections::BTreeMap<String, Value>,
) {
    match v {
        Value::Object(map) => {
            for (k, v) in map {
                if prefix.is_empty() && skip.contains(&k.as_str()) {
                    continue;
                }
                let path = if prefix.is_empty() {
                    k.clone()
                } else {
                    format!("{prefix}.{k}")
                };
                flatten(&path, v, &[], out);
            }
        }
        Value::Null if prefix.is_empty() => {}
        v => {
            out.insert(prefix.to_owned(), v.clone());
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn spec(v: Value) -> DagSpec {
        serde_json::from_value(v).unwrap()
    }

    fn change(path: &str, old: Option<Value>, new: Option<Value>) -> FieldChange {
        FieldChange {
            path: path.into(),
            old,
            new,
        }
    }

    #[test]
    fn nothing_changed() {
        let a = spec(json!({ "name": "d", "tasks": [{ "id": "t", "run": { "type": "empty" } }] }));
        assert!(diff(Some(&a), &a).is_empty());
    }

    #[test]
    fn settings_tasks_and_their_settings() {
        let old = spec(json!({
            "name": "etl",
            "schedule": "0 3 * * *",
            "defaults": { "retries": 1 },
            "tasks": [
                { "id": "extract", "run": { "type": "process", "command": ["x"] } },
                { "id": "load", "depends_on": ["extract"], "run": { "type": "k8s", "image": "etl:1.3", "namespace": "data" } },
                { "id": "gone", "run": { "type": "empty" } },
            ],
        }));
        let new = spec(json!({
            "name": "etl",
            "schedule": "0 4 * * *",
            "description": "Nightly",
            "defaults": { "retries": 2 },
            "tasks": [
                { "id": "extract", "run": { "type": "process", "command": ["x"] } },
                { "id": "check", "run": { "type": "empty" } },
                { "id": "load", "depends_on": ["extract", "check"], "run": { "type": "k8s", "image": "etl:1.4" } },
            ],
        }));
        let d = diff(Some(&old), &new);
        assert_eq!(
            d.fields,
            [
                change("defaults.retries", Some(json!(1)), Some(json!(2))),
                change("description", None, Some(json!("Nightly"))),
                change(
                    "schedule",
                    Some(json!("0 3 * * *")),
                    Some(json!("0 4 * * *"))
                ),
            ]
        );
        assert_eq!(d.tasks_added, ["check"]);
        assert_eq!(d.tasks_removed, ["gone"]);
        assert_eq!(
            d.tasks_changed,
            [TaskChange {
                task_id: "load".into(),
                fields: vec![
                    change(
                        "depends_on",
                        Some(json!(["extract"])),
                        Some(json!(["extract", "check"]))
                    ),
                    change("run.image", Some(json!("etl:1.3")), Some(json!("etl:1.4"))),
                    change("run.namespace", Some(json!("data")), None),
                ],
            }]
        );
    }

    #[test]
    fn the_first_version_adds_everything() {
        let new = spec(json!({ "name": "d", "schedule": "@daily", "tasks": [
            { "id": "a", "run": { "type": "empty" } },
            { "id": "b", "run": { "type": "empty" } },
        ] }));
        let d = diff(None, &new);
        assert_eq!(d.tasks_added, ["a", "b"]);
        assert!(
            d.fields
                .iter()
                .any(|f| f.path == "schedule" && f.old.is_none())
        );
        assert!(d.tasks_removed.is_empty() && d.tasks_changed.is_empty());
    }
}
