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
//! It also says where this environment's alerts go (`notifications`, see
//! [`NotificationTarget`]) and where its web UI is, for links in them:
//!
//! ```yaml
//! ui_url: https://sewers.example.com
//! notifications:
//!   - name: oncall
//!     url: ${SLACK_WEBHOOK}          # environment variables are expanded
//!     format: slack
//!     events: [run_failed, breaker_opened]
//!     dags: ["billing_*"]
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
    /// The web UI's address, for links in notifications.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ui_url: Option<String>,
    /// Where to send alerts.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notifications: Vec<NotificationTarget>,
    /// Tokens for tasks (see [`crate::identity`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity: Option<crate::identity::IdentityConfig>,
}

/// A webhook that is sent some events.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NotificationTarget {
    /// Names it in logs, and in the store's record of what was sent.
    pub name: String,
    /// Where events are POSTed (`http://` or `https://`).
    pub url: String,
    #[serde(default)]
    pub format: NotificationFormat,
    /// Which events (default: failed runs and opened breakers).
    #[serde(default = "default_events")]
    pub events: Vec<NotificationEvent>,
    /// Only events of these DAGs (a trailing `*` matches a prefix); default
    /// all. Breakers belong to no DAG, and pass any filter.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dags: Vec<String>,
    /// Extra request headers, e.g. `Authorization`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, String>,
}

impl NotificationTarget {
    /// Whether events of DAG `dag` (none for a breaker) go here.
    pub fn wants_dag(&self, dag: Option<&str>) -> bool {
        let Some(dag) = dag else { return true };
        self.dags.is_empty()
            || self.dags.iter().any(|p| match p.strip_suffix('*') {
                Some(prefix) => dag.starts_with(prefix),
                None => p == dag,
            })
    }
}

fn default_events() -> Vec<NotificationEvent> {
    vec![
        NotificationEvent::RunFailed,
        NotificationEvent::BreakerOpened,
    ]
}

/// The body a webhook gets.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NotificationFormat {
    /// The event as JSON, for programs.
    #[default]
    Json,
    /// `{"text": …}`: a message for Slack (and Mattermost) incoming
    /// webhooks.
    Slack,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NotificationEvent {
    /// A run failed.
    RunFailed,
    /// A run succeeded.
    RunSucceeded,
    /// A task failed for good (no retries left).
    TaskFailed,
    /// A pool's circuit breaker opened: its tasks are held back.
    BreakerOpened,
}

impl Environment {
    /// Reads an environment file (YAML), expanding `${VAR}` in webhooks'
    /// URLs and headers from the process environment.
    pub fn from_yaml_file(path: &std::path::Path) -> Result<Self, String> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| format!("cannot read {}: {e}", path.display()))?;
        Self::from_yaml_str(&text, |var| std::env::var(var).ok())
            .map_err(|e| format!("{}: {e}", path.display()))
    }

    /// Parses an environment file, expanding `${VAR}` with `vars`.
    pub fn from_yaml_str(
        text: &str,
        vars: impl Fn(&str) -> Option<String>,
    ) -> Result<Self, String> {
        let mut env: Self = serde_yaml_ng::from_str(text).map_err(|e| e.to_string())?;
        let mut names = std::collections::BTreeSet::new();
        for target in &mut env.notifications {
            let name = target.name.clone();
            if !names.insert(name.clone()) {
                return Err(format!("two notifications are named `{name}`"));
            }
            let expand =
                |s: &str| expand_vars(s, &vars).map_err(|e| format!("notification `{name}`: {e}"));
            target.url = expand(&target.url)?;
            if !(target.url.starts_with("http://") || target.url.starts_with("https://")) {
                return Err(format!(
                    "notification `{name}`: the url must start with http:// or https://"
                ));
            }
            for value in target.headers.values_mut() {
                *value = expand(value)?;
            }
        }
        if let Some(identity) = &env.identity {
            identity.check().map_err(|e| format!("identity: {e}"))?;
        }
        Ok(env)
    }
}

/// `text` with every `${VAR}` replaced by `vars(VAR)`.
fn expand_vars(text: &str, vars: impl Fn(&str) -> Option<String>) -> Result<String, String> {
    let mut out = String::new();
    let mut rest = text;
    while let Some(start) = rest.find("${") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let end = after
            .find('}')
            .ok_or_else(|| format!("unclosed `${{` in `{text}`"))?;
        let var = &after[..end];
        out.push_str(&vars(var).ok_or_else(|| format!("${{{var}}} is not set"))?);
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    Ok(out)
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

    #[test]
    fn notifications_have_defaults_and_expand_variables() {
        let yaml = r#"
ui_url: https://sewers.example.com
notifications:
  - name: oncall
    url: ${HOOK}/services/x
    headers: { Authorization: "Bearer ${TOKEN}" }
  - name: billing
    url: http://alerts.local/in
    format: slack
    events: [task_failed]
    dags: ["billing_*", etl]
"#;
        let vars = |v: &str| match v {
            "HOOK" => Some("https://hooks.slack.com".to_owned()),
            "TOKEN" => Some("s3cret".to_owned()),
            _ => None,
        };
        let env = Environment::from_yaml_str(yaml, vars).unwrap();
        assert_eq!(env.ui_url.as_deref(), Some("https://sewers.example.com"));
        let [oncall, billing] = env.notifications.as_slice() else {
            panic!("{env:?}")
        };
        assert_eq!(oncall.url, "https://hooks.slack.com/services/x");
        assert_eq!(oncall.headers["Authorization"], "Bearer s3cret");
        assert_eq!(oncall.format, NotificationFormat::Json);
        assert_eq!(
            oncall.events,
            [
                NotificationEvent::RunFailed,
                NotificationEvent::BreakerOpened
            ]
        );
        assert!(oncall.wants_dag(Some("anything")));
        assert_eq!(billing.format, NotificationFormat::Slack);
        assert!(billing.wants_dag(Some("billing_daily")));
        assert!(billing.wants_dag(Some("etl")));
        assert!(!billing.wants_dag(Some("etl2")));
        assert!(billing.wants_dag(None), "breakers belong to no DAG");
    }

    #[test]
    fn an_identity_section_is_read_and_checked() {
        let yaml = "identity:\n  issuer: https://sewers.example.com\n  ttl: 10m\n  aws: { role: \"arn:aws:iam::1:role/{dag}\" }\n";
        let env = Environment::from_yaml_str(yaml, |_| None).unwrap();
        let identity = env.identity.unwrap();
        assert_eq!(identity.ttl(), std::time::Duration::from_secs(600));
        assert_eq!(identity.aws.unwrap().role, "arn:aws:iam::1:role/{dag}");
        let err = Environment::from_yaml_str("identity: { issuer: sewers }", |_| None).unwrap_err();
        assert!(err.starts_with("identity: "), "{err}");
    }

    #[test]
    fn bad_notifications_are_refused() {
        for (yaml, needle) in [
            (
                "notifications: [{ name: a, url: \"${NOPE}\" }]",
                "${NOPE} is not set",
            ),
            ("notifications: [{ name: a, url: ftp://x }]", "http"),
            (
                "notifications: [{ name: a, url: http://x }, { name: a, url: http://y }]",
                "two notifications are named `a`",
            ),
            (
                "notifications: [{ name: a, url: http://x, events: [sometimes] }]",
                "sometimes",
            ),
            (
                "notifications: [{ name: a, url: \"http://${X\" }]",
                "unclosed",
            ),
        ] {
            let err = Environment::from_yaml_str(yaml, |_| None).unwrap_err();
            assert!(err.contains(needle), "{yaml}: {err}");
        }
    }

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
