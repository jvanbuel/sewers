//! Portable payloads: *what* a task runs, as data that more than one
//! backend can run. A DAG says `type: container`; the deployment says which
//! backend runs containers (Docker on a laptop, Kubernetes in production),
//! and loading the DAG *lowers* each such task to that backend's own
//! settings. The stored snapshot records the backend, so a run is re-run
//! where it ran.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::runner::RunConfig;

/// `type: container`: an image, a command, variables and what it needs.
pub const CONTAINER: &str = "container";

/// Every payload type.
pub const KINDS: &[&str] = &[CONTAINER];

/// A container to run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Container {
    pub image: String,
    /// Replaces the image's entrypoint.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub command: Vec<String>,
    /// Replaces the image's arguments (`CMD`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub args: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resources: Option<Resources>,
}

/// What a container needs, in Kubernetes' quantities: `cpu` in cores
/// (`2`, `1.5`, `500m`), `memory` in bytes (`512Mi`, `2Gi`, `1G`, `1000`).
/// Each backend translates them (a request and a limit on Kubernetes,
/// `--cpus` and `--memory` on Docker).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Resources {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory: Option<String>,
}

/// A container payload's own fields, which a binding's settings can't set.
/// (`env` can be both: the task's variables win.)
pub const CONTAINER_FIELDS: &[&str] = &["image", "command", "args", "resources"];

impl Container {
    pub fn check(&self) -> Result<(), String> {
        if self.image.trim().is_empty() {
            return Err("`image` must not be empty".into());
        }
        if let Some(r) = &self.resources {
            if let Some(cpu) = &r.cpu {
                cpu_millis(cpu)?;
            }
            if let Some(memory) = &r.memory {
                memory_bytes(memory)?;
            }
        }
        Ok(())
    }
}

fn digits(s: &str) -> Option<u64> {
    (!s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
        .then(|| s.parse().ok())
        .flatten()
}

/// Parses a CPU quantity into thousandths of a core.
pub fn cpu_millis(q: &str) -> Result<u64, String> {
    let bad = || format!("`{q}` is not a CPU quantity (like 2, 1.5 or 500m)");
    if let Some(m) = q.strip_suffix('m') {
        return digits(m).ok_or_else(bad);
    }
    let (whole, frac) = q.split_once('.').unwrap_or((q, ""));
    let whole = digits(whole).ok_or_else(bad)?;
    let frac = match frac.len() {
        0 if !q.contains('.') => 0,
        1..=3 => digits(frac).ok_or_else(bad)? * 10u64.pow(3 - frac.len() as u32),
        _ => return Err(bad()),
    };
    whole
        .checked_mul(1000)
        .and_then(|w| w.checked_add(frac))
        .ok_or_else(bad)
}

/// Parses a memory quantity into bytes.
pub fn memory_bytes(q: &str) -> Result<u64, String> {
    const UNITS: &[(&str, u64)] = &[
        ("Ki", 1 << 10),
        ("Mi", 1 << 20),
        ("Gi", 1 << 30),
        ("Ti", 1 << 40),
        ("k", 1_000),
        ("M", 1_000_000),
        ("G", 1_000_000_000),
        ("T", 1_000_000_000_000),
    ];
    let bad = || format!("`{q}` is not a memory quantity (like 512Mi, 2Gi or 1G)");
    let (number, scale) = UNITS
        .iter()
        .find_map(|(unit, scale)| q.strip_suffix(unit).map(|n| (n, *scale)))
        .unwrap_or((q, 1));
    digits(number)
        .and_then(|n| n.checked_mul(scale))
        .ok_or_else(bad)
}

/// Checks a task's `run:` settings (without `type`) as a payload of `kind`.
pub fn check(kind: &str, config: &RunConfig) -> Result<(), String> {
    match kind {
        CONTAINER => serde_json::from_value::<Container>(serde_json::Value::Object(config.clone()))
            .map_err(|e| e.to_string())?
            .check(),
        _ => Err(format!(
            "`{kind}` is not a payload type (known: {})",
            KINDS.join(", ")
        )),
    }
}

/// The fields a task's payload of `kind` owns.
pub fn fields(kind: &str) -> &'static [&'static str] {
    match kind {
        CONTAINER => CONTAINER_FIELDS,
        _ => &[],
    }
}

/// Which backend runs each payload type, and with what settings: part of
/// how sewers is deployed, not of the DAGs.
///
/// ```yaml
/// bind:
///   container:
///     backend: k8s
///     settings: { namespace: data, context: prod }
/// ```
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Deployment {
    #[serde(default)]
    pub bind: BTreeMap<String, Binding>,
}

impl Deployment {
    /// Reads a deployment file (YAML).
    pub fn from_yaml_file(path: &std::path::Path) -> Result<Self, String> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| format!("cannot read {}: {e}", path.display()))?;
        serde_yaml_ng::from_str(&text).map_err(|e| format!("{}: {e}", path.display()))
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Binding {
    /// The runner type (built in or a plugin) that runs this payload.
    pub backend: String,
    /// The backend's settings for every task of this payload type (where
    /// to run them: a namespace, a network); the task's payload can't set
    /// them.
    #[serde(default)]
    pub settings: RunConfig,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;
    use std::sync::Arc;

    use crate::dag::{Dag, DagError};
    use crate::runner::{
        ConfigError, RunFuture, RunnerRegistry, TaskContext, TaskOutcome, TaskRunner,
    };

    #[test]
    fn quantities_read_like_kubernetes() {
        assert_eq!(cpu_millis("2"), Ok(2000));
        assert_eq!(cpu_millis("1.5"), Ok(1500));
        assert_eq!(cpu_millis("500m"), Ok(500));
        assert_eq!(cpu_millis("0.25"), Ok(250));
        for bad in ["", "m", "lots", "-1", "1.5m", "1e3"] {
            assert!(cpu_millis(bad).is_err(), "{bad:?}");
        }
        assert_eq!(memory_bytes("1000"), Ok(1000));
        assert_eq!(memory_bytes("512Mi"), Ok(512 << 20));
        assert_eq!(memory_bytes("2Gi"), Ok(2 << 30));
        assert_eq!(memory_bytes("1G"), Ok(1_000_000_000));
        assert_eq!(memory_bytes("64k"), Ok(64_000));
        for bad in ["", "Gi", "2GB", "1.5Gi", "-1Mi", "lots"] {
            assert!(memory_bytes(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn container_payloads_are_checked() {
        let cfg = |json: &str| -> RunConfig { serde_json::from_str(json).unwrap() };
        check(
            CONTAINER,
            &cfg(r#"{"image":"x","resources":{"cpu":"500m","memory":"1Gi"}}"#),
        )
        .unwrap();
        for (json, needle) in [
            (r#"{"command":["x"]}"#, "image"),
            (r#"{"image":" "}"#, "image"),
            (r#"{"image":"x","namespace":"data"}"#, "namespace"),
            (r#"{"image":"x","resources":{"cpu":"lots"}}"#, "lots"),
            (r#"{"image":"x","resources":{"memory":"2GB"}}"#, "2GB"),
            (r#"{"image":"x","resources":{"gpu":"1"}}"#, "gpu"),
        ] {
            let err = check(CONTAINER, &cfg(json)).unwrap_err();
            assert!(err.contains(needle), "{json}: {err}");
        }
        assert!(check("teleport", &cfg("{}")).is_err());
    }

    /// Runs `container` tasks "somewhere": its config says where.
    struct Somewhere;

    impl TaskRunner for Somewhere {
        fn kind(&self) -> &str {
            "somewhere"
        }
        fn payloads(&self) -> Vec<String> {
            vec![CONTAINER.into()]
        }
        fn lower(
            &self,
            _: &str,
            config: RunConfig,
            settings: &RunConfig,
            _: &Path,
        ) -> Result<RunConfig, ConfigError> {
            let mut out = settings.clone();
            out.insert("image".into(), config["image"].clone());
            Ok(out)
        }
        fn prepare(&self, config: &mut RunConfig, _: &Path) -> Result<(), ConfigError> {
            config.insert("prepared".into(), true.into());
            Ok(())
        }
        fn run<'a>(&'a self, _: &'a RunConfig, _: &'a TaskContext) -> RunFuture<'a> {
            Box::pin(std::future::ready(TaskOutcome::Success))
        }
    }

    fn registry() -> RunnerRegistry {
        let mut r = RunnerRegistry::new();
        r.register_arc(Arc::new(Somewhere));
        r
    }

    fn binding(backend: &str) -> Binding {
        Binding {
            backend: backend.into(),
            settings: serde_json::from_str(r#"{"where":"eu"}"#).unwrap(),
        }
    }

    const DAG: &str = "name: d\ntasks:\n  - { id: t, run: { type: container, image: etl:1 } }\n";

    #[test]
    fn a_bound_payload_is_lowered_to_its_backend() {
        let mut r = registry();
        r.bind(CONTAINER, binding("somewhere")).unwrap();
        let dag = Dag::from_yaml_str(DAG, Path::new("/dags"), &r).unwrap();
        let run = &dag.spec().tasks[0].run;
        // The snapshot says where it runs, and how.
        assert_eq!(run.kind, "somewhere");
        assert_eq!(
            serde_json::Value::Object(run.config.clone()),
            serde_json::json!({"where": "eu", "image": "etl:1", "prepared": true})
        );
        // The lowered spec loads again as it is (a stored snapshot).
        r.check(dag.spec()).unwrap();
    }

    #[test]
    fn a_payload_needs_a_binding_and_a_valid_payload() {
        let err = Dag::from_yaml_str(DAG, Path::new("/"), &registry()).unwrap_err();
        assert!(
            matches!(err, DagError::UnboundPayload { ref task, ref payload } if task == "t" && payload == CONTAINER),
            "{err}"
        );
        let mut r = registry();
        r.bind(CONTAINER, binding("somewhere")).unwrap();
        let bad = "name: d\ntasks:\n  - { id: t, run: { type: container, image: x, resources: { cpu: lots } } }\n";
        let err = Dag::from_yaml_str(bad, Path::new("/"), &r).unwrap_err();
        assert!(matches!(err, DagError::InvalidRunConfig { .. }), "{err}");
        assert!(err.to_string().contains("lots"), "{err}");
    }

    #[test]
    fn bindings_name_a_payload_and_a_backend_that_runs_it() {
        let mut r = registry();
        let err = r
            .bind("teleport", binding("somewhere"))
            .map(|_| ())
            .unwrap_err();
        assert!(err.0.contains("teleport"), "{err}");
        let err = r
            .bind(CONTAINER, binding("nowhere"))
            .map(|_| ())
            .unwrap_err();
        assert!(err.0.contains("nowhere"), "{err}");
        // `empty` exists but runs no containers.
        let err = r.bind(CONTAINER, binding("empty")).map(|_| ()).unwrap_err();
        assert!(err.0.contains("empty"), "{err}");
        // Settings can't set what the payload says.
        let mut b = binding("somewhere");
        b.settings.insert("image".into(), "other".into());
        let err = r.bind(CONTAINER, b).map(|_| ()).unwrap_err();
        assert!(err.0.contains("image"), "{err}");
    }
}
