//! The plugin, through the scheduler's plugin host, against a scripted
//! kubectl (`fake-kubectl.py`; behaviour by image, see its docstring).
#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use sewers_core::{FailureKind, RunConfig, TaskContext, TaskOutcome, TaskRunner};
use sewers_runner_plugin::PluginRunner;

struct Cluster {
    dir: tempfile::TempDir,
    plugin: PluginRunner,
}

impl Cluster {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let fake = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fake-kubectl.py");
        // The plugin as the scheduler would find it, pointed at the fake.
        let wrapper = dir.path().join("sewers-runner-k8s");
        std::fs::write(
            &wrapper,
            format!(
                "#!/bin/sh\nexport SEWERS_KUBECTL='{}' FAKE_KUBE_DIR='{}' SEWERS_K8S_POLL_MS=50\nexec '{}' \"$@\"\n",
                fake.display(),
                dir.path().join("kube").display(),
                env!("CARGO_BIN_EXE_sewers-runner-k8s"),
            ),
        )
        .unwrap();
        std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();
        let plugin = loop {
            match PluginRunner::load("k8s", &wrapper) {
                // Just written; another test thread forking may hold it.
                Err(e) if e.to_string().contains("Text file busy") => {
                    std::thread::sleep(Duration::from_millis(10))
                }
                other => break other.unwrap(),
            }
        };
        Self { dir, plugin }
    }

    fn ctx(&self, timeout: Option<Duration>) -> TaskContext {
        TaskContext {
            run_id: "etl__2026-09-26".into(),
            task_id: "load".into(),
            try_number: 1,
            started_at: chrono::Utc::now(),
            logical_time: chrono::Utc::now(),
            timeout,
            log_path: self.dir.path().join("logs/attempt-1.log"),
            partition: None,
        }
    }

    fn config(&self, json: &str) -> RunConfig {
        let mut c: RunConfig = serde_json::from_str(json).unwrap();
        self.plugin.prepare(&mut c, self.dir.path()).unwrap();
        c
    }

    fn kube(&self, file: &str) -> PathBuf {
        self.dir.path().join("kube").join(file)
    }

    fn counter(&self, name: &str) -> u32 {
        std::fs::read_to_string(self.kube(name)).map_or(0, |s| s.trim().parse().unwrap())
    }

    fn job(&self, ctx: &TaskContext) -> Option<serde_json::Value> {
        let path = self.kube(&format!("jobs/{}.json", ctx.attempt_id()));
        let text = std::fs::read_to_string(path).ok()?;
        Some(serde_json::from_str(&text).unwrap())
    }

    fn log(&self, ctx: &TaskContext) -> String {
        std::fs::read_to_string(&ctx.log_path).unwrap_or_default()
    }
}

fn failure(outcome: TaskOutcome) -> sewers_core::Failure {
    match outcome {
        TaskOutcome::Failed(f) => f,
        other => panic!("expected a failure, got {other:?}"),
    }
}

#[test]
fn prepare_checks_the_job_settings() {
    let c = Cluster::new();
    let mut ok: RunConfig =
        serde_json::from_str(r#"{"image":"busybox:1.36","command":["sh","-c","true"]}"#).unwrap();
    c.plugin.prepare(&mut ok, c.dir.path()).unwrap();
    for (json, needle) in [
        (r#"{"command":["true"]}"#, "image"),
        (r#"{"image":""}"#, "image"),
        (r#"{"image":"x","imag":"y"}"#, "imag"),
        (
            r#"{"image":"x","image_pull_policy":"Sometimes"}"#,
            "Sometimes",
        ),
        (r#"{"image":"x","resources":{"cpu":"1"}}"#, "requests"),
    ] {
        let mut bad: RunConfig = serde_json::from_str(json).unwrap();
        let err = c.plugin.prepare(&mut bad, c.dir.path()).unwrap_err();
        assert!(err.0.contains(needle), "{json}: {err}");
    }
}

#[tokio::test]
async fn a_task_runs_as_a_job_named_after_its_attempt() {
    let c = Cluster::new();
    let ctx = c.ctx(Some(Duration::from_secs(600)));
    let config = c.config(
        r#"{"image":"fake/ok","command":["./load"],"env":{"REGION":"eu"},
            "namespace":"data","context":"prod","service_account":"etl",
            "resources":{"requests":{"cpu":"500m"},"limits":{"memory":"1Gi"}}}"#,
    );
    assert_eq!(c.plugin.run(&config, &ctx).await, TaskOutcome::Success);
    assert!(
        c.log(&ctx).contains("hello from the pod"),
        "{}",
        c.log(&ctx)
    );

    let job = c
        .job(&ctx)
        .expect("the job is left for its TTL to clean up");
    assert_eq!(job["namespace"], "data");
    assert_eq!(job["context"], "prod");
    let m = &job["manifest"];
    assert_eq!(m["metadata"]["name"], ctx.attempt_id());
    assert_eq!(
        m["metadata"]["labels"]["app.kubernetes.io/managed-by"],
        "sewers"
    );
    assert_eq!(
        m["metadata"]["annotations"]["sewers.dev/run-id"],
        "etl__2026-09-26"
    );
    // sewers retries, not Kubernetes; the timeout is the Job's deadline too.
    assert_eq!(m["spec"]["backoffLimit"], 0);
    assert_eq!(m["spec"]["activeDeadlineSeconds"], 600);
    assert!(m["spec"]["ttlSecondsAfterFinished"].is_u64());
    let pod = &m["spec"]["template"]["spec"];
    assert_eq!(pod["restartPolicy"], "Never");
    assert_eq!(pod["serviceAccountName"], "etl");
    let container = &pod["containers"][0];
    assert_eq!(container["command"][0], "./load");
    assert_eq!(container["resources"]["limits"]["memory"], "1Gi");
    let env: Vec<(String, String)> = container["env"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| {
            (
                e["name"].as_str().unwrap().to_owned(),
                e["value"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    assert!(env.contains(&("REGION".into(), "eu".into())), "{env:?}");
    assert!(
        env.contains(&("SEWERS_TASK_ID".into(), "load".into())),
        "{env:?}"
    );
}

#[tokio::test]
async fn exit_codes_and_pod_trouble_become_failure_kinds() {
    let c = Cluster::new();
    let mut ctx = c.ctx(None);
    let mut attempt = |image: &str| {
        // A fresh attempt (and so job) each time.
        ctx.try_number += 1;
        (
            ctx.clone(),
            c.config(&format!(r#"{{"image":"fake/{image}"}}"#)),
        )
    };

    let (ctx1, config) = attempt("exit-75");
    let f = failure(c.plugin.run(&config, &ctx1).await);
    assert_eq!(f.kind, FailureKind::External, "{f:?}");
    assert!(f.reason.contains("75"), "{f:?}");

    let (ctx2, config) = attempt("exit-64");
    assert_eq!(
        failure(c.plugin.run(&config, &ctx2).await).kind,
        FailureKind::User
    );

    // Needs more memory than it has: retrying won't help.
    let (ctx3, config) = attempt("oom");
    let f = failure(c.plugin.run(&config, &ctx3).await);
    assert_eq!(f.kind, FailureKind::User, "{f:?}");
    assert!(f.reason.contains("memory"), "{f:?}");

    // An image that can never be pulled; the job is deleted, not left
    // waiting forever.
    let (ctx4, config) = attempt("invalid");
    let f = failure(c.plugin.run(&config, &ctx4).await);
    assert_eq!(f.kind, FailureKind::User, "{f:?}");
    assert!(f.reason.contains("InvalidImageName"), "{f:?}");
    assert!(c.job(&ctx4).is_none());
}

#[tokio::test]
async fn images_that_keep_failing_to_pull_give_up_as_external() {
    let c = Cluster::new();
    let ctx = c.ctx(None);
    let config = c.config(r#"{"image":"fake/pull","pull_timeout_secs":1}"#);
    let f = failure(c.plugin.run(&config, &ctx).await);
    assert_eq!(f.kind, FailureKind::External, "{f:?}");
    assert!(f.reason.contains("ImagePullBackOff"), "{f:?}");
    assert!(c.job(&ctx).is_none(), "deleted");
}

#[tokio::test]
async fn running_an_attempt_again_attaches_to_its_job() {
    let c = Cluster::new();
    let ctx = c.ctx(None);
    let config = c.config(r#"{"image":"fake/slow-ok"}"#);
    // The scheduler watching it goes away mid-attempt...
    let first = tokio::time::timeout(Duration::from_millis(500), c.plugin.run(&config, &ctx)).await;
    assert!(first.is_err(), "still running");
    assert!(c.job(&ctx).is_some(), "the job outlives it");
    // ...and the next one picks it up.
    assert_eq!(c.plugin.run(&config, &ctx).await, TaskOutcome::Success);
    assert_eq!(c.counter("created"), 1);
    assert_eq!(c.counter("deleted"), 0);
    assert!(c.log(&ctx).contains("attaching"), "{}", c.log(&ctx));
    assert!(c.log(&ctx).contains("hello from the pod"));
}

#[tokio::test]
async fn cancelling_or_timing_out_deletes_the_job() {
    let c = Cluster::new();
    let ctx = c.ctx(Some(Duration::from_secs(1)));
    let config = c.config(r#"{"image":"fake/hang"}"#);
    let f = failure(c.plugin.run(&config, &ctx).await);
    assert_eq!(f.kind, FailureKind::Timeout);
    assert!(c.job(&ctx).is_none());
    assert_eq!(c.counter("deleted"), 1);

    let mut ctx = c.ctx(None);
    ctx.try_number = 2;
    let run = c.plugin.run(&config, &ctx);
    tokio::select! {
        _ = run => panic!("hang returned"),
        _ = tokio::time::sleep(Duration::from_millis(300)) => {}
    }
    c.plugin.cancel(&config, &ctx).await;
    assert!(c.job(&ctx).is_none());
    // Cancelling what's already gone is fine.
    c.plugin.cancel(&config, &ctx).await;
}
