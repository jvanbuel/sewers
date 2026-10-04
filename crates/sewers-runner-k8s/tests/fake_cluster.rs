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
                "#!/bin/sh\nexport SEWERS_KUBECTL='{}' FAKE_KUBE_DIR='{}' SEWERS_K8S_POLL_MS=50 SEWERS_K8S_LOG_LIMIT_BYTES=4096\nexec '{}' \"$@\"\n",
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
            params: Default::default(),
            assets: Default::default(),
            identity: None,
            secrets: Default::default(),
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
fn it_describes_the_job_settings() {
    let c = Cluster::new();
    let schema = c.plugin.config_schema().unwrap();
    assert_eq!(schema, sewers_runner_k8s::config_schema());
    assert_eq!(schema["required"], serde_json::json!(["image"]));
    assert_eq!(schema["additionalProperties"], false);
    assert_eq!(
        schema["properties"]["image_pull_policy"]["enum"],
        serde_json::json!(["Always", "IfNotPresent", "Never"])
    );
    assert!(schema["properties"]["namespace"]["description"].is_string());
    assert!(!schema.to_string().contains("$ref"), "{schema}");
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
        // Gone before it is seen finished, it would count as lost, and run
        // again.
        (r#"{"image":"x","ttl_secs":0}"#, "ttl_secs"),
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
async fn a_pod_gets_its_scratch_directory_and_context() {
    let c = Cluster::new();
    let ctx = c.ctx(Some(Duration::from_secs(600)));
    let config = c.config(r#"{"image":"fake/ok"}"#);
    assert_eq!(c.plugin.run(&config, &ctx).await, TaskOutcome::Success);
    let job = c.job(&ctx).unwrap();
    let template = &job["manifest"]["spec"]["template"];
    let pod = &template["spec"];
    let container = &pod["containers"][0];

    // The context, as the pod's annotation, which the downward API turns
    // into /sewers/context/context.json.
    let annotation = template["metadata"]["annotations"]["sewers.dev/context"]
        .as_str()
        .expect("the context as an annotation");
    let context: serde_json::Value = serde_json::from_str(annotation).unwrap();
    let mut expected = ctx.context();
    expected["scratch_dir"] = "/sewers/scratch".into();
    assert_eq!(context, expected);
    let volumes = pod["volumes"].as_array().unwrap();
    let volume = |name: &str| volumes.iter().find(|v| v["name"] == name).unwrap();
    assert_eq!(
        volume("sewers-context")["downwardAPI"]["items"][0],
        serde_json::json!({
            "path": "context.json",
            "fieldRef": { "fieldPath": "metadata.annotations['sewers.dev/context']" },
        })
    );
    assert_eq!(volume("sewers-scratch")["emptyDir"], serde_json::json!({}));
    let mounts = container["volumeMounts"].as_array().unwrap();
    let mount = |name: &str| mounts.iter().find(|m| m["name"] == name).unwrap();
    assert_eq!(mount("sewers-context")["mountPath"], "/sewers/context");
    assert_eq!(mount("sewers-context")["readOnly"], true);
    assert_eq!(mount("sewers-scratch")["mountPath"], "/sewers/scratch");

    let env: std::collections::BTreeMap<String, String> = container["env"]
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
    assert_eq!(env["TMPDIR"], "/sewers/scratch");
    assert_eq!(env["SEWERS_CONTEXT"], "/sewers/context/context.json");
}

#[tokio::test]
async fn a_pod_gets_its_identity_from_a_secret_its_job_owns() {
    use sewers_core::identity::testing::{claims_of, living};
    let c = Cluster::new();
    let mut ctx = c.ctx(Some(Duration::from_secs(600)));
    // Tokens living 2 s are refreshed every second; the pod runs 1.5 s.
    ctx.identity = Some(living("https://sewers.example.com", 2));
    let config = c.config(r#"{"image":"fake/slow-ok","env":{"AWS_ROLE_ARN":"mine"}}"#);
    assert_eq!(c.plugin.run(&config, &ctx).await, TaskOutcome::Success);
    let job = c.job(&ctx).unwrap();
    let pod = &job["manifest"]["spec"]["template"]["spec"];
    let container = &pod["containers"][0];

    let name = format!("{}-identity", ctx.attempt_id());
    let volumes = pod["volumes"].as_array().unwrap();
    let volume = volumes
        .iter()
        .find(|v| v["name"] == "sewers-identity")
        .unwrap();
    assert_eq!(volume["secret"]["secretName"], name.as_str());
    let mounts = container["volumeMounts"].as_array().unwrap();
    let mount = mounts
        .iter()
        .find(|m| m["name"] == "sewers-identity")
        .unwrap();
    assert_eq!(mount["mountPath"], "/sewers/identity");
    assert_eq!(mount["readOnly"], true);
    let env: std::collections::BTreeMap<String, String> = container["env"]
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
    assert_eq!(
        env["AWS_WEB_IDENTITY_TOKEN_FILE"],
        "/sewers/identity/aws.jwt"
    );
    assert_eq!(env["AWS_ROLE_ARN"], "mine", "the task's own variables win");

    let secret: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(c.kube(&format!("secrets/{name}.json"))).unwrap(),
    )
    .unwrap();
    // Owned by the Job, so it goes when the Job does.
    let owner = &secret["metadata"]["ownerReferences"][0];
    assert_eq!(owner["kind"], "Job");
    assert_eq!(owner["name"], ctx.attempt_id());
    assert_eq!(owner["uid"], format!("uid-{}", ctx.attempt_id()));
    let token = secret["stringData"]["token.jwt"].as_str().unwrap();
    assert_eq!(claims_of(token)["sub"], "dag:orders:task:load");
    // Refreshed while the pod ran: the owner, then fresh tokens.
    assert!(
        c.counter("patched") >= 2,
        "{} patches",
        c.counter("patched")
    );
}

#[tokio::test]
async fn a_pod_gets_secrets_from_kubernetes_and_vault_none_in_its_job() {
    let fake = sewers_vault::testing::FakeVault::start();
    fake.role(
        "jwt",
        "sewers-orders",
        "dag:orders:task:load",
        "vault",
        &["secret/data/orders/"],
    );
    fake.kv2(
        "secret",
        "orders/db",
        serde_json::json!({ "password": "s3cret-value" }),
    );
    let c = Cluster::new();
    let mut ctx = c.ctx(Some(Duration::from_secs(600)));
    ctx.identity = Some(sewers_core::identity::testing::credentials_with_vault(
        fake.address(),
    ));
    ctx.secrets = [
        (
            "API_KEY".to_owned(),
            sewers_core::SecretRef::k8s("etl-creds/api-key"),
        ),
        (
            "DB_PASSWORD".to_owned(),
            sewers_core::SecretRef::vault("secret/data/orders/db#password"),
        ),
    ]
    .into();
    let config = c.config(r#"{"image":"fake/ok"}"#);
    assert_eq!(c.plugin.run(&config, &ctx).await, TaskOutcome::Success);
    let job = c.job(&ctx).unwrap();
    assert!(
        !job.to_string().contains("s3cret-value"),
        "never in the Job"
    );
    let pod = &job["manifest"]["spec"]["template"]["spec"];
    let env = pod["containers"][0]["env"].as_array().unwrap();
    let var = |name: &str| env.iter().find(|e| e["name"] == name).unwrap().clone();
    assert_eq!(
        var("API_KEY")["valueFrom"],
        serde_json::json!({ "secretKeyRef": { "name": "etl-creds", "key": "api-key" } })
    );
    let identity = format!("{}-identity", ctx.attempt_id());
    assert_eq!(
        var("DB_PASSWORD")["valueFrom"],
        serde_json::json!({ "secretKeyRef": { "name": identity, "key": "secret-DB_PASSWORD" } })
    );
    // The value is in the attempt's own Secret, which the Job owns...
    let secret: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(c.kube(&format!("secrets/{identity}.json"))).unwrap(),
    )
    .unwrap();
    assert_eq!(secret["stringData"]["secret-DB_PASSWORD"], "s3cret-value");
    // ...but not among the files mounted at /sewers/identity.
    let volume = pod["volumes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["name"] == "sewers-identity")
        .unwrap();
    let mounted: Vec<&str> = volume["secret"]["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["path"].as_str().unwrap())
        .collect();
    assert_eq!(mounted, ["token.jwt", "vault.jwt"]);
}

#[tokio::test]
async fn without_an_identity_there_is_no_secret() {
    let c = Cluster::new();
    let ctx = c.ctx(Some(Duration::from_secs(600)));
    assert_eq!(
        c.plugin
            .run(&c.config(r#"{"image":"fake/ok"}"#), &ctx)
            .await,
        TaskOutcome::Success
    );
    let job = c.job(&ctx).unwrap();
    let volumes = job["manifest"]["spec"]["template"]["spec"]["volumes"]
        .as_array()
        .unwrap()
        .clone();
    assert!(!volumes.iter().any(|v| v["name"] == "sewers-identity"));
    assert_eq!(c.counter("applied"), 0);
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
    let log = c.log(&ctx);
    assert!(log.contains("attached"), "{log}");
    // Read again from the start, each line once.
    for i in 1..=14 {
        assert_eq!(log.matches(&format!("tick {i}\n")).count(), 1, "{log}");
    }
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

#[tokio::test]
async fn logs_are_read_as_they_come_each_line_once() {
    let c = Cluster::new();
    let ctx = c.ctx(None);
    let config = c.config(r#"{"image":"fake/slow-ok"}"#);
    let run = c.plugin.run(&config, &ctx);
    tokio::pin!(run);
    let early = tokio::select! {
        _ = &mut run => panic!("finished early"),
        _ = tokio::time::sleep(Duration::from_millis(800)) => c.log(&ctx),
    };
    assert!(early.contains("tick 1\n"), "{early:?}");
    assert!(!early.contains("tick 14"), "{early:?}");
    assert_eq!(run.await, TaskOutcome::Success);
    let log = c.log(&ctx);
    let expected: String = (1..=14).map(|i| format!("tick {i}\n")).collect();
    assert_eq!(log, expected);
}

#[tokio::test]
async fn one_listing_per_poll_covers_every_attempt() {
    let c = Cluster::new();
    let config = c.config(r#"{"image":"fake/slow-ok"}"#);
    let ctxs: Vec<TaskContext> = (2..6)
        .map(|n| {
            let mut ctx = c.ctx(None);
            ctx.try_number = n;
            ctx
        })
        .collect();
    let runs: Vec<_> = ctxs.iter().map(|ctx| c.plugin.run(&config, ctx)).collect();
    let a = futures_all(runs).await;
    assert!(a.iter().all(|o| *o == TaskOutcome::Success), "{a:?}");
    let calls = std::fs::read_to_string(c.kube("calls.log")).unwrap();
    let listings: Vec<&str> = calls
        .lines()
        .filter(|l| l.starts_with("get jobs"))
        .collect();
    // ~1.5 s at 50 ms is ~30 polls for all four; per attempt it'd be ~120.
    assert!(listings.len() < 60, "{} listings", listings.len());
    assert!(
        listings
            .iter()
            .any(|l| ctxs.iter().all(|ctx| l.contains(&ctx.attempt_id()))),
        "one selector names them all: {listings:?}"
    );
}

/// Polls the futures together, as the scheduler's attempts are.
async fn futures_all<F: std::future::Future + Unpin>(mut futs: Vec<F>) -> Vec<F::Output> {
    let mut results: Vec<Option<F::Output>> = futs.iter().map(|_| None).collect();
    std::future::poll_fn(|cx| {
        let mut done = true;
        for (i, f) in futs.iter_mut().enumerate() {
            if results[i].is_none() {
                match std::pin::Pin::new(f).poll(cx) {
                    std::task::Poll::Ready(v) => results[i] = Some(v),
                    std::task::Poll::Pending => done = false,
                }
            }
        }
        if done {
            std::task::Poll::Ready(())
        } else {
            std::task::Poll::Pending
        }
    })
    .await;
    results.into_iter().map(Option::unwrap).collect()
}

#[tokio::test]
async fn the_environment_says_where_jobs_go_and_the_task_wins() {
    let c = Cluster::new();
    let mut registry = sewers_core::RunnerRegistry::new();
    registry.register(c.plugin.clone());
    let env: sewers_core::Environment = serde_json::from_value(serde_json::json!({
        "runners": {"k8s": {"namespace": "data", "service_account": "etl",
                            "env": {"TIER": "batch", "REGION": "us"}}}
    }))
    .unwrap();
    registry.set_environment(&env).unwrap();
    let dag = sewers_core::Dag::from_yaml_str(
        "name: d\ntasks:\n\
         - { id: a, run: { type: k8s, image: fake/ok, env: { REGION: eu } } }\n\
         - { id: b, run: { type: k8s, image: fake/ok, namespace: finance } }\n",
        c.dir.path(),
        &registry,
    )
    .unwrap();
    let mut jobs = Vec::new();
    for (i, task) in dag.spec().tasks.iter().enumerate() {
        let mut ctx = c.ctx(None);
        ctx.task_id = task.id.clone();
        ctx.try_number = i as u32 + 1;
        // As the scheduler dispatches it: with the environment filled in.
        let config = registry.resolve(&task.run.kind, &task.run.config);
        assert_eq!(c.plugin.run(&config, &ctx).await, TaskOutcome::Success);
        jobs.push(c.job(&ctx).unwrap());
    }
    assert_eq!(jobs[0]["namespace"], "data");
    assert_eq!(jobs[1]["namespace"], "finance", "the task's own wins");
    let pod = &jobs[0]["manifest"]["spec"]["template"]["spec"];
    assert_eq!(pod["serviceAccountName"], "etl");
    let env = pod["containers"][0]["env"].to_string();
    // Variables merged, the task's winning.
    assert!(env.contains(r#"{"name":"REGION","value":"eu"}"#), "{env}");
    assert!(env.contains(r#"{"name":"TIER","value":"batch"}"#), "{env}");
}

#[tokio::test]
async fn a_long_log_is_read_a_piece_at_a_time_each_line_once() {
    let c = Cluster::new();
    let ctx = c.ctx(None);
    let config = c.config(r#"{"image":"fake/chatty"}"#);
    assert_eq!(c.plugin.run(&config, &ctx).await, TaskOutcome::Success);
    let log = c.log(&ctx);
    let expected: String = (0..300)
        .map(|i| format!("line {i:04} {}\n", "x".repeat(40)))
        .collect();
    assert_eq!(log, expected);
    // In pieces: every read is bounded, and the first reads take the
    // configured amount.
    let calls = std::fs::read_to_string(c.kube("calls.log")).unwrap();
    let reads: Vec<&str> = calls.lines().filter(|l| l.starts_with("logs")).collect();
    assert!(
        reads.iter().all(|l| l.contains("--limit-bytes=")),
        "{reads:?}"
    );
    assert!(reads[0].contains("--limit-bytes=4096"), "{reads:?}");
    assert!(reads.len() > 3, "{reads:?}");
}

#[tokio::test]
async fn a_cluster_that_doesnt_answer_holds_up_only_its_own_attempts() {
    let c = Cluster::new();
    let up = c.ctx(None);
    let mut down = c.ctx(None);
    down.task_id = "elsewhere".into();
    let fine = c.config(r#"{"image":"fake/ok","context":"prod"}"#);
    let stuck = c.config(r#"{"image":"fake/ok","context":"down"}"#);
    let waiting = c.plugin.run(&stuck, &down);
    tokio::pin!(waiting);
    // The healthy cluster's attempt finishes while the other one's can't
    // be looked at...
    let outcome = tokio::select! {
        o = c.plugin.run(&fine, &up) => o,
        o = &mut waiting => panic!("the unreachable one ended: {o:?}"),
    };
    assert_eq!(outcome, TaskOutcome::Success);
    // ...which isn't taken for gone: it is still waited for.
    tokio::select! {
        o = &mut waiting => panic!("the unreachable one ended: {o:?}"),
        () = tokio::time::sleep(Duration::from_millis(500)) => {}
    }
    assert!(c.log(&down).contains("i/o timeout"), "{}", c.log(&down));
}
