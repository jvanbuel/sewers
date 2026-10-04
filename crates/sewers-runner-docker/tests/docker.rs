//! The Docker plugin against a real Docker daemon: skipped unless
//! `SEWERS_TEST_DOCKER` is set. Tasks run busybox; each test's containers
//! carry its own run id, and are removed at the end.
#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use sewers_core::{
    Dag, FailureKind, MemoryStore, MetadataStore, RunConfig, RunState, RunnerRegistry, TaskContext,
    TaskOutcome, TaskRunner,
};
use sewers_runner_plugin::PluginRunner;
use sewers_scheduler::Scheduler;

const IMAGE: &str = "busybox:1.36";

struct Docker {
    dir: tempfile::TempDir,
    plugin: PluginRunner,
    run_id: String,
}

impl Docker {
    /// `None` (skip) unless SEWERS_TEST_DOCKER is set.
    fn new(test: &str, keep_secs: Option<u64>) -> Option<Self> {
        if std::env::var_os("SEWERS_TEST_DOCKER").is_none() {
            eprintln!("skipped: set SEWERS_TEST_DOCKER to run against the Docker daemon");
            return None;
        }
        static PULL: std::sync::Once = std::sync::Once::new();
        PULL.call_once(|| {
            let pulled = Command::new("docker")
                .args(["image", "inspect", IMAGE])
                .output()
                .unwrap()
                .status
                .success();
            if !pulled {
                assert!(
                    Command::new("docker")
                        .args(["pull", "-q", IMAGE])
                        .status()
                        .unwrap()
                        .success()
                );
            }
        });
        let dir = tempfile::tempdir().unwrap();
        // docker, recording every call.
        let docker = dir.path().join("docker");
        std::fs::write(
            &docker,
            format!(
                "#!/bin/sh\necho \"$*\" >> '{}'\nexec docker \"$@\"\n",
                dir.path().join("calls.log").display()
            ),
        )
        .unwrap();
        let wrapper = dir.path().join("sewers-runner-docker");
        std::fs::write(
            &wrapper,
            format!(
                "#!/bin/sh\nexport SEWERS_DOCKER='{}' SEWERS_DOCKER_POLL_MS=200 SEWERS_DOCKER_LOG_LIMIT_BYTES=4096 {}\nexec '{}' \"$@\"\n",
                docker.display(),
                keep_secs.map_or(String::new(), |k| format!("SEWERS_DOCKER_KEEP_SECS={k}")),
                env!("CARGO_BIN_EXE_sewers-runner-docker"),
            ),
        )
        .unwrap();
        for f in [&docker, &wrapper] {
            std::fs::set_permissions(f, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let plugin = loop {
            match PluginRunner::load("docker", &wrapper) {
                Err(e) if e.to_string().contains("Text file busy") => {
                    std::thread::sleep(Duration::from_millis(10))
                }
                other => break other.unwrap(),
            }
        };
        let run_id = format!("{test}-{}", chrono::Utc::now().timestamp_micros());
        Some(Self {
            dir,
            plugin,
            run_id,
        })
    }

    fn ctx(&self, task: &str, timeout: Option<Duration>) -> TaskContext {
        TaskContext {
            run_id: self.run_id.clone(),
            task_id: task.into(),
            try_number: 1,
            started_at: chrono::Utc::now(),
            logical_time: chrono::Utc::now(),
            timeout,
            log_path: self.dir.path().join(format!("logs/{task}.log")),
            partition: None,
            params: Default::default(),
            assets: Default::default(),
            identity: None,
            secrets: Default::default(),
        }
    }

    fn config(&self, script: &str) -> RunConfig {
        let mut c: RunConfig = serde_json::from_value(serde_json::json!({
            "image": IMAGE,
            "command": ["sh", "-c", script],
        }))
        .unwrap();
        self.plugin.prepare(&mut c, self.dir.path()).unwrap();
        c
    }

    fn log(&self, ctx: &TaskContext) -> String {
        std::fs::read_to_string(&ctx.log_path).unwrap_or_default()
    }

    fn calls(&self) -> String {
        std::fs::read_to_string(self.dir.path().join("calls.log")).unwrap_or_default()
    }
}

/// Containers named `name` (a container that was removed counts 0).
fn containers(name: &str) -> usize {
    let out = Command::new("docker")
        .args(["ps", "-a", "--filter", &format!("name=^{name}$"), "-q"])
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout).lines().count()
}

impl Drop for Docker {
    fn drop(&mut self) {
        let out = Command::new("docker")
            .args([
                "ps",
                "-aq",
                "--filter",
                &format!("label=sewers.dev/run-id={}", self.run_id),
            ])
            .output()
            .unwrap();
        for id in String::from_utf8_lossy(&out.stdout).lines() {
            let _ = Command::new("docker").args(["rm", "-f", id]).output();
        }
    }
}

fn failure(outcome: TaskOutcome) -> sewers_core::Failure {
    match outcome {
        TaskOutcome::Failed(f) => f,
        other => panic!("expected a failure, got {other:?}"),
    }
}

/// Needs no daemon: `describe` doesn't call docker.
#[test]
fn it_describes_the_container_settings() {
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_sewers-runner-docker"))
        .arg("describe")
        .output()
        .unwrap();
    let d: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let schema = &d["schema"];
    assert_eq!(schema, &sewers_runner_docker::config_schema());
    assert_eq!(schema["required"], serde_json::json!(["image"]));
    assert_eq!(
        schema["properties"]["pull"]["enum"],
        serde_json::json!(["always", "missing", "never"])
    );
    assert!(schema["properties"]["volumes"]["description"].is_string());
}

#[test]
fn prepare_checks_the_container_settings() {
    let Some(d) = Docker::new("prepare", None) else {
        return;
    };
    let mut c: RunConfig =
        serde_json::from_str(r#"{"image":"busybox","volumes":["data:/data:ro","/abs:/x"]}"#)
            .unwrap();
    d.plugin.prepare(&mut c, Path::new("/dags")).unwrap();
    // Paths are resolved against the DAG's directory; named volumes aren't.
    assert_eq!(
        c["volumes"],
        serde_json::json!(["data:/data:ro", "/abs:/x"])
    );
    let mut c: RunConfig =
        serde_json::from_str(r#"{"image":"busybox","volumes":["./data:/data"]}"#).unwrap();
    d.plugin.prepare(&mut c, Path::new("/dags")).unwrap();
    assert_eq!(c["volumes"], serde_json::json!(["/dags/./data:/data"]));
    for (json, needle) in [
        (r#"{"command":["true"]}"#, "image"),
        (r#"{"image":""}"#, "image"),
        (r#"{"image":"x","pull":"sometimes"}"#, "sometimes"),
        (r#"{"image":"x","volumes":["nocolon"]}"#, "nocolon"),
        (r#"{"image":"x","memroy":"1g"}"#, "memroy"),
        // An image `docker run` would read as a flag.
        (r#"{"image":"--privileged"}"#, "image"),
        (r#"{"image":"busy box"}"#, "image"),
    ] {
        let mut bad: RunConfig = serde_json::from_str(json).unwrap();
        let err = d.plugin.prepare(&mut bad, Path::new("/")).unwrap_err();
        assert!(err.0.contains(needle), "{json}: {err}");
    }
}

#[tokio::test]
async fn a_task_runs_in_a_container_named_after_its_attempt() {
    let Some(d) = Docker::new("ok", None) else {
        return;
    };
    let ctx = d.ctx("t", Some(Duration::from_secs(120)));
    let config =
        d.config("echo out; sleep 0.2; echo err >&2; sleep 0.2; echo task=$SEWERS_TASK_ID");
    assert_eq!(d.plugin.run(&config, &ctx).await, TaskOutcome::Success);
    assert_eq!(d.log(&ctx), "out\nerr\ntask=t\n", "both streams, in order");
    assert_eq!(containers(&ctx.attempt_id()), 1, "kept for a while");
}

#[tokio::test]
async fn a_container_gets_its_scratch_directory_and_context() {
    let Some(d) = Docker::new("context", None) else {
        return;
    };
    let ctx = d.ctx("t", Some(Duration::from_secs(120)));
    let mut config = d.config(
        "echo tmp=$TMPDIR; cat \"$SEWERS_CONTEXT\"; echo; touch \"$TMPDIR/left\" && echo wrote",
    );
    // Not root: the scratch directory is still the task's to write in.
    config.insert("user".into(), "1234".into());
    let out = d.plugin.run(&config, &ctx).await;
    assert_eq!(out, TaskOutcome::Success, "{}", d.log(&ctx));
    let log = d.log(&ctx);
    let mut lines = log.lines();
    assert_eq!(lines.next(), Some("tmp=/sewers/scratch"), "{log}");
    let context: serde_json::Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    let mut expected = ctx.context();
    expected["scratch_dir"] = "/sewers/scratch".into();
    assert_eq!(context, expected);
    assert_eq!(lines.next(), Some("wrote"), "{log}");
}

#[tokio::test]
async fn a_container_gets_its_identity_and_fresh_tokens() {
    use sewers_core::identity::testing::{claims_of, living};
    let Some(d) = Docker::new("identity", None) else {
        return;
    };
    let mut ctx = d.ctx("t", Some(Duration::from_secs(120)));
    // Tokens living 2 s are rewritten every second.
    ctx.identity = Some(living("https://sewers.example.com", 2));
    let mut config = d.config(
        "echo \"$AWS_ROLE_ARN\"; echo \"$AWS_WEB_IDENTITY_TOKEN_FILE\"; \
         cat /sewers/identity/token.jwt; echo; sleep 3; cat /sewers/identity/token.jwt; echo",
    );
    // Not root: it can still read them. And its own variables win.
    config.insert("user".into(), "1234".into());
    config.insert(
        "env".into(),
        serde_json::json!({ "AWS_ROLE_ARN": "arn:aws:iam::1:role/mine" }),
    );
    let out = d.plugin.run(&config, &ctx).await;
    assert_eq!(out, TaskOutcome::Success, "{}", d.log(&ctx));
    let log = d.log(&ctx);
    let lines: Vec<&str> = log.lines().collect();
    assert_eq!(lines[0], "arn:aws:iam::1:role/mine", "{log}");
    assert_eq!(lines[1], "/sewers/identity/aws.jwt", "{log}");
    let (first, later) = (claims_of(lines[2]), claims_of(lines[3]));
    assert_eq!(first["sub"], "dag:orders:task:load");
    assert_ne!(first["jti"], later["jti"], "refreshed while it ran: {log}");
    assert!(d.calls().contains("cp"), "{}", d.calls());
}

#[tokio::test]
async fn a_container_gets_its_vault_secrets_never_on_a_command_line() {
    let Some(d) = Docker::new("secrets", None) else {
        return;
    };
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
    let mut ctx = d.ctx("t", Some(Duration::from_secs(120)));
    ctx.identity = Some(sewers_core::identity::testing::credentials_with_vault(
        fake.address(),
    ));
    ctx.secrets = [(
        "DB_PASSWORD".to_owned(),
        sewers_core::SecretRef::vault("secret/data/orders/db#password"),
    )]
    .into();
    let out = d.plugin.run(&d.config("echo \"$DB_PASSWORD\""), &ctx).await;
    assert_eq!(out, TaskOutcome::Success, "{}", d.log(&ctx));
    assert_eq!(d.log(&ctx).trim(), "s3cret-value");
    assert!(!d.calls().contains("s3cret-value"), "{}", d.calls());

    // One it may not read: the attempt fails as the task's fault.
    let mut denied = d.ctx("u", Some(Duration::from_secs(120)));
    denied.identity = ctx.identity.clone();
    denied.secrets = [(
        "X".to_owned(),
        sewers_core::SecretRef::vault("secret/data/billing/db#password"),
    )]
    .into();
    match d.plugin.run(&d.config("true"), &denied).await {
        TaskOutcome::Failed(f) => assert_eq!(f.kind, FailureKind::User, "{f:?}"),
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn a_container_created_but_never_started_is_filled_in_and_started() {
    let Some(d) = Docker::new("created", None) else {
        return;
    };
    let ctx = d.ctx("t", Some(Duration::from_secs(120)));
    // What a submit that stopped between `create` and `start` leaves.
    let created = Command::new("docker")
        .args(["create", "--name", &ctx.attempt_id()])
        .args(["--label", &format!("sewers.dev/run-id={}", d.run_id)])
        .args([IMAGE, "cat", "/sewers/context/context.json"])
        .output()
        .unwrap();
    assert!(created.status.success(), "{created:?}");
    let out = d.plugin.run(&d.config("true"), &ctx).await;
    assert_eq!(out, TaskOutcome::Success, "{}", d.log(&ctx));
    let context: serde_json::Value = serde_json::from_str(d.log(&ctx).trim()).unwrap();
    assert_eq!(context["attempt_id"], ctx.attempt_id());
}

#[tokio::test]
async fn a_long_log_is_read_a_piece_at_a_time_each_line_once() {
    let Some(d) = Docker::new("long", None) else {
        return;
    };
    let ctx = d.ctx("t", Some(Duration::from_secs(120)));
    // 300 lines of 50 bytes, every tenth on stderr: several reads' worth.
    let config = d.config(
        "i=0; while [ $i -lt 300 ]; do \
           if [ $((i % 10)) -eq 0 ]; then printf 'line %04d %s\\n' $i xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx >&2; \
           else printf 'line %04d %s\\n' $i xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx; fi; \
           i=$((i + 1)); done",
    );
    assert_eq!(d.plugin.run(&config, &ctx).await, TaskOutcome::Success);
    let log = d.log(&ctx);
    let mut lines: Vec<&str> = log.lines().collect();
    lines.sort();
    let expected: Vec<String> = (0..300)
        .map(|i| format!("line {i:04} {}", "x".repeat(40)))
        .collect();
    assert_eq!(lines, expected);
    let reads = d.calls().lines().filter(|l| l.starts_with("logs")).count();
    assert!(reads > 3, "{}", d.calls());
}

#[tokio::test]
async fn exit_codes_and_missing_images_become_failure_kinds() {
    let Some(d) = Docker::new("kinds", None) else {
        return;
    };
    let f = failure(d.plugin.run(&d.config("exit 75"), &d.ctx("a", None)).await);
    assert_eq!(f.kind, FailureKind::External, "{f:?}");
    assert!(f.reason.contains("75"), "{f:?}");
    let f = failure(d.plugin.run(&d.config("exit 64"), &d.ctx("b", None)).await);
    assert_eq!(f.kind, FailureKind::User, "{f:?}");

    let mut missing: RunConfig = serde_json::from_value(serde_json::json!({
        "image": "sewers-test/does-not-exist:nope",
        "pull": "never",
    }))
    .unwrap();
    d.plugin.prepare(&mut missing, d.dir.path()).unwrap();
    let f = failure(d.plugin.run(&missing, &d.ctx("c", None)).await);
    assert_eq!(f.kind, FailureKind::User, "{f:?}");
}

#[tokio::test]
async fn one_inspect_per_poll_covers_every_attempt() {
    let Some(d) = Docker::new("batch", None) else {
        return;
    };
    let config = d.config("sleep 1.5");
    let ctxs: Vec<TaskContext> = (0..3).map(|i| d.ctx(&format!("t{i}"), None)).collect();
    let (a, b, c) = tokio::join!(
        d.plugin.run(&config, &ctxs[0]),
        d.plugin.run(&config, &ctxs[1]),
        d.plugin.run(&config, &ctxs[2]),
    );
    assert_eq!(
        [a, b, c],
        [
            TaskOutcome::Success,
            TaskOutcome::Success,
            TaskOutcome::Success
        ]
    );
    let calls = d.calls();
    assert!(
        calls
            .lines()
            .any(|l| l.starts_with("inspect") && ctxs.iter().all(|c| l.contains(&c.attempt_id()))),
        "{calls}"
    );
}

#[tokio::test]
async fn a_timeout_removes_the_container() {
    let Some(d) = Docker::new("timeout", None) else {
        return;
    };
    let ctx = d.ctx("t", Some(Duration::from_secs(2)));
    let f = failure(d.plugin.run(&d.config("sleep 60"), &ctx).await);
    assert_eq!(f.kind, FailureKind::Timeout);
    assert_eq!(containers(&ctx.attempt_id()), 0);
}

#[tokio::test]
async fn finished_containers_are_cleaned_up_after_a_while() {
    // Not 0: other tests' containers, just finished, must survive a sweep.
    let Some(d) = Docker::new("gc", Some(2)) else {
        return;
    };
    let first = d.ctx("a", None);
    assert_eq!(
        d.plugin.run(&d.config("true"), &first).await,
        TaskOutcome::Success
    );
    assert_eq!(containers(&first.attempt_id()), 1);
    tokio::time::sleep(Duration::from_millis(2500)).await;
    // Submitting the next attempt sweeps up the one finished long enough.
    let second = d.ctx("b", None);
    assert_eq!(
        d.plugin.run(&d.config("true"), &second).await,
        TaskOutcome::Success
    );
    assert_eq!(containers(&first.attempt_id()), 0);
}

/// Through the scheduler: one dies mid-task, another takes the run over
/// and reattaches to the running container.
#[tokio::test(flavor = "multi_thread")]
async fn a_scheduler_taking_over_reattaches_to_the_container() {
    let Some(d) = Docker::new("takeover", None) else {
        return;
    };
    let mut registry = RunnerRegistry::new();
    registry.register(d.plugin.clone());
    let registry = Arc::new(registry);
    let store = MemoryStore::new();
    let logs: PathBuf = d.dir.path().join("sched-logs");
    let scheduler = |owner: &str| {
        Scheduler::new(store.clone(), registry.clone(), &logs)
            .with_owner(owner)
            .with_lease_ttl(Duration::from_millis(500))
    };
    let yaml = format!(
        "name: {}\ntasks:\n  - {{ id: t, run: {{ type: docker, image: {IMAGE}, command: [sh, -c, 'echo start; sleep 3; echo done'] }} }}\n",
        d.run_id
    );
    let dag = Dag::from_yaml_str(&yaml, d.dir.path(), &registry).unwrap();
    let a = scheduler("a");
    let run_id = a.create_run(&dag).await.unwrap();
    let driving = tokio::spawn({
        let run_id = run_id.clone();
        async move { a.drive(&run_id).await }
    });
    // Once the container is up, scheduler `a` dies.
    let mut attempt = None;
    for _ in 0..100 {
        let out = Command::new("docker")
            .args([
                "ps",
                "--filter",
                &format!("label=sewers.dev/run-id={run_id}"),
                "--format",
                "{{.Names}}",
            ])
            .output()
            .unwrap();
        if let Some(name) = String::from_utf8_lossy(&out.stdout).lines().next() {
            attempt = Some(name.to_owned());
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let attempt = attempt.expect("the container started");
    driving.abort();
    let _ = driving.await;
    tokio::time::sleep(Duration::from_millis(700)).await;

    let b = scheduler("b");
    assert_eq!(b.drive(&run_id).await.unwrap(), RunState::Success);
    let ti = &store.task_instances(&run_id).await.unwrap()["t"];
    assert_eq!(ti.try_number, 1, "the same attempt");
    assert_eq!(containers(&attempt), 1, "one container, reattached to");
    let log = std::fs::read_to_string(ti.log_path.as_ref().unwrap()).unwrap();
    assert!(log.contains("attached"), "{log}");
    assert_eq!(log.matches("start\n").count(), 1, "{log}");
    assert_eq!(log.matches("done\n").count(), 1, "{log}");
    // Cleaned up with the test's other containers (by run id label).
    let _ = Command::new("docker").args(["rm", "-f", &attempt]).output();
}

/// Through the scheduler: the environment's settings for docker tasks
/// arrive on the container, next to the task's own.
#[tokio::test(flavor = "multi_thread")]
async fn the_environment_fills_in_docker_settings() {
    let Some(d) = Docker::new("environment", None) else {
        return;
    };
    let mut registry = RunnerRegistry::new();
    registry.register(d.plugin.clone());
    registry
        .set_environment(
            &serde_json::from_value(serde_json::json!({
                "runners": {"docker": {"pull": "never", "network": "none"}}
            }))
            .unwrap(),
        )
        .unwrap();
    let registry = Arc::new(registry);
    let yaml = format!(
        "name: {}\ntasks:\n  - {{ id: t, run: {{ type: docker, image: {IMAGE}, command: [sh, -c, 'echo hi from a container'], cpus: 0.5, memory: 64m }} }}\n",
        d.run_id
    );
    let dag = Dag::from_yaml_str(&yaml, d.dir.path(), &registry).unwrap();
    let store = MemoryStore::new();
    let sched = Scheduler::new(store.clone(), registry.clone(), d.dir.path().join("logs"));
    let (run_id, state) = sched.trigger(&dag).await.unwrap();
    assert_eq!(state, RunState::Success);
    let ti = &store.task_instances(&run_id).await.unwrap()["t"];
    let log = std::fs::read_to_string(ti.log_path.as_ref().unwrap()).unwrap();
    assert_eq!(log, "hi from a container\n");
    let ctx = TaskContext {
        run_id: run_id.clone(),
        ..d.ctx("t", None)
    };
    let out = Command::new("docker")
        .args([
            "inspect",
            "--format",
            "{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}} {{.HostConfig.NetworkMode}}",
            &ctx.attempt_id(),
        ])
        .output()
        .unwrap();
    assert_eq!(
        String::from_utf8_lossy(&out.stdout).trim(),
        format!("500000000 {} none", 64 << 20)
    );
    let _ = Command::new("docker")
        .args(["rm", "-f", &ctx.attempt_id()])
        .output();
}
