//! The plugin against a real cluster: skipped unless `SEWERS_TEST_KUBE` is
//! set (CI sets it, with a kind cluster as kubectl's current context). Jobs
//! run busybox in the `default` namespace.
#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::process::Command;
use std::time::Duration;

use sewers_core::{FailureKind, RunConfig, TaskContext, TaskOutcome, TaskRunner};
use sewers_runner_plugin::PluginRunner;

fn cluster() -> Option<(tempfile::TempDir, PluginRunner)> {
    if std::env::var_os("SEWERS_TEST_KUBE").is_none() {
        eprintln!("skipped: set SEWERS_TEST_KUBE to run against kubectl's current cluster");
        return None;
    }
    let dir = tempfile::tempdir().unwrap();
    let wrapper = dir.path().join("sewers-runner-k8s");
    std::fs::write(
        &wrapper,
        format!(
            "#!/bin/sh\nexport SEWERS_K8S_POLL_MS=500\nexec '{}' \"$@\"\n",
            env!("CARGO_BIN_EXE_sewers-runner-k8s"),
        ),
    )
    .unwrap();
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();
    let plugin = loop {
        match PluginRunner::load("k8s", &wrapper) {
            Err(e) if e.to_string().contains("Text file busy") => {
                std::thread::sleep(Duration::from_millis(10))
            }
            other => break other.unwrap(),
        }
    };
    Some((dir, plugin))
}

fn ctx(dir: &std::path::Path, task: &str, timeout: Option<Duration>) -> TaskContext {
    TaskContext {
        // Unique per test run, so reruns don't attach to old Jobs.
        run_id: format!("kube-test-{}", chrono::Utc::now().timestamp_micros()),
        task_id: task.into(),
        try_number: 1,
        started_at: chrono::Utc::now(),
        logical_time: chrono::Utc::now(),
        timeout,
        log_path: dir.join(format!("{task}.log")),
        partition: None,
        params: Default::default(),
        assets: Default::default(),
        identity: None,
        secrets: Default::default(),
    }
}

fn config(plugin: &PluginRunner, dir: &std::path::Path, script: &str) -> RunConfig {
    let mut c: RunConfig = serde_json::from_value(serde_json::json!({
        "image": "busybox:1.36",
        "image_pull_policy": "IfNotPresent",
        "command": ["sh", "-c", script],
    }))
    .unwrap();
    plugin.prepare(&mut c, dir).unwrap();
    c
}

fn jobs_named(id: &str) -> usize {
    let out = Command::new("kubectl")
        .args([
            "get",
            "jobs",
            "-l",
            &format!("sewers.dev/attempt={id}"),
            "-o",
            "name",
        ])
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout).lines().count()
}

#[tokio::test]
async fn runs_logs_and_classifies_on_a_real_cluster() {
    let Some((dir, plugin)) = cluster() else {
        return;
    };
    let ctx_ok = ctx(dir.path(), "ok", Some(Duration::from_secs(300)));
    let ok = config(
        &plugin,
        dir.path(),
        "echo hello from k8s; echo run=$SEWERS_RUN_ID",
    );
    assert_eq!(plugin.run(&ok, &ctx_ok).await, TaskOutcome::Success);
    let log = std::fs::read_to_string(&ctx_ok.log_path).unwrap();
    assert!(log.contains("hello from k8s"), "{log}");
    assert!(log.contains(&format!("run={}", ctx_ok.run_id)), "{log}");

    let ctx_fail = ctx(dir.path(), "fail", Some(Duration::from_secs(300)));
    let fail = config(&plugin, dir.path(), "echo down >&2; exit 75");
    match plugin.run(&fail, &ctx_fail).await {
        TaskOutcome::Failed(f) => assert_eq!(f.kind, FailureKind::External, "{f:?}"),
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn a_pod_gets_its_scratch_directory_and_context_on_a_real_cluster() {
    let Some((dir, plugin)) = cluster() else {
        return;
    };
    let ctx = ctx(dir.path(), "context", Some(Duration::from_secs(300)));
    let c = config(
        &plugin,
        dir.path(),
        "echo tmp=$TMPDIR; cat \"$SEWERS_CONTEXT\"; echo; touch \"$TMPDIR/left\" && echo wrote",
    );
    assert_eq!(plugin.run(&c, &ctx).await, TaskOutcome::Success);
    let log = std::fs::read_to_string(&ctx.log_path).unwrap();
    let mut lines = log.lines();
    assert_eq!(lines.next(), Some("tmp=/sewers/scratch"), "{log}");
    let context: serde_json::Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    let mut expected = ctx.context();
    expected["scratch_dir"] = "/sewers/scratch".into();
    assert_eq!(context, expected);
    assert_eq!(lines.next(), Some("wrote"), "{log}");
}

#[tokio::test]
async fn a_pod_gets_its_identity_on_a_real_cluster() {
    let Some((dir, plugin)) = cluster() else {
        return;
    };
    let mut ctx = ctx(dir.path(), "identity", Some(Duration::from_secs(300)));
    ctx.identity = Some(sewers_core::identity::testing::credentials(
        "https://sewers.example.com",
    ));
    let c = config(
        &plugin,
        dir.path(),
        "echo \"$AWS_WEB_IDENTITY_TOKEN_FILE\"; cat \"$AWS_WEB_IDENTITY_TOKEN_FILE\"; echo",
    );
    assert_eq!(plugin.run(&c, &ctx).await, TaskOutcome::Success);
    let log = std::fs::read_to_string(&ctx.log_path).unwrap();
    let mut lines = log.lines();
    assert_eq!(lines.next(), Some("/sewers/identity/aws.jwt"), "{log}");
    let claims = sewers_core::identity::testing::claims_of(lines.next().unwrap());
    assert_eq!(claims["aud"], "sts.amazonaws.com");
    // The Secret belongs to the Job.
    let out = Command::new("kubectl")
        .args([
            "get",
            "secret",
            &format!("{}-identity", ctx.attempt_id()),
            "-o",
            "json",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let secret: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(
        secret["metadata"]["ownerReferences"][0]["name"],
        ctx.attempt_id()
    );
}

#[tokio::test]
async fn a_pod_reads_a_kubernetes_secret_by_reference_on_a_real_cluster() {
    let Some((dir, plugin)) = cluster() else {
        return;
    };
    let name = format!("sewers-test-{}", chrono::Utc::now().timestamp_micros());
    let created = Command::new("kubectl")
        .args([
            "create",
            "secret",
            "generic",
            &name,
            "--from-literal=api-key=k3y-value",
        ])
        .output()
        .unwrap();
    assert!(created.status.success(), "{created:?}");
    let mut ctx = ctx(dir.path(), "secret", Some(Duration::from_secs(300)));
    ctx.secrets = [(
        "API_KEY".to_owned(),
        sewers_core::SecretRef::k8s(&format!("{name}/api-key")),
    )]
    .into();
    let c = config(&plugin, dir.path(), "echo \"$API_KEY\"");
    let outcome = plugin.run(&c, &ctx).await;
    let _ = Command::new("kubectl")
        .args(["delete", "secret", &name])
        .output();
    assert_eq!(outcome, TaskOutcome::Success);
    let log = std::fs::read_to_string(&ctx.log_path).unwrap();
    assert_eq!(log.trim(), "k3y-value");
}

#[tokio::test]
async fn reattaches_to_and_cancels_jobs_on_a_real_cluster() {
    let Some((dir, plugin)) = cluster() else {
        return;
    };
    let ctx = ctx(dir.path(), "slow", Some(Duration::from_secs(300)));
    let slow = config(&plugin, dir.path(), "sleep 8; echo done");
    // The watching scheduler goes away mid-attempt; another attaches.
    let first = tokio::time::timeout(Duration::from_secs(4), plugin.run(&slow, &ctx)).await;
    assert!(first.is_err(), "still running");
    assert_eq!(plugin.run(&slow, &ctx).await, TaskOutcome::Success);
    assert_eq!(jobs_named(&ctx.attempt_id()), 1);
    let log = std::fs::read_to_string(&ctx.log_path).unwrap();
    assert!(log.contains("attached"), "{log}");
    assert_eq!(log.matches("done").count(), 1, "{log}");

    // A timeout deletes the Job.
    let ctx = self::ctx(dir.path(), "hang", Some(Duration::from_secs(10)));
    let hang = config(&plugin, dir.path(), "sleep 600");
    match plugin.run(&hang, &ctx).await {
        TaskOutcome::Failed(f) => assert_eq!(f.kind, FailureKind::Timeout, "{f:?}"),
        other => panic!("{other:?}"),
    }
    assert_eq!(jobs_named(&ctx.attempt_id()), 0);
}
