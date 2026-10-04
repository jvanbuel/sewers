//! The plugin host against small shell-script plugins.
#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use sewers_core::{FailureKind, RunConfig, TaskContext, TaskOutcome, TaskRunner};
use sewers_runner_plugin::{PluginError, PluginRunner, discover};

/// Answers every call; `run` behaves as its config's `mode` says.
const ECHO: &str = r#"#!/bin/sh
here=$(dirname "$0")
case "$1" in
  describe) echo '{"protocol":1,"reattach":true}' ;;
  prepare)
    req=$(cat)
    case "$req" in
      *'"bad"'*) echo '{"error":"bad setting"}' ;;
      *'"flood"'*) yes ;;
      *) echo '{"config":{"mode":"ok","normalised":true}}' ;;
    esac ;;
  run)
    cat > "$here/run.json"
    echo "hello from the plugin" >&2
    mode=$(grep -o '"mode":"[a-z]*"' "$here/run.json" | cut -d'"' -f4)
    case "$mode" in
      ok) echo 'some chatter'; echo '{"outcome":"success"}' ;;
      fail) echo '{"outcome":"failed","kind":"external","reason":"warehouse said 503"}' ;;
      silent) exit 3 ;;
      hang) sleep 30 & echo $! > "$here/child.pid"; wait ;;
      flood) yes ;;
    esac ;;
  cancel) cat > "$here/cancel.json" ;;
esac
"#;

fn write_plugin(dir: &Path, name: &str, script: &str) -> PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, script).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    path
}

/// Retries `f` while a plugin just written is "busy": another test thread
/// forking at that moment holds the file open until it execs.
fn unbusy<T>(mut f: impl FnMut() -> Result<T, PluginError>) -> Result<T, PluginError> {
    for _ in 0..100 {
        match f() {
            Err(e) if e.to_string().contains("Text file busy") => {
                std::thread::sleep(Duration::from_millis(10))
            }
            other => return other,
        }
    }
    panic!("the plugin stayed busy");
}

fn echo(dir: &Path) -> PluginRunner {
    let path = write_plugin(dir, "sewers-runner-echo", ECHO);
    unbusy(|| PluginRunner::load("echo", &path)).unwrap()
}

fn config(json: &str) -> RunConfig {
    serde_json::from_str(json).unwrap()
}

fn ctx(dir: &Path, timeout: Option<Duration>) -> TaskContext {
    TaskContext {
        run_id: "etl__2026-09-26".into(),
        task_id: "load".into(),
        try_number: 1,
        started_at: chrono::Utc::now(),
        logical_time: chrono::Utc::now(),
        timeout,
        log_path: dir.join("logs/attempt-1.log"),
        partition: None,
        params: Default::default(),
        assets: Default::default(),
        identity: None,
        secrets: Default::default(),
    }
}

/// Whether `pid` is a live process (not gone, not a zombie).
fn alive(pid: &str) -> bool {
    match std::fs::read_to_string(format!("/proc/{}/stat", pid.trim())) {
        Ok(stat) => !stat
            .rsplit(')')
            .next()
            .unwrap_or("")
            .trim_start()
            .starts_with('Z'),
        Err(_) => false,
    }
}

async fn wait_for_file(path: &Path) -> String {
    for _ in 0..200 {
        if let Ok(s) = std::fs::read_to_string(path)
            && !s.is_empty()
        {
            return s;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{} never appeared", path.display());
}

#[test]
fn plugins_are_found_by_name_and_describe_themselves() {
    let dir = tempfile::tempdir().unwrap();
    write_plugin(dir.path(), "sewers-runner-echo", ECHO);
    write_plugin(dir.path(), "not-a-plugin", "#!/bin/sh\nexit 1\n");
    std::fs::write(dir.path().join("sewers-runner-noexec"), ECHO).unwrap();
    let found = unbusy(|| discover(&[dir.path().to_owned()])).unwrap();
    let kinds: Vec<&str> = found.iter().map(|p| p.kind()).collect();
    assert_eq!(kinds, ["echo"]);
    assert!(found[0].reattaches());

    // A plugin speaking another protocol is refused, saying why.
    let other = tempfile::tempdir().unwrap();
    write_plugin(
        other.path(),
        "sewers-runner-future",
        "#!/bin/sh\necho '{\"protocol\":9}'\n",
    );
    let err = discover(&[other.path().to_owned()])
        .unwrap_err()
        .to_string();
    assert!(err.contains("protocol 9"), "{err}");
    // So is one that can't describe itself.
    write_plugin(other.path(), "sewers-runner-future", "#!/bin/sh\nexit 1\n");
    let err = unbusy(|| discover(&[other.path().to_owned()]))
        .unwrap_err()
        .to_string();
    assert!(err.contains("describe"), "{err}");
    // And a missing directory.
    assert!(discover(&[other.path().join("nope")]).is_err());
}

#[test]
fn a_plugin_may_describe_its_settings() {
    let dir = tempfile::tempdir().unwrap();
    // The echo plugin doesn't: its tasks take any settings.
    assert_eq!(echo(dir.path()).config_schema(), None);
    let path = write_plugin(
        dir.path(),
        "sewers-runner-typed",
        r#"#!/bin/sh
echo '{"protocol":2,"schema":{"type":"object","properties":{"image":{"type":"string"}},"required":["image"]}}'
"#,
    );
    let typed = unbusy(|| PluginRunner::load("typed", &path)).unwrap();
    let schema = typed.config_schema().unwrap();
    assert_eq!(schema["required"], serde_json::json!(["image"]));
}

#[test]
fn prepare_normalises_or_refuses_configs() {
    let dir = tempfile::tempdir().unwrap();
    let plugin = echo(dir.path());
    let mut c = config(r#"{"mode":"ok"}"#);
    plugin.prepare(&mut c, dir.path()).unwrap();
    assert_eq!(c, config(r#"{"mode":"ok","normalised":true}"#));
    let err = plugin
        .prepare(&mut config(r#"{"bad":1}"#), dir.path())
        .unwrap_err();
    assert!(err.0.contains("bad setting"), "{err}");
}

#[test]
fn a_plugin_that_prints_without_end_is_stopped() {
    let dir = tempfile::tempdir().unwrap();
    let plugin = echo(dir.path());
    let started = std::time::Instant::now();
    let err = plugin
        .prepare(&mut config(r#"{"flood":1}"#), dir.path())
        .unwrap_err();
    assert!(err.0.contains("printed more than"), "{err}");
    assert!(started.elapsed() < Duration::from_secs(20));
}

#[tokio::test]
async fn a_run_that_prints_without_end_fails() {
    let dir = tempfile::tempdir().unwrap();
    let plugin = echo(dir.path());
    let outcome = tokio::time::timeout(
        Duration::from_secs(20),
        plugin.run(&config(r#"{"mode":"flood"}"#), &ctx(dir.path(), None)),
    )
    .await
    .expect("the run stops");
    let TaskOutcome::Failed(f) = outcome else {
        panic!("{outcome:?}")
    };
    assert!(f.reason.contains("printed more than"), "{f:?}");
}

#[tokio::test]
async fn a_run_gets_the_attempt_and_its_log_is_stderr() {
    let dir = tempfile::tempdir().unwrap();
    let plugin = echo(dir.path());
    let ctx = ctx(dir.path(), None);
    let outcome = plugin.run(&config(r#"{"mode":"ok"}"#), &ctx).await;
    assert_eq!(outcome, TaskOutcome::Success);
    let log = std::fs::read_to_string(&ctx.log_path).unwrap();
    assert!(log.contains("hello from the plugin"), "{log}");
    let request: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(dir.path().join("run.json")).unwrap())
            .unwrap();
    assert_eq!(request["context"]["attempt_id"], ctx.attempt_id());
    assert_eq!(request["context"]["env"]["SEWERS_TASK_ID"], "load");
    assert_eq!(request["config"]["mode"], "ok");
}

#[tokio::test]
async fn a_plugin_resolves_the_kinds_of_secrets_it_says() {
    let dir = tempfile::tempdir().unwrap();
    let load = |plugin: &PluginRunner| {
        let mut registry = sewers_core::RunnerRegistry::new();
        registry.register_arc(std::sync::Arc::new(plugin.clone()));
        sewers_core::Dag::from_yaml_str(
            "name: d\ntasks:\n  - { id: t, secrets: { DB: { vault: 'kv/data/db#pw' } }, run: { type: echo, mode: ok } }\n",
            dir.path(),
            &registry,
        )
    };
    // Not unless it says so.
    let err = load(&echo(dir.path())).unwrap_err().to_string();
    assert!(err.contains("can't resolve `vault` secrets"), "{err}");

    let script = ECHO.replace(
        r#"{"protocol":1,"reattach":true}"#,
        r#"{"protocol":1,"secrets":["vault","k8s"]}"#,
    );
    let path = write_plugin(dir.path(), "sewers-runner-echo", &script);
    let plugin = unbusy(|| PluginRunner::load("echo", &path)).unwrap();
    assert_eq!(
        plugin.secret_kinds(),
        [sewers_core::SecretKind::Vault, sewers_core::SecretKind::K8s]
    );
    load(&plugin).unwrap();
    // The attempt carries the references, for the plugin to resolve.
    let mut c = ctx(dir.path(), None);
    c.secrets = [(
        "DB".to_owned(),
        sewers_core::SecretRef::vault("kv/data/db#pw"),
    )]
    .into();
    assert_eq!(
        plugin.run(&config(r#"{"mode":"ok"}"#), &c).await,
        TaskOutcome::Success
    );
    let request: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(dir.path().join("run.json")).unwrap())
            .unwrap();
    assert_eq!(
        request["context"]["secrets"],
        serde_json::json!({ "DB": { "vault": "kv/data/db#pw" } })
    );
}

#[tokio::test]
async fn a_version_1_plugin_that_delivers_identities_gets_the_attempts() {
    let dir = tempfile::tempdir().unwrap();
    let identity = || {
        let mut c = ctx(dir.path(), None);
        c.identity = Some(sewers_core::identity::testing::credentials(
            "https://sewers.example.com",
        ));
        c
    };
    let request = || -> serde_json::Value {
        serde_json::from_str(&std::fs::read_to_string(dir.path().join("run.json")).unwrap())
            .unwrap()
    };
    // Not unless it says it does.
    let plugin = echo(dir.path());
    assert_eq!(
        plugin.run(&config(r#"{"mode":"ok"}"#), &identity()).await,
        TaskOutcome::Success
    );
    assert!(request()["context"].get("identity").is_none());

    let script = ECHO.replace(
        r#"{"protocol":1,"reattach":true}"#,
        r#"{"protocol":1,"identity":true}"#,
    );
    let path = write_plugin(dir.path(), "sewers-runner-echo", &script);
    let plugin = unbusy(|| PluginRunner::load("echo", &path)).unwrap();
    assert_eq!(
        plugin.run(&config(r#"{"mode":"ok"}"#), &identity()).await,
        TaskOutcome::Success
    );
    let identity = &request()["context"]["identity"];
    assert_eq!(
        identity["env"]["AWS_WEB_IDENTITY_TOKEN_FILE"],
        "/sewers/identity/aws.jwt"
    );
    let token = identity["files"]["aws.jwt"].as_str().unwrap();
    assert_eq!(
        sewers_core::identity::testing::claims_of(token)["sub"],
        "dag:orders:task:load"
    );
}

#[tokio::test]
async fn failures_keep_the_plugins_kind() {
    let dir = tempfile::tempdir().unwrap();
    let plugin = echo(dir.path());
    let outcome = plugin
        .run(&config(r#"{"mode":"fail"}"#), &ctx(dir.path(), None))
        .await;
    assert_eq!(
        outcome,
        TaskOutcome::failed_as(FailureKind::External, "warehouse said 503")
    );

    let outcome = plugin
        .run(&config(r#"{"mode":"silent"}"#), &ctx(dir.path(), None))
        .await;
    let TaskOutcome::Failed(f) = outcome else {
        panic!("{outcome:?}")
    };
    assert_eq!(f.kind, FailureKind::Unknown);
    assert!(f.reason.contains("without reporting an outcome"), "{f:?}");
    assert!(f.reason.contains('3'), "{f:?}");
}

#[tokio::test]
async fn a_timeout_cancels_the_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let plugin = echo(dir.path());
    let ctx = ctx(dir.path(), Some(Duration::from_millis(500)));
    let outcome = plugin.run(&config(r#"{"mode":"hang"}"#), &ctx).await;
    assert!(
        matches!(outcome, TaskOutcome::Failed(ref f) if f.kind == FailureKind::Timeout),
        "{outcome:?}"
    );
    let cancel: serde_json::Value =
        serde_json::from_str(&wait_for_file(&dir.path().join("cancel.json")).await).unwrap();
    assert_eq!(cancel["context"]["attempt_id"], ctx.attempt_id());
    let child = std::fs::read_to_string(dir.path().join("child.pid")).unwrap();
    assert!(!alive(&child), "the plugin's processes are killed");
}

#[tokio::test]
async fn dropping_a_run_only_detaches() {
    let dir = tempfile::tempdir().unwrap();
    let plugin = echo(dir.path());
    let ctx = ctx(dir.path(), None);
    let config = config(r#"{"mode":"hang"}"#);
    let run = plugin.run(&config, &ctx);
    let pid_file = dir.path().join("child.pid");
    let child = tokio::select! {
        _ = run => panic!("hang returned"),
        pid = wait_for_file(&pid_file) => pid,
    };
    // The `run` process is gone (the scheduler no longer watches), but
    // nothing was cancelled: the next scheduler reattaches.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!alive(&child));
    assert!(!dir.path().join("cancel.json").exists());
}

#[tokio::test]
async fn an_attempt_that_already_ran_out_of_time_is_cancelled_at_once() {
    // Reattaching after the deadline passed.
    let dir = tempfile::tempdir().unwrap();
    let plugin = echo(dir.path());
    let mut ctx = ctx(dir.path(), Some(Duration::from_secs(60)));
    ctx.started_at -= chrono::TimeDelta::seconds(120);
    let started = std::time::Instant::now();
    let outcome = plugin.run(&config(r#"{"mode":"hang"}"#), &ctx).await;
    assert!(
        matches!(outcome, TaskOutcome::Failed(ref f) if f.kind == FailureKind::Timeout),
        "{outcome:?}"
    );
    assert!(started.elapsed() < Duration::from_secs(5));
}
