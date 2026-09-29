//! `type: process`: runs a task as an OS process.
//!
//! ```yaml
//! run:
//!   type: process
//!   command: [sh, -c, "echo hi"]   # argv; no implicit shell
//!   env: { REGION: eu }
//!   cwd: work                      # relative to the DAG file
//! ```
//!
//! Each task leads its own process group, so a timeout or cancellation kills
//! everything it spawned, not just the direct child. On Linux it also kills
//! the processes that left the group (`setsid`, daemons) but still carry
//! the attempt's `SEWERS_ATTEMPT_ID` in their environment.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;

use serde::{Deserialize, Serialize};
use sewers_core::runner::{parse_config, resolve_path, to_config};
use sewers_core::{
    ConfigError, FailureKind, RunConfig, RunFuture, TaskContext, TaskOutcome, TaskRunner,
};
use tokio::process::Command;

/// Runs a program on the scheduler's host, in its own process group.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ProcessConfig {
    /// Program followed by its arguments. Not interpreted by a shell.
    pub command: Vec<String>,
    /// Environment variables, next to the `SEWERS_*` ones.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    /// Working directory, relative to the DAG file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<PathBuf>,
}

/// The `process` runner.
#[derive(Debug, Default, Clone, Copy)]
pub struct ProcessRunner;

impl TaskRunner for ProcessRunner {
    fn kind(&self) -> &str {
        "process"
    }

    fn config_schema(&self) -> Option<serde_json::Value> {
        Some(sewers_core::schema::config_schema_of::<ProcessConfig>())
    }

    fn prepare(&self, config: &mut RunConfig, base_dir: &Path) -> Result<(), ConfigError> {
        let mut spec: ProcessConfig = parse_config(config)?;
        if spec.command.is_empty() {
            return Err(ConfigError::new("`command` must not be empty"));
        }
        if let Some(cwd) = &mut spec.cwd {
            resolve_path(cwd, base_dir);
        }
        *config = to_config(&spec);
        Ok(())
    }

    fn run<'a>(&'a self, config: &'a RunConfig, ctx: &'a TaskContext) -> RunFuture<'a> {
        Box::pin(async move {
            match parse_config::<ProcessConfig>(config) {
                Ok(spec) => run_process(&spec, ctx).await,
                Err(e) => TaskOutcome::failed(format!("invalid process config: {e}")),
            }
        })
    }
}

/// Runs `spec.command` as a child process, killing its whole process group
/// if the attempt times out or is cancelled.
async fn run_process(spec: &ProcessConfig, ctx: &TaskContext) -> TaskOutcome {
    let log = match ctx.create_log_file() {
        Ok(f) => f,
        Err(e) => return TaskOutcome::failed(format!("cannot open log file: {e}")),
    };
    let stderr = match log.try_clone() {
        Ok(f) => f,
        Err(e) => return TaskOutcome::failed(format!("cannot open log file: {e}")),
    };

    let (program, args) = spec
        .command
        .split_first()
        .expect("prepare() rejects empty commands");
    let mut cmd = Command::new(program);
    cmd.args(args)
        .envs(&spec.env)
        .envs(ctx.env())
        .stdin(Stdio::null())
        .stdout(log)
        .stderr(stderr)
        .kill_on_drop(true);
    if let Some(cwd) = &spec.cwd {
        cmd.current_dir(cwd);
    }
    // Lead a new process group so timeouts and cancellation can take down
    // everything the task spawned, not just the direct child.
    #[cfg(unix)]
    cmd.process_group(0);

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            // A missing or forbidden program won't appear by retrying.
            let kind = match e.kind() {
                std::io::ErrorKind::NotFound | std::io::ErrorKind::PermissionDenied => {
                    FailureKind::User
                }
                _ => FailureKind::Unknown,
            };
            return TaskOutcome::failed_as(kind, format!("failed to spawn `{program}`: {e}"));
        }
    };

    // Kills the group if this future is dropped (timeout or cancellation)
    // before the child has been reaped.
    let mut group = GroupKillGuard {
        pgid: child.id(),
        marker: format!("SEWERS_ATTEMPT_ID={}", ctx.attempt_id()),
    };

    let status = match ctx.timeout {
        Some(limit) => match tokio::time::timeout(limit, child.wait()).await {
            Ok(status) => status,
            Err(_) => {
                group.kill();
                let _ = child.kill().await;
                return TaskOutcome::failed_as(
                    FailureKind::Timeout,
                    format!("timed out after {}s", limit.as_secs_f64()),
                );
            }
        },
        None => child.wait().await,
    };
    // The leader is reaped: its pgid may be reused, and processes the task
    // deliberately left running when it ended are not ours to kill.
    group.disarm();

    match status {
        Ok(s) if s.success() => TaskOutcome::Success,
        // Killed by a signal: no code, nothing known.
        Ok(s) => TaskOutcome::failed_as(
            s.code()
                .map_or(FailureKind::Unknown, FailureKind::from_exit_code),
            format!("process exited with {s}"),
        ),
        Err(e) => TaskOutcome::failed(format!("failed to wait for process: {e}")),
    }
}

/// Kills an attempt's processes: its process group, and (on Linux) those
/// that left it but carry `marker` (`SEWERS_ATTEMPT_ID=…`) in their
/// environment.
struct GroupKillGuard {
    pgid: Option<u32>,
    marker: String,
}

impl GroupKillGuard {
    fn kill(&mut self) {
        let Some(pgid) = self.pgid.take() else {
            return;
        };
        #[cfg(unix)]
        if let Ok(pgid) = libc::pid_t::try_from(pgid) {
            // SAFETY: plain syscall; a negative pid targets the process group.
            unsafe {
                libc::kill(-pgid, libc::SIGKILL);
            }
        }
        #[cfg(target_os = "linux")]
        kill_marked(self.marker.as_bytes());
        #[cfg(not(target_os = "linux"))]
        let _ = (pgid, &self.marker);
    }

    fn disarm(&mut self) {
        self.pgid = None;
    }
}

/// Kills every process whose environment has the entry `marker`, until a
/// pass finds no new one (one may fork while we look). Processes that
/// cleared their environment, or run as another user, are out of reach.
#[cfg(target_os = "linux")]
fn kill_marked(marker: &[u8]) {
    let me = std::process::id();
    let mut killed = std::collections::HashSet::new();
    loop {
        let Ok(procs) = std::fs::read_dir("/proc") else {
            return;
        };
        let mut found = false;
        for entry in procs.flatten() {
            let Some(pid) = entry
                .file_name()
                .to_str()
                .and_then(|s| s.parse::<libc::pid_t>().ok())
            else {
                continue;
            };
            if pid as u32 == me || killed.contains(&pid) {
                continue;
            }
            let Ok(environ) = std::fs::read(format!("/proc/{pid}/environ")) else {
                continue;
            };
            if environ.split(|b| *b == 0).any(|e| e == marker) {
                // SAFETY: plain syscall on a pid that just carried the marker.
                unsafe {
                    libc::kill(pid, libc::SIGKILL);
                }
                killed.insert(pid);
                found = true;
            }
        }
        if !found {
            return;
        }
    }
}

impl Drop for GroupKillGuard {
    fn drop(&mut self) {
        self.kill();
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::*;

    fn cfg(yaml: &str) -> RunConfig {
        serde_yaml_ng::from_str(yaml).unwrap()
    }

    #[test]
    fn describes_its_settings() {
        let s = ProcessRunner.config_schema().unwrap();
        assert_eq!(s["required"], serde_json::json!(["command"]));
        assert_eq!(s["additionalProperties"], false);
        assert!(s["properties"]["command"]["description"].is_string());
        assert_eq!(s["properties"]["env"]["type"], "object");
    }

    #[test]
    fn prepare_resolves_cwd_and_keeps_absolute_paths() {
        let mut c = cfg("command: [\"true\"]\ncwd: work\n");
        ProcessRunner.prepare(&mut c, Path::new("/dags")).unwrap();
        assert_eq!(
            parse_config::<ProcessConfig>(&c).unwrap().cwd.unwrap(),
            Path::new("/dags/work")
        );

        let mut c = cfg("command: [\"true\"]\ncwd: /abs\n");
        ProcessRunner.prepare(&mut c, Path::new("/dags")).unwrap();
        assert_eq!(
            parse_config::<ProcessConfig>(&c).unwrap().cwd.unwrap(),
            Path::new("/abs")
        );
    }

    #[test]
    fn prepare_rejects_bad_configs() {
        for (yaml, needle) in [
            ("command: []\n", "empty"),
            ("command: [\"true\"]\ncmd: x\n", "`cmd`"),
            ("env: {}\n", "command"),
        ] {
            let err = ProcessRunner
                .prepare(&mut cfg(yaml), Path::new("/"))
                .unwrap_err();
            assert!(err.0.contains(needle), "{yaml:?}: {err}");
        }
    }

    #[tokio::test]
    async fn run_reports_invalid_config_instead_of_panicking() {
        let dir = tempfile::tempdir().unwrap();
        let out = ProcessRunner
            .run(&cfg("command: 3\n"), &ctx(dir.path(), None))
            .await;
        assert!(
            matches!(out, TaskOutcome::Failed(ref f) if f.reason.contains("invalid")),
            "{out:?}"
        );
    }

    fn ctx(dir: &std::path::Path, timeout: Option<Duration>) -> TaskContext {
        TaskContext {
            // Unique per test, as attempts are: tests run side by side, and
            // a timeout kills every process of its attempt.
            run_id: dir.file_name().unwrap().to_string_lossy().into_owned(),
            task_id: "t".into(),
            try_number: 2,
            started_at: chrono::Utc::now(),
            logical_time: chrono::Utc::now(),
            timeout,
            log_path: dir.join("t.log"),
            partition: None,
            params: Default::default(),
        }
    }

    fn sh(script: &str) -> ProcessConfig {
        ProcessConfig {
            command: vec!["sh".into(), "-c".into(), script.into()],
            env: [("GREETING".to_string(), "hi".to_string())].into(),
            cwd: None,
        }
    }

    #[tokio::test]
    async fn captures_output_and_env() {
        let dir = tempfile::tempdir().unwrap();
        let c = ctx(dir.path(), None);
        let out = run_process(
            &sh("echo $GREETING $SEWERS_TASK_ID $SEWERS_TRY_NUMBER; echo oops >&2"),
            &c,
        )
        .await;
        assert_eq!(out, TaskOutcome::Success);
        let log = std::fs::read_to_string(&c.log_path).unwrap();
        assert!(log.contains("hi t 2"), "{log}");
        assert!(log.contains("oops"), "{log}");
    }

    #[tokio::test]
    async fn reports_nonzero_exit() {
        let dir = tempfile::tempdir().unwrap();
        let out = run_process(&sh("exit 3"), &ctx(dir.path(), None)).await;
        assert!(
            matches!(out, TaskOutcome::Failed(f) if f.reason.contains('3') && f.kind == FailureKind::Unknown)
        );
    }

    #[tokio::test]
    async fn classifies_failures_by_sysexits_codes() {
        let dir = tempfile::tempdir().unwrap();
        for (code, kind) in [
            (65, FailureKind::User),
            (75, FailureKind::External),
            (70, FailureKind::Task),
        ] {
            let out = run_process(&sh(&format!("exit {code}")), &ctx(dir.path(), None)).await;
            assert!(
                matches!(out, TaskOutcome::Failed(ref f) if f.kind == kind),
                "exit {code}: {out:?}"
            );
        }
        // A command that doesn't exist won't appear by retrying.
        let missing = ProcessConfig {
            command: vec!["/no/such/program".into()],
            env: Default::default(),
            cwd: None,
        };
        let out = run_process(&missing, &ctx(dir.path(), None)).await;
        assert!(
            matches!(out, TaskOutcome::Failed(ref f) if f.kind == FailureKind::User),
            "{out:?}"
        );
    }

    #[tokio::test]
    async fn enforces_timeout() {
        let dir = tempfile::tempdir().unwrap();
        let start = Instant::now();
        let out = run_process(
            &ProcessConfig {
                command: vec!["sleep".into(), "30".into()],
                env: Default::default(),
                cwd: None,
            },
            &ctx(dir.path(), Some(Duration::from_millis(200))),
        )
        .await;
        assert!(
            matches!(out, TaskOutcome::Failed(f) if f.reason.contains("timed out") && f.kind == FailureKind::Timeout)
        );
        assert!(start.elapsed() < Duration::from_secs(5));
    }

    /// True while `pid` exists and is not a zombie awaiting reaping.
    #[cfg(target_os = "linux")]
    fn alive(pid: u32) -> bool {
        match std::fs::read_to_string(format!("/proc/{pid}/stat")) {
            // Field 3 is the state; the command name before it is parenthesised.
            Ok(stat) => !stat
                .rsplit_once(')')
                .is_some_and(|(_, rest)| rest.trim_start().starts_with(['Z', 'X'])),
            Err(_) => false,
        }
    }

    #[cfg(target_os = "linux")]
    async fn wait_for_pid_file(path: &std::path::Path) -> u32 {
        for _ in 0..100 {
            if let Ok(s) = std::fs::read_to_string(path)
                && let Ok(pid) = s.trim().parse()
            {
                return pid;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("{} never appeared", path.display());
    }

    #[cfg(target_os = "linux")]
    async fn assert_dies(pid: u32) {
        for _ in 0..100 {
            if !alive(pid) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("grandchild {pid} survived");
    }

    /// A shell that backgrounds a long-lived grandchild and records its pid.
    #[cfg(target_os = "linux")]
    fn spawns_grandchild(dir: &std::path::Path) -> ProcessConfig {
        ProcessConfig {
            command: vec![
                "sh".into(),
                "-c".into(),
                "sleep 30 & echo $! > grandchild.pid; wait".into(),
            ],
            env: Default::default(),
            cwd: Some(dir.to_owned()),
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn timeout_kills_grandchildren() {
        let dir = tempfile::tempdir().unwrap();
        let out = run_process(
            &spawns_grandchild(dir.path()),
            &ctx(dir.path(), Some(Duration::from_millis(300))),
        )
        .await;
        assert!(matches!(out, TaskOutcome::Failed(ref f) if f.reason.contains("timed out")));
        let pid = wait_for_pid_file(&dir.path().join("grandchild.pid")).await;
        assert_dies(pid).await;
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn cancellation_kills_grandchildren() {
        let dir = tempfile::tempdir().unwrap();
        let spec = spawns_grandchild(dir.path());
        let c = ctx(dir.path(), None);
        let task = tokio::spawn(async move { run_process(&spec, &c).await });
        let pid = wait_for_pid_file(&dir.path().join("grandchild.pid")).await;
        // Dropping the runner future (e.g. scheduler shutdown) must not leak the tree.
        task.abort();
        let _ = task.await;
        assert_dies(pid).await;
    }

    /// A shell whose background child leaves the process group (`setsid`,
    /// as daemons do) and records its pid.
    #[cfg(target_os = "linux")]
    fn spawns_escapee(dir: &std::path::Path) -> ProcessConfig {
        ProcessConfig {
            command: vec![
                "sh".into(),
                "-c".into(),
                "setsid sleep 30 >/dev/null 2>&1 & echo $! > escaped.pid; wait".into(),
            ],
            env: Default::default(),
            cwd: Some(dir.to_owned()),
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn timeout_kills_processes_that_left_the_group() {
        let dir = tempfile::tempdir().unwrap();
        let spec = spawns_escapee(dir.path());
        let c = ctx(dir.path(), Some(Duration::from_millis(500)));
        let task = tokio::spawn(async move { run_process(&spec, &c).await });
        let pid = wait_for_pid_file(&dir.path().join("escaped.pid")).await;
        wait_until_own_group(pid).await;
        let out = task.await.unwrap();
        assert!(matches!(out, TaskOutcome::Failed(ref f) if f.reason.contains("timed out")));
        assert_dies(pid).await;
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn cancellation_kills_processes_that_left_the_group() {
        let dir = tempfile::tempdir().unwrap();
        let spec = spawns_escapee(dir.path());
        let c = ctx(dir.path(), None);
        let task = tokio::spawn(async move { run_process(&spec, &c).await });
        let pid = wait_for_pid_file(&dir.path().join("escaped.pid")).await;
        wait_until_own_group(pid).await;
        task.abort();
        let _ = task.await;
        assert_dies(pid).await;
    }

    /// Waits until `pid` leads its own session (it has run `setsid`).
    #[cfg(target_os = "linux")]
    async fn wait_until_own_group(pid: u32) {
        for _ in 0..100 {
            let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
            // After the parenthesised name: state, ppid, pgrp, session.
            let fields: Vec<&str> = stat
                .rsplit_once(')')
                .map(|(_, rest)| rest.split_whitespace().collect())
                .unwrap_or_default();
            if fields.get(3) == Some(&pid.to_string().as_str()) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("{pid} never left the task's session");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn successful_task_leaves_background_processes_alone() {
        let dir = tempfile::tempdir().unwrap();
        // Detaches a daemon and exits 0; only timeouts/cancellation kill the group.
        let spec = ProcessConfig {
            command: vec![
                "sh".into(),
                "-c".into(),
                "sleep 2 >/dev/null 2>&1 & echo $! > daemon.pid".into(),
            ],
            env: Default::default(),
            cwd: Some(dir.path().to_owned()),
        };
        assert_eq!(
            run_process(&spec, &ctx(dir.path(), None)).await,
            TaskOutcome::Success
        );
        let pid = wait_for_pid_file(&dir.path().join("daemon.pid")).await;
        assert!(alive(pid));
    }
}
