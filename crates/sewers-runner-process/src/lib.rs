//! `type: process`: runs a task as an OS process.
//!
//! ```yaml
//! run:
//!   type: process
//!   command: [sh, -c, "echo hi"]   # argv; no implicit shell
//!   env: { REGION: eu }
//!   cwd: work                      # relative to the DAG file
//!   kill_grace: 30s                # SIGTERM to SIGKILL (default 10s)
//! ```
//!
//! Each task leads its own process group, so a timeout or cancellation
//! stops everything it spawned, not just the direct child: SIGTERM first,
//! then SIGKILL once `kill_grace` has passed. On Linux it also stops the
//! processes that left the group (`setsid`, daemons) but still carry the
//! attempt's `SEWERS_ATTEMPT_ID` in their environment (signalled through
//! pidfds, so never a process that reused a pid).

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
    /// On a timeout or cancellation, how long the task has between SIGTERM
    /// and SIGKILL to clean up (default 10s).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "sewers_core::duration::opt"
    )]
    #[schemars(with = "Option<sewers_core::duration::Schema>")]
    pub kill_grace: Option<u64>,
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

    let child = match cmd.spawn() {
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

    let grace = spec
        .kill_grace
        .map_or(DEFAULT_KILL_GRACE, std::time::Duration::from_secs);
    // Stops the attempt's processes if this future is dropped
    // (cancellation) before the child has been reaped.
    let mut attempt = Attempt {
        pgid: child.id(),
        child: Some(child),
        marker: format!("SEWERS_ATTEMPT_ID={}", ctx.attempt_id()),
        grace,
    };

    let status = match ctx.timeout {
        Some(limit) => match tokio::time::timeout(limit, attempt.wait()).await {
            Ok(status) => status,
            Err(_) => {
                attempt.stop().await;
                return TaskOutcome::failed_as(
                    FailureKind::Timeout,
                    format!("timed out after {}s", limit.as_secs_f64()),
                );
            }
        },
        None => attempt.wait().await,
    };
    // The leader is reaped: its pgid may be reused, and processes the task
    // deliberately left running when it ended are not ours to stop.
    attempt.disarm();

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

/// How long a task has to clean up between SIGTERM and SIGKILL, unless
/// its `kill_grace` says otherwise.
const DEFAULT_KILL_GRACE: std::time::Duration = std::time::Duration::from_secs(10);

/// An attempt's processes: the child leading its process group, and (on
/// Linux) those that left the group but carry `marker`
/// (`SEWERS_ATTEMPT_ID=…`) in their environment. Stopping them sends
/// SIGTERM, gives them `grace` to exit, then sends SIGKILL.
struct Attempt {
    child: Option<tokio::process::Child>,
    pgid: Option<u32>,
    marker: String,
    grace: std::time::Duration,
}

impl Attempt {
    async fn wait(&mut self) -> std::io::Result<std::process::ExitStatus> {
        self.child
            .as_mut()
            .expect("waited on before being stopped")
            .wait()
            .await
    }

    /// Stops the processes, taking up to the grace period.
    async fn stop(&mut self) {
        let Some(child) = self.child.take() else {
            return;
        };
        let pgid = self.pgid.take();
        stop(child, pgid, self.marker.clone(), self.grace).await;
    }

    fn disarm(&mut self) {
        self.child = None;
        self.pgid = None;
    }
}

impl Drop for Attempt {
    fn drop(&mut self) {
        let Some(child) = self.child.take() else {
            return;
        };
        let pgid = self.pgid.take();
        let marker = std::mem::take(&mut self.marker);
        // Dropping can't wait out the grace: a task of its own does.
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                runtime.spawn(stop(child, pgid, marker, self.grace));
            }
            // No runtime (it is shutting down): no grace.
            Err(_) => {
                signal_all(pgid, marker.as_bytes(), Signal::Kill);
                drop(child);
            }
        }
    }
}

/// SIGTERM, up to `grace` for the child to exit, then SIGKILL, for the
/// group and the marked processes. If this is itself dropped (the runtime
/// shuts down during the grace), everything is killed at once.
async fn stop(
    mut child: tokio::process::Child,
    pgid: Option<u32>,
    marker: String,
    grace: std::time::Duration,
) {
    struct KillOnDrop(Option<(Option<u32>, String)>);
    impl Drop for KillOnDrop {
        fn drop(&mut self) {
            if let Some((pgid, marker)) = self.0.take() {
                signal_all(pgid, marker.as_bytes(), Signal::Kill);
            }
        }
    }
    let mut hard = KillOnDrop(Some((pgid, marker.clone())));
    signal_off_thread(pgid, marker.clone(), Signal::Term).await;
    let _ = tokio::time::timeout(grace, child.wait()).await;
    signal_off_thread(pgid, marker, Signal::Kill).await;
    hard.0 = None;
    // Reaps the leader (and kills it, if it outlived the group kill).
    let _ = child.kill().await;
}

#[derive(Clone, Copy)]
enum Signal {
    Term,
    Kill,
}

impl Signal {
    #[cfg(unix)]
    fn number(self) -> libc::c_int {
        match self {
            Signal::Term => libc::SIGTERM,
            Signal::Kill => libc::SIGKILL,
        }
    }
}

/// [`signal_all`] on the blocking pool: the `/proc` sweep reads files.
async fn signal_off_thread(pgid: Option<u32>, marker: String, signal: Signal) {
    let swept = tokio::task::spawn_blocking(move || signal_all(pgid, marker.as_bytes(), signal));
    let _ = swept.await;
}

/// Sends `signal` to the process group `pgid` and (on Linux) to the
/// processes carrying `marker`.
fn signal_all(pgid: Option<u32>, marker: &[u8], signal: Signal) {
    #[cfg(unix)]
    if let Some(pgid) = pgid.and_then(|p| libc::pid_t::try_from(p).ok()) {
        // SAFETY: plain syscall; a negative pid targets the process group.
        unsafe {
            libc::kill(-pgid, signal.number());
        }
    }
    #[cfg(target_os = "linux")]
    signal_marked(marker, signal);
    #[cfg(not(target_os = "linux"))]
    let _ = (pgid, marker, signal);
}

/// Signals every process whose environment has the entry `marker`. A
/// SIGKILL sweep repeats until a pass finds no new one (one may fork while
/// we look). Processes that cleared their environment, or run as another
/// user, are out of reach.
///
/// Each is signalled through a pidfd opened before its environment is
/// read: if it exits and its pid is reused meanwhile, the signal goes
/// nowhere rather than to the newcomer.
#[cfg(target_os = "linux")]
fn signal_marked(marker: &[u8], signal: Signal) {
    let me = std::process::id();
    let mut signalled = std::collections::HashSet::new();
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
            if pid as u32 == me || signalled.contains(&pid) {
                continue;
            }
            let pidfd = PidFd::open(pid);
            let Ok(environ) = std::fs::read(format!("/proc/{pid}/environ")) else {
                continue;
            };
            if environ.split(|b| *b == 0).any(|e| e == marker) {
                match &pidfd {
                    Some(fd) => fd.signal(signal.number()),
                    // No pidfds (Linux before 5.3): by pid.
                    // SAFETY: plain syscall on a pid that just carried the
                    // marker (it may have been reused since: the pidfd
                    // above rules that out where it can).
                    None => unsafe {
                        libc::kill(pid, signal.number());
                    },
                }
                signalled.insert(pid);
                found = true;
            }
        }
        if !found || matches!(signal, Signal::Term) {
            return;
        }
    }
}

/// A process file descriptor: names one process, never a later one with
/// the same pid.
#[cfg(target_os = "linux")]
struct PidFd(libc::c_int);

#[cfg(target_os = "linux")]
impl PidFd {
    fn open(pid: libc::pid_t) -> Option<Self> {
        // SAFETY: plain syscall; the result is a new fd we own, or -1.
        let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) };
        (fd >= 0).then(|| Self(fd as libc::c_int))
    }

    fn signal(&self, signal: libc::c_int) {
        // SAFETY: plain syscall on an fd we own; no siginfo.
        unsafe {
            libc::syscall(
                libc::SYS_pidfd_send_signal,
                self.0,
                signal,
                std::ptr::null::<libc::siginfo_t>(),
                0,
            );
        }
    }
}

#[cfg(target_os = "linux")]
impl Drop for PidFd {
    fn drop(&mut self) {
        // SAFETY: closes the fd this owns, once.
        unsafe {
            libc::close(self.0);
        }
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
            kill_grace: None,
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
            kill_grace: None,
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
                kill_grace: None,
            },
            &ctx(dir.path(), Some(Duration::from_millis(200))),
        )
        .await;
        assert!(
            matches!(out, TaskOutcome::Failed(f) if f.reason.contains("timed out") && f.kind == FailureKind::Timeout)
        );
        assert!(start.elapsed() < Duration::from_secs(5));
    }

    /// A shell that, on SIGTERM, writes `cleaned` and exits.
    #[cfg(unix)]
    fn cleans_up(dir: &std::path::Path, grace: u64) -> ProcessConfig {
        ProcessConfig {
            command: vec![
                "sh".into(),
                "-c".into(),
                "trap 'echo done > cleaned; exit 1' TERM; sleep 30 & wait".into(),
            ],
            env: Default::default(),
            cwd: Some(dir.to_owned()),
            kill_grace: Some(grace),
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_timed_out_task_may_clean_up_before_it_is_killed() {
        let dir = tempfile::tempdir().unwrap();
        let start = Instant::now();
        let out = run_process(
            &cleans_up(dir.path(), 10),
            &ctx(dir.path(), Some(Duration::from_millis(300))),
        )
        .await;
        assert!(
            matches!(out, TaskOutcome::Failed(ref f) if f.kind == FailureKind::Timeout),
            "{out:?}"
        );
        assert!(dir.path().join("cleaned").exists(), "no SIGTERM first");
        // Done as soon as it exited, not after the whole grace.
        assert!(start.elapsed() < Duration::from_secs(5));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_task_that_ignores_sigterm_is_killed_after_its_grace() {
        let dir = tempfile::tempdir().unwrap();
        let spec = ProcessConfig {
            command: vec![
                "sh".into(),
                "-c".into(),
                "trap '' TERM; while true; do sleep 0.1; done".into(),
            ],
            env: Default::default(),
            cwd: None,
            kill_grace: Some(1),
        };
        let start = Instant::now();
        let out = run_process(&spec, &ctx(dir.path(), Some(Duration::from_millis(300)))).await;
        assert!(matches!(out, TaskOutcome::Failed(ref f) if f.kind == FailureKind::Timeout));
        let took = start.elapsed();
        assert!(took >= Duration::from_secs(1), "no grace: {took:?}");
        assert!(took < Duration::from_secs(5), "{took:?}");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_cancelled_task_may_clean_up_too() {
        let dir = tempfile::tempdir().unwrap();
        let spec = cleans_up(dir.path(), 10);
        let c = ctx(dir.path(), None);
        let task = tokio::spawn(async move { run_process(&spec, &c).await });
        tokio::time::sleep(Duration::from_millis(300)).await;
        task.abort();
        let _ = task.await;
        for _ in 0..100 {
            if dir.path().join("cleaned").exists() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("no SIGTERM first");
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
            kill_grace: None,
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
            kill_grace: None,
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
            kill_grace: None,
        };
        assert_eq!(
            run_process(&spec, &ctx(dir.path(), None)).await,
            TaskOutcome::Success
        );
        let pid = wait_for_pid_file(&dir.path().join("daemon.pid")).await;
        assert!(alive(pid));
    }
}
