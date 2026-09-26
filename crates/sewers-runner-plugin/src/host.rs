//! The scheduler's side of the protocol.

use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;
use serde::de::DeserializeOwned;
use sewers_core::{
    CancelFuture, ConfigError, FailureKind, RunConfig, RunFuture, TaskContext, TaskOutcome,
    TaskRunner,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;

use crate::protocol::{
    Attempt, AttemptStatus, Describe, LogChunk, LogRequest, LogsRequest, LogsResponse,
    PrepareRequest, PrepareResponse, RunResult, SUPPORTED, StatusRequest, StatusResponse,
    SubmitResult,
};
use crate::remote::{Backend, BoxFuture, RemoteRunner};

/// How often version-2 attempts are polled unless the plugin says.
const DEFAULT_POLL: Duration = Duration::from_secs(2);

/// The file name prefix that makes an executable a plugin.
const PREFIX: &str = "sewers-runner-";

/// How long `cancel` may take before the scheduler gives up on it.
const CANCEL_TIMEOUT: Duration = Duration::from_secs(60);

/// Why a plugin couldn't be loaded.
#[derive(Debug, thiserror::Error)]
pub enum PluginError {
    #[error("cannot read plugin directory {}: {source}", dir.display())]
    Dir {
        dir: PathBuf,
        source: std::io::Error,
    },
    #[error("plugin {}: {reason}", path.display())]
    Describe { path: PathBuf, reason: String },
}

/// Runs tasks of one `type:` with a plugin executable.
#[derive(Clone)]
pub struct PluginRunner {
    kind: String,
    path: PathBuf,
    reattach: bool,
    payloads: Vec<String>,
    /// Version 2: the plugin submits, the scheduler waits.
    remote: Option<Arc<RemoteRunner<ProcessBackend>>>,
}

impl std::fmt::Debug for PluginRunner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PluginRunner")
            .field("kind", &self.kind)
            .field("path", &self.path)
            .field("protocol", &if self.remote.is_some() { 2 } else { 1 })
            .finish()
    }
}

impl PluginRunner {
    /// Asks the plugin at `path` to describe itself.
    pub fn load(kind: &str, path: &Path) -> Result<Self, PluginError> {
        let fail = |reason: String| PluginError::Describe {
            path: path.to_owned(),
            reason,
        };
        let d: Describe = call_sync(path, "describe", None::<&()>).map_err(fail)?;
        if !SUPPORTED.contains(&d.protocol) {
            return Err(fail(format!(
                "speaks protocol {}, this scheduler speaks {SUPPORTED:?}",
                d.protocol
            )));
        }
        let remote = (d.protocol >= 2).then(|| {
            let every = d.poll_ms.map_or(DEFAULT_POLL, Duration::from_millis);
            Arc::new(RemoteRunner::new(
                ProcessBackend {
                    path: path.to_owned(),
                },
                every,
            ))
        });
        Ok(Self {
            kind: kind.to_owned(),
            path: path.to_owned(),
            // Version-2 attempts are remote by design.
            reattach: d.reattach || remote.is_some(),
            payloads: d.payloads,
            remote,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    async fn run_attempt(&self, config: &RunConfig, ctx: &TaskContext) -> TaskOutcome {
        let log = match ctx.create_log_file() {
            Ok(f) => f,
            Err(e) => return TaskOutcome::failed(format!("cannot open log file: {e}")),
        };
        let mut cmd = Command::new(&self.path);
        cmd.arg("run")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(log)
            .kill_on_drop(true);
        // Its own process group, so everything it started (e.g. a log
        // follower) goes with it.
        #[cfg(unix)]
        cmd.process_group(0);
        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(e) => {
                return TaskOutcome::failed(format!(
                    "cannot start plugin {}: {e}",
                    self.path.display()
                ));
            }
        };
        let mut group = GroupKillGuard(child.id());
        let request = serde_json::to_vec(&Attempt::new(config, ctx)).expect("serialisable");
        let mut stdin = child.stdin.take().expect("piped");
        let mut stdout = child.stdout.take().expect("piped");
        let finished = async {
            // A plugin may exit without reading its request; that's its
            // business.
            let _ = stdin.write_all(&request).await;
            drop(stdin);
            let mut out = Vec::new();
            let read = stdout.read_to_end(&mut out).await;
            let status = child.wait().await;
            (read.map(|_| out), status)
        };
        // Counted from the attempt's start, which a reattached attempt keeps.
        let left = ctx.timeout.map(|limit| {
            let spent = (chrono::Utc::now() - ctx.started_at)
                .to_std()
                .unwrap_or(Duration::ZERO);
            limit.saturating_sub(spent)
        });
        let (out, status) = match left {
            Some(left) => match tokio::time::timeout(left, finished).await {
                Ok(done) => done,
                Err(_) => {
                    group.kill();
                    self.cancel_attempt(config, ctx).await;
                    let limit = ctx.timeout.unwrap_or_default();
                    return TaskOutcome::failed_as(
                        FailureKind::Timeout,
                        format!("timed out after {}s", limit.as_secs_f64()),
                    );
                }
            },
            None => finished.await,
        };
        group.disarm();
        let status = match status {
            Ok(s) => s,
            Err(e) => return TaskOutcome::failed(format!("failed to wait for plugin: {e}")),
        };
        let out = out.unwrap_or_default();
        match last_line::<RunResult>(&out) {
            Ok(result) => result.into(),
            Err(_) => TaskOutcome::failed(format!(
                "plugin {} exited with {status} without reporting an outcome",
                self.path.display()
            )),
        }
    }

    async fn cancel_attempt(&self, config: &RunConfig, ctx: &TaskContext) {
        let request = serde_json::to_vec(&Attempt::new(config, ctx)).expect("serialisable");
        let mut cmd = Command::new(&self.path);
        cmd.arg("cancel")
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let result = async {
            let mut child = cmd.spawn()?;
            if let Some(mut stdin) = child.stdin.take() {
                let _ = stdin.write_all(&request).await;
            }
            child.wait_with_output().await
        };
        match tokio::time::timeout(CANCEL_TIMEOUT, result).await {
            Ok(Ok(out)) if out.status.success() => {}
            Ok(Ok(out)) => tracing::warn!(plugin = %self.path.display(), run = %ctx.run_id,
                task = %ctx.task_id, status = %out.status,
                stderr = %String::from_utf8_lossy(&out.stderr).trim(),
                "cancelling the attempt failed"),
            Ok(Err(e)) => tracing::warn!(plugin = %self.path.display(), run = %ctx.run_id,
                task = %ctx.task_id, "cannot run the plugin to cancel the attempt: {e}"),
            Err(_) => tracing::warn!(plugin = %self.path.display(), run = %ctx.run_id,
                task = %ctx.task_id, "cancelling the attempt took too long; gave up"),
        }
    }
}

/// Every plugin (`sewers-runner-<type>`) in `dirs`. Files that aren't
/// executable are skipped; a plugin that can't describe itself is an error,
/// so a broken installation shows up at startup rather than mid-run.
pub fn discover(dirs: &[PathBuf]) -> Result<Vec<PluginRunner>, PluginError> {
    let mut found = Vec::new();
    for dir in dirs {
        let entries = std::fs::read_dir(dir).map_err(|source| PluginError::Dir {
            dir: dir.clone(),
            source,
        })?;
        let mut paths: Vec<PathBuf> = entries.filter_map(|e| Some(e.ok()?.path())).collect();
        paths.sort();
        for path in paths {
            let Some(kind) = path
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(|n| n.strip_prefix(PREFIX))
            else {
                continue;
            };
            if !valid_kind(kind) || !is_executable(&path) {
                continue;
            }
            found.push(PluginRunner::load(kind, &path)?);
        }
    }
    Ok(found)
}

fn valid_kind(kind: &str) -> bool {
    kind.starts_with(|c: char| c.is_ascii_lowercase())
        && kind
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_')
}

fn is_executable(path: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        meta.is_file() && meta.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    meta.is_file()
}

/// Parses the last non-empty line of `out` as the plugin's answer.
fn last_line<T: DeserializeOwned>(out: &[u8]) -> Result<T, String> {
    let text = String::from_utf8_lossy(out);
    let line = text
        .lines()
        .rev()
        .find(|l| !l.trim().is_empty())
        .ok_or("printed nothing")?;
    serde_json::from_str(line).map_err(|e| format!("printed `{line}`, not an answer: {e}"))
}

/// Calls the plugin synchronously (describe, prepare: quick calls made while
/// loading, outside any async context's hot path).
fn call_sync<T: DeserializeOwned>(
    path: &Path,
    call: &str,
    request: Option<&impl Serialize>,
) -> Result<T, String> {
    let mut child = std::process::Command::new(path)
        .arg(call)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("cannot start it: {e}"))?;
    if let Some(mut stdin) = child.stdin.take()
        && let Some(request) = request
    {
        let body = serde_json::to_vec(request).expect("serialisable");
        let _ = stdin.write_all(&body);
    }
    let out = child
        .wait_with_output()
        .map_err(|e| format!("`{call}` failed: {e}"))?;
    if !out.status.success() {
        return Err(format!(
            "`{call}` exited with {}: {}",
            out.status,
            String::from_utf8_lossy(&out.stderr).trim()
        ));
    }
    last_line(&out.stdout).map_err(|e| format!("`{call}` {e}"))
}

impl TaskRunner for PluginRunner {
    fn kind(&self) -> &str {
        &self.kind
    }

    fn reattaches(&self) -> bool {
        self.reattach
    }

    fn prepare(&self, config: &mut RunConfig, base_dir: &Path) -> Result<(), ConfigError> {
        let request = PrepareRequest {
            config: config.clone(),
            base_dir: base_dir.to_owned(),
            payload: None,
            settings: RunConfig::new(),
        };
        match call_sync(&self.path, "prepare", Some(&request)).map_err(ConfigError::new)? {
            PrepareResponse::Config { config: c } => {
                *config = c;
                Ok(())
            }
            PrepareResponse::Error { error } => Err(ConfigError::new(error)),
        }
    }

    fn payloads(&self) -> Vec<String> {
        self.payloads.clone()
    }

    fn lower(
        &self,
        payload: &str,
        config: RunConfig,
        settings: &RunConfig,
        base_dir: &Path,
    ) -> Result<RunConfig, ConfigError> {
        if !self.payloads.iter().any(|p| p == payload) {
            return Err(ConfigError::new(format!(
                "`{}` can't run `{payload}` tasks",
                self.kind
            )));
        }
        let request = PrepareRequest {
            config,
            base_dir: base_dir.to_owned(),
            payload: Some(payload.to_owned()),
            settings: settings.clone(),
        };
        match call_sync(&self.path, "prepare", Some(&request)).map_err(ConfigError::new)? {
            PrepareResponse::Config { config } => Ok(config),
            PrepareResponse::Error { error } => Err(ConfigError::new(error)),
        }
    }

    fn run<'a>(&'a self, config: &'a RunConfig, ctx: &'a TaskContext) -> RunFuture<'a> {
        match &self.remote {
            Some(remote) => Box::pin(remote.run(config, ctx)),
            None => Box::pin(self.run_attempt(config, ctx)),
        }
    }

    fn cancel<'a>(&'a self, config: &'a RunConfig, ctx: &'a TaskContext) -> CancelFuture<'a> {
        match &self.remote {
            Some(remote) => {
                Box::pin(async move { remote.cancel(&Attempt::new(config, ctx)).await })
            }
            None => Box::pin(self.cancel_attempt(config, ctx)),
        }
    }
}

/// Kills the plugin's process group when the attempt is dropped (the
/// scheduler stopped watching) or times out. Remote work it started keeps
/// running; only `cancel` stops that.
struct GroupKillGuard(Option<u32>);

impl GroupKillGuard {
    fn kill(&mut self) {
        #[cfg(unix)]
        if let Some(pgid) = self.0.take().and_then(|p| libc::pid_t::try_from(p).ok()) {
            // SAFETY: plain syscall; a negative pid targets the process group.
            unsafe {
                libc::kill(-pgid, libc::SIGKILL);
            }
        }
    }

    fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for GroupKillGuard {
    fn drop(&mut self) {
        self.kill();
    }
}

/// A version-2 plugin as a [`Backend`]: each question is one call of the
/// plugin, for however many attempts it is about.
pub(crate) struct ProcessBackend {
    path: PathBuf,
}

impl ProcessBackend {
    async fn call<T: DeserializeOwned>(
        &self,
        call: &str,
        request: &impl Serialize,
    ) -> Result<T, String> {
        let body = serde_json::to_vec(request).expect("serialisable");
        let mut cmd = Command::new(&self.path);
        cmd.arg(call)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(unix)]
        cmd.process_group(0);
        let mut child = cmd
            .spawn()
            .map_err(|e| format!("cannot start plugin {}: {e}", self.path.display()))?;
        let mut group = GroupKillGuard(child.id());
        if let Some(mut stdin) = child.stdin.take() {
            let _ = stdin.write_all(&body).await;
        }
        let out = child
            .wait_with_output()
            .await
            .map_err(|e| format!("`{call}` failed: {e}"))?;
        group.disarm();
        if !out.status.success() {
            return Err(format!(
                "`{call}` exited with {}: {}",
                out.status,
                String::from_utf8_lossy(&out.stderr).trim()
            ));
        }
        last_line(&out.stdout).map_err(|e| format!("`{call}` {e}"))
    }
}

impl Backend for ProcessBackend {
    fn submit<'a>(&'a self, attempt: &'a Attempt) -> BoxFuture<'a, Result<SubmitResult, String>> {
        Box::pin(self.call("submit", attempt))
    }

    fn status<'a>(
        &'a self,
        attempts: &'a [Attempt],
    ) -> BoxFuture<'a, Result<BTreeMap<String, AttemptStatus>, String>> {
        Box::pin(async move {
            let request = StatusRequest {
                attempts: attempts.to_vec(),
            };
            let r: StatusResponse = self.call("status", &request).await?;
            Ok(r.statuses)
        })
    }

    fn logs<'a>(
        &'a self,
        requests: &'a [LogRequest],
    ) -> BoxFuture<'a, Result<BTreeMap<String, LogChunk>, String>> {
        Box::pin(async move {
            let request = LogsRequest {
                attempts: requests.to_vec(),
            };
            let r: LogsResponse = self.call("logs", &request).await?;
            Ok(r.logs)
        })
    }

    fn cancel<'a>(&'a self, attempt: &'a Attempt) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let body = serde_json::to_vec(attempt).expect("serialisable");
            let mut child = Command::new(&self.path)
                .arg("cancel")
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .kill_on_drop(true)
                .spawn()
                .map_err(|e| format!("cannot start plugin: {e}"))?;
            if let Some(mut stdin) = child.stdin.take() {
                let _ = stdin.write_all(&body).await;
            }
            let out = child.wait_with_output().await.map_err(|e| e.to_string())?;
            if out.status.success() {
                Ok(())
            } else {
                Err(format!(
                    "exited with {}: {}",
                    out.status,
                    String::from_utf8_lossy(&out.stderr).trim()
                ))
            }
        })
    }
}
