//! `sewers-runner-docker`: a sewers plugin (protocol 2) that runs each task
//! attempt as a Docker container, through the `docker` CLI.
//!
//! ```yaml
//! run:
//!   type: docker
//!   image: ghcr.io/acme/etl:1.4
//!   command: [python, load.py]     # optional: replaces the entrypoint
//!   args: [--full]                 # optional: replaces the image's CMD
//!   env: { REGION: eu }
//!   cpus: 1.5
//!   memory: 2g
//!   network: warehouse
//!   volumes: [./data:/data:ro]     # host paths relative to the DAG file
//!   workdir: /work
//!   user: "1000"
//!   pull: missing                  # always | missing | never
//! ```
//!
//! The container is named after the attempt, so submitting the same attempt
//! again (a scheduler that took the run over) finds it instead of starting
//! another. The scheduler polls all running attempts with one `docker
//! inspect`; logs are read from a timestamp cursor, stdout and stderr merged
//! in order. Finished containers are kept for `SEWERS_DOCKER_KEEP_SECS`
//! (default 3600) for `docker logs`, then removed when another attempt is
//! submitted.
//!
//! Environment: `SEWERS_DOCKER` (the docker to run, default `docker`),
//! `SEWERS_DOCKER_POLL_MS` (how often the scheduler polls, default 2000),
//! `SEWERS_DOCKER_KEEP_SECS`.

use std::collections::BTreeMap;
use std::path::Path;
use std::process::{Command, Output};

use chrono::{DateTime, FixedOffset, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sewers_core::FailureKind;
use sewers_runner_plugin::protocol::{
    Attempt, AttemptStatus, Describe, LogChunk, LogsRequest, LogsResponse, PrepareRequest,
    PrepareResponse, StatusRequest, StatusResponse, SubmitResult, answer, request,
};

/// A task's settings (its `run:` block without `type`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    image: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    command: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    args: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    env: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cpus: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    memory: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    network: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    volumes: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    workdir: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    user: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pull: Option<String>,
}

const MANAGED: &str = "sewers.dev/managed-by=sewers";
const DEFAULT_KEEP_SECS: i64 = 3600;

fn main() {
    let call = std::env::args().nth(1).unwrap_or_default();
    match call.as_str() {
        "describe" => answer(&Describe {
            protocol: 2,
            reattach: true,
            payloads: vec![sewers_core::payload::CONTAINER.into()],
            poll_ms: std::env::var("SEWERS_DOCKER_POLL_MS")
                .ok()
                .and_then(|v| v.parse().ok()),
        }),
        "prepare" => answer(&prepare(request())),
        "submit" => answer(&submit(request())),
        "status" => match status(request()) {
            Ok(r) => answer(&r),
            Err(e) => fail(e),
        },
        "logs" => answer(&logs(request())),
        "cancel" => {
            let attempt: Attempt = request();
            if let Err(e) = remove(&attempt.context.attempt_id) {
                fail(e);
            }
        }
        _ => {
            eprintln!(
                "usage: sewers-runner-docker describe|prepare|submit|status|logs|cancel (a sewers plugin)"
            );
            std::process::exit(2);
        }
    }
}

/// Fails the call; the scheduler retries at its next poll.
fn fail(e: String) -> ! {
    eprintln!("{e}");
    std::process::exit(1);
}

fn docker(args: &[&str]) -> Result<Output, String> {
    let bin = std::env::var("SEWERS_DOCKER").unwrap_or_else(|_| "docker".into());
    Command::new(&bin)
        .args(args)
        .output()
        .map_err(|e| format!("cannot run {bin}: {e}"))
}

fn parse_config(config: &sewers_core::RunConfig) -> Result<Config, String> {
    serde_json::from_value(Value::Object(config.clone())).map_err(|e| e.to_string())
}

fn prepare(req: PrepareRequest) -> PrepareResponse {
    let check = || -> Result<Config, String> {
        let config = match req.payload.as_deref() {
            None => req.config.clone(),
            Some(sewers_core::payload::CONTAINER) => {
                let payload = serde_json::from_value(Value::Object(req.config.clone()))
                    .map_err(|e| e.to_string())?;
                lower_container(payload, &req.settings)?
            }
            Some(other) => return Err(format!("can't run `{other}` tasks")),
        };
        let mut c = parse_config(&config)?;
        if c.image.trim().is_empty() {
            return Err("`image` must not be empty".into());
        }
        if let Some(p) = &c.pull
            && !["always", "missing", "never"].contains(&p.as_str())
        {
            return Err(format!(
                "`pull` must be always, missing or never, not `{p}`"
            ));
        }
        for v in &mut c.volumes {
            let Some((host, rest)) = v.split_once(':') else {
                return Err(format!("volume `{v}` isn't HOST:CONTAINER[:MODE]"));
            };
            // A path (not a named volume) relative to the DAG file.
            if host.starts_with('.') {
                *v = format!("{}:{rest}", Path::new(&req.base_dir).join(host).display());
            }
        }
        Ok(c)
    };
    match check() {
        Ok(c) => match serde_json::to_value(&c) {
            Ok(Value::Object(config)) => PrepareResponse::Config { config },
            _ => PrepareResponse::Error {
                error: "cannot normalise the settings".into(),
            },
        },
        Err(error) => PrepareResponse::Error { error },
    }
}

/// A portable container, run with the deployment's `settings` for Docker
/// (e.g. `network`, `volumes`, `pull`).
fn lower_container(
    p: sewers_core::payload::Container,
    settings: &sewers_core::RunConfig,
) -> Result<sewers_core::RunConfig, String> {
    let mut c = settings.clone();
    c.insert("image".into(), p.image.into());
    if !p.command.is_empty() {
        c.insert(
            "command".into(),
            serde_json::to_value(p.command).expect("strings"),
        );
    }
    if !p.args.is_empty() {
        c.insert(
            "args".into(),
            serde_json::to_value(p.args).expect("strings"),
        );
    }
    // The deployment's variables, then the task's.
    let mut env: BTreeMap<String, String> = match settings.get("env") {
        Some(e) => serde_json::from_value(e.clone()).map_err(|e| format!("settings `env`: {e}"))?,
        None => BTreeMap::new(),
    };
    env.extend(p.env);
    if !env.is_empty() {
        c.insert("env".into(), serde_json::to_value(env).expect("strings"));
    }
    if let Some(r) = p.resources {
        if let Some(cpu) = r.cpu {
            let millis = sewers_core::payload::cpu_millis(&cpu)?;
            c.insert("cpus".into(), (millis as f64 / 1000.0).into());
        }
        if let Some(memory) = r.memory {
            // Plain bytes, which docker takes as they are.
            c.insert(
                "memory".into(),
                sewers_core::payload::memory_bytes(&memory)?
                    .to_string()
                    .into(),
            );
        }
    }
    Ok(c)
}

/// `docker run -d` arguments for the attempt.
fn run_args(c: &Config, a: &Attempt) -> Vec<String> {
    let ctx = &a.context;
    let mut args: Vec<String> = vec![
        "run".into(),
        "-d".into(),
        "--name".into(),
        ctx.attempt_id.clone(),
    ];
    for label in [
        MANAGED.to_owned(),
        format!("sewers.dev/attempt={}", ctx.attempt_id),
        format!("sewers.dev/run-id={}", ctx.run_id),
        format!("sewers.dev/task-id={}", ctx.task_id),
        format!("sewers.dev/try-number={}", ctx.try_number),
    ] {
        args.extend(["--label".into(), label]);
    }
    // The task's own variables, then sewers' (which it can rely on).
    let mut env = c.env.clone();
    env.extend(ctx.env.clone());
    for (k, v) in env {
        args.extend(["-e".into(), format!("{k}={v}")]);
    }
    let mut flag = |name: &str, value: Option<String>| {
        if let Some(v) = value {
            args.extend([name.to_owned(), v]);
        }
    };
    flag("--cpus", c.cpus.map(|n| n.to_string()));
    flag("--memory", c.memory.clone());
    flag("--network", c.network.clone());
    flag("--workdir", c.workdir.clone());
    flag("--user", c.user.clone());
    flag("--pull", c.pull.clone());
    for v in &c.volumes {
        args.extend(["-v".into(), v.clone()]);
    }
    if let Some(entry) = c.command.first() {
        args.extend(["--entrypoint".into(), entry.clone()]);
    }
    args.push(c.image.clone());
    args.extend(c.command.iter().skip(1).cloned());
    args.extend(c.args.iter().cloned());
    args
}

fn submit(attempt: Attempt) -> SubmitResult {
    let refused = |kind, reason: String| SubmitResult::Failed { kind, reason };
    let c = match parse_config(&attempt.config) {
        Ok(c) => c,
        Err(e) => return refused(FailureKind::User, format!("invalid docker settings: {e}")),
    };
    sweep();
    let args = run_args(&c, &attempt);
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let out = match docker(&args) {
        Ok(out) => out,
        Err(e) => return refused(FailureKind::External, e),
    };
    if out.status.success() {
        return SubmitResult::Submitted { existed: false };
    }
    let err = String::from_utf8_lossy(&out.stderr);
    if err.contains("is already in use") {
        return SubmitResult::Submitted { existed: true };
    }
    // An image that doesn't exist, or settings docker refuses, won't work
    // on retry; a daemon or registry that is down might.
    let user = [
        "pull access denied",
        "manifest unknown",
        "No such image",
        "invalid reference format",
        "not found",
        "invalid argument",
    ]
    .iter()
    .any(|s| err.contains(s));
    // A container that was created but couldn't start leaves its name
    // taken; free it, so the retry can use it.
    let _ = remove(&attempt.context.attempt_id);
    refused(
        if user {
            FailureKind::User
        } else {
            FailureKind::External
        },
        format!("docker run failed: {}", err.trim()),
    )
}

/// Removes this plugin's containers that finished more than the keep time
/// ago.
fn sweep() {
    let keep = std::env::var("SEWERS_DOCKER_KEEP_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(DEFAULT_KEEP_SECS);
    let label = format!("label={MANAGED}");
    let Ok(out) = docker(&["ps", "-aq", "--filter", &label, "--filter", "status=exited"]) else {
        return;
    };
    let ids: Vec<String> = String::from_utf8_lossy(&out.stdout)
        .lines()
        .map(str::to_owned)
        .collect();
    if ids.is_empty() {
        return;
    }
    for c in inspect(&ids).unwrap_or_default() {
        let finished = c["State"]["FinishedAt"]
            .as_str()
            .and_then(|t| DateTime::parse_from_rfc3339(t).ok());
        if let (Some(t), Some(name)) = (finished, c["Name"].as_str())
            && (Utc::now() - t.with_timezone(&Utc)).num_seconds() >= keep
        {
            let _ = remove(name.trim_start_matches('/'));
        }
    }
}

/// `docker inspect` of these containers; missing ones are left out.
fn inspect(ids: &[String]) -> Result<Vec<Value>, String> {
    let mut args = vec!["inspect", "--type", "container"];
    args.extend(ids.iter().map(String::as_str));
    let out = docker(&args)?;
    // Some missing: an error, but the others are printed.
    match serde_json::from_slice::<Vec<Value>>(&out.stdout) {
        Ok(found) => Ok(found),
        Err(_) if String::from_utf8_lossy(&out.stderr).contains("No such") => Ok(Vec::new()),
        Err(_) => Err(format!(
            "docker inspect failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        )),
    }
}

fn status(req: StatusRequest) -> Result<StatusResponse, String> {
    let ids: Vec<String> = req
        .attempts
        .iter()
        .map(|a| a.context.attempt_id.clone())
        .collect();
    let mut statuses = BTreeMap::new();
    for c in inspect(&ids)? {
        let Some(name) = c["Name"].as_str() else {
            continue;
        };
        let state = &c["State"];
        let status = match state["Status"].as_str().unwrap_or("") {
            "created" => AttemptStatus::Pending,
            "running" | "restarting" | "paused" => AttemptStatus::Running,
            "exited" => exited(state),
            "dead" => AttemptStatus::Failed {
                kind: FailureKind::Unknown,
                reason: format!("the container is dead: {}", state["Error"]),
            },
            // Being removed: as good as missing.
            _ => continue,
        };
        statuses.insert(name.trim_start_matches('/').to_owned(), status);
    }
    Ok(StatusResponse { statuses })
}

fn exited(state: &Value) -> AttemptStatus {
    let code = state["ExitCode"].as_i64().unwrap_or(-1);
    if code == 0 {
        return AttemptStatus::Succeeded;
    }
    if state["OOMKilled"].as_bool() == Some(true) {
        return AttemptStatus::Failed {
            kind: FailureKind::User,
            reason: "the container ran out of memory (OOMKilled); raise its `memory`".into(),
        };
    }
    AttemptStatus::Failed {
        kind: i32::try_from(code).map_or(FailureKind::Unknown, FailureKind::from_exit_code),
        reason: format!("the container exited with code {code}"),
    }
}

fn logs(req: LogsRequest) -> LogsResponse {
    let mut logs = BTreeMap::new();
    for r in req.attempts {
        let id = &r.attempt.context.attempt_id;
        let after = r
            .cursor
            .as_deref()
            .and_then(|c| DateTime::parse_from_rfc3339(c).ok());
        let mut args = vec!["logs", "--timestamps"];
        if let Some(c) = &r.cursor {
            args.extend(["--since", c]);
        }
        args.push(id);
        // Gone, or not started: nothing new.
        let Ok(out) = docker(&args) else { continue };
        if !out.status.success() {
            continue;
        }
        let (text, last) = merged(
            &String::from_utf8_lossy(&out.stdout),
            &String::from_utf8_lossy(&out.stderr),
            after,
        );
        logs.insert(
            id.clone(),
            LogChunk {
                text,
                cursor: last.or(r.cursor),
            },
        );
    }
    LogsResponse { logs }
}

/// The container's stdout and stderr lines after `after`, in time order,
/// without their timestamps; and the last timestamp.
fn merged(
    stdout: &str,
    stderr: &str,
    after: Option<DateTime<FixedOffset>>,
) -> (String, Option<String>) {
    let mut lines: Vec<(DateTime<FixedOffset>, &str, &str)> = Vec::new();
    for line in stdout.lines().chain(stderr.lines()) {
        let Some((stamp, rest)) = line.split_once(' ') else {
            continue;
        };
        let Ok(t) = DateTime::parse_from_rfc3339(stamp) else {
            continue;
        };
        if after.is_some_and(|a| t <= a) {
            continue;
        }
        lines.push((t, stamp, rest));
    }
    // Stable: lines of one stream keep their order at equal times.
    lines.sort_by_key(|(t, _, _)| *t);
    let last = lines.last().map(|(_, stamp, _)| (*stamp).to_owned());
    let text = lines
        .iter()
        .map(|(_, _, rest)| format!("{rest}\n"))
        .collect();
    (text, last)
}

/// Removes the container, running or not; gone already is fine.
fn remove(name: &str) -> Result<(), String> {
    let out = docker(&["rm", "-f", name])?;
    let err = String::from_utf8_lossy(&out.stderr);
    if out.status.success() || err.contains("No such container") {
        Ok(())
    } else {
        Err(format!("cannot remove {name}: {}", err.trim()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn streams_are_merged_by_time() {
        let out = "2026-09-26T12:00:00.1Z a\n2026-09-26T12:00:00.3Z c\n";
        let err = "2026-09-26T12:00:00.2Z b\n";
        let (text, last) = merged(out, err, None);
        assert_eq!(text, "a\nb\nc\n");
        assert_eq!(last.as_deref(), Some("2026-09-26T12:00:00.3Z"));
        let after = DateTime::parse_from_rfc3339("2026-09-26T12:00:00.1Z").ok();
        assert_eq!(merged(out, err, after).0, "b\nc\n");
    }

    #[test]
    fn exit_codes_decide_the_kind() {
        let kind = |v: Value| match exited(&v) {
            AttemptStatus::Failed { kind, .. } => kind,
            other => panic!("{other:?}"),
        };
        assert_eq!(
            exited(&serde_json::json!({"ExitCode": 0})),
            AttemptStatus::Succeeded
        );
        assert_eq!(
            kind(serde_json::json!({"ExitCode": 75})),
            FailureKind::External
        );
        assert_eq!(
            kind(serde_json::json!({"ExitCode": 137, "OOMKilled": true})),
            FailureKind::User
        );
    }
}
