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
//! another. Before it starts, the plugin copies in `/sewers`: the task's
//! `$SEWERS_CONTEXT` (`/sewers/context/context.json`) and its scratch
//! directory (`/sewers/scratch`, its `TMPDIR`, writable by any user, as
//! `/tmp` is), and its identity's token files (`/sewers/identity`, copied
//! in again at each `refresh` while it runs). Copied, not mounted, so a
//! remote daemon (`DOCKER_HOST`) works too. The scheduler polls all running attempts with one `docker
//! inspect`; logs are read from a timestamp cursor, stdout and stderr merged
//! in order. Finished containers are kept for `SEWERS_DOCKER_KEEP_SECS`
//! (default 3600) for `docker logs`, then removed when another attempt is
//! submitted.
//!
//! Environment: `SEWERS_DOCKER` (the docker to run, default `docker`),
//! `SEWERS_DOCKER_POLL_MS` (how often the scheduler polls, default 2000),
//! `SEWERS_DOCKER_KEEP_SECS`, `SEWERS_DOCKER_LOG_LIMIT_BYTES` (how much of
//! a container's log one poll reads, default 4 MiB; the rest comes with
//! the next polls).

use std::collections::BTreeMap;
use std::path::Path;
use std::process::{Command, Output};

use chrono::{DateTime, FixedOffset, Utc};
use serde_json::Value;
use sewers_core::FailureKind;
use sewers_runner_docker::{Config, config_schema};
use sewers_runner_plugin::protocol::{
    Attempt, AttemptStatus, Describe, LogChunk, LogsRequest, LogsResponse, PrepareRequest,
    PrepareResponse, RefreshRequest, StatusRequest, StatusResponse, SubmitResult, answer, request,
};

const MANAGED: &str = "sewers.dev/managed-by=sewers";
const DEFAULT_KEEP_SECS: i64 = 3600;

fn main() {
    let call = std::env::args().nth(1).unwrap_or_default();
    match call.as_str() {
        "describe" => answer(&Describe {
            protocol: 2,
            identity: true,
            secrets: vec![sewers_core::SecretKind::Vault],
            schema: Some(config_schema()),
            reattach: true,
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
        "refresh" => {
            if let Err(e) = refresh(request()) {
                fail(e);
            }
        }
        "cancel" => {
            let attempt: Attempt = request();
            if let Err(e) = remove(&attempt.context.attempt_id) {
                fail(e);
            }
        }
        _ => {
            eprintln!(
                "usage: sewers-runner-docker describe|prepare|submit|status|logs|refresh|cancel (a sewers plugin)"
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
        let config = req.config.clone();
        let mut c = parse_config(&config)?;
        if c.image.trim().is_empty() {
            return Err("`image` must not be empty".into());
        }
        // `docker run` would take it for a flag.
        if c.image.starts_with('-') || c.image.contains(char::is_whitespace) {
            return Err(format!("`image` `{}` is not an image name", c.image));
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

/// Where a container sees its context file and scratch directory.
const CONTEXT_FILE: &str = "/sewers/context/context.json";
const SCRATCH: &str = "/sewers/scratch";

/// `docker create` arguments for the attempt.
/// The attempt's Vault secrets, read with its own login.
fn secret_values(a: &Attempt) -> Result<BTreeMap<String, String>, (FailureKind, String)> {
    let login = a
        .context
        .identity
        .as_ref()
        .and_then(|i| sewers_core::secrets::VaultLogin::from_identity(&i.env, &i.files));
    sewers_vault::tasks::vault_values(&a.context.secrets, login)
}

/// Writes `values` as a docker env file only its owner can read.
fn write_env_file(values: &BTreeMap<String, String>, path: &Path) -> Result<(), String> {
    use std::io::Write;
    let mut text = String::new();
    for (name, value) in values {
        if value.contains('\n') {
            return Err(format!(
                "secret `{name}` spans lines, which docker can't pass as a variable"
            ));
        }
        text += &format!("{name}={value}\n");
    }
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options
        .open(path)
        .map_err(|e| format!("cannot write the secrets' env file: {e}"))?;
    file.write_all(text.as_bytes())
        .map_err(|e| format!("cannot write the secrets' env file: {e}"))
}

fn create_args(c: &Config, a: &Attempt, env_file: Option<&Path>) -> Vec<String> {
    let ctx = &a.context;
    let mut args: Vec<String> = vec!["create".into(), "--name".into(), ctx.attempt_id.clone()];
    for label in [
        MANAGED.to_owned(),
        format!("sewers.dev/attempt={}", ctx.attempt_id),
        format!("sewers.dev/run-id={}", ctx.run_id),
        format!("sewers.dev/task-id={}", ctx.task_id),
        format!("sewers.dev/try-number={}", ctx.try_number),
    ] {
        args.extend(["--label".into(), label]);
    }
    // The identity's variables, then the task's own (another role, say),
    // then sewers' (which it can rely on).
    let mut env = ctx
        .identity
        .as_ref()
        .map(|i| i.env.clone())
        .unwrap_or_default();
    env.extend(c.env.clone());
    env.extend(ctx.env.clone());
    env.insert("TMPDIR".into(), SCRATCH.into());
    if !ctx.sewers_context.is_null() {
        env.insert("SEWERS_CONTEXT".into(), CONTEXT_FILE.into());
    }
    // Secrets come from the env file (`-e` would win over it).
    for (k, v) in env {
        if !a.context.secrets.contains_key(&k) {
            args.extend(["-e".into(), format!("{k}={v}")]);
        }
    }
    if let Some(file) = env_file {
        args.extend(["--env-file".into(), file.display().to_string()]);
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
    let name = &attempt.context.attempt_id;
    let secrets = match secret_values(&attempt) {
        Ok(values) => values,
        Err((kind, reason)) => return refused(kind, reason),
    };
    // The values go in a file only this user reads, gone once the
    // container is created: never on a command line.
    let env_file =
        std::env::temp_dir().join(format!("sewers-docker-env-{name}-{}", std::process::id()));
    let _ = std::fs::remove_file(&env_file);
    if !secrets.is_empty()
        && let Err(e) = write_env_file(&secrets, &env_file)
    {
        let _ = std::fs::remove_file(&env_file);
        return refused(FailureKind::User, e);
    }
    let args = create_args(
        &c,
        &attempt,
        (!secrets.is_empty()).then_some(env_file.as_path()),
    );
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let created = docker(&args);
    let _ = std::fs::remove_file(&env_file);
    let out = match created {
        Ok(out) => out,
        Err(e) => return refused(FailureKind::External, e),
    };
    if !out.status.success() {
        let err = String::from_utf8_lossy(&out.stderr);
        if !err.contains("is already in use") {
            // A container that was created but refused leaves its name
            // taken; free it, so the retry can use it.
            let _ = remove(name);
            return refused(
                kind_of(&err),
                format!("docker create failed: {}", err.trim()),
            );
        }
        // Submitted before: started already, or created by a submit that
        // stopped short of starting it (then it is filled in again below).
        match docker(&["inspect", "-f", "{{.State.Status}}", name]) {
            Ok(o)
                if o.status.success() && String::from_utf8_lossy(&o.stdout).trim() != "created" =>
            {
                return SubmitResult::Submitted { existed: true };
            }
            Ok(o) if o.status.success() => {}
            Ok(o) => {
                return refused(
                    FailureKind::External,
                    format!(
                        "cannot inspect {name}: {}",
                        String::from_utf8_lossy(&o.stderr).trim()
                    ),
                );
            }
            Err(e) => return refused(FailureKind::External, e),
        }
    }
    if let Err(e) = copy_in(&attempt) {
        let _ = remove(name);
        return refused(FailureKind::External, e);
    }
    match docker(&["start", name]) {
        Ok(o) if o.status.success() => SubmitResult::Submitted { existed: false },
        Ok(o) => {
            let err = String::from_utf8_lossy(&o.stderr);
            let _ = remove(name);
            refused(
                kind_of(&err),
                format!("docker start failed: {}", err.trim()),
            )
        }
        Err(e) => {
            let _ = remove(name);
            refused(FailureKind::External, e)
        }
    }
}

/// An image that doesn't exist, or settings or a command docker refuses,
/// won't work on retry; a daemon or registry that is down might.
fn kind_of(err: &str) -> FailureKind {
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
    if user {
        FailureKind::User
    } else {
        FailureKind::External
    }
}

/// Copies `/sewers` into the created container: the context file (when the
/// host sent one) and an empty scratch directory anyone may write in (the
/// sticky bit keeping each user's files their own, as in `/tmp`).
fn copy_in(attempt: &Attempt) -> Result<(), String> {
    let ctx = &attempt.context;
    let root = std::env::temp_dir().join(format!(
        "sewers-docker-{}-{}",
        ctx.attempt_id,
        std::process::id()
    ));
    let result = (|| {
        let io = |what: &str, e: std::io::Error| format!("cannot prepare {what}: {e}");
        let _ = std::fs::remove_dir_all(&root);
        let scratch = root.join("scratch");
        std::fs::create_dir_all(&scratch).map_err(|e| io("the scratch directory", e))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&scratch, std::fs::Permissions::from_mode(0o1777))
                .map_err(|e| io("the scratch directory", e))?;
            std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o755))
                .map_err(|e| io("the scratch directory", e))?;
        }
        if !ctx.sewers_context.is_null() {
            let mut context = ctx.sewers_context.clone();
            context["scratch_dir"] = SCRATCH.into();
            let dir = root.join("context");
            std::fs::create_dir(&dir).map_err(|e| io("the context file", e))?;
            std::fs::write(dir.join("context.json"), context.to_string())
                .map_err(|e| io("the context file", e))?;
        }
        if let Some(identity) = &ctx.identity {
            write_identity(&root.join("identity"), &identity.files)
                .map_err(|e| io("the identity files", e))?;
        }
        let source = format!("{}/.", root.display());
        let target = format!("{}:/sewers", ctx.attempt_id);
        let out = docker(&["cp", &source, &target])?;
        if out.status.success() {
            Ok(())
        } else {
            Err(format!(
                "cannot copy /sewers into {}: {}",
                ctx.attempt_id,
                String::from_utf8_lossy(&out.stderr).trim()
            ))
        }
    })();
    let _ = std::fs::remove_dir_all(&root);
    result
}

/// The identity's files in `dir`, readable by whichever user the task
/// runs as (the container is what keeps them the task's own).
fn write_identity(dir: &Path, files: &BTreeMap<String, String>) -> std::io::Result<()> {
    std::fs::create_dir_all(dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o755))?;
    }
    for (name, content) in files {
        let path = dir.join(name);
        std::fs::write(&path, content)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644))?;
        }
    }
    Ok(())
}

/// Copies running attempts' fresh identity files into their containers.
/// A container that is gone or has stopped is skipped.
fn refresh(req: RefreshRequest) -> Result<(), String> {
    let mut errors = Vec::new();
    for attempt in &req.attempts {
        let ctx = &attempt.context;
        let Some(identity) = &ctx.identity else {
            continue;
        };
        let dir = std::env::temp_dir().join(format!(
            "sewers-docker-identity-{}-{}",
            ctx.attempt_id,
            std::process::id()
        ));
        let copied = write_identity(&dir, &identity.files)
            .map_err(|e| format!("cannot prepare the identity files: {e}"))
            .and_then(|()| {
                let source = format!("{}/.", dir.display());
                let target = format!("{}:/sewers/identity", ctx.attempt_id);
                docker(&["cp", &source, &target])
            });
        let _ = std::fs::remove_dir_all(&dir);
        match copied {
            Ok(out) if out.status.success() => {}
            Ok(out) => {
                let err = String::from_utf8_lossy(&out.stderr);
                if !err.contains("No such container") {
                    errors.push(format!("{}: {}", ctx.attempt_id, err.trim()));
                }
            }
            Err(e) => errors.push(format!("{}: {e}", ctx.attempt_id)),
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "cannot refresh identity files: {}",
            errors.join("; ")
        ))
    }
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
    // The whole answer stays bounded: the attempts share the budget.
    let limit = (LOGS_BUDGET / req.attempts.len().max(1))
        .max(MIN_LOG_LIMIT)
        .min(log_limit());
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
        // A piece at a time; a piece that brings nothing new (more than
        // the limit's worth at one time) is read again with a larger limit.
        let mut limit = limit;
        let chunk = loop {
            // Gone, or not started: nothing new.
            let Ok(Some(out)) = capped_docker(&args, limit) else {
                break None;
            };
            let more = out.cut.contains(&true);
            let (text, last) = merged(
                &String::from_utf8_lossy(&out.streams[0]),
                &String::from_utf8_lossy(&out.streams[1]),
                after,
                out.cut,
            );
            if more && last.is_none() && limit < MAX_LOG_LIMIT {
                limit = (limit * 2).min(MAX_LOG_LIMIT);
                continue;
            }
            break Some(LogChunk {
                text,
                cursor: last.or(r.cursor.clone()),
                more,
            });
        };
        if let Some(chunk) = chunk {
            logs.insert(id.clone(), chunk);
        }
    }
    LogsResponse { logs }
}

/// How much log one read may bring: `SEWERS_DOCKER_LOG_LIMIT_BYTES`, or
/// 4 MiB.
fn log_limit() -> usize {
    std::env::var("SEWERS_DOCKER_LOG_LIMIT_BYTES")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|n| *n > 0)
        .unwrap_or(4 << 20)
}

/// How much log one `logs` answer may bring, across its attempts.
const LOGS_BUDGET: usize = 16 << 20;

/// The least one attempt's read may bring, however many attempts share.
const MIN_LOG_LIMIT: usize = 16 << 10;

/// The most log one read brings when smaller reads bring nothing new.
const MAX_LOG_LIMIT: usize = 8 << 20;

/// What `docker` printed on stdout and stderr, each up to its last whole
/// line, and whether each was cut short.
struct Capped {
    streams: [Vec<u8>; 2],
    cut: [bool; 2],
}

/// Runs `docker` reading at most about `limit` bytes of each stream: once
/// one has more, docker is stopped, and whatever the other had not
/// finished is cut short too. `None` if docker failed.
fn capped_docker(args: &[&str], limit: usize) -> Result<Option<Capped>, String> {
    use std::io::Read;
    use std::process::Stdio;
    let bin = std::env::var("SEWERS_DOCKER").unwrap_or_else(|_| "docker".into());
    let mut child = Command::new(&bin)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("cannot run {bin}: {e}"))?;
    let (tx, rx) = std::sync::mpsc::channel();
    let readers: [Box<dyn Read + Send>; 2] = [
        Box::new(child.stdout.take().expect("piped")),
        Box::new(child.stderr.take().expect("piped")),
    ];
    for (i, r) in readers.into_iter().enumerate() {
        let tx = tx.clone();
        std::thread::spawn(move || {
            let mut buf = Vec::new();
            let read = r.take(limit as u64 + 1).read_to_end(&mut buf);
            let _ = tx.send((i, read.map(|_| buf)));
        });
    }
    drop(tx);
    let mut out = Capped {
        streams: [Vec::new(), Vec::new()],
        cut: [false; 2],
    };
    let mut stopped = false;
    for (i, read) in rx {
        let mut buf = read.map_err(|e| format!("cannot read docker's output: {e}"))?;
        // Ended by the stop, or more than the limit: cut short.
        if stopped || buf.len() > limit {
            out.cut[i] = true;
            buf.truncate(limit);
            let whole = buf.iter().rposition(|b| *b == b'\n').map_or(0, |n| n + 1);
            buf.truncate(whole);
            if !stopped {
                let _ = child.kill();
                stopped = true;
            }
        }
        out.streams[i] = buf;
    }
    let status = child.wait().map_err(|e| e.to_string())?;
    Ok((stopped || status.success()).then_some(out))
}

/// The container's stdout and stderr lines after `after`, in time order,
/// without their timestamps; and the last timestamp.
fn merged(
    stdout: &str,
    stderr: &str,
    after: Option<DateTime<FixedOffset>>,
    cut: [bool; 2],
) -> (String, Option<String>) {
    // A stream cut short may go on at the time of its last line read, or
    // later: only what's before the earliest such time is certain.
    let mut horizon: Option<DateTime<FixedOffset>> = None;
    for (text, cut) in [(stdout, cut[0]), (stderr, cut[1])] {
        if !cut {
            continue;
        }
        let end = text
            .lines()
            .filter_map(|l| DateTime::parse_from_rfc3339(l.split_once(' ')?.0).ok())
            .next_back();
        let Some(end) = end else {
            // Nothing whole read from it: nothing is certain.
            return (String::new(), None);
        };
        horizon = Some(horizon.map_or(end, |h| h.min(end)));
    }
    let mut lines: Vec<(DateTime<FixedOffset>, &str, &str)> = Vec::new();
    for line in stdout.lines().chain(stderr.lines()) {
        let Some((stamp, rest)) = line.split_once(' ') else {
            continue;
        };
        let Ok(t) = DateTime::parse_from_rfc3339(stamp) else {
            continue;
        };
        if after.is_some_and(|a| t <= a) || horizon.is_some_and(|h| t >= h) {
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
        let (text, last) = merged(out, err, None, [false; 2]);
        assert_eq!(text, "a\nb\nc\n");
        assert_eq!(last.as_deref(), Some("2026-09-26T12:00:00.3Z"));
        let after = DateTime::parse_from_rfc3339("2026-09-26T12:00:00.1Z").ok();
        assert_eq!(merged(out, err, after, [false; 2]).0, "b\nc\n");
    }

    #[test]
    fn a_stream_cut_short_holds_back_what_may_come_between() {
        // stdout was cut after d: more of it may follow at d's time or
        // later, so e (and d) wait for the next read.
        let out = "2026-09-26T12:00:00.1Z a\n2026-09-26T12:00:00.4Z d\n";
        let err = "2026-09-26T12:00:00.2Z b\n2026-09-26T12:00:00.5Z e\n";
        let (text, last) = merged(out, err, None, [true, false]);
        assert_eq!(text, "a\nb\n");
        assert_eq!(last.as_deref(), Some("2026-09-26T12:00:00.2Z"));
        // A cut stream with nothing whole in it: nothing is certain.
        assert_eq!(merged("", err, None, [true, false]), (String::new(), None));
        // Both cut: the earlier end holds.
        let (text, _) = merged(out, err, None, [true, true]);
        assert_eq!(text, "a\nb\n");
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
