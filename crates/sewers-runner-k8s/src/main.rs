//! `sewers-runner-k8s`: a sewers plugin that runs each task attempt as a
//! Kubernetes Job, through `kubectl` (so kubeconfig contexts, in-cluster
//! service accounts and cloud auth plugins work as they do for you).
//!
//! ```yaml
//! run:
//!   type: k8s
//!   image: ghcr.io/acme/etl:1.4
//!   command: [python, load.py]      # optional: the image's entrypoint
//!   args: [--full]                  # optional
//!   env: { REGION: eu }
//!   namespace: data                 # default: the context's
//!   context: prod                   # a kubeconfig context; default: current
//!   service_account: etl
//!   resources: { requests: { cpu: 500m }, limits: { memory: 2Gi } }
//!   node_selector: { pool: batch }
//!   labels: { team: finance }
//!   image_pull_policy: IfNotPresent
//!   ttl_secs: 3600                  # how long a finished Job is kept
//!   pull_timeout_secs: 300          # how long an image may fail to pull
//! ```
//!
//! It speaks protocol 2: `submit` creates the Job, and the scheduler polls
//! `status` and `logs` for all running attempts at once, which is one
//! `kubectl get jobs` and one `kubectl get pods` per poll (selecting the
//! attempts by label), however many Jobs are running.
//!
//! The Job is named after the attempt (`sewers-<16 hex>`), so submitting
//! the same attempt again, from a scheduler that took the run over, finds
//! it instead of starting another. Kubernetes doesn't retry (`backoffLimit:
//! 0`); sewers does, by the failure's kind: the container's exit code read
//! by `sysexits.h`, running out of memory and unusable images are the
//! task's own fault, images that keep failing to pull are external.
//!
//! Environment: `SEWERS_KUBECTL` (the kubectl to run, default `kubectl`),
//! `SEWERS_K8S_POLL_MS` (how often the scheduler polls, default 2000).

use std::collections::BTreeMap;
use std::io::Write;
use std::process::{Command, Output, Stdio};

use chrono::{DateTime, FixedOffset, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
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
    namespace: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    context: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    service_account: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    image_pull_policy: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    resources: Option<Resources>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    node_selector: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    labels: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ttl_secs: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pull_timeout_secs: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Resources {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    requests: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    limits: BTreeMap<String, String>,
}

const DEFAULT_TTL_SECS: u64 = 3600;
const DEFAULT_PULL_TIMEOUT_SECS: u64 = 300;
/// The one container's name.
const CONTAINER: &str = "task";
/// Waiting reasons that no amount of waiting fixes.
const UNSTARTABLE: &[&str] = &[
    "InvalidImageName",
    "ErrImageNeverPull",
    "CreateContainerConfigError",
    "CreateContainerError",
];
/// Waiting reasons that may clear up (a registry outage, a new tag being
/// pushed), for a while.
const PULLING: &[&str] = &["ErrImagePull", "ImagePullBackOff"];

fn main() {
    let call = std::env::args().nth(1).unwrap_or_default();
    match call.as_str() {
        "describe" => answer(&Describe {
            protocol: 2,
            reattach: true,
            payloads: vec![sewers_core::payload::CONTAINER.into()],
            poll_ms: std::env::var("SEWERS_K8S_POLL_MS")
                .ok()
                .and_then(|v| v.parse().ok()),
        }),
        "prepare" => answer(&prepare(request())),
        "submit" => answer(&submit(request())),
        "status" => match status(request()) {
            Ok(r) => answer(&r),
            Err(e) => fail(e),
        },
        "logs" => match logs(request()) {
            Ok(r) => answer(&r),
            Err(e) => fail(e),
        },
        "cancel" => {
            let attempt: Attempt = request();
            if let Err(e) = cancel(&attempt) {
                fail(e);
            }
        }
        _ => {
            eprintln!(
                "usage: sewers-runner-k8s describe|prepare|submit|status|logs|cancel (a sewers plugin)"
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
        let c = parse_config(&config)?;
        if c.image.trim().is_empty() {
            return Err("`image` must not be empty".into());
        }
        if let Some(p) = &c.image_pull_policy
            && !["Always", "IfNotPresent", "Never"].contains(&p.as_str())
        {
            return Err(format!(
                "`image_pull_policy` must be Always, IfNotPresent or Never, not `{p}`"
            ));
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

/// A portable container, run with the deployment's `settings` for
/// Kubernetes (e.g. `namespace`, `service_account`). Its resources are
/// requested, and its memory is also the limit (going over it is an
/// OOMKill, a clear failure; CPU over the request is only throttled).
fn lower_container(
    p: sewers_core::payload::Container,
    settings: &sewers_core::RunConfig,
) -> Result<sewers_core::RunConfig, String> {
    let mut c = settings.clone();
    c.insert("image".into(), p.image.into());
    if !p.command.is_empty() {
        c.insert("command".into(), json!(p.command));
    }
    if !p.args.is_empty() {
        c.insert("args".into(), json!(p.args));
    }
    // The deployment's variables, then the task's.
    let mut env: BTreeMap<String, String> = match settings.get("env") {
        Some(e) => serde_json::from_value(e.clone()).map_err(|e| format!("settings `env`: {e}"))?,
        None => BTreeMap::new(),
    };
    env.extend(p.env);
    if !env.is_empty() {
        c.insert("env".into(), json!(env));
    }
    if let Some(r) = p.resources {
        let mut requests = BTreeMap::new();
        let mut limits = BTreeMap::new();
        if let Some(cpu) = r.cpu {
            sewers_core::payload::cpu_millis(&cpu)?;
            requests.insert("cpu", cpu);
        }
        if let Some(memory) = r.memory {
            sewers_core::payload::memory_bytes(&memory)?;
            requests.insert("memory", memory.clone());
            limits.insert("memory", memory);
        }
        c.insert(
            "resources".into(),
            json!({ "requests": requests, "limits": limits }),
        );
    }
    Ok(c)
}

/// The Job for one attempt.
fn manifest(c: &Config, attempt: &Attempt) -> Value {
    let ctx = &attempt.context;
    let mut labels = c.labels.clone();
    labels.insert("app.kubernetes.io/managed-by".into(), "sewers".into());
    labels.insert("sewers.dev/attempt".into(), ctx.attempt_id.clone());
    // Run ids and task ids aren't valid label values; annotations take
    // anything.
    let annotations = json!({
        "sewers.dev/run-id": ctx.run_id,
        "sewers.dev/task-id": ctx.task_id,
        "sewers.dev/try-number": ctx.try_number.to_string(),
    });
    // The task's own variables, then sewers' (which it can rely on).
    let mut env = c.env.clone();
    env.extend(ctx.env.clone());
    let env: Vec<Value> = env
        .into_iter()
        .map(|(name, value)| json!({ "name": name, "value": value }))
        .collect();

    let mut container = json!({ "name": CONTAINER, "image": c.image, "env": env });
    if !c.command.is_empty() {
        container["command"] = json!(c.command);
    }
    if !c.args.is_empty() {
        container["args"] = json!(c.args);
    }
    if let Some(p) = &c.image_pull_policy {
        container["imagePullPolicy"] = json!(p);
    }
    if let Some(r) = &c.resources {
        container["resources"] = json!(r);
    }
    let mut pod = json!({ "restartPolicy": "Never", "containers": [container] });
    if let Some(sa) = &c.service_account {
        pod["serviceAccountName"] = json!(sa);
    }
    if !c.node_selector.is_empty() {
        pod["nodeSelector"] = json!(c.node_selector);
    }
    let mut spec = json!({
        // sewers decides about retries, by the kind of failure.
        "backoffLimit": 0,
        "ttlSecondsAfterFinished": c.ttl_secs.unwrap_or(DEFAULT_TTL_SECS),
        "template": { "metadata": { "labels": labels }, "spec": pod },
    });
    if let Some(t) = ctx.timeout_secs {
        // sewers cancels at the timeout; this also holds if nobody watches.
        spec["activeDeadlineSeconds"] = json!(t);
    }
    json!({
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": { "name": ctx.attempt_id, "labels": labels, "annotations": annotations },
        "spec": spec,
    })
}

struct Kubectl {
    bin: String,
    flags: Vec<String>,
}

impl Kubectl {
    fn new(c: &Config) -> Self {
        let mut flags = Vec::new();
        if let Some(ctx) = &c.context {
            flags.extend(["--context".to_owned(), ctx.clone()]);
        }
        if let Some(ns) = &c.namespace {
            flags.extend(["-n".to_owned(), ns.clone()]);
        }
        Self {
            bin: std::env::var("SEWERS_KUBECTL").unwrap_or_else(|_| "kubectl".into()),
            flags,
        }
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut cmd = Command::new(&self.bin);
        cmd.args(&self.flags).args(args);
        cmd
    }

    fn call(&self, args: &[&str], stdin: Option<&[u8]>) -> Result<Output, String> {
        let mut child = self
            .command(args)
            .stdin(if stdin.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| format!("cannot run {}: {e}", self.bin))?;
        if let (Some(body), Some(mut pipe)) = (stdin, child.stdin.take()) {
            let _ = pipe.write_all(body);
        }
        child.wait_with_output().map_err(|e| e.to_string())
    }

    /// `kubectl get … -o json`; `Ok(None)` when it doesn't exist.
    fn get(&self, args: &[&str]) -> Result<Option<Value>, String> {
        let mut all = args.to_vec();
        all.extend(["-o", "json"]);
        let out = self.call(&all, None)?;
        if !out.status.success() {
            let err = String::from_utf8_lossy(&out.stderr);
            if err.contains("NotFound") {
                return Ok(None);
            }
            return Err(err.trim().to_owned());
        }
        serde_json::from_slice(&out.stdout)
            .map(Some)
            .map_err(|e| format!("kubectl printed something else than JSON: {e}"))
    }

    fn delete_job(&self, name: &str) -> Result<(), String> {
        let out = self.call(
            &["delete", "job", name, "--ignore-not-found", "--wait=false"],
            None,
        )?;
        if out.status.success() {
            Ok(())
        } else {
            Err(format!(
                "cannot delete job {name}: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            ))
        }
    }
}

fn failed(kind: FailureKind, reason: impl Into<String>) -> AttemptStatus {
    AttemptStatus::Failed {
        kind,
        reason: reason.into(),
    }
}

fn submit(attempt: Attempt) -> SubmitResult {
    let refused = |kind, reason: String| SubmitResult::Failed { kind, reason };
    let c = match parse_config(&attempt.config) {
        Ok(c) => c,
        Err(e) => return refused(FailureKind::User, format!("invalid k8s settings: {e}")),
    };
    let k = Kubectl::new(&c);
    let name = &attempt.context.attempt_id;
    let body = serde_json::to_vec(&manifest(&c, &attempt)).expect("serialisable");
    match k.call(&["create", "-f", "-", "-o", "name"], Some(&body)) {
        Ok(out) if out.status.success() => SubmitResult::Submitted { existed: false },
        Ok(out) => {
            let err = String::from_utf8_lossy(&out.stderr);
            if err.contains("AlreadyExists") {
                return SubmitResult::Submitted { existed: true };
            }
            // The cluster refusing the Job is about the settings; anything
            // else (unreachable, timeouts) about the cluster.
            let kind = if ["Forbidden", "Invalid", "BadRequest", "NotFound"]
                .iter()
                .any(|s| err.contains(s))
            {
                FailureKind::User
            } else {
                FailureKind::External
            };
            refused(kind, format!("cannot create job {name}: {}", err.trim()))
        }
        Err(e) => refused(FailureKind::External, e),
    }
}

/// Attempts grouped by where their Jobs are: one listing per cluster and
/// namespace. Attempts whose settings don't parse are left out.
/// A kubeconfig context and namespace.
type Place = (Option<String>, Option<String>);

fn by_place(attempts: Vec<Attempt>) -> BTreeMap<Place, Vec<(Attempt, Config)>> {
    let mut groups: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for a in attempts {
        if let Ok(c) = parse_config(&a.config) {
            groups
                .entry((c.context.clone(), c.namespace.clone()))
                .or_default()
                .push((a, c));
        }
    }
    groups
}

/// A label selector for these attempts' Jobs and pods.
fn selector(attempts: &[(Attempt, Config)]) -> String {
    let ids: Vec<&str> = attempts
        .iter()
        .map(|(a, _)| a.context.attempt_id.as_str())
        .collect();
    format!("sewers.dev/attempt in ({})", ids.join(","))
}

/// `items` of a listing, by their `sewers.dev/attempt` label; for pods,
/// the newest of each attempt.
fn by_attempt(list: Option<Value>) -> BTreeMap<String, Value> {
    let mut out: BTreeMap<String, Value> = BTreeMap::new();
    let items = list
        .and_then(|l| l.get("items").and_then(Value::as_array).cloned())
        .unwrap_or_default();
    for item in items {
        let Some(id) = item["metadata"]["labels"]["sewers.dev/attempt"].as_str() else {
            continue;
        };
        let newer = match out.get(id) {
            Some(prev) => {
                item["metadata"]["creationTimestamp"].as_str()
                    > prev["metadata"]["creationTimestamp"].as_str()
            }
            None => true,
        };
        if newer {
            out.insert(id.to_owned(), item);
        }
    }
    out
}

fn status(req: StatusRequest) -> Result<StatusResponse, String> {
    let mut statuses = BTreeMap::new();
    for (_, attempts) in by_place(req.attempts) {
        let k = Kubectl::new(&attempts[0].1);
        let sel = selector(&attempts);
        let jobs = by_attempt(k.get(&["get", "jobs", "-l", &sel])?);
        let pods = by_attempt(k.get(&["get", "pods", "-l", &sel])?);
        for (a, c) in &attempts {
            let id = &a.context.attempt_id;
            // No Job: it is missing, which is said by leaving it out.
            if let Some(job) = jobs.get(id) {
                statuses.insert(id.clone(), job_status(&k, c, id, job, pods.get(id)));
            }
        }
    }
    Ok(StatusResponse { statuses })
}

fn job_status(
    k: &Kubectl,
    c: &Config,
    name: &str,
    job: &Value,
    pod: Option<&Value>,
) -> AttemptStatus {
    let state = pod.and_then(container_state);
    match condition(job) {
        Some(("Complete", _)) => return AttemptStatus::Succeeded,
        Some(("Failed", reason)) => {
            if reason == "DeadlineExceeded" {
                return failed(FailureKind::Timeout, "the job ran past its deadline");
            }
            return match state.as_ref().and_then(|s| s.get("terminated")) {
                Some(t) => terminated(t),
                None => failed(FailureKind::Unknown, format!("the job failed: {reason}")),
            };
        }
        _ => {}
    }
    let Some(state) = state else {
        return AttemptStatus::Pending;
    };
    if let Some(waiting) = state.get("waiting") {
        let reason = waiting["reason"].as_str().unwrap_or("");
        let message = waiting["message"].as_str().unwrap_or("");
        if UNSTARTABLE.contains(&reason) {
            let _ = k.delete_job(name);
            return failed(
                FailureKind::User,
                format!("the pod can't start: {reason}: {message}"),
            );
        }
        let pull_timeout = c.pull_timeout_secs.unwrap_or(DEFAULT_PULL_TIMEOUT_SECS);
        // Stateless: the pod's age says how long it has been trying.
        let age = pod
            .and_then(|p| p["metadata"]["creationTimestamp"].as_str())
            .and_then(|t| DateTime::parse_from_rfc3339(t).ok())
            .map(|t| (Utc::now() - t.with_timezone(&Utc)).num_seconds().max(0) as u64);
        if PULLING.contains(&reason) && age.is_some_and(|age| age >= pull_timeout) {
            let _ = k.delete_job(name);
            return failed(
                FailureKind::External,
                format!("the image couldn't be pulled for {pull_timeout}s: {reason}: {message}"),
            );
        }
        return AttemptStatus::Pending;
    }
    // Running, or terminated with the Job not updated yet.
    AttemptStatus::Running
}

fn logs(req: LogsRequest) -> Result<LogsResponse, String> {
    let mut cursors: BTreeMap<String, Option<String>> = BTreeMap::new();
    let attempts: Vec<Attempt> = req
        .attempts
        .into_iter()
        .map(|r| {
            cursors.insert(r.attempt.context.attempt_id.clone(), r.cursor);
            r.attempt
        })
        .collect();
    let mut out = BTreeMap::new();
    for (_, group) in by_place(attempts) {
        let k = Kubectl::new(&group[0].1);
        let pods = by_attempt(k.get(&["get", "pods", "-l", &selector(&group)])?);
        for (a, _) in &group {
            let id = &a.context.attempt_id;
            let Some(pod) = pods.get(id).and_then(|p| p["metadata"]["name"].as_str()) else {
                continue;
            };
            let cursor = cursors.get(id).cloned().flatten();
            if let Some(chunk) = pod_log(&k, pod, cursor) {
                out.insert(id.clone(), chunk);
            }
        }
    }
    Ok(LogsResponse { logs: out })
}

/// The pod's log after `cursor` (the timestamp of the last line read).
fn pod_log(k: &Kubectl, pod: &str, cursor: Option<String>) -> Option<LogChunk> {
    let after = cursor
        .as_deref()
        .and_then(|c| DateTime::parse_from_rfc3339(c).ok());
    let target = format!("pod/{pod}");
    let mut args = vec!["logs", &target, "-c", CONTAINER, "--timestamps"];
    // The API takes whole seconds: lines from that second come again, and
    // are skipped by their full timestamps below.
    let since = after.map(|t| format!("--since-time={}", t.format("%Y-%m-%dT%H:%M:%SZ")));
    if let Some(s) = &since {
        args.push(s);
    }
    // Not started yet, or gone: nothing new.
    let out = k.call(&args, None).ok().filter(|o| o.status.success())?;
    let (text, last) = new_lines(&String::from_utf8_lossy(&out.stdout), after);
    Some(LogChunk {
        text,
        cursor: last.or(cursor),
    })
}

/// The lines of timestamped `output` after `after`, without their
/// timestamps, and the last timestamp.
fn new_lines(output: &str, after: Option<DateTime<FixedOffset>>) -> (String, Option<String>) {
    let mut text = String::new();
    let mut last = None;
    for line in output.lines() {
        let (stamp, rest) = line.split_once(' ').unwrap_or((line, ""));
        let Ok(t) = DateTime::parse_from_rfc3339(stamp) else {
            // Not a timestamped line; keep it.
            text.push_str(line);
            text.push('\n');
            continue;
        };
        if after.is_some_and(|a| t <= a) {
            continue;
        }
        text.push_str(rest);
        text.push('\n');
        last = Some(stamp.to_owned());
    }
    (text, last)
}

fn container_state(pod: &Value) -> Option<Value> {
    pod["status"]["containerStatuses"]
        .as_array()?
        .iter()
        .find(|c| c["name"] == CONTAINER)
        .map(|c| c["state"].clone())
}

/// The Job's finished condition, if any: (type, reason).
fn condition(job: &Value) -> Option<(&str, &str)> {
    job["status"]["conditions"]
        .as_array()?
        .iter()
        .filter(|c| c["status"] == "True")
        .find_map(|c| {
            let kind = c["type"].as_str()?;
            matches!(kind, "Complete" | "Failed")
                .then(|| (kind, c["reason"].as_str().unwrap_or("")))
        })
}

/// Why a terminated container failed.
fn terminated(t: &Value) -> AttemptStatus {
    let code = t["exitCode"].as_i64().unwrap_or(-1);
    let reason = t["reason"].as_str().unwrap_or("");
    if reason == "OOMKilled" {
        return failed(
            FailureKind::User,
            "the container ran out of memory (OOMKilled); raise its memory limit",
        );
    }
    let kind = i32::try_from(code).map_or(FailureKind::Unknown, FailureKind::from_exit_code);
    failed(
        kind,
        format!("the container exited with code {code} ({reason})"),
    )
}

fn cancel(attempt: &Attempt) -> Result<(), String> {
    let c = parse_config(&attempt.config)?;
    Kubectl::new(&c).delete_job(&attempt.context.attempt_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exit_codes_decide_the_kind() {
        let kind = |t: Value| match terminated(&t) {
            AttemptStatus::Failed { kind, .. } => kind,
            other => panic!("a failure, not {other:?}"),
        };
        assert_eq!(kind(json!({"exitCode": 69})), FailureKind::External);
        assert_eq!(kind(json!({"exitCode": 78})), FailureKind::User);
        assert_eq!(kind(json!({"exitCode": 1})), FailureKind::Unknown);
        assert_eq!(
            kind(json!({"exitCode": 137, "reason": "OOMKilled"})),
            FailureKind::User
        );
    }

    #[test]
    fn only_true_finished_conditions_count() {
        let job = |c: Value| json!({"status": {"conditions": c}});
        assert_eq!(condition(&json!({"status": {}})), None);
        assert_eq!(
            condition(&job(json!([{"type": "Failed", "status": "False"}]))),
            None
        );
        assert_eq!(
            condition(&job(json!([
                {"type": "SuccessCriteriaMet", "status": "True"},
                {"type": "Complete", "status": "True"}
            ]))),
            Some(("Complete", ""))
        );
    }

    #[test]
    fn log_cursors_compare_times_not_strings() {
        // Go trims trailing zeros, so `.5Z` sorts after `.51Z` as a string.
        let out = "2026-09-26T12:00:00.5Z a\n2026-09-26T12:00:00.51Z b\n2026-09-26T12:00:01Z c\n";
        let (text, last) = new_lines(out, None);
        assert_eq!(text, "a\nb\nc\n");
        assert_eq!(last.as_deref(), Some("2026-09-26T12:00:01Z"));
        let after = DateTime::parse_from_rfc3339("2026-09-26T12:00:00.5Z").ok();
        let (text, _) = new_lines(out, after);
        assert_eq!(text, "b\nc\n");
    }
}
