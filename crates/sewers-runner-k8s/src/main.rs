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
//! The Job is named after the attempt (`sewers-<16 hex>`), so running the
//! same attempt again, from a scheduler that took the run over, attaches to
//! it instead of starting another. Kubernetes doesn't retry (`backoffLimit:
//! 0`); sewers does, by the failure's kind: the container's exit code read
//! by `sysexits.h`, running out of memory and unusable images are the
//! task's own fault, images that keep failing to pull are external.
//!
//! Environment: `SEWERS_KUBECTL` (the kubectl to run, default `kubectl`),
//! `SEWERS_K8S_POLL_MS` (how often to look at the Job, default 2000).

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sewers_core::FailureKind;
use sewers_runner_plugin::protocol::{
    Attempt, Describe, PROTOCOL, PrepareRequest, PrepareResponse, RunResult, answer,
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
            protocol: PROTOCOL,
            reattach: true,
        }),
        "prepare" => answer(&prepare(read_request())),
        "run" => answer(&run(read_request())),
        "cancel" => {
            let attempt: Attempt = read_request();
            if let Err(e) = cancel(&attempt) {
                eprintln!("{e}");
                std::process::exit(1);
            }
        }
        _ => {
            eprintln!("usage: sewers-runner-k8s describe|prepare|run|cancel (a sewers plugin)");
            std::process::exit(2);
        }
    }
}

fn read_request<T: DeserializeOwned>() -> T {
    let mut input = String::new();
    if let Err(e) = std::io::stdin().read_to_string(&mut input) {
        eprintln!("cannot read the request: {e}");
        std::process::exit(2);
    }
    serde_json::from_str(&input).unwrap_or_else(|e| {
        eprintln!("not a request: {e}");
        std::process::exit(2);
    })
}

fn parse_config(config: &sewers_core::RunConfig) -> Result<Config, String> {
    serde_json::from_value(Value::Object(config.clone())).map_err(|e| e.to_string())
}

fn prepare(req: PrepareRequest) -> PrepareResponse {
    let check = || -> Result<Config, String> {
        let c = parse_config(&req.config)?;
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

/// A line in the attempt's log (stderr), from the plugin itself.
fn note(msg: impl std::fmt::Display) {
    eprintln!("sewers-runner-k8s: {msg}");
}

fn failed(kind: FailureKind, reason: impl Into<String>) -> RunResult {
    RunResult::Failed {
        kind,
        reason: reason.into(),
    }
}

fn run(attempt: Attempt) -> RunResult {
    let c = match parse_config(&attempt.config) {
        Ok(c) => c,
        Err(e) => return failed(FailureKind::User, format!("invalid k8s settings: {e}")),
    };
    let k = Kubectl::new(&c);
    let name = attempt.context.attempt_id.clone();
    let body = serde_json::to_vec(&manifest(&c, &attempt)).expect("serialisable");
    match k.call(&["create", "-f", "-", "-o", "name"], Some(&body)) {
        Ok(out) if out.status.success() => note(format!("created job {name}")),
        Ok(out) => {
            let err = String::from_utf8_lossy(&out.stderr);
            if err.contains("AlreadyExists") {
                note(format!("attaching to job {name}, created earlier"));
            } else {
                // The cluster refusing the Job is about the settings;
                // anything else (unreachable, timeouts) about the cluster.
                let kind = if ["Forbidden", "Invalid", "BadRequest", "NotFound"]
                    .iter()
                    .any(|s| err.contains(s))
                {
                    FailureKind::User
                } else {
                    FailureKind::External
                };
                return failed(kind, format!("cannot create job {name}: {}", err.trim()));
            }
        }
        Err(e) => return failed(FailureKind::External, e),
    }
    watch(&k, &c, &name)
}

/// Follows the Job until it finishes, copying its pod's log to stderr.
fn watch(k: &Kubectl, c: &Config, name: &str) -> RunResult {
    let poll = Duration::from_millis(
        std::env::var("SEWERS_K8S_POLL_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(2000),
    );
    let pull_timeout =
        Duration::from_secs(c.pull_timeout_secs.unwrap_or(DEFAULT_PULL_TIMEOUT_SECS));
    let mut follower: Option<Child> = None;
    let mut pull_trouble: Option<Instant> = None;
    let mut last_error = None;
    let selector = format!("job-name={name}");
    loop {
        let pod = match k.get(&["get", "pods", "-l", &selector]) {
            Ok(list) => newest_pod(list),
            Err(e) => {
                transient(&mut last_error, e);
                None
            }
        };
        let state = pod.as_ref().and_then(container_state);
        if let Some(state) = &state {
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
                if PULLING.contains(&reason) {
                    let since = *pull_trouble.get_or_insert_with(Instant::now);
                    if since.elapsed() >= pull_timeout {
                        let _ = k.delete_job(name);
                        return failed(
                            FailureKind::External,
                            format!(
                                "the image couldn't be pulled for {}s: {reason}: {message}",
                                pull_timeout.as_secs()
                            ),
                        );
                    }
                } else {
                    pull_trouble = None;
                }
            } else if follower.is_none()
                && let Some(pod) = &pod
            {
                // Running or finished: its log can be read.
                follower = follow_logs(k, pod);
            }
        }

        let job = match k.get(&["get", "job", name]) {
            Ok(Some(job)) => job,
            Ok(None) => {
                stop(follower);
                return failed(
                    FailureKind::External,
                    format!("job {name} was deleted while it ran"),
                );
            }
            Err(e) => {
                transient(&mut last_error, e);
                std::thread::sleep(poll);
                continue;
            }
        };
        match condition(&job) {
            Some(("Complete", _)) => {
                finish(follower);
                return RunResult::Success;
            }
            Some(("Failed", reason)) => {
                finish(follower);
                if reason == "DeadlineExceeded" {
                    return failed(FailureKind::Timeout, "the job ran past its deadline");
                }
                // The pod was read before the Job; it may have finished
                // since.
                let state = k
                    .get(&["get", "pods", "-l", &selector])
                    .ok()
                    .and_then(newest_pod)
                    .as_ref()
                    .and_then(container_state)
                    .or(state);
                return match state.as_ref().and_then(|s| s.get("terminated")) {
                    Some(t) => terminated(t),
                    None => failed(FailureKind::Unknown, format!("the job failed: {reason}")),
                };
            }
            _ => {}
        }
        std::thread::sleep(poll);
    }
}

/// Logs a kubectl error once (not at every poll) and carries on: the
/// cluster may come back, and the attempt's timeout bounds the wait.
fn transient(last: &mut Option<String>, e: String) {
    if last.as_ref() != Some(&e) {
        note(format!("kubectl failed, will retry: {e}"));
        *last = Some(e);
    }
}

fn newest_pod(list: Option<Value>) -> Option<Value> {
    let items = list?.get("items")?.as_array()?.clone();
    items.into_iter().max_by(|a, b| {
        let t = |p: &Value| {
            p["metadata"]["creationTimestamp"]
                .as_str()
                .map(str::to_owned)
        };
        t(a).cmp(&t(b))
    })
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
fn terminated(t: &Value) -> RunResult {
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

/// Copies the pod's log to our stderr (the attempt's log) as it comes.
fn follow_logs(k: &Kubectl, pod: &Value) -> Option<Child> {
    use std::os::fd::AsFd;
    let name = pod["metadata"]["name"].as_str()?;
    let stderr = std::io::stderr().as_fd().try_clone_to_owned().ok()?;
    let target = format!("pod/{name}");
    k.command(&["logs", "-f", &target, "-c", CONTAINER])
        .stdin(Stdio::null())
        .stdout(Stdio::from(stderr))
        .stderr(Stdio::null())
        .spawn()
        .ok()
}

/// Lets the log follower copy the rest of a finished pod's log.
fn finish(follower: Option<Child>) {
    let Some(mut child) = follower else { return };
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if let Ok(Some(_)) = child.try_wait() {
            return;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let _ = child.kill();
    let _ = child.wait();
}

fn stop(follower: Option<Child>) {
    if let Some(mut child) = follower {
        let _ = child.kill();
        let _ = child.wait();
    }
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
            RunResult::Failed { kind, .. } => kind,
            RunResult::Success => panic!("a failure"),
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
        assert_eq!(
            condition(&job(
                json!([{"type": "Failed", "status": "True", "reason": "DeadlineExceeded"}])
            )),
            Some(("Failed", "DeadlineExceeded"))
        );
    }
}
