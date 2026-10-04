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
//!   ttl_secs: 3600                  # how long a finished Job is kept (at least 60)
//!   pull_timeout_secs: 300          # how long an image may fail to pull
//! ```
//!
//! It speaks protocol 2: `submit` creates the Job, and the scheduler polls
//! `status` and `logs` for all running attempts at once, which is one
//! `kubectl get jobs` and one `kubectl get pods` per poll (selecting the
//! attempts by label), however many Jobs are running.
//!
//! The pod gets a scratch directory (`/sewers/scratch`, an `emptyDir`,
//! its `TMPDIR`) and its `$SEWERS_CONTEXT` (`/sewers/context/context.json`,
//! projected by the downward API from the pod's `sewers.dev/context`
//! annotation). With an identity, its token files are in a Secret
//! (`<attempt>-identity`, owned by the Job, so it goes when the Job does)
//! mounted at `/sewers/identity`; `refresh` updates the Secret, and the
//! kubelet the files (within a minute or so; tokens are refreshed at half
//! their life). The plugin's own account then needs to create and patch
//! Secrets, besides Jobs.
//!
//! The Job is named after the attempt (`sewers-<16 hex>`), so submitting
//! the same attempt again, from a scheduler that took the run over, finds
//! it instead of starting another. Kubernetes doesn't retry (`backoffLimit:
//! 0`); sewers does, by the failure's kind: the container's exit code read
//! by `sysexits.h`, running out of memory and unusable images are the
//! task's own fault, images that keep failing to pull are external.
//!
//! Environment: `SEWERS_KUBECTL` (the kubectl to run, default `kubectl`),
//! `SEWERS_K8S_POLL_MS` (how often the scheduler polls, default 2000),
//! `SEWERS_K8S_LOG_LIMIT_BYTES` (how much of a pod's log one poll reads,
//! default 4 MiB; the rest comes with the next polls).

use std::collections::BTreeMap;
use std::io::Write;
use std::process::{Command, Output, Stdio};

use chrono::{DateTime, FixedOffset, Utc};
use serde_json::{Value, json};
use sewers_core::FailureKind;
use sewers_runner_k8s::{Config, config_schema};
use sewers_runner_plugin::protocol::{
    Attempt, AttemptStatus, Describe, LogChunk, LogsRequest, LogsResponse, PrepareRequest,
    PrepareResponse, RefreshRequest, StatusRequest, StatusResponse, SubmitResult, answer, request,
};

const DEFAULT_TTL_SECS: u64 = 3600;
/// The shortest a finished Job may be kept: several polls, so sewers sees it
/// finish (one gone before that counts as lost, and runs again).
const MIN_TTL_SECS: u64 = 60;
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
            identity: true,
            secrets: vec![sewers_core::SecretKind::K8s, sewers_core::SecretKind::Vault],
            schema: Some(config_schema()),
            reattach: true,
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
        "refresh" => {
            if let Err(e) = refresh(request()) {
                fail(e);
            }
        }
        _ => {
            eprintln!(
                "usage: sewers-runner-k8s describe|prepare|submit|status|logs|refresh|cancel (a sewers plugin)"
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
        let config = req.config.clone();
        let c = parse_config(&config)?;
        if c.image.trim().is_empty() {
            return Err("`image` must not be empty".into());
        }
        if let Some(ttl) = c.ttl_secs
            && ttl < MIN_TTL_SECS
        {
            return Err(format!(
                "`ttl_secs` must be at least {MIN_TTL_SECS}: sewers must see the Job finish before it goes"
            ));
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

/// Where a pod sees its scratch directory (an `emptyDir`, its `TMPDIR`)
/// and its context file (`context.json`, projected from the pod's
/// `sewers.dev/context` annotation by the downward API).
const SCRATCH: &str = "/sewers/scratch";
const CONTEXT_DIR: &str = "/sewers/context";
const CONTEXT_ANNOTATION: &str = "sewers.dev/context";
const IDENTITY_DIR: &str = sewers_runner_plugin::protocol::IDENTITY_DIR;

/// Where a Vault secret's value is in the attempt's identity Secret.
fn vault_key(variable: &str) -> String {
    format!("secret-{variable}")
}

/// The Secret holding an attempt's identity files.
fn identity_secret(attempt_id: &str) -> String {
    format!("{attempt_id}-identity")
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
    // The context rides on the pod as an annotation, which the downward
    // API projects into the task's $SEWERS_CONTEXT file.
    let context = (!ctx.sewers_context.is_null()).then(|| {
        let mut context = ctx.sewers_context.clone();
        context["scratch_dir"] = SCRATCH.into();
        context.to_string()
    });
    if context.is_some() {
        env.insert(
            "SEWERS_CONTEXT".into(),
            format!("{CONTEXT_DIR}/context.json"),
        );
    }
    // Secrets by reference: the kubelet reads them, the Job never has
    // them. Vault's are in the attempt's own Secret.
    let mut env: Vec<Value> = env
        .into_iter()
        .filter(|(name, _)| !ctx.secrets.contains_key(name))
        .map(|(name, value)| json!({ "name": name, "value": value }))
        .collect();
    for (name, reference) in &ctx.secrets {
        let (secret, key) = match reference.k8s_parts() {
            Some((secret, key)) => (secret.to_owned(), key.to_owned()),
            None => (identity_secret(&ctx.attempt_id), vault_key(name)),
        };
        env.push(json!({
            "name": name,
            "valueFrom": { "secretKeyRef": { "name": secret, "key": key } },
        }));
    }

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
    let mut volumes = vec![json!({ "name": "sewers-scratch", "emptyDir": {} })];
    let mut mounts = vec![json!({ "name": "sewers-scratch", "mountPath": SCRATCH })];
    let mut pod_annotations = json!({});
    if let Some(context) = context {
        pod_annotations[CONTEXT_ANNOTATION] = json!(context);
        volumes.push(json!({
            "name": "sewers-context",
            "downwardAPI": { "items": [{
                "path": "context.json",
                "fieldRef": {
                    "fieldPath": format!("metadata.annotations['{CONTEXT_ANNOTATION}']"),
                },
            }]},
        }));
        mounts
            .push(json!({ "name": "sewers-context", "mountPath": CONTEXT_DIR, "readOnly": true }));
    }
    if ctx.identity.is_some() {
        volumes.push(json!({
            "name": "sewers-identity",
            // Readable by whichever user the task runs as: the pod is what
            // keeps them the task's own.
            // Only the token files: not the Vault secrets kept beside them.
            "secret": {
                "secretName": identity_secret(&ctx.attempt_id),
                "defaultMode": 0o444,
                "items": ctx.identity.as_ref().map(|i| {
                    i.files.keys().map(|f| json!({ "key": f, "path": f })).collect::<Vec<_>>()
                }),
            },
        }));
        mounts.push(
            json!({ "name": "sewers-identity", "mountPath": IDENTITY_DIR, "readOnly": true }),
        );
    }
    container["volumeMounts"] = json!(mounts);
    let mut pod = json!({
        "restartPolicy": "Never",
        "containers": [container],
        "volumes": volumes,
    });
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
        "template": {
            "metadata": { "labels": labels, "annotations": pod_annotations },
            "spec": pod,
        },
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
        // kubectl waits for the API server forever by default: a hung one
        // would stall every attempt's polling.
        let mut flags = vec!["--request-timeout=30s".to_owned()];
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
    // Vault's secrets read as the attempt itself, kept beside its tokens.
    let login = attempt
        .context
        .identity
        .as_ref()
        .and_then(|i| sewers_core::secrets::VaultLogin::from_identity(&i.env, &i.files));
    let values = match sewers_vault::tasks::vault_values(&attempt.context.secrets, login) {
        Ok(values) => values,
        Err((kind, reason)) => return refused(kind, reason),
    };
    // The identity's Secret first, so the pod finds it.
    if let Some(identity) = &attempt.context.identity {
        let mut data = identity.files.clone();
        data.extend(values.into_iter().map(|(n, v)| (vault_key(&n), v)));
        if let Err(e) = apply_identity(&k, name, &data) {
            return refused(FailureKind::External, e);
        }
    }
    let body = serde_json::to_vec(&manifest(&c, &attempt)).expect("serialisable");
    match k.call(&["create", "-f", "-", "-o", "json"], Some(&body)) {
        Ok(out) if out.status.success() => {
            if attempt.context.identity.is_some() {
                let uid = serde_json::from_slice::<Value>(&out.stdout)
                    .ok()
                    .and_then(|job| job["metadata"]["uid"].as_str().map(str::to_owned));
                // Owned by the Job, the Secret goes with it. Without an
                // owner it would outlive it: better not to start.
                let owned = match uid {
                    Some(uid) => own_identity(&k, name, &uid),
                    None => Err("kubectl didn't say the Job's uid".to_owned()),
                };
                if let Err(e) = owned {
                    let _ = k.delete_job(name);
                    let _ = delete_identity(&k, name);
                    return refused(FailureKind::External, e);
                }
            }
            SubmitResult::Submitted { existed: false }
        }
        Ok(out) => {
            let err = String::from_utf8_lossy(&out.stderr);
            if err.contains("AlreadyExists") {
                return SubmitResult::Submitted { existed: true };
            }
            if attempt.context.identity.is_some() {
                let _ = delete_identity(&k, name);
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

/// Creates or updates the attempt's identity Secret.
fn apply_identity(
    k: &Kubectl,
    attempt_id: &str,
    files: &BTreeMap<String, String>,
) -> Result<(), String> {
    let secret = json!({
        "apiVersion": "v1",
        "kind": "Secret",
        "metadata": {
            "name": identity_secret(attempt_id),
            "labels": {
                "app.kubernetes.io/managed-by": "sewers",
                "sewers.dev/attempt": attempt_id,
            },
        },
        "type": "Opaque",
        "stringData": files,
    });
    let body = serde_json::to_vec(&secret).expect("serialisable");
    let out = k.call(&["apply", "-f", "-"], Some(&body))?;
    if out.status.success() {
        Ok(())
    } else {
        Err(format!(
            "cannot write the identity of {attempt_id}: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        ))
    }
}

/// Makes the attempt's Job own its identity Secret.
fn own_identity(k: &Kubectl, attempt_id: &str, uid: &str) -> Result<(), String> {
    let patch = json!({ "metadata": { "ownerReferences": [{
        "apiVersion": "batch/v1",
        "kind": "Job",
        "name": attempt_id,
        "uid": uid,
    }]}});
    patch_identity(k, attempt_id, &patch).and_then(|found| {
        found
            .then_some(())
            .ok_or_else(|| format!("the identity of {attempt_id} disappeared"))
    })
}

/// Patches the attempt's identity Secret; `Ok(false)` if it is gone.
fn patch_identity(k: &Kubectl, attempt_id: &str, patch: &Value) -> Result<bool, String> {
    let name = identity_secret(attempt_id);
    let patch = patch.to_string();
    let out = k.call(
        &["patch", "secret", &name, "--type", "merge", "-p", &patch],
        None,
    )?;
    if out.status.success() {
        return Ok(true);
    }
    let err = String::from_utf8_lossy(&out.stderr);
    if err.contains("NotFound") {
        return Ok(false);
    }
    Err(format!("cannot update secret {name}: {}", err.trim()))
}

fn delete_identity(k: &Kubectl, attempt_id: &str) -> Result<(), String> {
    let name = identity_secret(attempt_id);
    let out = k.call(&["delete", "secret", &name, "--ignore-not-found"], None)?;
    if out.status.success() {
        Ok(())
    } else {
        Err(format!(
            "cannot delete secret {name}: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        ))
    }
}

/// Puts running attempts' fresh tokens in their Secrets. A Secret that is
/// gone (its Job finished and was removed) is skipped, not made again.
fn refresh(req: RefreshRequest) -> Result<(), String> {
    let mut errors = Vec::new();
    for attempt in &req.attempts {
        let ctx = &attempt.context;
        let Some(identity) = &ctx.identity else {
            continue;
        };
        let c = match parse_config(&attempt.config) {
            Ok(c) => c,
            Err(e) => {
                errors.push(format!("{}: {e}", ctx.attempt_id));
                continue;
            }
        };
        let patch = json!({ "stringData": identity.files });
        if let Err(e) = patch_identity(&Kubectl::new(&c), &ctx.attempt_id, &patch) {
            errors.push(e);
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors.join("; "))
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
        let listed = k
            .get(&["get", "jobs", "-l", &sel])
            .and_then(|jobs| Ok((jobs, k.get(&["get", "pods", "-l", &sel])?)));
        // A cluster (or namespace) that doesn't answer holds up only its
        // own attempts: they are unknown, not missing.
        let (jobs, pods) = match listed {
            Ok((jobs, pods)) => (by_attempt(jobs), by_attempt(pods)),
            Err(reason) => {
                for (a, _) in &attempts {
                    let reason = reason.clone();
                    statuses.insert(
                        a.context.attempt_id.clone(),
                        AttemptStatus::Unknown { reason },
                    );
                }
                continue;
            }
        };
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
    // The whole answer stays bounded: the attempts share the budget.
    let limit = (LOGS_BUDGET / attempts.len().max(1))
        .max(MIN_LOG_LIMIT)
        .min(log_limit());
    let mut out = BTreeMap::new();
    for (_, group) in by_place(attempts) {
        let k = Kubectl::new(&group[0].1);
        // Nothing new from a cluster that doesn't answer; the others still.
        let Ok(pods) = k.get(&["get", "pods", "-l", &selector(&group)]) else {
            continue;
        };
        let pods = by_attempt(pods);
        for (a, _) in &group {
            let id = &a.context.attempt_id;
            let Some(pod) = pods.get(id).and_then(|p| p["metadata"]["name"].as_str()) else {
                continue;
            };
            let cursor = cursors.get(id).cloned().flatten();
            if let Some(chunk) = pod_log(&k, pod, cursor, limit) {
                out.insert(id.clone(), chunk);
            }
        }
    }
    Ok(LogsResponse { logs: out })
}

/// How much log one read may bring: `SEWERS_K8S_LOG_LIMIT_BYTES`, or
/// 4 MiB.
fn log_limit() -> usize {
    std::env::var("SEWERS_K8S_LOG_LIMIT_BYTES")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|n| *n > 0)
        .unwrap_or(4 << 20)
}

/// How much log one `logs` answer may bring, across its attempts.
const LOGS_BUDGET: usize = 16 << 20;

/// The least one attempt's read may bring, however many attempts share.
const MIN_LOG_LIMIT: usize = 16 << 10;

/// The pod's log after `cursor` (the timestamp of the last line read),
/// about `limit` bytes of it.
fn pod_log(k: &Kubectl, pod: &str, cursor: Option<String>, limit: usize) -> Option<LogChunk> {
    let after = cursor
        .as_deref()
        .and_then(|c| DateTime::parse_from_rfc3339(c).ok());
    let target = format!("pod/{pod}");
    // The API takes whole seconds: lines from that second come again, and
    // are skipped by their full timestamps below.
    let since = after.map(|t| format!("--since-time={}", t.format("%Y-%m-%dT%H:%M:%SZ")));
    // A piece at a time: the rest comes with the next poll, after the
    // last whole line read. A piece that brings nothing new (more than
    // the limit's worth of lines in the cursor's second) is read again
    // with a larger limit, up to `MAX_LOG_LIMIT`.
    let mut limit = limit;
    loop {
        let limit_arg = format!("--limit-bytes={limit}");
        let mut args = vec!["logs", &target, "-c", CONTAINER, "--timestamps", &limit_arg];
        if let Some(s) = &since {
            args.push(s);
        }
        // Not started yet, or gone: nothing new.
        let out = k.call(&args, None).ok().filter(|o| o.status.success())?;
        let mut stdout = out.stdout;
        let more = stdout.len() >= limit;
        if more {
            // Cut at the limit: the last line may be partial; it comes again.
            let whole = stdout
                .iter()
                .rposition(|b| *b == b'\n')
                .map_or(0, |i| i + 1);
            stdout.truncate(whole);
        }
        let (text, last) = new_lines(&String::from_utf8_lossy(&stdout), after);
        if more && last.is_none() && limit < MAX_LOG_LIMIT {
            limit = (limit * 2).min(MAX_LOG_LIMIT);
            continue;
        }
        return Some(LogChunk {
            text,
            cursor: last.or(cursor),
            more,
        });
    }
}

/// The most log one read brings when smaller reads bring nothing new.
const MAX_LOG_LIMIT: usize = 8 << 20;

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
