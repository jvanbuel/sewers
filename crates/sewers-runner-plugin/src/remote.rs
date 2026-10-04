//! Attempts that run elsewhere, watched by the scheduler: a [`Backend`]
//! submits work and answers questions about it, and a [`RemoteRunner`]
//! does the waiting. All of a runner's attempts share one poll loop, so
//! each poll is one `status` and one `logs` question to the backend,
//! however many attempts are in flight, and a waiting attempt costs no
//! process or thread.

use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::future::Future;
use std::io::Write;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use sewers_core::{FailureKind, RunConfig, TaskContext, TaskOutcome};
use tokio::sync::mpsc;

use crate::protocol::{Attempt, AttemptStatus, LogChunk, LogRequest, SubmitResult};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Where remote attempts go. Every call is keyed by the attempt's id, which
/// the backend names its work after: submitting twice must find the first.
pub trait Backend: Send + Sync + 'static {
    /// Starts the attempt, or finds it started already.
    fn submit<'a>(&'a self, attempt: &'a Attempt) -> BoxFuture<'a, Result<SubmitResult, String>>;
    /// Where these attempts are; one left out is missing.
    fn status<'a>(
        &'a self,
        attempts: &'a [Attempt],
    ) -> BoxFuture<'a, Result<BTreeMap<String, AttemptStatus>, String>>;
    /// Their logs since each cursor; one left out has nothing new.
    fn logs<'a>(
        &'a self,
        requests: &'a [LogRequest],
    ) -> BoxFuture<'a, Result<BTreeMap<String, LogChunk>, String>>;
    /// Stops the attempt (and is fine if it is gone already).
    fn cancel<'a>(&'a self, attempt: &'a Attempt) -> BoxFuture<'a, Result<(), String>>;
    /// Hands running attempts their fresh identity files (see
    /// [`RemoteRunner::delivering_identity`]).
    fn refresh<'a>(&'a self, _attempts: &'a [Attempt]) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(std::future::ready(Ok(())))
    }
}

/// How long a call to the backend (`submit`, `status`, `logs`, `cancel`)
/// may take by default.
const CALL_TIMEOUT: Duration = Duration::from_secs(60);

enum Event {
    Log(String),
    Status(AttemptStatus),
    /// The backend couldn't be asked; polling goes on.
    Trouble(String),
}

struct Watched {
    attempt: Attempt,
    cursor: Option<String>,
    events: mpsc::UnboundedSender<Event>,
    /// Which registration this is: a poll's answers only go to the
    /// registrations it asked about, not to a later watcher of the same
    /// attempt (a reattach), whose log starts from the beginning.
    generation: u64,
    /// When its identity files are next refreshed, and how.
    refresh: Option<(tokio::time::Instant, sewers_core::Credentials)>,
}

static GENERATION: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

type Registry = Arc<Mutex<HashMap<String, Watched>>>;

/// Runs attempts on a [`Backend`], polling them together.
pub struct RemoteRunner<B> {
    backend: Arc<B>,
    every: Duration,
    call_timeout: Duration,
    watched: Registry,
    polling: AtomicBool,
    identity: bool,
}

impl<B: Backend> RemoteRunner<B> {
    pub fn new(backend: B, every: Duration) -> Self {
        Self {
            backend: Arc::new(backend),
            every,
            call_timeout: CALL_TIMEOUT,
            watched: Arc::default(),
            polling: AtomicBool::new(false),
            identity: false,
        }
    }

    /// Whether the backend hands attempts their identity: then attempts
    /// carry it, and running ones get fresh files ([`Backend::refresh`])
    /// at half their tokens' life.
    pub fn delivering_identity(mut self, yes: bool) -> Self {
        self.identity = yes;
        self
    }

    /// How long a call to the backend may take before it is given up on.
    pub fn with_call_timeout(mut self, limit: Duration) -> Self {
        self.call_timeout = limit;
        self
    }

    pub fn backend(&self) -> &B {
        &self.backend
    }

    /// Runs one attempt: submits it (or attaches to it), then follows it
    /// until it finishes, its log going to the attempt's log file.
    /// Dropping the future stops watching but leaves the attempt running;
    /// running out of time cancels it.
    pub async fn run(&self, config: &RunConfig, ctx: &TaskContext) -> TaskOutcome {
        let mut log = match ctx.create_log_file() {
            Ok(f) => f,
            Err(e) => return TaskOutcome::failed(format!("cannot open log file: {e}")),
        };
        let mut attempt = Attempt::new(config, ctx);
        let mut refresh = None;
        if self.identity {
            attempt = match with_identity(attempt, ctx).await {
                Ok(a) => a,
                Err(e) => return TaskOutcome::failed(format!("cannot issue its tokens: {e}")),
            };
            refresh = ctx
                .identity
                .clone()
                .map(|creds| (tokio::time::Instant::now() + creds.refresh_every(), creds));
        }
        let deadline = ctx.timeout.map(|limit| {
            let spent = (chrono::Utc::now() - ctx.started_at)
                .to_std()
                .unwrap_or(Duration::ZERO);
            tokio::time::Instant::now() + limit.saturating_sub(spent)
        });
        let followed = self.follow(&attempt, refresh, &mut log);
        let outcome = match deadline {
            Some(at) => match tokio::time::timeout_at(at, followed).await {
                Ok(outcome) => outcome,
                Err(_) => {
                    self.cancel(&attempt).await;
                    let limit = ctx.timeout.unwrap_or_default();
                    TaskOutcome::failed_as(
                        FailureKind::Timeout,
                        format!("timed out after {}s", limit.as_secs_f64()),
                    )
                }
            },
            None => followed.await,
        };
        let _ = log.flush();
        outcome
    }

    async fn follow(
        &self,
        attempt: &Attempt,
        refresh: Option<(tokio::time::Instant, sewers_core::Credentials)>,
        log: &mut File,
    ) -> TaskOutcome {
        let id = attempt.context.attempt_id.clone();
        match tokio::time::timeout(self.call_timeout, self.backend.submit(attempt)).await {
            Ok(Ok(SubmitResult::Submitted { existed: false })) => {}
            Ok(Ok(SubmitResult::Submitted { existed: true })) => {
                note(log, format!("attached to {id}, submitted earlier"));
            }
            Ok(Ok(SubmitResult::Failed { kind, reason })) => {
                return TaskOutcome::failed_as(kind, reason);
            }
            Ok(Err(e)) => return TaskOutcome::failed(format!("cannot submit {id}: {e}")),
            Err(_) => {
                // It may have started all the same: stop it, so a retry
                // doesn't run beside it.
                self.cancel(attempt).await;
                return TaskOutcome::failed(format!("submitting {id} took too long"));
            }
        }

        let (tx, mut rx) = mpsc::unbounded_channel();
        let _watching = Watching::start(&self.watched, attempt.clone(), refresh, tx);
        self.ensure_polling();
        let mut last_trouble = None;
        while let Some(event) = rx.recv().await {
            match event {
                Event::Log(text) => {
                    let _ = log.write_all(text.as_bytes());
                }
                Event::Trouble(e) => {
                    if last_trouble.as_ref() != Some(&e) {
                        note(log, format!("cannot check on {id}, will retry: {e}"));
                        last_trouble = Some(e);
                    }
                }
                Event::Status(status) => match status {
                    AttemptStatus::Pending | AttemptStatus::Running => {}
                    AttemptStatus::Unknown { reason } => {
                        if last_trouble.as_ref() != Some(&reason) {
                            note(log, format!("cannot check on {id}, will retry: {reason}"));
                            last_trouble = Some(reason);
                        }
                    }
                    AttemptStatus::Succeeded => return TaskOutcome::Success,
                    AttemptStatus::Failed { kind, reason } => {
                        return TaskOutcome::failed_as(kind, reason);
                    }
                    AttemptStatus::Missing => {
                        return TaskOutcome::failed_as(
                            FailureKind::External,
                            format!("{id} disappeared while it ran (deleted outside sewers?)"),
                        );
                    }
                },
            }
        }
        TaskOutcome::failed("stopped watching the attempt")
    }

    pub async fn cancel(&self, attempt: &Attempt) {
        let ctx = &attempt.context;
        match tokio::time::timeout(self.call_timeout, self.backend.cancel(attempt)).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => tracing::warn!(run = %ctx.run_id, task = %ctx.task_id,
                "cancelling the attempt failed: {e}"),
            Err(_) => tracing::warn!(run = %ctx.run_id, task = %ctx.task_id,
                "cancelling the attempt took too long; gave up"),
        }
    }

    /// Starts the poll loop on first use (it needs a runtime). It ends
    /// with the runner.
    fn ensure_polling(&self) {
        if self.polling.swap(true, Ordering::SeqCst) {
            return;
        }
        let backend = self.backend.clone();
        let watched = Arc::downgrade(&self.watched);
        let every = self.every;
        let limit = self.call_timeout;
        tokio::spawn(poll(backend, watched, every, limit));
    }
}

/// Registered while an attempt is watched.
struct Watching {
    watched: Registry,
    id: String,
}

impl Watching {
    fn start(
        watched: &Registry,
        attempt: Attempt,
        refresh: Option<(tokio::time::Instant, sewers_core::Credentials)>,
        events: mpsc::UnboundedSender<Event>,
    ) -> Self {
        let id = attempt.context.attempt_id.clone();
        watched.lock().unwrap().insert(
            id.clone(),
            Watched {
                attempt,
                cursor: None,
                events,
                generation: GENERATION.fetch_add(1, Ordering::Relaxed),
                refresh,
            },
        );
        Self {
            watched: watched.clone(),
            id,
        }
    }
}

impl Drop for Watching {
    fn drop(&mut self) {
        self.watched.lock().unwrap().remove(&self.id);
    }
}

async fn poll<B: Backend>(
    backend: Arc<B>,
    watched: Weak<Mutex<HashMap<String, Watched>>>,
    every: Duration,
    limit: Duration,
) {
    loop {
        tokio::time::sleep(every).await;
        let Some(watched) = watched.upgrade() else {
            return;
        };
        let (attempts, asked): (Vec<Attempt>, HashMap<String, u64>) = {
            let w = watched.lock().unwrap();
            (
                w.values().map(|w| w.attempt.clone()).collect(),
                w.iter().map(|(id, w)| (id.clone(), w.generation)).collect(),
            )
        };
        if attempts.is_empty() {
            continue;
        }
        // One stuck call (a wedged API server or daemon) mustn't stop the
        // loop, which every attempt of the backend waits on.
        let statuses = match tokio::time::timeout(limit, backend.status(&attempts)).await {
            Ok(Ok(s)) => s,
            Ok(Err(e)) => {
                broadcast(&watched, |_| Some(Event::Trouble(e.clone())));
                continue;
            }
            Err(_) => {
                let e = format!("checking on attempts took too long (over {limit:?})");
                broadcast(&watched, |_| Some(Event::Trouble(e.clone())));
                continue;
            }
        };
        // Logs of whatever has started, asked for after the status, so an
        // attempt's last log is in before it is reported finished.
        let requests: Vec<LogRequest> = {
            let w = watched.lock().unwrap();
            attempts
                .iter()
                .filter(|a| {
                    matches!(
                        statuses.get(&a.context.attempt_id),
                        Some(
                            AttemptStatus::Running
                                | AttemptStatus::Succeeded
                                | AttemptStatus::Failed { .. }
                        )
                    )
                })
                .filter_map(|a| {
                    let cursor = w.get(&a.context.attempt_id)?.cursor.clone();
                    Some(LogRequest {
                        attempt: a.clone(),
                        cursor,
                    })
                })
                .collect()
        };
        let logs = if requests.is_empty() {
            Ok(BTreeMap::new())
        } else {
            tokio::time::timeout(limit, backend.logs(&requests))
                .await
                .unwrap_or_else(|_| Err(format!("reading logs took too long (over {limit:?})")))
        };
        {
            let mut w = watched.lock().unwrap();
            for (id, entry) in w.iter_mut() {
                if asked.get(id) != Some(&entry.generation) {
                    continue;
                }
                let mut more = false;
                match &logs {
                    Ok(logs) => {
                        if let Some(chunk) = logs.get(id) {
                            more = chunk.more;
                            if !chunk.text.is_empty() {
                                let _ = entry.events.send(Event::Log(chunk.text.clone()));
                            }
                            if chunk.cursor.is_some() {
                                entry.cursor = chunk.cursor.clone();
                            }
                        }
                    }
                    Err(e) => {
                        let _ = entry
                            .events
                            .send(Event::Trouble(format!("cannot read logs: {e}")));
                    }
                }
                let status = statuses.get(id).cloned().unwrap_or(AttemptStatus::Missing);
                // A finished attempt's log is read to its end before its end
                // is told.
                if more && status.is_finished() {
                    continue;
                }
                let _ = entry.events.send(Event::Status(status));
            }
        }
        refresh_due(&*backend, &watched, limit).await;
    }
}

/// `attempt` with `ctx`'s identity, its tokens signed off the async
/// threads (a signature may be a call to a KMS).
pub(crate) async fn with_identity(attempt: Attempt, ctx: &TaskContext) -> Result<Attempt, String> {
    let ctx = ctx.clone();
    tokio::task::spawn_blocking(move || attempt.with_identity(&ctx))
        .await
        .map_err(|e| e.to_string())?
}

/// Hands attempts whose identity files are due fresh ones, in one call.
async fn refresh_due<B: Backend>(backend: &B, watched: &Registry, limit: Duration) {
    let now = tokio::time::Instant::now();
    let due: Vec<(Attempt, sewers_core::Credentials)> = {
        let mut w = watched.lock().unwrap();
        w.values_mut()
            .filter_map(|entry| {
                let (next, creds) = entry.refresh.as_mut()?;
                if *next > now {
                    return None;
                }
                *next = now + creds.refresh_every();
                Some((entry.attempt.clone(), creds.clone()))
            })
            .collect()
    };
    if due.is_empty() {
        return;
    }
    // Signed off the async threads, without the registry's lock.
    let signed = tokio::task::spawn_blocking(move || {
        due.into_iter()
            .map(|(mut attempt, creds)| {
                let signed = crate::protocol::AttemptIdentity::of(&creds).map(|identity| {
                    attempt.context.identity = Some(identity);
                });
                (attempt, signed)
            })
            .collect::<Vec<_>>()
    })
    .await
    .unwrap_or_default();
    let mut fresh = Vec::new();
    for (attempt, signed) in signed {
        match signed {
            Ok(()) => fresh.push(attempt),
            Err(e) => {
                let id = attempt.context.attempt_id;
                broadcast(watched, |each| {
                    (each == id).then(|| Event::Trouble(format!("cannot refresh its tokens: {e}")))
                });
            }
        }
    }
    if fresh.is_empty() {
        return;
    }
    let result = tokio::time::timeout(limit, backend.refresh(&fresh))
        .await
        .unwrap_or_else(|_| Err(format!("refreshing tokens took too long (over {limit:?})")));
    if let Err(e) = result {
        let ids: std::collections::HashSet<_> =
            fresh.iter().map(|a| a.context.attempt_id.clone()).collect();
        broadcast(watched, |id| {
            ids.contains(id)
                .then(|| Event::Trouble(format!("cannot refresh its tokens: {e}")))
        });
    }
}

fn broadcast(watched: &Registry, event: impl Fn(&str) -> Option<Event>) {
    for (id, entry) in watched.lock().unwrap().iter() {
        if let Some(e) = event(id) {
            let _ = entry.events.send(e);
        }
    }
}

/// A line in the attempt's log from sewers itself.
fn note(log: &mut File, msg: String) {
    let _ = writeln!(log, "sewers: {msg}");
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    /// One attempt, running forever, whose log is `line N` per `logs` call
    /// since the cursor; `logs` waits for `release` when `hold` is set.
    #[derive(Default)]
    struct Slow {
        hold: AtomicBool,
        entered: tokio::sync::Notify,
        release: tokio::sync::Notify,
        calls: AtomicUsize,
    }

    impl Backend for Slow {
        fn submit<'a>(&'a self, _: &'a Attempt) -> BoxFuture<'a, Result<SubmitResult, String>> {
            Box::pin(async { Ok(SubmitResult::Submitted { existed: false }) })
        }
        fn status<'a>(
            &'a self,
            attempts: &'a [Attempt],
        ) -> BoxFuture<'a, Result<BTreeMap<String, AttemptStatus>, String>> {
            Box::pin(async move {
                Ok(attempts
                    .iter()
                    .map(|a| (a.context.attempt_id.clone(), AttemptStatus::Running))
                    .collect())
            })
        }
        fn logs<'a>(
            &'a self,
            requests: &'a [LogRequest],
        ) -> BoxFuture<'a, Result<BTreeMap<String, LogChunk>, String>> {
            Box::pin(async move {
                if self.hold.swap(false, Ordering::SeqCst) {
                    self.entered.notify_one();
                    self.release.notified().await;
                }
                self.calls.fetch_add(1, Ordering::SeqCst);
                Ok(requests
                    .iter()
                    .map(|r| {
                        let seen: usize = r.cursor.as_deref().map_or(0, |c| c.parse().unwrap());
                        let chunk = LogChunk {
                            text: format!("line {}\n", seen + 1),
                            cursor: Some((seen + 1).to_string()),
                            more: false,
                        };
                        (r.attempt.context.attempt_id.clone(), chunk)
                    })
                    .collect())
            })
        }
        fn cancel<'a>(&'a self, _: &'a Attempt) -> BoxFuture<'a, Result<(), String>> {
            Box::pin(async { Ok(()) })
        }
    }

    /// Submits after `submit_delay`; its first `status` call never
    /// answers; then the attempt has succeeded. Counts cancels.
    #[derive(Default)]
    struct Stuck {
        submit_delay: Duration,
        statuses: AtomicUsize,
        cancels: AtomicUsize,
    }

    impl Backend for Stuck {
        fn submit<'a>(&'a self, _: &'a Attempt) -> BoxFuture<'a, Result<SubmitResult, String>> {
            Box::pin(async move {
                tokio::time::sleep(self.submit_delay).await;
                Ok(SubmitResult::Submitted { existed: false })
            })
        }
        fn status<'a>(
            &'a self,
            attempts: &'a [Attempt],
        ) -> BoxFuture<'a, Result<BTreeMap<String, AttemptStatus>, String>> {
            Box::pin(async move {
                if self.statuses.fetch_add(1, Ordering::SeqCst) == 0 {
                    std::future::pending::<()>().await;
                }
                Ok(attempts
                    .iter()
                    .map(|a| (a.context.attempt_id.clone(), AttemptStatus::Succeeded))
                    .collect())
            })
        }
        fn logs<'a>(
            &'a self,
            _: &'a [LogRequest],
        ) -> BoxFuture<'a, Result<BTreeMap<String, LogChunk>, String>> {
            Box::pin(async { Ok(BTreeMap::new()) })
        }
        fn cancel<'a>(&'a self, _: &'a Attempt) -> BoxFuture<'a, Result<(), String>> {
            self.cancels.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        }
    }

    fn context(dir: &std::path::Path) -> TaskContext {
        TaskContext {
            run_id: "r".into(),
            task_id: "t".into(),
            try_number: 1,
            started_at: chrono::Utc::now(),
            logical_time: chrono::Utc::now(),
            timeout: None,
            log_path: dir.join("t.log"),
            partition: None,
            params: Default::default(),
            assets: Default::default(),
            identity: None,
            secrets: Default::default(),
        }
    }

    #[tokio::test]
    async fn a_backend_call_that_hangs_doesnt_stop_the_watching() {
        let dir = tempfile::tempdir().unwrap();
        let runner = RemoteRunner::new(Stuck::default(), Duration::from_millis(10))
            .with_call_timeout(Duration::from_millis(100));
        let ctx = context(dir.path());
        let outcome =
            tokio::time::timeout(Duration::from_secs(3), runner.run(&RunConfig::new(), &ctx))
                .await
                .expect("the poll loop got past the stuck call");
        assert_eq!(outcome, TaskOutcome::Success);
        let log = std::fs::read_to_string(&ctx.log_path).unwrap();
        assert!(log.contains("took too long"), "{log}");
    }

    #[tokio::test]
    async fn a_submit_that_takes_too_long_is_cancelled() {
        let dir = tempfile::tempdir().unwrap();
        let slow = Stuck {
            submit_delay: Duration::from_secs(10),
            ..Stuck::default()
        };
        let runner = RemoteRunner::new(slow, Duration::from_millis(10))
            .with_call_timeout(Duration::from_millis(100));
        let outcome = runner.run(&RunConfig::new(), &context(dir.path())).await;
        assert!(matches!(outcome, TaskOutcome::Failed(_)), "{outcome:?}");
        // It may have been started remotely all the same: stopped, so a
        // retry doesn't run beside it.
        assert_eq!(runner.backend().cancels.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_new_watcher_doesnt_get_the_old_ones_log() {
        let dir = tempfile::tempdir().unwrap();
        let runner = RemoteRunner::new(Slow::default(), Duration::from_millis(10));
        let ctx = TaskContext {
            run_id: "r".into(),
            task_id: "t".into(),
            try_number: 1,
            started_at: chrono::Utc::now(),
            logical_time: chrono::Utc::now(),
            timeout: None,
            log_path: dir.path().join("t.log"),
            partition: None,
            params: Default::default(),
            assets: Default::default(),
            identity: None,
            secrets: Default::default(),
        };
        let config = RunConfig::new();
        let slow = runner.backend();
        // The first watcher reads a few lines...
        let mut first = Box::pin(runner.run(&config, &ctx));
        tokio::select! {
            _ = &mut first => unreachable!(),
            _ = tokio::time::sleep(Duration::from_millis(60)) => {}
        }
        // ...a poll for it gets under way...
        slow.hold.store(true, Ordering::SeqCst);
        tokio::select! {
            _ = &mut first => unreachable!(),
            _ = slow.entered.notified() => {}
        }
        // ...and it goes, and a second watcher of the attempt arrives.
        drop(first);
        let second = runner.run(&config, &ctx);
        tokio::pin!(second);
        tokio::select! {
            _ = &mut second => unreachable!(),
            _ = tokio::time::sleep(Duration::from_millis(20)) => {}
        }
        slow.release.notify_one();
        let _ = tokio::time::timeout(Duration::from_millis(100), &mut second).await;
        let log = std::fs::read_to_string(&ctx.log_path).unwrap();
        assert!(
            log.starts_with("line 1\n"),
            "the second watcher reads from the start: {log}"
        );
    }
}
