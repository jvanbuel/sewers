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
}

/// How long `submit` and `cancel` may take.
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
}

static GENERATION: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

type Registry = Arc<Mutex<HashMap<String, Watched>>>;

/// Runs attempts on a [`Backend`], polling them together.
pub struct RemoteRunner<B> {
    backend: Arc<B>,
    every: Duration,
    watched: Registry,
    polling: AtomicBool,
}

impl<B: Backend> RemoteRunner<B> {
    pub fn new(backend: B, every: Duration) -> Self {
        Self {
            backend: Arc::new(backend),
            every,
            watched: Arc::default(),
            polling: AtomicBool::new(false),
        }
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
        let attempt = Attempt::new(config, ctx);
        let deadline = ctx.timeout.map(|limit| {
            let spent = (chrono::Utc::now() - ctx.started_at)
                .to_std()
                .unwrap_or(Duration::ZERO);
            tokio::time::Instant::now() + limit.saturating_sub(spent)
        });
        let followed = self.follow(&attempt, &mut log);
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

    async fn follow(&self, attempt: &Attempt, log: &mut File) -> TaskOutcome {
        let id = attempt.context.attempt_id.clone();
        match tokio::time::timeout(CALL_TIMEOUT, self.backend.submit(attempt)).await {
            Ok(Ok(SubmitResult::Submitted { existed: false })) => {}
            Ok(Ok(SubmitResult::Submitted { existed: true })) => {
                note(log, format!("attached to {id}, submitted earlier"));
            }
            Ok(Ok(SubmitResult::Failed { kind, reason })) => {
                return TaskOutcome::failed_as(kind, reason);
            }
            Ok(Err(e)) => return TaskOutcome::failed(format!("cannot submit {id}: {e}")),
            Err(_) => return TaskOutcome::failed(format!("submitting {id} took too long")),
        }

        let (tx, mut rx) = mpsc::unbounded_channel();
        let _watching = Watching::start(&self.watched, attempt.clone(), tx);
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
        match tokio::time::timeout(CALL_TIMEOUT, self.backend.cancel(attempt)).await {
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
        tokio::spawn(poll(backend, watched, every));
    }
}

/// Registered while an attempt is watched.
struct Watching {
    watched: Registry,
    id: String,
}

impl Watching {
    fn start(watched: &Registry, attempt: Attempt, events: mpsc::UnboundedSender<Event>) -> Self {
        let id = attempt.context.attempt_id.clone();
        watched.lock().unwrap().insert(
            id.clone(),
            Watched {
                attempt,
                cursor: None,
                events,
                generation: GENERATION.fetch_add(1, Ordering::Relaxed),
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
        let statuses = match backend.status(&attempts).await {
            Ok(s) => s,
            Err(e) => {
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
            backend.logs(&requests).await
        };
        let mut w = watched.lock().unwrap();
        for (id, entry) in w.iter_mut() {
            if asked.get(id) != Some(&entry.generation) {
                continue;
            }
            match &logs {
                Ok(logs) => {
                    if let Some(chunk) = logs.get(id) {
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
            let _ = entry.events.send(Event::Status(status));
        }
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
