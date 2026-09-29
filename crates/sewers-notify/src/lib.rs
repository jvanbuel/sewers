//! Alerts: webhooks for what happens in the store.
//!
//! A [`Notifier`] follows the store's change feed, like the daemon does, and
//! turns some changes into events: a run failed (or succeeded), a task
//! failed for good, a pool's breaker opened. Each event goes to the
//! webhooks of the environment file (`notifications`) that want it, as JSON
//! or as a Slack message. Every `sewers serve` runs one; the store's
//! [`MetadataStore::claim_notification`] makes sure each notification is
//! sent by one of them only.
//!
//! Delivery is at most once: a notification is claimed, then POSTed, and
//! retried a few times if the webhook fails; if the process dies in
//! between, it is lost. Following starts at the feed's head when the
//! notifier starts, so what happened while no scheduler ran isn't sent.

mod message;

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::Serialize;
use sewers_core::{
    BreakerState, Change, ChangeCursor, ChangeKind, Environment, FailureKind, MetadataStore,
    NotificationEvent, NotificationFormat, NotificationTarget, RunState, StoreError, TaskState,
};
use tokio::task::JoinSet;

/// What a JSON webhook receives.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Event {
    pub event: NotificationEvent,
    /// When it happened.
    pub at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dag: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partition: Option<String>,
    /// For `task_failed`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub try_number: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failure: Option<FailureKind>,
    /// For `run_failed`: the tasks that failed.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub failed_tasks: Vec<FailedTask>,
    /// For `breaker_opened`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pool: Option<String>,
    /// When the breaker lets a probe through.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reopens_at: Option<DateTime<Utc>>,
    /// Where to look, in the web UI (with `ui_url`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct FailedTask {
    pub task_id: String,
    pub try_number: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failure: Option<FailureKind>,
}

impl Event {
    fn new(event: NotificationEvent, at: DateTime<Utc>) -> Self {
        Self {
            event,
            at,
            dag: None,
            run_id: None,
            partition: None,
            task_id: None,
            try_number: None,
            error: None,
            failure: None,
            failed_tasks: Vec::new(),
            pool: None,
            reopens_at: None,
            url: None,
        }
    }
}

/// Sends the environment's notifications; see the crate docs.
pub struct Notifier<S> {
    store: S,
    targets: Arc<Vec<NotificationTarget>>,
    ui_url: Option<String>,
    client: reqwest::Client,
    retry_delays: Arc<Vec<Duration>>,
    start: Option<Option<ChangeCursor>>,
}

impl<S: MetadataStore + Clone + Send + Sync + 'static> Notifier<S> {
    pub fn new(store: S, env: &Environment) -> Self {
        Self {
            store,
            targets: Arc::new(env.notifications.clone()),
            ui_url: env
                .ui_url
                .as_ref()
                .map(|u| u.trim_end_matches('/').to_owned()),
            // Redirects would carry the target's secret headers elsewhere:
            // a target that moved answers 3xx, a failure.
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .expect("a client"),
            retry_delays: Arc::new(vec![
                Duration::from_secs(1),
                Duration::from_secs(5),
                Duration::from_secs(30),
            ]),
            start: None,
        }
    }

    /// How long to wait before each retry of a failed delivery (default 1,
    /// 5 and 30 seconds).
    pub fn with_retry_delays(mut self, delays: Vec<Duration>) -> Self {
        self.retry_delays = Arc::new(delays);
        self
    }

    /// Follow the feed after `cursor` rather than from its head when
    /// [`Notifier::run`] starts.
    pub fn following_from(mut self, cursor: Option<ChangeCursor>) -> Self {
        self.start = Some(cursor);
        self
    }

    /// Whether there is anything to send to.
    pub fn is_empty(&self) -> bool {
        self.targets.is_empty()
    }

    /// Follows the change feed until `shutdown`, sending what it asks for;
    /// then waits a few seconds for deliveries in flight.
    pub async fn run(self, shutdown: impl Future<Output = ()>) -> Result<(), StoreError> {
        let mut seen = match self.start {
            Some(cursor) => cursor,
            None => self.store.change_head().await?,
        };
        let mut deliveries = JoinSet::new();
        tokio::pin!(shutdown);
        loop {
            tokio::select! {
                () = &mut shutdown => break,
                Some(_) = deliveries.join_next(), if !deliveries.is_empty() => {}
                woken = self.store.wait_for_changes(seen.as_ref()) => {
                    if let Err(e) = woken {
                        tracing::warn!("notifications: cannot follow the change feed: {e}");
                        tokio::time::sleep(Duration::from_secs(1)).await;
                        continue;
                    }
                    loop {
                        let changes = match self.store.changes_since(seen.as_ref(), 500).await {
                            Ok(changes) => changes,
                            Err(e) => {
                                tracing::warn!("notifications: cannot read the change feed: {e}");
                                // The feed still has news: wait before trying
                                // again, not at once.
                                tokio::time::sleep(Duration::from_secs(1)).await;
                                break;
                            }
                        };
                        let Some(last) = changes.last() else { break };
                        seen = Some(last.cursor);
                        for change in &changes {
                            self.handle(change, &mut deliveries).await;
                        }
                    }
                }
            }
        }
        let _ = tokio::time::timeout(Duration::from_secs(5), async {
            while deliveries.join_next().await.is_some() {}
        })
        .await;
        Ok(())
    }

    /// Sends what `change` means to the targets that want it.
    async fn handle(&self, change: &Change, deliveries: &mut JoinSet<()>) {
        let (kind, dag, key) = match &change.kind {
            ChangeKind::RunState { dag, state, .. } => match state {
                RunState::Failed => (NotificationEvent::RunFailed, Some(dag), None),
                RunState::Success => (NotificationEvent::RunSucceeded, Some(dag), None),
                _ => return,
            },
            ChangeKind::TaskState {
                dag,
                state: TaskState::Failed,
                ..
            } => (NotificationEvent::TaskFailed, Some(dag), None),
            ChangeKind::PoolChanged { pool } => {
                // Many changes of a pool; one notification per opening.
                if !self.wanted(NotificationEvent::BreakerOpened, None) {
                    return;
                }
                let until = match self.store.pools().await {
                    Ok(pools) => pools.into_iter().find_map(|p| match p.breaker {
                        BreakerState::Open { until, .. } if p.pool.name == *pool => Some(until),
                        _ => None,
                    }),
                    Err(e) => {
                        tracing::warn!(%pool, "notifications: cannot read the pool: {e}");
                        return;
                    }
                };
                let Some(until) = until else { return };
                let key = format!("breaker:{pool}:{}", until.timestamp_micros());
                (NotificationEvent::BreakerOpened, None, Some(key))
            }
            _ => return,
        };
        let dag = dag.map(String::as_str);
        if !self.wanted(kind, dag) {
            return;
        }
        let event = match self.event(change, kind).await {
            Ok(event) => event,
            Err(e) => {
                tracing::warn!(
                    "notifications: cannot describe change {}: {e}",
                    change.cursor
                );
                return;
            }
        };
        let key = key.unwrap_or_else(|| change.cursor.to_string());
        for target in self.targets.iter() {
            if !target.events.contains(&kind) || !target.wants_dag(dag) {
                continue;
            }
            match self
                .store
                .claim_notification(&format!("{}:{key}", target.name))
                .await
            {
                Ok(true) => {}
                Ok(false) => continue,
                Err(e) => {
                    tracing::warn!(target = %target.name, "notifications: cannot claim: {e}");
                    continue;
                }
            }
            deliveries.spawn(deliver(
                self.client.clone(),
                target.clone(),
                body(target.format, &event),
                self.retry_delays.clone(),
            ));
        }
    }

    fn wanted(&self, kind: NotificationEvent, dag: Option<&str>) -> bool {
        self.targets
            .iter()
            .any(|t| t.events.contains(&kind) && t.wants_dag(dag))
    }

    /// The event for `change`, with what the store knows about it.
    async fn event(&self, change: &Change, kind: NotificationEvent) -> Result<Event, StoreError> {
        let mut event = Event::new(kind, change.at);
        match &change.kind {
            ChangeKind::RunState { run_id, dag, .. } => {
                event.dag = Some(dag.clone());
                event.run_id = Some(run_id.clone());
                event.partition = self.store.get_run(run_id).await?.and_then(|r| r.partition);
                if kind == NotificationEvent::RunFailed {
                    event.failed_tasks = self
                        .store
                        .task_instances(run_id)
                        .await?
                        .into_values()
                        .filter(|t| t.state == TaskState::Failed)
                        .map(|t| FailedTask {
                            task_id: t.task_id,
                            try_number: t.try_number,
                            error: t.last_error,
                            failure: t.failure,
                        })
                        .collect();
                }
                event.url = self.link(&format!("/runs/{}", path_segment(run_id)));
            }
            ChangeKind::TaskState {
                run_id,
                dag,
                task_id,
                try_number,
                ..
            } => {
                event.dag = Some(dag.clone());
                event.run_id = Some(run_id.clone());
                event.task_id = Some(task_id.clone());
                event.try_number = Some(*try_number);
                let run = self.store.get_run(run_id).await?;
                event.partition = run.and_then(|r| r.partition);
                if let Some(ti) = self.store.task_instances(run_id).await?.remove(task_id) {
                    event.error = ti.last_error;
                    event.failure = ti.failure;
                }
                event.url = self.link(&format!("/runs/{}", path_segment(run_id)));
            }
            ChangeKind::PoolChanged { pool } => {
                event.pool = Some(pool.clone());
                event.reopens_at =
                    self.store
                        .pools()
                        .await?
                        .into_iter()
                        .find_map(|p| match p.breaker {
                            BreakerState::Open { until, .. } if p.pool.name == *pool => Some(until),
                            _ => None,
                        });
                event.url = self.link("/pools");
            }
            _ => {}
        }
        Ok(event)
    }

    fn link(&self, path: &str) -> Option<String> {
        self.ui_url.as_ref().map(|base| format!("{base}{path}"))
    }
}

/// A run id as one URL path segment.
fn path_segment(s: &str) -> String {
    s.chars()
        .map(|c| match c {
            'A'..='Z' | 'a'..='z' | '0'..='9' | '-' | '_' | '.' | '~' => c.to_string(),
            c => {
                let mut buf = [0; 4];
                c.encode_utf8(&mut buf)
                    .bytes()
                    .map(|b| format!("%{b:02X}"))
                    .collect()
            }
        })
        .collect()
}

/// The request body for `event` in `format`.
pub fn body(format: NotificationFormat, event: &Event) -> serde_json::Value {
    match format {
        NotificationFormat::Json => serde_json::to_value(event).expect("serialisable"),
        NotificationFormat::Slack => serde_json::json!({ "text": message::slack(event) }),
    }
}

/// POSTs `body` to `target`, retrying after each of `delays`.
async fn deliver(
    client: reqwest::Client,
    target: NotificationTarget,
    body: serde_json::Value,
    delays: Arc<Vec<Duration>>,
) {
    let mut last = String::new();
    for attempt in 0..=delays.len() {
        if attempt > 0 {
            tokio::time::sleep(delays[attempt - 1]).await;
        }
        let mut req = client.post(&target.url).json(&body);
        for (name, value) in &target.headers {
            req = req.header(name, value);
        }
        match req.send().await {
            Ok(res) if res.status().is_success() => return,
            Ok(res) => last = format!("answered {}", res.status()),
            // The URL may hold a secret (Slack's do): not in the logs.
            Err(e) => last = e.without_url().to_string(),
        }
        tracing::debug!(target = %target.name, attempt, "notification not delivered: {last}");
    }
    tracing::error!(target = %target.name, "gave up on a notification: {last}");
}
