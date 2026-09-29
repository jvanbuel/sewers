//! Webhooks posted for what happens in the store, against a local server.

use std::collections::VecDeque;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use serde_json::{Value, json};
use sewers_core::{
    BreakerSettings, ConfigError, Dag, Environment, FailureKind, MemoryStore, MetadataStore, Pool,
    RunConfig, RunFuture, RunState, RunnerRegistry, TaskContext, TaskOutcome, TaskRunner,
};
use sewers_notify::Notifier;
use sewers_scheduler::Scheduler;

/// `type: warehouse`: fails, as if the warehouse were down.
struct Warehouse;

impl TaskRunner for Warehouse {
    fn kind(&self) -> &str {
        "warehouse"
    }
    fn prepare(&self, _: &mut RunConfig, _: &Path) -> Result<(), ConfigError> {
        Ok(())
    }
    fn run<'a>(&'a self, _: &'a RunConfig, _: &'a TaskContext) -> RunFuture<'a> {
        Box::pin(std::future::ready(TaskOutcome::failed_as(
            FailureKind::External,
            "warehouse down",
        )))
    }
}

/// A webhook receiver: what it got, and the statuses it answers with
/// (then 200).
#[derive(Clone, Default)]
struct Hook {
    got: Arc<Mutex<Vec<(String, HeaderMap, Value)>>>,
    answers: Arc<Mutex<VecDeque<StatusCode>>>,
}

impl Hook {
    async fn start() -> (Self, String) {
        let hook = Self::default();
        let h = hook.clone();
        let app = Router::new().route(
            "/{name}",
            post(
                move |axum::extract::Path(name): axum::extract::Path<String>,
                      headers: HeaderMap,
                      body: axum::Json<Value>| {
                    let h = h.clone();
                    async move {
                        h.got.lock().unwrap().push((name, headers, body.0));
                        let status = h
                            .answers
                            .lock()
                            .unwrap()
                            .pop_front()
                            .unwrap_or(StatusCode::OK);
                        // Redirects point elsewhere on this server.
                        let to = status.is_redirection().then_some("/elsewhere");
                        let mut res = axum::response::IntoResponse::into_response(status);
                        if let Some(to) = to {
                            res.headers_mut()
                                .insert(axum::http::header::LOCATION, to.parse().unwrap());
                        }
                        res
                    }
                },
            ),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (hook, format!("http://{addr}"))
    }

    fn bodies(&self, name: &str) -> Vec<Value> {
        let got = self.got.lock().unwrap();
        got.iter()
            .filter(|(n, ..)| n == name)
            .map(|(.., b)| b.clone())
            .collect()
    }

    /// Waits until `name` got `n` bodies, then a little longer for
    /// anything extra.
    async fn wait_for(&self, name: &str, n: usize) -> Vec<Value> {
        for _ in 0..200 {
            if self.bodies(name).len() >= n {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        self.bodies(name)
    }
}

struct Env {
    store: MemoryStore,
    sched: Scheduler<MemoryStore>,
    _logs: tempfile::TempDir,
}

impl Env {
    fn new() -> Self {
        let store = MemoryStore::new();
        let mut runners = RunnerRegistry::new();
        runners.register(Warehouse);
        let logs = tempfile::tempdir().unwrap();
        let sched = Scheduler::new(store.clone(), Arc::new(runners), logs.path());
        Self {
            store,
            sched,
            _logs: logs,
        }
    }

    fn dag(&self, yaml: &str) -> Dag {
        Dag::from_yaml_str(yaml, Path::new("/"), self.sched.runners()).unwrap()
    }

    /// A notifier for the environment file `yaml`, following the feed from
    /// now on.
    async fn notifier(&self, yaml: &str) -> tokio::task::JoinHandle<()> {
        let env = Environment::from_yaml_str(yaml, |_| None).unwrap();
        let notifier = Notifier::new(self.store.clone(), &env)
            .with_retry_delays(vec![Duration::from_millis(20), Duration::from_millis(20)])
            .following_from(self.store.change_head().await.unwrap());
        tokio::spawn(async move {
            notifier.run(std::future::pending()).await.unwrap();
        })
    }
}

/// `etl`: `ok` succeeds, `bad` fails, `after` (downstream of `bad`) never runs.
const FAILING: &str = "name: etl\ntasks:\n  - { id: ok, run: { type: empty } }\n  - { id: bad, run: { type: warehouse } }\n  - { id: after, depends_on: [bad], run: { type: empty } }\n";

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_run_is_posted_once_with_its_failed_tasks() {
    let (hook, url) = Hook::start().await;
    let env = Env::new();
    env.notifier(&format!(
        "ui_url: https://sewers.example.com/\nnotifications:\n  - {{ name: ops, url: \"{url}/ops\", headers: {{ Authorization: Bearer t0k }} }}\n"
    ))
    .await;
    let (run_id, state) = env.sched.trigger(&env.dag(FAILING)).await.unwrap();
    assert_eq!(state, RunState::Failed);

    let got = hook.wait_for("ops", 1).await;
    assert_eq!(got.len(), 1, "{got:#?}");
    let body = &got[0];
    assert_eq!(body["event"], "run_failed");
    assert_eq!(body["dag"], "etl");
    assert_eq!(body["run_id"], run_id.as_str());
    assert_eq!(
        body["url"],
        format!("https://sewers.example.com/runs/{run_id}")
    );
    assert_eq!(
        body["failed_tasks"],
        json!([{ "task_id": "bad", "try_number": 1, "error": "warehouse down", "failure": "external" }])
    );
    let headers = &hook.got.lock().unwrap()[0].1;
    assert_eq!(headers["authorization"], "Bearer t0k");
    assert_eq!(headers["content-type"], "application/json");
}

#[tokio::test(flavor = "multi_thread")]
async fn targets_choose_their_events_and_dags() {
    let (hook, url) = Hook::start().await;
    let env = Env::new();
    env.notifier(&format!(
        "notifications:\n  - {{ name: tasks, url: \"{url}/tasks\", events: [task_failed, run_succeeded], dags: [etl] }}\n  - {{ name: others, url: \"{url}/others\", dags: [\"other_*\"] }}\n"
    ))
    .await;
    env.sched.trigger(&env.dag(FAILING)).await.unwrap();
    let ok = "name: etl_ok\ntasks:\n  - { id: t, run: { type: empty } }\n";
    env.sched.trigger(&env.dag(ok)).await.unwrap();

    let got = hook.wait_for("tasks", 1).await;
    assert_eq!(got.len(), 1, "{got:#?}");
    assert_eq!(got[0]["event"], "task_failed");
    assert_eq!(got[0]["task_id"], "bad");
    assert_eq!(got[0]["error"], "warehouse down");
    assert!(hook.bodies("others").is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn slack_gets_a_message() {
    let (hook, url) = Hook::start().await;
    let env = Env::new();
    env.notifier(&format!(
        "ui_url: https://ui.local\nnotifications:\n  - {{ name: slack, url: \"{url}/slack\", format: slack }}\n"
    ))
    .await;
    let (run_id, _) = env.sched.trigger(&env.dag(FAILING)).await.unwrap();
    let got = hook.wait_for("slack", 1).await;
    let text = got[0]["text"].as_str().unwrap();
    assert!(text.contains("etl"), "{text}");
    assert!(text.contains("bad"), "{text}");
    assert!(text.contains("warehouse down"), "{text}");
    assert!(
        text.contains(&format!("<https://ui.local/runs/{run_id}|{run_id}>")),
        "{text}"
    );
    assert_eq!(got[0].as_object().unwrap().len(), 1, "only `text`");
}

#[tokio::test(flavor = "multi_thread")]
async fn each_notification_goes_out_once_however_many_follow_the_feed() {
    let (hook, url) = Hook::start().await;
    let env = Env::new();
    let yaml = format!("notifications:\n  - {{ name: ops, url: \"{url}/ops\" }}\n");
    env.notifier(&yaml).await;
    env.notifier(&yaml).await;
    env.notifier(&yaml).await;
    env.sched.trigger(&env.dag(FAILING)).await.unwrap();
    env.sched.trigger(&env.dag(FAILING)).await.unwrap();
    assert_eq!(hook.wait_for("ops", 2).await.len(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn failed_deliveries_are_retried() {
    let (hook, url) = Hook::start().await;
    hook.answers
        .lock()
        .unwrap()
        .extend([StatusCode::INTERNAL_SERVER_ERROR, StatusCode::BAD_GATEWAY]);
    let env = Env::new();
    env.notifier(&format!(
        "notifications:\n  - {{ name: ops, url: \"{url}/ops\" }}\n"
    ))
    .await;
    env.sched.trigger(&env.dag(FAILING)).await.unwrap();
    // Two failures, then delivered.
    assert_eq!(hook.wait_for("ops", 3).await.len(), 3);

    // One that never works is given up on after the retries.
    hook.got.lock().unwrap().clear();
    hook.answers
        .lock()
        .unwrap()
        .extend([StatusCode::INTERNAL_SERVER_ERROR; 5]);
    env.sched.trigger(&env.dag(FAILING)).await.unwrap();
    assert_eq!(hook.wait_for("ops", 4).await.len(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_opened_breaker_is_posted() {
    let (hook, url) = Hook::start().await;
    let env = Env::new();
    env.store
        .set_pool(&Pool {
            name: "wh".into(),
            slots: 2,
            description: None,
            breaker: Some(BreakerSettings {
                failures: 1,
                window_secs: 60,
                cooldown_secs: 300,
                probe_timeout_secs: 60,
            }),
        })
        .await
        .unwrap();
    env.notifier(&format!(
        "ui_url: https://ui.local\nnotifications:\n  - {{ name: ops, url: \"{url}/ops\", events: [breaker_opened] }}\n"
    ))
    .await;
    let dag = env.dag("name: load\ntasks:\n  - { id: a, pool: wh, run: { type: warehouse } }\n");
    env.sched.trigger(&dag).await.unwrap();
    let got = hook.wait_for("ops", 1).await;
    assert_eq!(got.len(), 1, "{got:#?}");
    assert_eq!(got[0]["event"], "breaker_opened");
    assert_eq!(got[0]["pool"], "wh");
    assert!(got[0]["reopens_at"].is_string(), "{}", got[0]);
    assert_eq!(got[0]["url"], "https://ui.local/pools");
}

#[tokio::test(flavor = "multi_thread")]
async fn redirects_are_not_followed() {
    let (hook, url) = Hook::start().await;
    hook.answers
        .lock()
        .unwrap()
        .extend([StatusCode::TEMPORARY_REDIRECT; 3]);
    let env = Env::new();
    env.notifier(&format!(
        "notifications:\n  - {{ name: ops, url: \"{url}/ops\", headers: {{ X-Api-Key: secret }} }}\n"
    ))
    .await;
    env.sched.trigger(&env.dag(FAILING)).await.unwrap();
    // Each try is a failure, retried at the target: its secret header
    // doesn't go wherever the redirect points.
    assert_eq!(hook.wait_for("ops", 3).await.len(), 3);
    assert!(hook.bodies("elsewhere").is_empty());
}
