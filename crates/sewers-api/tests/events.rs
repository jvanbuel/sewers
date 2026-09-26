//! `GET /api/v1/events`: the change feed as Server-Sent Events.

use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use futures_util::StreamExt;
use sewers_api::{ApiConfig, Auth};
use sewers_core::conformance::two_task_dag;
use sewers_core::{MemoryStore, MetadataStore};
use tower::ServiceExt;

const TOKEN: &str = "t0ken";

fn app(store: &MemoryStore) -> axum::Router {
    sewers_api::router(store.clone(), ApiConfig::new(Auth::Token(TOKEN.into())))
}

fn get(uri: &str) -> axum::http::request::Builder {
    Request::get(uri).header(header::AUTHORIZATION, format!("Bearer {TOKEN}"))
}

/// Reads the event stream until `done` accepts what arrived (or times out).
struct Reader {
    body: axum::body::BodyDataStream,
    text: String,
}

impl Reader {
    async fn open(store: &MemoryStore, req: Request<Body>) -> Self {
        let res = app(store).oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert!(
            res.headers()[header::CONTENT_TYPE]
                .to_str()
                .unwrap()
                .starts_with("text/event-stream")
        );
        Self {
            body: res.into_body().into_data_stream(),
            text: String::new(),
        }
    }

    async fn until(&mut self, needle: &str) -> &str {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while !self.text.contains(needle) {
            let chunk = tokio::time::timeout_at(deadline, self.body.next())
                .await
                .unwrap_or_else(|_| panic!("`{needle}` never arrived; got:\n{}", self.text))
                .expect("stream ended")
                .unwrap();
            self.text.push_str(&String::from_utf8_lossy(&chunk));
        }
        &self.text
    }
}

/// The `data:` payloads of events named `event`, parsed.
fn events(text: &str, event: &str) -> Vec<serde_json::Value> {
    text.split("\n\n")
        .filter(|block| block.lines().any(|l| l == format!("event: {event}")))
        .filter_map(|block| block.lines().find_map(|l| l.strip_prefix("data: ")))
        .map(|data| serde_json::from_str(data).unwrap())
        .collect()
}

fn ids(text: &str) -> Vec<String> {
    text.lines()
        .filter_map(|l| l.strip_prefix("id: "))
        .map(str::to_owned)
        .collect()
}

#[tokio::test]
async fn streams_new_changes_after_a_hello() {
    let store = MemoryStore::new();
    store.create_run("old", &two_task_dag("d")).await.unwrap();
    let head = store.change_head().await.unwrap().unwrap();

    let mut reader = Reader::open(&store, get("/api/v1/events").body(Body::empty()).unwrap()).await;
    // Without a cursor it starts from now, and says where that is.
    let text = reader.until("event: hello").await.to_owned();
    assert_eq!(events(&text, "hello")[0]["cursor"], head.to_string());
    assert_eq!(ids(&text), [head.to_string()]);

    store.create_run("new", &two_task_dag("d")).await.unwrap();
    let text = reader.until("event: run_created").await.to_owned();
    let created = &events(&text, "run_created")[0];
    assert_eq!(created["run_id"], "new");
    assert_eq!(created["dag"], "d");
    assert_eq!(created["state"], "running");
    assert!(created["at"].is_string());
    assert!(!text.contains("\"old\""), "only changes after connecting");
    let last_id = ids(&text).pop().unwrap();
    assert!(last_id.parse::<u64>().unwrap() > head.seq);
}

#[tokio::test]
async fn resumes_after_last_event_id() {
    let store = MemoryStore::new();
    store.create_run("r1", &two_task_dag("d")).await.unwrap();
    let after_r1 = store.change_head().await.unwrap().unwrap();
    store.create_run("r2", &two_task_dag("d")).await.unwrap();
    store.create_run("r3", &two_task_dag("d")).await.unwrap();

    for req in [
        get("/api/v1/events")
            .header("last-event-id", after_r1.to_string())
            .body(Body::empty())
            .unwrap(),
        get(&format!("/api/v1/events?after={after_r1}"))
            .body(Body::empty())
            .unwrap(),
    ] {
        let mut reader = Reader::open(&store, req).await;
        let text = reader.until("\"r3\"").await.to_owned();
        let runs: Vec<_> = events(&text, "run_created")
            .iter()
            .map(|e| e["run_id"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(runs, ["r2", "r3"]);
        assert!(events(&text, "hello").is_empty(), "resuming needs no hello");
    }
}

#[tokio::test]
async fn task_changes_carry_their_task() {
    let store = MemoryStore::new();
    store.create_run("r1", &two_task_dag("d")).await.unwrap();
    let head = store.change_head().await.unwrap().unwrap();
    let mut a = sewers_core::TaskInstance::new("a");
    a.state = sewers_core::TaskState::Running;
    a.try_number = 1;
    store
        .commit_batch("r1", vec![(sewers_core::TaskState::Pending, a)])
        .await
        .unwrap();
    let mut reader = Reader::open(
        &store,
        get(&format!("/api/v1/events?after={head}"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    let text = reader.until("event: task_state").await.to_owned();
    let change = &events(&text, "task_state")[0];
    assert_eq!(change["task_id"], "a");
    assert_eq!(change["state"], "running");
    assert_eq!(change["try_number"], 1);
}

#[tokio::test]
async fn materializations_are_streamed() {
    let store = MemoryStore::new();
    let dag = sewers_core::conformance::assets::dag_with_outputs("orders", true, &["lake/orders"]);
    store
        .create_run_with(sewers_core::NewRun::new("r1", &dag).partition("2026-09-23"))
        .await
        .unwrap();
    let head = store.change_head().await.unwrap().unwrap();
    let mut b = sewers_core::TaskInstance::new("b");
    b.state = sewers_core::TaskState::Success;
    b.try_number = 1;
    store
        .commit_tasks(
            "r1",
            None,
            vec![(sewers_core::TaskState::Pending, b)],
            vec![sewers_core::NewMaterialization {
                task_id: "b".into(),
                asset: "lake/orders".into(),
            }],
        )
        .await
        .unwrap();
    let mut reader = Reader::open(
        &store,
        get(&format!("/api/v1/events?after={head}"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    let text = reader.until("event: materialized").await.to_owned();
    let change = &events(&text, "materialized")[0];
    assert_eq!(change["asset"], "lake/orders");
    assert_eq!(change["partition"], "2026-09-23");
    assert_eq!(change["dag"], "orders");
    assert!(change["id"].as_u64().is_some());
}

#[tokio::test]
async fn pool_changes_are_streamed() {
    let store = MemoryStore::new();
    let head = store.change_head().await.unwrap();
    store
        .set_pool(&sewers_core::Pool {
            name: "warehouse".into(),
            slots: 4,
            description: None,
            breaker: None,
        })
        .await
        .unwrap();
    let uri = match head {
        Some(h) => format!("/api/v1/events?after={h}"),
        None => "/api/v1/events?after=0".into(),
    };
    let mut reader = Reader::open(&store, get(&uri).body(Body::empty()).unwrap()).await;
    let text = reader.until("event: pool_changed").await.to_owned();
    assert_eq!(events(&text, "pool_changed")[0]["pool"], "warehouse");
}

#[tokio::test]
async fn rejects_bad_cursors_and_anonymous_callers() {
    let store = MemoryStore::new();
    let res = app(&store)
        .oneshot(
            get("/api/v1/events?after=soon")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let res = app(&store)
        .oneshot(Request::get("/api/v1/events").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn users_only_hear_about_what_they_may_read() {
    let store = MemoryStore::new();
    store
        .create_user(&sewers_core::User {
            name: "carol".into(),
            token_hash: sewers_core::token_hash("carol-token"),
            created_at: chrono::Utc::now(),
        })
        .await
        .unwrap();
    store
        .add_policy_rule(&sewers_core::PolicyRule {
            ptype: "p".into(),
            values: vec!["carol".into(), "dag/a".into(), "read".into()],
        })
        .await
        .unwrap();
    let head = store.change_head().await.unwrap().unwrap();
    for (run, dag) in [("b1", "b"), ("a1", "a"), ("b2", "b"), ("a2", "a")] {
        store.create_run(run, &two_task_dag(dag)).await.unwrap();
    }
    let req = Request::get(format!("/api/v1/events?after={head}"))
        .header(header::AUTHORIZATION, "Bearer carol-token")
        .body(Body::empty())
        .unwrap();
    let mut reader = Reader::open(&store, req).await;
    let text = reader.until("\"a2\"").await.to_owned();
    let runs: Vec<_> = events(&text, "run_created")
        .iter()
        .map(|e| e["run_id"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(runs, ["a1", "a2"]);
}
