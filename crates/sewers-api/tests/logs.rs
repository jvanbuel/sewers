//! `GET /api/v1/runs/{run}/tasks/{task}/attempts/{try}/log`.

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use futures_util::StreamExt;
use http_body_util::BodyExt;
use sewers_api::{ApiConfig, Auth};
use sewers_core::conformance::two_task_dag;
use sewers_core::{
    AttemptRef, LogStore, MemoryLogs, MemoryStore, MetadataStore, TaskInstance, TaskState,
};
use tower::ServiceExt;

const TOKEN: &str = "t0ken";

struct Api {
    app: Router,
    store: MemoryStore,
    logs: Arc<MemoryLogs>,
}

impl Api {
    async fn new() -> Self {
        let store = MemoryStore::new();
        let logs = Arc::new(MemoryLogs::new());
        let config = ApiConfig::new(Auth::Token(TOKEN.into())).with_logs(logs.clone());
        store.create_run("r1", &two_task_dag("d")).await.unwrap();
        Self {
            app: sewers_api::router(store.clone(), config),
            store,
            logs,
        }
    }

    /// Puts task `a` of r1 in `state` at attempt `try_number`.
    async fn task_a(&self, state: TaskState, try_number: u32) {
        let current = self.store.task_instances("r1").await.unwrap()["a"].state;
        let mut a = TaskInstance::new("a");
        a.state = state;
        a.try_number = try_number;
        self.store
            .commit_batch("r1", vec![(current, a)])
            .await
            .unwrap();
    }

    async fn log(&self, try_number: u32, text: &str) {
        let a = AttemptRef::new("r1", "a", try_number);
        let len = self.logs.read(&a, 0, usize::MAX).await.unwrap().len() as u64;
        self.logs.write(&a, len, text.as_bytes()).await.unwrap();
    }

    async fn get(&self, uri: &str) -> (StatusCode, axum::http::HeaderMap, String) {
        let res = self
            .app
            .clone()
            .oneshot(
                Request::get(uri)
                    .header(header::AUTHORIZATION, format!("Bearer {TOKEN}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let (status, headers) = (res.status(), res.headers().clone());
        let bytes = res.into_body().collect().await.unwrap().to_bytes();
        (
            status,
            headers,
            String::from_utf8_lossy(&bytes).into_owned(),
        )
    }
}

const LOG: &str = "/api/v1/runs/r1/tasks/a/attempts";

#[tokio::test]
async fn serves_a_log_from_any_offset() {
    let api = Api::new().await;
    api.task_a(TaskState::Running, 1).await;
    api.log(1, "hello\nworld\n").await;

    let (status, headers, body) = api.get(&format!("{LOG}/1/log")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(
        headers[header::CONTENT_TYPE]
            .to_str()
            .unwrap()
            .starts_with("text/plain")
    );
    assert_eq!(body, "hello\nworld\n");
    assert_eq!(headers["x-log-next-offset"], "12");
    assert_eq!(headers["x-log-complete"], "false", "still running");

    let (_, headers, body) = api.get(&format!("{LOG}/1/log?offset=6&max=3")).await;
    assert_eq!(body, "wor");
    assert_eq!(headers["x-log-next-offset"], "9");
    let (_, headers, body) = api.get(&format!("{LOG}/1/log?offset=12")).await;
    assert_eq!(body, "");
    assert_eq!(headers["x-log-next-offset"], "12");
}

#[tokio::test]
async fn says_when_a_log_is_complete() {
    let api = Api::new().await;
    api.task_a(TaskState::Running, 2).await;
    api.log(1, "first try\n").await;
    // An earlier attempt of a running task is over.
    let (_, headers, body) = api.get(&format!("{LOG}/1/log")).await;
    assert_eq!(body, "first try\n");
    assert_eq!(headers["x-log-complete"], "true");
    assert_eq!(
        api.get(&format!("{LOG}/2/log")).await.1["x-log-complete"],
        "false"
    );

    api.task_a(TaskState::Success, 2).await;
    assert_eq!(
        api.get(&format!("{LOG}/2/log")).await.1["x-log-complete"],
        "true"
    );
}

#[tokio::test]
async fn unknown_attempts_are_not_found() {
    let api = Api::new().await;
    api.task_a(TaskState::Running, 1).await;
    for uri in [
        format!("{LOG}/0/log"),
        format!("{LOG}/2/log"),
        "/api/v1/runs/r1/tasks/zzz/attempts/1/log".to_owned(),
        "/api/v1/runs/nope/tasks/a/attempts/1/log".to_owned(),
    ] {
        let (status, _, body) = api.get(&uri).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{uri}: {body}");
    }
}

#[tokio::test]
async fn without_a_log_store_logs_are_unavailable() {
    let store = MemoryStore::new();
    store.create_run("r1", &two_task_dag("d")).await.unwrap();
    let app = sewers_api::router(store, ApiConfig::new(Auth::Disabled));
    let res = app
        .oneshot(
            Request::get(format!("{LOG}/1/log"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::NOT_IMPLEMENTED);
}

#[tokio::test]
async fn follows_a_log_until_the_attempt_ends() {
    let api = Api::new().await;
    api.task_a(TaskState::Running, 1).await;
    api.log(1, "one\n").await;

    let res = api
        .app
        .clone()
        .oneshot(
            Request::get(format!("{LOG}/1/log?follow=true"))
                .header(header::AUTHORIZATION, format!("Bearer {TOKEN}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert!(
        res.headers()[header::CONTENT_TYPE]
            .to_str()
            .unwrap()
            .starts_with("text/event-stream")
    );
    let mut body = res.into_body().into_data_stream();
    let mut text = String::new();
    let mut read_until = async |needle: &str, text: &mut String| {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !text.contains(needle) {
            let chunk = tokio::time::timeout_at(deadline, body.next())
                .await
                .unwrap_or_else(|_| panic!("`{needle}` never arrived: {text}"));
            match chunk {
                Some(chunk) => text.push_str(&String::from_utf8_lossy(&chunk.unwrap())),
                None => panic!("stream ended before `{needle}`: {text}"),
            }
        }
    };
    read_until("one", &mut text).await;
    // More output, then the attempt ends: the stream sends it and closes.
    api.log(1, "two\n").await;
    read_until("two", &mut text).await;
    api.log(1, "three\n").await;
    api.task_a(TaskState::Success, 1).await;
    read_until("event: end", &mut text).await;
    assert!(body.next().await.is_none(), "closed after `end`");

    let data: String = text
        .split("\n\n")
        .filter(|e| e.contains("event: log"))
        .filter_map(|e| e.lines().find_map(|l| l.strip_prefix("data: ")))
        .map(|d| {
            serde_json::from_str::<serde_json::Value>(d).unwrap()["text"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect();
    assert_eq!(data, "one\ntwo\nthree\n");
}
