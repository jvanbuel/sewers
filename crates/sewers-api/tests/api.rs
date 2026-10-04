//! The HTTP API against an in-memory store, through the real router.

use std::path::Path;

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderMap, Method, Request, StatusCode, header};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use sewers_api::{ApiConfig, Auth};
use sewers_core::{
    Dag, DagSpec, MemoryStore, MetadataStore, NewRun, RunState, RunnerRegistry, TaskInstance,
    TaskState,
};
use tower::ServiceExt;

const TOKEN: &str = "s3cret-token";

fn dag(yaml: &str) -> DagSpec {
    Dag::from_yaml_str(yaml, Path::new("/"), &RunnerRegistry::new())
        .unwrap()
        .spec()
        .clone()
}

/// `etl`: extract -> (clean, load) -> report, scheduled, with a description.
fn etl() -> DagSpec {
    dag(r#"
name: etl
description: Nightly load
schedule: "0 3 * * *"
max_active_runs: 2
tasks:
  - { id: extract, run: { type: empty } }
  - { id: clean, depends_on: [extract], run: { type: empty } }
  - { id: load, depends_on: [extract], trigger_rule: all_done, run: { type: empty } }
  - { id: report, depends_on: [clean, load], run: { type: empty } }
"#)
}

fn other() -> DagSpec {
    dag("name: adhoc\ntasks:\n  - { id: only, run: { type: empty } }\n")
}

struct Api {
    app: Router,
    store: MemoryStore,
}

struct Response {
    status: StatusCode,
    headers: HeaderMap,
    body: Value,
    text: String,
}

impl Api {
    fn new() -> Self {
        Self::with(ApiConfig::new(Auth::Token(TOKEN.into())))
    }

    fn with(config: ApiConfig) -> Self {
        let store = MemoryStore::new();
        Self {
            app: sewers_api::router(store.clone(), config),
            store,
        }
    }

    async fn send(&self, req: Request<Body>) -> Response {
        let res = self.app.clone().oneshot(req).await.unwrap();
        let status = res.status();
        let headers = res.headers().clone();
        let bytes = res.into_body().collect().await.unwrap().to_bytes();
        let text = String::from_utf8_lossy(&bytes).into_owned();
        let body = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        Response {
            status,
            headers,
            body,
            text,
        }
    }

    /// GET with the bearer token.
    async fn get(&self, uri: &str) -> Response {
        self.send(
            Request::get(uri)
                .header(header::AUTHORIZATION, format!("Bearer {TOKEN}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
    }

    async fn get_ok(&self, uri: &str) -> Value {
        let res = self.get(uri).await;
        assert_eq!(res.status, StatusCode::OK, "{uri}: {}", res.text);
        res.body
    }

    /// Two DAGs; `etl` has runs r1 (success), r2 (failed, partition
    /// `eu`), r3 (running), created in that order.
    async fn seeded() -> Self {
        let api = Self::new();
        let s = &api.store;
        s.register_dag(&etl(), "sched-1").await.unwrap();
        s.register_dag(&other(), "sched-1").await.unwrap();
        s.create_run("r1", &etl()).await.unwrap();
        finish(s, "r1", TaskState::Success).await;
        pause();
        s.create_run_with(NewRun::new("r2", &etl()).partition("eu"))
            .await
            .unwrap();
        finish(s, "r2", TaskState::Failed).await;
        pause();
        s.create_run("r3", &etl()).await.unwrap();
        let mut extract = TaskInstance::new("extract");
        extract.state = TaskState::Running;
        extract.try_number = 1;
        s.commit_batch("r3", vec![(TaskState::Pending, extract)])
            .await
            .unwrap();
        api
    }
}

fn pause() {
    std::thread::sleep(std::time::Duration::from_millis(2));
}

/// Ends every task of `run` in `state` and the run accordingly.
async fn finish(store: &MemoryStore, run: &str, state: TaskState) {
    let writes = store
        .task_instances(run)
        .await
        .unwrap()
        .into_values()
        .map(|mut ti| {
            ti.state = state;
            ti.try_number = 1;
            ti.last_error = (state == TaskState::Failed).then(|| "boom".into());
            ti.failure = (state == TaskState::Failed).then_some(sewers_core::FailureKind::External);
            ti.dispatched_with = Some(serde_json::json!({ "type": "k8s", "namespace": "data" }));
            (TaskState::Pending, ti)
        })
        .collect();
    store.commit_batch(run, writes).await.unwrap();
    let run_state = RunState::of_tasks([state]);
    store.set_run_state(run, run_state).await.unwrap();
}

fn ids(items: &Value, key: &str) -> Vec<String> {
    items
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i[key].as_str().unwrap().to_owned())
        .collect()
}

fn assert_problem(res: &Response, status: StatusCode) {
    assert_eq!(res.status, status, "{}", res.text);
    assert_eq!(
        res.headers[header::CONTENT_TYPE],
        "application/problem+json",
        "{}",
        res.text
    );
    assert_eq!(res.body["status"], status.as_u16());
    assert!(res.body["title"].is_string(), "{}", res.text);
}

// --- Authentication ---

#[tokio::test]
async fn health_and_docs_need_no_token() {
    let api = Api::new();
    for uri in ["/api/v1/health", "/api/v1/openapi.json", "/api/v1/docs"] {
        let res = api
            .send(Request::get(uri).body(Body::empty()).unwrap())
            .await;
        assert_eq!(res.status, StatusCode::OK, "{uri}");
    }
    let health = api
        .send(Request::get("/api/v1/health").body(Body::empty()).unwrap())
        .await;
    assert_eq!(health.body, json!({ "status": "ok" }));
}

#[tokio::test]
async fn everything_else_needs_the_token() {
    let api = Api::seeded().await;
    let anonymous = api
        .send(Request::get("/api/v1/dags").body(Body::empty()).unwrap())
        .await;
    assert_problem(&anonymous, StatusCode::UNAUTHORIZED);
    let wrong = api
        .send(
            Request::get("/api/v1/dags")
                .header(header::AUTHORIZATION, "Bearer nope")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
    assert_problem(&wrong, StatusCode::UNAUTHORIZED);
    assert_eq!(api.get("/api/v1/dags").await.status, StatusCode::OK);
}

async fn login(api: &Api, token: &str) -> Response {
    api.send(
        Request::post("/api/v1/auth/session")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(json!({ "token": token }).to_string()))
            .unwrap(),
    )
    .await
}

/// The `name=value` part of a Set-Cookie header.
fn cookie_of(res: &Response) -> String {
    let set = res.headers[header::SET_COOKIE].to_str().unwrap();
    set.split(';').next().unwrap().to_owned()
}

#[tokio::test]
async fn logging_in_exchanges_the_token_for_a_session_cookie() {
    let api = Api::seeded().await;
    assert_problem(&login(&api, "wrong").await, StatusCode::UNAUTHORIZED);

    let res = login(&api, TOKEN).await;
    assert_eq!(res.status, StatusCode::NO_CONTENT, "{}", res.text);
    let set = res.headers[header::SET_COOKIE].to_str().unwrap();
    for attr in ["HttpOnly", "SameSite=Strict", "Secure", "Path=/"] {
        assert!(set.contains(attr), "{set}");
    }
    assert!(!set.contains(TOKEN), "the token itself is never sent back");

    let cookie = cookie_of(&res);
    let with_cookie = |cookie: String| {
        Request::get("/api/v1/dags")
            .header(header::COOKIE, cookie)
            .body(Body::empty())
            .unwrap()
    };
    assert_eq!(
        api.send(with_cookie(cookie.clone())).await.status,
        StatusCode::OK
    );

    // A tampered session is rejected.
    let (name, value) = cookie.split_once('=').unwrap();
    let mut forged = value.to_owned();
    let last = forged.pop().unwrap();
    forged.push(if last == 'A' { 'B' } else { 'A' });
    assert_problem(
        &api.send(with_cookie(format!("{name}={forged}"))).await,
        StatusCode::UNAUTHORIZED,
    );

    // Logging out clears the cookie.
    let res = api
        .send(
            Request::delete("/api/v1/auth/session")
                .header(header::COOKIE, cookie.clone())
                .body(Body::empty())
                .unwrap(),
        )
        .await;
    assert_eq!(res.status, StatusCode::OK, "{}", res.text);
    assert_eq!(res.text, r#"{"redirect":null}"#);
    assert!(
        res.headers[header::SET_COOKIE]
            .to_str()
            .unwrap()
            .contains("Max-Age=0")
    );
}

#[tokio::test]
async fn sessions_from_another_token_are_rejected() {
    // Rotating the token invalidates every session made with the old one.
    let old = Api::new();
    let cookie = cookie_of(&login(&old, TOKEN).await);
    let rotated = Api::with(ApiConfig::new(Auth::Token("rotated".into())));
    let res = rotated
        .send(
            Request::get("/api/v1/dags")
                .header(header::COOKIE, cookie)
                .body(Body::empty())
                .unwrap(),
        )
        .await;
    assert_problem(&res, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn cookie_authenticated_writes_must_come_from_the_same_origin() {
    let api = Api::new();
    let cookie = cookie_of(&login(&api, TOKEN).await);
    let logout = |origin: &str| {
        Request::delete("/api/v1/auth/session")
            .header(header::HOST, "sewers.example")
            .header(header::ORIGIN, origin)
            .header(header::COOKIE, cookie.clone())
            .body(Body::empty())
            .unwrap()
    };
    assert_problem(
        &api.send(logout("https://evil.example")).await,
        StatusCode::FORBIDDEN,
    );
    assert_eq!(
        api.send(logout("https://sewers.example")).await.status,
        StatusCode::OK
    );
}

#[tokio::test]
async fn auth_can_be_disabled() {
    let api = Api::with(ApiConfig::new(Auth::Disabled));
    let res = api
        .send(Request::get("/api/v1/dags").body(Body::empty()).unwrap())
        .await;
    assert_eq!(res.status, StatusCode::OK, "{}", res.text);
}

// --- DAGs ---

#[tokio::test]
async fn lists_dags_with_their_latest_run() {
    let api = Api::seeded().await;
    let body = api.get_ok("/api/v1/dags").await;
    let dags = &body["dags"];
    assert_eq!(ids(dags, "name"), ["adhoc", "etl"]);
    let etl = &dags[1];
    assert_eq!(etl["description"], "Nightly load");
    assert_eq!(etl["schedule"], "0 3 * * *");
    assert_eq!(etl["timezone"], "UTC");
    assert_eq!(etl["paused"], false);
    assert_eq!(etl["max_active_runs"], 2);
    assert_eq!(etl["task_count"], 4);
    assert_eq!(etl["registered_by"], "sched-1");
    assert!(etl["next_fire"].is_string(), "{etl}");
    assert_eq!(etl["latest_run"]["run_id"], "r3");
    assert_eq!(etl["latest_run"]["state"], "running");
    assert!(dags[0]["latest_run"].is_null());
    assert!(dags[0]["schedule"].is_null());
    assert!(dags[0]["timezone"].is_null());
}

#[tokio::test]
async fn shows_a_dag_and_its_graph() {
    let api = Api::seeded().await;
    let etl = api.get_ok("/api/v1/dags/etl").await;
    assert_eq!(etl["name"], "etl");
    assert_eq!(etl["max_active_tasks"], 16);
    let tasks = &etl["tasks"];
    // Execution order.
    assert_eq!(tasks[0]["id"], "extract");
    assert_eq!(tasks[3]["id"], "report");
    let load = tasks
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["id"] == "load")
        .unwrap();
    assert_eq!(load["depends_on"], json!(["extract"]));
    assert_eq!(load["trigger_rule"], "all_done");
    assert_eq!(load["runner"], "empty");

    let graph = api.get_ok("/api/v1/dags/etl/graph").await;
    assert_eq!(graph["nodes"].as_array().unwrap().len(), 4);
    let mut edges: Vec<(String, String)> = graph["edges"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| {
            (
                e["from"].as_str().unwrap().to_owned(),
                e["to"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    edges.sort();
    assert_eq!(
        edges,
        [
            ("clean".into(), "report".into()),
            ("extract".into(), "clean".into()),
            ("extract".into(), "load".into()),
            ("load".into(), "report".into()),
        ]
    );

    assert_problem(&api.get("/api/v1/dags/nope").await, StatusCode::NOT_FOUND);
    assert_problem(
        &api.get("/api/v1/dags/nope/graph").await,
        StatusCode::NOT_FOUND,
    );
}

// --- Runs ---

#[tokio::test]
async fn lists_runs_newest_first_in_pages() {
    let api = Api::seeded().await;
    let first = api.get_ok("/api/v1/dags/etl/runs?limit=2").await;
    assert_eq!(ids(&first["runs"], "run_id"), ["r3", "r2"]);
    let cursor = first["next"].as_str().unwrap();
    let second = api
        .get_ok(&format!("/api/v1/dags/etl/runs?limit=2&cursor={cursor}"))
        .await;
    assert_eq!(ids(&second["runs"], "run_id"), ["r1"]);
    assert!(second["next"].is_null());

    let r2 = &first["runs"][1];
    assert_eq!(r2["dag"], "etl");
    assert_eq!(r2["state"], "failed");
    assert_eq!(r2["partition"], "eu");
    assert_eq!(r2["trigger"], "manual");
    for field in ["logical_time", "created_at", "started_at", "ended_at"] {
        assert!(r2[field].is_string(), "{field}: {r2}");
    }

    assert_problem(
        &api.get("/api/v1/dags/etl/runs?cursor=garbage").await,
        StatusCode::BAD_REQUEST,
    );
    assert_problem(
        &api.get("/api/v1/dags/nope/runs").await,
        StatusCode::NOT_FOUND,
    );
}

#[tokio::test]
async fn filters_runs() {
    let api = Api::seeded().await;
    async fn runs(api: &Api, q: &str) -> Vec<String> {
        ids(
            &api.get_ok(&format!("/api/v1/runs?{q}")).await["runs"],
            "run_id",
        )
    }
    assert_eq!(runs(&api, "").await, ["r3", "r2", "r1"]);
    assert_eq!(runs(&api, "state=failed,success").await, ["r2", "r1"]);
    assert_eq!(runs(&api, "partition=eu").await, ["r2"]);
    assert_eq!(runs(&api, "dag=adhoc").await, Vec::<String>::new());
    assert_problem(
        &api.get("/api/v1/runs?state=sleeping").await,
        StatusCode::BAD_REQUEST,
    );
}

#[tokio::test]
async fn caps_page_sizes() {
    let api = Api::seeded().await;
    // Oversized limits are clamped rather than refused.
    let body = api.get_ok("/api/v1/runs?limit=100000").await;
    assert_eq!(body["runs"].as_array().unwrap().len(), 3);
}

#[tokio::test]
async fn shows_the_tokens_a_runs_attempts_were_issued() {
    let api = Api::seeded().await;
    let at = |s: &str| -> chrono::DateTime<chrono::Utc> { s.parse().unwrap() };
    let token = |jti: &str, task: &str, aud: &str, when: &str| sewers_core::IssuedToken {
        jti: jti.into(),
        run_id: "r2".into(),
        task_id: task.into(),
        try_number: 1,
        attempt: "sewers-0123456789abcdef".into(),
        subject: format!("dag:etl:task:{task}"),
        audience: aud.into(),
        kid: "k1".into(),
        issued_at: at(when),
        expires_at: at(when) + chrono::Duration::minutes(15),
    };
    api.store
        .record_issued_tokens(&[
            token("j2", "extract", "vault", "2026-09-24T10:07:30Z"),
            token("j1", "extract", "sts.amazonaws.com", "2026-09-24T10:00:00Z"),
            token("j3", "report", "sts.amazonaws.com", "2026-09-24T10:00:00Z"),
        ])
        .await
        .unwrap();
    let all = api.get_ok("/api/v1/runs/r2/tokens").await;
    let jtis: Vec<&str> = all["tokens"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["jti"].as_str().unwrap())
        .collect();
    assert_eq!(jtis, ["j1", "j3", "j2"], "oldest first");
    let first = &all["tokens"][0];
    assert_eq!(first["task_id"], "extract");
    assert_eq!(first["audience"], "sts.amazonaws.com");
    assert_eq!(first["subject"], "dag:etl:task:extract");
    assert_eq!(first["kid"], "k1");
    assert_eq!(first["issued_at"], "2026-09-24T10:00:00Z");
    assert_eq!(first["expires_at"], "2026-09-24T10:15:00Z");
    assert!(first.get("run_id").is_none(), "the path says which run");
    let extract = api.get_ok("/api/v1/runs/r2/tokens?task=extract").await;
    assert_eq!(extract["tokens"].as_array().unwrap().len(), 2);
    assert!(
        api.get_ok("/api/v1/runs/r1/tokens").await["tokens"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert_problem(
        &api.get("/api/v1/runs/nope/tokens").await,
        StatusCode::NOT_FOUND,
    );
}

#[tokio::test]
async fn shows_a_run_and_its_tasks() {
    let api = Api::seeded().await;
    let run = api.get_ok("/api/v1/runs/r2").await;
    assert_eq!(run["run_id"], "r2");
    assert_eq!(run["state"], "failed");

    let tasks = api.get_ok("/api/v1/runs/r3/tasks").await;
    let tasks = &tasks["tasks"];
    // Execution order, like the DAG view.
    assert_eq!(tasks[0]["task_id"], "extract");
    assert_eq!(tasks[0]["state"], "running");
    assert_eq!(tasks[0]["try_number"], 1);
    assert_eq!(tasks[3]["task_id"], "report");
    assert_eq!(tasks[3]["state"], "pending");

    let failed = api.get_ok("/api/v1/runs/r2/tasks").await;
    assert_eq!(failed["tasks"][0]["last_error"], "boom");
    assert_eq!(failed["tasks"][0]["failure"], "external");
    // Where the latest attempt ran, as recorded when it started.
    assert_eq!(
        failed["tasks"][0]["dispatched_with"],
        serde_json::json!({ "type": "k8s", "namespace": "data" })
    );
    assert_eq!(tasks[3]["dispatched_with"], Value::Null, "not started yet");
    // Runs can be found by the kind of their tasks' failures.
    let by_kind = api.get_ok("/api/v1/runs?failure=external").await;
    let ids: Vec<&str> = by_kind["runs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["run_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["r2"]);
    assert!(
        api.get_ok("/api/v1/runs?failure=user").await["runs"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        api.get("/api/v1/runs?failure=sideways").await.status,
        StatusCode::BAD_REQUEST
    );

    assert_problem(&api.get("/api/v1/runs/nope").await, StatusCode::NOT_FOUND);
    assert_problem(
        &api.get("/api/v1/runs/nope/tasks").await,
        StatusCode::NOT_FOUND,
    );
}

#[tokio::test]
async fn grid_shows_recent_runs_by_task() {
    let api = Api::seeded().await;
    let grid = api.get_ok("/api/v1/dags/etl/grid?limit=2").await;
    let tasks: Vec<_> = grid["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t.as_str().unwrap())
        .collect();
    assert_eq!(tasks[0], "extract");
    assert_eq!(tasks.len(), 4);
    let runs = &grid["runs"];
    assert_eq!(runs.as_array().unwrap().len(), 2);
    assert_eq!(runs[0]["run"]["run_id"], "r3");
    assert_eq!(runs[0]["tasks"]["extract"]["state"], "running");
    assert_eq!(runs[0]["tasks"]["report"]["state"], "pending");
    assert_eq!(runs[1]["tasks"]["clean"]["state"], "failed");
    assert_eq!(runs[1]["tasks"]["clean"]["try_number"], 1);
}

#[tokio::test]
async fn grid_cells_say_when_their_task_ran() {
    let api = Api::seeded().await;
    let t0 = chrono::DateTime::parse_from_rfc3339("2026-09-29T12:00:00Z")
        .unwrap()
        .to_utc();
    let mut clean = TaskInstance::new("clean");
    clean.state = TaskState::Success;
    clean.try_number = 1;
    clean.started_at = Some(t0);
    clean.ended_at = Some(t0 + chrono::TimeDelta::seconds(42));
    api.store
        .commit_batch("r3", vec![(TaskState::Pending, clean)])
        .await
        .unwrap();
    let grid = api.get_ok("/api/v1/dags/etl/grid?limit=1").await;
    let cell = &grid["runs"][0]["tasks"]["clean"];
    assert_eq!(cell["started_at"], "2026-09-29T12:00:00Z");
    assert_eq!(cell["ended_at"], "2026-09-29T12:00:42Z");
    // Not started: neither.
    let pending = &grid["runs"][0]["tasks"]["report"];
    assert!(
        pending.get("started_at").is_none_or(|v| v.is_null()),
        "{pending}"
    );
}

// --- OpenAPI ---

#[tokio::test]
async fn serves_its_openapi_spec_and_docs() {
    let api = Api::new();
    let spec = api
        .send(
            Request::get("/api/v1/openapi.json")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .body;
    assert_eq!(spec["info"]["title"], "sewers");
    let paths = spec["paths"].as_object().unwrap();
    for path in [
        "/api/v1/health",
        "/api/v1/auth/session",
        "/api/v1/dags",
        "/api/v1/dags/{dag}",
        "/api/v1/dags/{dag}/graph",
        "/api/v1/dags/{dag}/grid",
        "/api/v1/dags/{dag}/runs",
        "/api/v1/runs",
        "/api/v1/runs/{run}",
        "/api/v1/runs/{run}/tasks",
    ] {
        assert!(paths.contains_key(path), "{path} missing from the spec");
    }
    // Both ways of authenticating are declared.
    let schemes = spec["components"]["securitySchemes"].as_object().unwrap();
    assert!(schemes.contains_key("token") && schemes.contains_key("session"));

    let docs = api
        .send(Request::get("/api/v1/docs").body(Body::empty()).unwrap())
        .await;
    assert!(
        docs.headers[header::CONTENT_TYPE]
            .to_str()
            .unwrap()
            .starts_with("text/html")
    );
}

/// The committed spec (what clients are generated from) matches the code.
/// Regenerate with `cargo run -p sewers-api --example openapi > crates/sewers-api/openapi.json`.
#[test]
fn committed_spec_is_up_to_date() {
    let committed = include_str!("../openapi.json");
    let current = sewers_api::openapi_json();
    assert!(
        committed.trim() == current.trim(),
        "crates/sewers-api/openapi.json is stale; regenerate it with \
         `cargo run -p sewers-api --example openapi > crates/sewers-api/openapi.json`"
    );
}

#[tokio::test]
async fn unknown_routes_are_problems_too() {
    let api = Api::new();
    assert_problem(&api.get("/api/v1/nope").await, StatusCode::NOT_FOUND);
    let res = api
        .send(
            Request::builder()
                .method(Method::PUT)
                .uri("/api/v1/dags")
                .header(header::AUTHORIZATION, format!("Bearer {TOKEN}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
    assert_eq!(res.status, StatusCode::METHOD_NOT_ALLOWED);
}

#[tokio::test]
async fn tasks_waiting_to_retry_say_when() {
    let api = Api::new();
    let spec = dag(
        "name: flaky\ntasks:\n  - { id: t, retries: 2, retry_delay_secs: 90, run: { type: empty } }\n  - { id: u, run: { type: empty } }\n",
    );
    api.store.register_dag(&spec, "s").await.unwrap();
    api.store.create_run("f1", &spec).await.unwrap();
    let ended = chrono::DateTime::parse_from_rfc3339("2026-09-26T10:00:00Z")
        .unwrap()
        .to_utc();
    let mut t = TaskInstance::new("t");
    t.state = TaskState::UpForRetry;
    t.try_number = 1;
    t.ended_at = Some(ended);
    api.store
        .commit_batch("f1", vec![(TaskState::Pending, t)])
        .await
        .unwrap();
    let tasks = api.get_ok("/api/v1/runs/f1/tasks").await;
    assert_eq!(tasks["tasks"][0]["retry_at"], "2026-09-26T10:01:30Z");
    assert_eq!(tasks["tasks"][1]["retry_at"], Value::Null);
}
