//! Write endpoints: pausing, triggering, backfilling, cancelling, clearing
//! and marking; and the asset pages' reads.

use std::path::Path;

use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use sewers_api::{ApiConfig, Auth};
use sewers_core::{
    Dag, DagSpec, MemoryStore, MetadataStore, NewMaterialization, NewRun, RunCommand, RunState,
    RunTrigger, RunnerRegistry, TaskInstance, TaskState,
};
use tower::ServiceExt;

const TOKEN: &str = "t0ken";

fn dag(yaml: &str) -> DagSpec {
    Dag::from_yaml_str(yaml, Path::new("/"), &RunnerRegistry::new())
        .unwrap()
        .spec()
        .clone()
}

/// `etl`: a -> b, unpartitioned.
fn etl() -> DagSpec {
    dag(
        "name: etl\ntasks:\n  - { id: a, run: { type: empty } }\n  - { id: b, depends_on: [a], run: { type: empty } }\n",
    )
}

/// `orders`: daily, `load` writes `lake/orders`.
fn orders() -> DagSpec {
    dag(
        "name: orders\npartitions: { daily: { start: 2026-01-01 } }\nmax_active_runs: 2\ntasks:\n  - { id: load, outputs: [lake/orders], run: { type: empty } }\n",
    )
}

/// `revenue`: daily, triggered by `lake/orders`.
fn revenue() -> DagSpec {
    dag(
        "name: revenue\npartitions: { daily: { start: 2026-01-01 } }\nschedule: { assets: [lake/orders] }\ntasks:\n  - { id: compute, outputs: [marts/revenue], run: { type: empty } }\n",
    )
}

/// `report`: takes params.
fn report() -> DagSpec {
    dag(
        "name: report\nparams:\n  days: { default: 7, description: How far back }\n  mode: { default: incremental, allowed: [incremental, full] }\n  table: {}\ntasks:\n  - { id: a, run: { type: empty } }\n",
    )
}

struct Api {
    app: Router,
    store: MemoryStore,
}

impl Api {
    async fn new() -> Self {
        let store = MemoryStore::new();
        for spec in [etl(), orders(), revenue(), report()] {
            store.register_dag(&spec, "sched").await.unwrap();
        }
        Self {
            app: sewers_api::router(store.clone(), ApiConfig::new(Auth::Token(TOKEN.into()))),
            store,
        }
    }

    async fn call(&self, method: Method, uri: &str, body: Option<Value>) -> (StatusCode, Value) {
        let mut req = Request::builder()
            .method(method)
            .uri(uri)
            .header(header::AUTHORIZATION, format!("Bearer {TOKEN}"));
        let body = match body {
            Some(b) => {
                req = req.header(header::CONTENT_TYPE, "application/json");
                Body::from(b.to_string())
            }
            None => Body::empty(),
        };
        let res = self
            .app
            .clone()
            .oneshot(req.body(body).unwrap())
            .await
            .unwrap();
        let status = res.status();
        let bytes = res.into_body().collect().await.unwrap().to_bytes();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    async fn post(&self, uri: &str, body: Value) -> (StatusCode, Value) {
        self.call(Method::POST, uri, Some(body)).await
    }

    async fn get(&self, uri: &str) -> Value {
        let (status, body) = self.call(Method::GET, uri, None).await;
        assert_eq!(status, StatusCode::OK, "{uri}: {body}");
        body
    }

    /// A finished run of `etl`: `a` succeeded, `b` failed.
    async fn finished_run(&self, run_id: &str) {
        self.store.create_run(run_id, &etl()).await.unwrap();
        let mut a = TaskInstance::new("a");
        a.state = TaskState::Success;
        a.try_number = 1;
        let mut b = TaskInstance::new("b");
        b.state = TaskState::Failed;
        b.try_number = 1;
        self.store
            .commit_batch(
                run_id,
                vec![(TaskState::Pending, a), (TaskState::Pending, b)],
            )
            .await
            .unwrap();
        self.store
            .set_run_state(run_id, RunState::Failed)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn pauses_and_unpauses_dags() {
    let api = Api::new().await;
    let (status, body) = api
        .call(
            Method::PATCH,
            "/api/v1/dags/etl",
            Some(json!({ "paused": true })),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["paused"], true);
    assert!(api.store.get_dag("etl").await.unwrap().unwrap().paused);
    let (_, body) = api
        .call(
            Method::PATCH,
            "/api/v1/dags/etl",
            Some(json!({ "paused": false })),
        )
        .await;
    assert_eq!(body["paused"], false);
    let (status, _) = api
        .call(
            Method::PATCH,
            "/api/v1/dags/nope",
            Some(json!({ "paused": true })),
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn dag_details_describe_partitions_and_assets() {
    let api = Api::new().await;
    let body = api.get("/api/v1/dags/revenue").await;
    assert_eq!(body["partitions"], "daily from 2026-01-01");
    assert_eq!(body["inputs"], json!(["lake/orders"]));
    assert_eq!(body["tasks"][0]["outputs"], json!(["marts/revenue"]));
    let body = api.get("/api/v1/dags/etl").await;
    assert_eq!(body["partitions"], Value::Null);
    assert_eq!(body["inputs"], json!([]));
}

#[tokio::test]
async fn runs_are_triggered_with_params() {
    let api = Api::new().await;
    let detail = api.get("/api/v1/dags/report").await;
    assert_eq!(
        detail["params"],
        json!([
            { "name": "days", "default": "7", "description": "How far back", "allowed": [] },
            { "name": "mode", "default": "incremental", "description": null, "allowed": ["incremental", "full"] },
            { "name": "table", "default": null, "description": null, "allowed": [] },
        ])
    );

    let (status, body) = api
        .post(
            "/api/v1/dags/report/runs",
            json!({ "params": { "table": "orders", "mode": "full" } }),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let want = json!({ "days": "7", "mode": "full", "table": "orders" });
    assert_eq!(body["params"], want);
    let run = api
        .get(&format!(
            "/api/v1/runs/{}",
            body["run_id"].as_str().unwrap()
        ))
        .await;
    assert_eq!(run["params"], want, "{run}");

    for params in [
        json!({}),
        json!({ "table": "t", "mode": "partial" }),
        json!({ "table": "t", "dayz": "1" }),
    ] {
        let (status, problem) = api
            .post("/api/v1/dags/report/runs", json!({ "params": params }))
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{params}: {problem}");
    }
    let (status, problem) = api
        .post(
            "/api/v1/dags/orders/backfills",
            json!({ "from": "2026-09-01", "to": "2026-09-02", "params": { "x": "1" } }),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{problem}");
    assert!(
        problem["detail"].as_str().unwrap().contains("`x`"),
        "{problem}"
    );
}

#[tokio::test]
async fn triggers_queued_runs() {
    let api = Api::new().await;
    let (status, body) = api.post("/api/v1/dags/etl/runs", json!({})).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["state"], "queued");
    assert_eq!(body["trigger"], "manual");
    let run = api
        .store
        .get_run(body["run_id"].as_str().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run.state, RunState::Queued);

    let (status, body) = api
        .post(
            "/api/v1/dags/orders/runs",
            json!({ "partition": "2026-09-23" }),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["partition"], "2026-09-23");
    assert_eq!(body["logical_time"], "2026-09-23T00:00:00Z");

    for (uri, body, want) in [
        (
            "/api/v1/dags/orders/runs",
            json!({}),
            StatusCode::BAD_REQUEST,
        ),
        (
            "/api/v1/dags/orders/runs",
            json!({ "partition": "someday" }),
            StatusCode::BAD_REQUEST,
        ),
        (
            "/api/v1/dags/etl/runs",
            json!({ "partition": "2026-09-23" }),
            StatusCode::BAD_REQUEST,
        ),
        ("/api/v1/dags/nope/runs", json!({}), StatusCode::NOT_FOUND),
    ] {
        let (status, problem) = api.post(uri, body.clone()).await;
        assert_eq!(status, want, "{uri} {body}: {problem}");
    }
}

#[tokio::test]
async fn backfills_queue_a_run_per_partition() {
    let api = Api::new().await;
    // One partition is already materialized.
    api.store
        .create_run_with(NewRun::new("done", &orders()).partition("2026-09-02"))
        .await
        .unwrap();
    let mut load = TaskInstance::new("load");
    load.state = TaskState::Success;
    load.try_number = 1;
    api.store
        .commit_tasks(
            "done",
            None,
            vec![(TaskState::Pending, load)],
            vec![NewMaterialization {
                task_id: "load".into(),
                asset: "lake/orders".into(),
            }],
        )
        .await
        .unwrap();
    api.store
        .set_run_state("done", RunState::Success)
        .await
        .unwrap();

    let (status, body) = api
        .post(
            "/api/v1/dags/orders/backfills",
            json!({ "from": "2026-09-01", "to": "2026-09-03", "missing_only": true }),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["queued"].as_array().unwrap().len(), 2);
    assert_eq!(
        body["skipped"],
        json!([{ "partition": "2026-09-02", "reason": "materialized", "run_id": null }])
    );
    let id = body["id"].as_str().unwrap();
    let run = api
        .store
        .get_run(body["queued"][0].as_str().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run.trigger, RunTrigger::Backfill { id: id.into() });

    // Again: those two are queued now.
    let (_, body) = api
        .post(
            "/api/v1/dags/orders/backfills",
            json!({ "from": "2026-09-01", "to": "2026-09-01" }),
        )
        .await;
    assert_eq!(body["skipped"][0]["reason"], "active");

    let (status, _) = api
        .post(
            "/api/v1/dags/etl/backfills",
            json!({ "from": "2026-09-01", "to": "2026-09-01" }),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = api
        .post(
            "/api/v1/dags/orders/backfills",
            json!({ "from": "2026-09-01" }),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn backfills_are_recorded_with_their_progress() {
    let api = Api::new().await;
    let (status, body) = api
        .post(
            "/api/v1/dags/orders/backfills",
            json!({ "from": "2026-09-01", "to": "2026-09-03" }),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let id = body["id"].as_str().unwrap().to_owned();
    assert_eq!(body["dag"], "orders");
    assert_eq!(
        (&body["from"], &body["to"]),
        (&json!("2026-09-01"), &json!("2026-09-03"))
    );
    assert_eq!(body["by"], "admin");
    assert!(body["created_at"].is_string(), "{body}");
    assert_eq!(
        body["progress"],
        json!({ "queued": 3, "running": 0, "success": 0, "failed": 0 })
    );
    let runs: Vec<String> = body["queued"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r.as_str().unwrap().to_owned())
        .collect();
    api.store.start_queued_runs("orders").await.unwrap(); // two start (max 2)
    api.store
        .set_run_state(&runs[0], RunState::Success)
        .await
        .unwrap();

    let detail = api.get(&format!("/api/v1/backfills/{id}")).await;
    assert_eq!(detail["backfill"]["id"], id);
    assert_eq!(
        detail["backfill"]["progress"],
        json!({ "queued": 1, "running": 1, "success": 1, "failed": 0 })
    );
    // Its runs, in partition order.
    let listed: Vec<&str> = detail["runs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["run_id"].as_str().unwrap())
        .collect();
    assert_eq!(listed, runs);

    // A DAG's backfills, newest first.
    let (_, second) = api
        .post(
            "/api/v1/dags/orders/backfills",
            json!({ "from": "2026-09-04", "to": "2026-09-04", "params": {} }),
        )
        .await;
    let list = api.get("/api/v1/dags/orders/backfills").await;
    let ids: Vec<&str> = list["backfills"]
        .as_array()
        .unwrap()
        .iter()
        .map(|b| b["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, [second["id"].as_str().unwrap(), id.as_str()]);
    // Runs can be filtered by backfill too.
    let page = api
        .get(&format!("/api/v1/dags/orders/runs?backfill={id}"))
        .await;
    assert_eq!(page["runs"].as_array().unwrap().len(), 3);

    let (status, _) = api.call(Method::GET, "/api/v1/backfills/nope", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn cancelling_a_backfill_cancels_its_unfinished_runs() {
    let api = Api::new().await;
    let (_, body) = api
        .post(
            "/api/v1/dags/orders/backfills",
            json!({ "from": "2026-09-01", "to": "2026-09-03" }),
        )
        .await;
    let id = body["id"].as_str().unwrap();
    let first = body["queued"][0].as_str().unwrap();
    api.store
        .set_run_state(first, RunState::Success)
        .await
        .unwrap();

    let (status, body) = api
        .post(&format!("/api/v1/backfills/{id}/cancel"), json!({}))
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let cancelled = body["cancelled"].as_array().unwrap();
    assert_eq!(cancelled.len(), 2);
    for run in cancelled {
        let commands = api
            .store
            .pending_commands(run.as_str().unwrap())
            .await
            .unwrap();
        assert_eq!(commands[0].command, RunCommand::Cancel);
    }
    assert!(api.store.pending_commands(first).await.unwrap().is_empty());
    let (status, _) = api.post("/api/v1/backfills/nope/cancel", json!({})).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn cancels_active_runs_by_command() {
    let api = Api::new().await;
    api.store.create_run("r1", &etl()).await.unwrap();
    let (status, body) = api.post("/api/v1/runs/r1/cancel", json!({})).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let commands = api.store.pending_commands("r1").await.unwrap();
    assert_eq!(commands.len(), 1);
    assert_eq!(commands[0].command, RunCommand::Cancel);
    assert_eq!(commands[0].by, "api");

    api.finished_run("r2").await;
    let (status, _) = api.post("/api/v1/runs/r2/cancel", json!({})).await;
    assert_eq!(status, StatusCode::CONFLICT);
    let (status, _) = api.post("/api/v1/runs/nope/cancel", json!({})).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn clears_tasks_of_finished_runs() {
    let api = Api::new().await;
    api.finished_run("r1").await;
    // Clearing `a` with its downstream resets both.
    let (status, body) = api
        .post(
            "/api/v1/runs/r1/tasks/a/clear",
            json!({ "downstream": true }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["state"], "queued");
    let tis = api.store.task_instances("r1").await.unwrap();
    assert_eq!(tis["a"].state, TaskState::Pending);
    assert_eq!(tis["b"].state, TaskState::Pending);
    // Attempt numbers keep growing.
    assert_eq!(tis["b"].try_number, 1);

    api.finished_run("r2").await;
    let (_, _) = api
        .post(
            "/api/v1/runs/r2/tasks/b/clear",
            json!({ "downstream": false }),
        )
        .await;
    let tis = api.store.task_instances("r2").await.unwrap();
    assert_eq!(tis["a"].state, TaskState::Success);
    assert_eq!(tis["b"].state, TaskState::Pending);

    // While it runs, the scheduler driving it is told to.
    api.store.create_run("r3", &etl()).await.unwrap();
    let (status, body) = api
        .post(
            "/api/v1/runs/r3/tasks/a/clear",
            json!({ "downstream": true }),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["run_id"], "r3");
    let commands = api.store.pending_commands("r3").await.unwrap();
    assert_eq!(
        commands[0].command,
        RunCommand::Clear {
            tasks: vec!["a".into(), "b".into()]
        }
    );
    // Not for unknown tasks.
    let (status, _) = api
        .post(
            "/api/v1/runs/r1/tasks/zzz/clear",
            json!({ "downstream": false }),
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn marks_tasks_of_finished_runs() {
    let api = Api::new().await;
    api.finished_run("r1").await;
    let (status, body) = api
        .post(
            "/api/v1/runs/r1/tasks/b/mark",
            json!({ "state": "success" }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["state"], "success");
    assert_eq!(
        api.store.task_instances("r1").await.unwrap()["b"].state,
        TaskState::Success
    );
    let (status, _) = api
        .post(
            "/api/v1/runs/r1/tasks/b/mark",
            json!({ "state": "running" }),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    // While it runs, the scheduler driving it is told to.
    api.store.create_run("r2", &etl()).await.unwrap();
    let (status, body) = api
        .post("/api/v1/runs/r2/tasks/b/mark", json!({ "state": "failed" }))
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["run_id"], "r2");
    let commands = api.store.pending_commands("r2").await.unwrap();
    assert_eq!(
        commands[0].command,
        RunCommand::Mark {
            tasks: vec!["b".into()],
            state: TaskState::Failed
        }
    );
    let (status, _) = api
        .post(
            "/api/v1/runs/r2/tasks/zzz/mark",
            json!({ "state": "failed" }),
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn describes_an_asset_and_its_partitions() {
    let api = Api::new().await;
    for (run, key) in [("o1", "2026-09-01"), ("o3", "2026-09-03")] {
        api.store
            .create_run_with(NewRun::new(run, &orders()).partition(key))
            .await
            .unwrap();
        let mut load = TaskInstance::new("load");
        load.state = TaskState::Success;
        load.try_number = 1;
        api.store
            .commit_tasks(
                run,
                None,
                vec![(TaskState::Pending, load)],
                vec![NewMaterialization {
                    task_id: "load".into(),
                    asset: "lake/orders".into(),
                }],
            )
            .await
            .unwrap();
    }
    let body = api.get("/api/v1/assets/lake%2Forders").await;
    assert_eq!(body["key"], "lake/orders");
    assert_eq!(body["producer"], "orders");
    assert_eq!(body["consumers"], json!(["revenue"]));
    assert_eq!(body["latest"]["run_id"], "o3");

    let body = api
        .get("/api/v1/assets/lake%2Forders/partitions?from=2026-09-01&to=2026-09-03")
        .await;
    let statuses: Vec<(String, String)> = body["partitions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| {
            (
                p["key"].as_str().unwrap().to_owned(),
                p["status"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    assert_eq!(
        statuses,
        [
            ("2026-09-01".to_owned(), "materialized".to_owned()),
            ("2026-09-02".to_owned(), "missing".to_owned()),
            ("2026-09-03".to_owned(), "materialized".to_owned()),
        ]
    );
    // Millennia of days are refused, before they're listed.
    let started = std::time::Instant::now();
    let (status, body) = api
        .call(
            Method::GET,
            "/api/v1/assets/lake%2Forders/partitions?from=2026-09-01&to=9999-12-31",
            None,
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(started.elapsed() < std::time::Duration::from_secs(2));
    // Without a range: the most recent partitions, up to the current one.
    let body = api.get("/api/v1/assets/lake%2Forders/partitions").await;
    let parts = body["partitions"].as_array().unwrap();
    assert_eq!(parts.len(), 30);
    assert_eq!(
        parts.last().unwrap()["key"],
        chrono::Utc::now().format("%Y-%m-%d").to_string()
    );

    let body = api
        .get("/api/v1/assets/lake%2Forders/materializations?limit=1")
        .await;
    assert_eq!(body["materializations"].as_array().unwrap().len(), 1);
    assert_eq!(body["materializations"][0]["run_id"], "o3");
    let next = body["next"].as_str().unwrap();
    let body = api
        .get(&format!(
            "/api/v1/assets/lake%2Forders/materializations?limit=1&cursor={next}"
        ))
        .await;
    assert_eq!(body["materializations"][0]["run_id"], "o1");

    let (status, _) = api.call(Method::GET, "/api/v1/assets/nope", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}
