//! Pushing DAG definitions, their versions, and going back to one.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use sewers_api::{ApiConfig, Auth};
use sewers_core::runner::{parse_config, resolve_path, to_config};
use sewers_core::{
    ConfigError, MemoryStore, MetadataStore, PolicyRule, RunConfig, RunFuture, RunnerRegistry,
    TaskContext, TaskOutcome, TaskRunner, User,
};
use tower::ServiceExt;

const ROOT: &str = "root-token";
const DAG_ROOT: &str = "/srv/dags";

/// `type: copy`: a runner with a path setting, `file`.
struct Copy;

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct CopyConfig {
    file: PathBuf,
}

impl TaskRunner for Copy {
    fn kind(&self) -> &str {
        "copy"
    }

    fn prepare(&self, config: &mut RunConfig, base_dir: &Path) -> Result<(), ConfigError> {
        let mut c: CopyConfig = parse_config(config)?;
        resolve_path(&mut c.file, base_dir);
        *config = to_config(&c);
        Ok(())
    }

    fn run<'a>(&'a self, _: &'a RunConfig, _: &'a TaskContext) -> RunFuture<'a> {
        Box::pin(std::future::ready(TaskOutcome::Success))
    }
}

fn runners() -> Arc<RunnerRegistry> {
    let mut r = RunnerRegistry::new();
    r.register(Copy);
    Arc::new(r)
}

fn etl(tasks: Value) -> Value {
    json!({ "name": "etl", "tasks": tasks })
}

fn one_task() -> Value {
    etl(json!([{ "id": "a", "run": { "type": "empty" } }]))
}

fn two_tasks() -> Value {
    etl(json!([
        { "id": "a", "run": { "type": "empty" } },
        { "id": "b", "depends_on": ["a"], "run": { "type": "empty" } },
    ]))
}

struct Api {
    app: Router,
    store: MemoryStore,
}

impl Api {
    /// Users `alice` (operator), `bob` (viewer) and `carol` (may push
    /// `team_*`), whose tokens are their names.
    async fn new() -> Self {
        Self::with(ApiConfig::new(Auth::Token(ROOT.into())).with_dags(runners(), DAG_ROOT)).await
    }

    async fn with(config: ApiConfig) -> Self {
        let store = MemoryStore::new();
        for name in ["alice", "bob", "carol"] {
            store
                .create_user(&User {
                    name: name.into(),
                    token_hash: sewers_core::token_hash(name),
                    created_at: chrono::Utc::now(),
                })
                .await
                .unwrap();
        }
        for (ptype, values) in [
            ("g", vec!["alice", "operator"]),
            ("g", vec!["bob", "viewer"]),
            ("g", vec!["carol", "viewer"]),
            ("p", vec!["carol", "dag/team_*", "push"]),
        ] {
            let rule = PolicyRule {
                ptype: ptype.into(),
                values: values.into_iter().map(String::from).collect(),
            };
            store.add_policy_rule(&rule).await.unwrap();
        }
        Self {
            app: sewers_api::router(store.clone(), config),
            store,
        }
    }

    async fn call(
        &self,
        token: &str,
        method: Method,
        uri: &str,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let mut req = Request::builder()
            .method(method)
            .uri(uri)
            .header(header::AUTHORIZATION, format!("Bearer {token}"));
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

    async fn push(&self, token: &str, name: &str, dag: Value) -> (StatusCode, Value) {
        self.call(
            token,
            Method::PUT,
            &format!("/api/v1/dags/{name}"),
            Some(dag),
        )
        .await
    }

    async fn versions(&self, name: &str) -> Vec<Value> {
        let (status, body) = self
            .call(
                ROOT,
                Method::GET,
                &format!("/api/v1/dags/{name}/versions"),
                None,
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        body["versions"].as_array().unwrap().clone()
    }
}

#[tokio::test]
async fn pushing_registers_a_dag_and_its_versions() {
    let api = Api::new().await;
    let (status, body) = api.push(ROOT, "etl", one_task()).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["changed"], true);
    assert_eq!(body["dag"]["name"], "etl");
    let first = body["dag"]["dag_hash"].as_str().unwrap().to_owned();
    let record = api.store.get_dag("etl").await.unwrap().unwrap();
    assert_eq!(record.dag_hash, first);
    assert_eq!(record.registered_by, "admin");

    // The same definition again changes nothing.
    let (status, body) = api.push(ROOT, "etl", one_task()).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["changed"], false);
    assert_eq!(api.versions("etl").await.len(), 1);

    // A new one becomes current.
    let (status, body) = api.push(ROOT, "etl", two_tasks()).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["changed"], true);
    assert_eq!(body["dag"]["tasks"].as_array().unwrap().len(), 2);
    let versions = api.versions("etl").await;
    assert_eq!(versions.len(), 2);
    assert_eq!(versions[0]["dag_hash"], body["dag"]["dag_hash"]);
    assert_eq!(versions[0]["current"], true);
    assert_eq!(versions[1]["dag_hash"], first.as_str());
    assert_eq!(versions[1]["current"], false);
    assert_eq!(versions[1]["registered_by"], "admin");
    assert_eq!(versions[1]["task_count"], 1);
}

#[tokio::test]
async fn pushed_dags_are_checked_like_files() {
    let api = Api::new().await;
    for (name, dag, needle) in [
        ("other", one_task(), "`etl`"),
        ("etl", json!({ "name": "etl", "taks": [] }), "taks"),
        (
            "etl",
            etl(json!([{ "id": "a", "run": { "type": "nope" } }])),
            "nope",
        ),
        (
            "etl",
            etl(json!([{ "id": "a", "run": { "type": "copy", "fiel": "x" } }])),
            "fiel",
        ),
        (
            "etl",
            etl(json!([{ "id": "a", "depends_on": ["a"], "run": { "type": "empty" } }])),
            "cycle",
        ),
    ] {
        let (status, body) = api.push(ROOT, name, dag.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{dag}: {body}");
        let detail = body["detail"].as_str().unwrap();
        assert!(detail.contains(needle), "{dag}: {detail}");
    }
    assert!(api.store.list_dags().await.unwrap().is_empty());
}

#[tokio::test]
async fn relative_paths_are_resolved_against_the_dag_root() {
    let api = Api::new().await;
    let dag = etl(json!([
        { "id": "rel", "run": { "type": "copy", "file": "data/in.csv" } },
        { "id": "abs", "run": { "type": "copy", "file": "/data/in.csv" } },
    ]));
    let (status, body) = api.push(ROOT, "etl", dag).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let hash = body["dag"]["dag_hash"].as_str().unwrap();
    let (status, body) = api
        .call(
            ROOT,
            Method::GET,
            &format!("/api/v1/dags/etl/versions/{hash}"),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["dag_hash"], hash);
    let tasks = &body["definition"]["tasks"];
    assert_eq!(tasks[0]["run"]["file"], format!("{DAG_ROOT}/data/in.csv"));
    assert_eq!(tasks[1]["run"]["file"], "/data/in.csv");
}

#[tokio::test]
async fn an_asset_cant_claim_another_assets_location() {
    let api = Api::new().await;
    let writes = |name: &str, key: &str, location: &str| json!({ "name": name, "tasks": [{ "id": "t", "outputs": [{ "key": key, "location": location }], "run": { "type": "empty" } }] });
    let (status, body) = api
        .push(
            ROOT,
            "orders",
            writes("orders", "lake/orders", "s3://lake/orders/"),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let (status, body) = api
        .push(
            ROOT,
            "daily",
            writes("daily", "lake/daily", "s3://lake/orders/daily/"),
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    let detail = body["detail"].as_str().unwrap();
    assert!(
        detail.contains("lake/daily") && detail.contains("lake/orders"),
        "{detail}"
    );
}

#[tokio::test]
async fn a_dag_must_name_pools_and_inputs_that_exist() {
    let api = Api::new().await;
    let pooled = json!({ "name": "p", "tasks": [{ "id": "t", "pool": "warehouse", "run": { "type": "empty" } }] });
    let (status, body) = api.push(ROOT, "p", pooled).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        body["detail"].as_str().unwrap().contains("warehouse"),
        "{body}"
    );
    let waiting = json!({ "name": "w", "schedule": { "assets": ["lake/x"] }, "tasks": [{ "id": "t", "run": { "type": "empty" } }] });
    let (status, body) = api.push(ROOT, "w", waiting.clone()).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        body["detail"].as_str().unwrap().contains("lake/x"),
        "{body}"
    );
    let writes = json!({ "name": "x", "tasks": [{ "id": "t", "outputs": ["lake/x"], "run": { "type": "empty" } }] });
    assert_eq!(api.push(ROOT, "x", writes).await.0, StatusCode::CREATED);
    assert_eq!(api.push(ROOT, "w", waiting).await.0, StatusCode::CREATED);
}

#[tokio::test]
async fn an_asset_has_one_producer() {
    let api = Api::new().await;
    let writes = |name: &str| json!({ "name": name, "tasks": [{ "id": "t", "outputs": ["lake/x"], "run": { "type": "empty" } }] });
    let (status, _) = api.push(ROOT, "a", writes("a")).await;
    assert_eq!(status, StatusCode::CREATED);
    let (status, body) = api.push(ROOT, "b", writes("b")).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        body["detail"].as_str().unwrap().contains("lake/x"),
        "{body}"
    );
}

#[tokio::test]
async fn going_back_to_an_earlier_version() {
    let api = Api::new().await;
    let (_, v1) = api.push(ROOT, "etl", one_task()).await;
    let v1 = v1["dag"]["dag_hash"].as_str().unwrap().to_owned();
    api.push(ROOT, "etl", two_tasks()).await;

    let (status, body) = api
        .call(
            ROOT,
            Method::POST,
            &format!("/api/v1/dags/etl/versions/{v1}/activate"),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["changed"], true);
    assert_eq!(body["dag"]["dag_hash"], v1.as_str());
    assert_eq!(
        api.store.get_dag("etl").await.unwrap().unwrap().dag_hash,
        v1
    );
    let versions = api.versions("etl").await;
    assert_eq!(versions.len(), 3);
    assert_eq!(versions[0]["dag_hash"], v1.as_str());

    // Only this DAG's versions.
    api.push(
        ROOT,
        "other",
        json!({ "name": "other", "tasks": [{ "id": "o", "run": { "type": "empty" } }] }),
    )
    .await;
    let other = api.store.get_dag("other").await.unwrap().unwrap().dag_hash;
    for hash in [other.as_str(), "0000"] {
        for (method, suffix) in [(Method::POST, "/activate"), (Method::GET, "")] {
            let (status, body) = api
                .call(
                    ROOT,
                    method,
                    &format!("/api/v1/dags/etl/versions/{hash}{suffix}"),
                    None,
                )
                .await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{hash}{suffix}: {body}");
        }
    }
}

#[tokio::test]
async fn pushing_needs_its_own_permission() {
    let api = Api::new().await;
    api.push(ROOT, "etl", one_task()).await;
    let v1 = api.store.get_dag("etl").await.unwrap().unwrap().dag_hash;
    // Operators run DAGs; they don't change them.
    let (status, _) = api.push("alice", "etl", two_tasks()).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = api
        .call(
            "alice",
            Method::POST,
            &format!("/api/v1/dags/etl/versions/{v1}/activate"),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    // Viewers read versions.
    let (status, _) = api
        .call("bob", Method::GET, "/api/v1/dags/etl/versions", None)
        .await;
    assert_eq!(status, StatusCode::OK);
    // Push can be granted per DAG.
    let team = json!({ "name": "team_x", "tasks": [{ "id": "t", "run": { "type": "empty" } }] });
    let (status, body) = api.push("carol", "team_x", team).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(
        api.store
            .get_dag("team_x")
            .await
            .unwrap()
            .unwrap()
            .registered_by,
        "carol"
    );
    assert!(
        body["dag"]["allowed"]
            .as_array()
            .unwrap()
            .contains(&json!("push"))
    );
    let (status, _) = api.push("carol", "etl", two_tasks()).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn an_api_without_runners_cannot_check_pushed_dags() {
    let api = Api::with(ApiConfig::new(Auth::Token(ROOT.into()))).await;
    let (status, body) = api.push(ROOT, "etl", one_task()).await;
    assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "{body}");
}

#[tokio::test]
async fn purging_deletes_an_archived_dags_history() {
    let api = Api::new().await;
    api.push(ROOT, "etl", one_task()).await;
    let spec = api.store.get_dag("etl").await.unwrap().unwrap();
    let spec = api
        .store
        .dag_snapshot(&spec.dag_hash)
        .await
        .unwrap()
        .unwrap();
    api.store.create_run("r1", &spec).await.unwrap();
    api.store
        .set_run_state("r1", sewers_core::RunState::Success)
        .await
        .unwrap();

    // Only archived DAGs, and only by admins, which a DAG's page can tell.
    let allowed = |body: &Value| {
        body["allowed"]
            .as_array()
            .unwrap()
            .contains(&json!("purge"))
    };
    let (_, body) = api.call(ROOT, Method::GET, "/api/v1/dags/etl", None).await;
    assert!(allowed(&body), "{body}");
    let (_, body) = api
        .call("alice", Method::GET, "/api/v1/dags/etl", None)
        .await;
    assert!(!allowed(&body), "{body}");
    let (status, body) = api
        .call(ROOT, Method::POST, "/api/v1/dags/etl/purge", None)
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        body["detail"].as_str().unwrap().contains("archive"),
        "{body}"
    );
    api.call(ROOT, Method::DELETE, "/api/v1/dags/etl", None)
        .await;
    let (status, _) = api
        .call("alice", Method::POST, "/api/v1/dags/etl/purge", None)
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    let (status, body) = api
        .call(ROOT, Method::POST, "/api/v1/dags/etl/purge", None)
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        json!({ "dag": "etl", "runs": 1, "versions": 1, "backfills": 0,
                "materializations": 0, "assets": [] })
    );
    let (status, _) = api.call(ROOT, Method::GET, "/api/v1/dags/etl", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = api.call(ROOT, Method::GET, "/api/v1/runs/r1", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = api
        .call(ROOT, Method::POST, "/api/v1/dags/etl/purge", None)
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn archiving_takes_a_dag_out_of_service_until_restored() {
    let api = Api::new().await;
    api.push(ROOT, "etl", one_task()).await;
    api.push(
        ROOT,
        "other",
        json!({ "name": "other", "tasks": [{ "id": "o", "run": { "type": "empty" } }] }),
    )
    .await;
    let names = |body: &Value| -> Vec<String> {
        body["dags"]
            .as_array()
            .unwrap()
            .iter()
            .map(|d| d["name"].as_str().unwrap().to_owned())
            .collect()
    };

    // Changing what runs needs push.
    let (status, _) = api
        .call("alice", Method::DELETE, "/api/v1/dags/etl", None)
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, body) = api
        .call(ROOT, Method::DELETE, "/api/v1/dags/etl", None)
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["archived"], true);
    assert!(api.store.get_dag("etl").await.unwrap().unwrap().archived);

    let (_, list) = api.call(ROOT, Method::GET, "/api/v1/dags", None).await;
    assert_eq!(names(&list), ["other"]);
    let (_, list) = api
        .call(ROOT, Method::GET, "/api/v1/dags?archived=true", None)
        .await;
    assert_eq!(names(&list), ["etl", "other"]);
    assert_eq!(list["dags"][0]["archived"], true);
    // Its page, runs and versions stay readable.
    let (status, body) = api.call(ROOT, Method::GET, "/api/v1/dags/etl", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["archived"], true);
    assert_eq!(api.versions("etl").await.len(), 1);

    let (status, _) = api
        .call(
            "alice",
            Method::PATCH,
            "/api/v1/dags/etl",
            Some(json!({ "archived": false })),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, body) = api
        .call(
            ROOT,
            Method::PATCH,
            "/api/v1/dags/etl",
            Some(json!({ "archived": false })),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["archived"], false);
    let (_, list) = api.call(ROOT, Method::GET, "/api/v1/dags", None).await;
    assert_eq!(names(&list), ["etl", "other"]);

    // Pushing brings an archived DAG back too.
    api.call(ROOT, Method::DELETE, "/api/v1/dags/etl", None)
        .await;
    let (_, body) = api.push(ROOT, "etl", one_task()).await;
    assert_eq!(body["dag"]["archived"], false);

    let (status, _) = api
        .call(ROOT, Method::DELETE, "/api/v1/dags/nope", None)
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn a_version_shows_what_it_changed() {
    let api = Api::new().await;
    let (_, v1) = api.push(ROOT, "etl", one_task()).await;
    let v1 = v1["dag"]["dag_hash"].as_str().unwrap().to_owned();
    let (_, v2) = api.push(ROOT, "etl", two_tasks()).await;
    let v2 = v2["dag"]["dag_hash"].as_str().unwrap().to_owned();
    let get = |path: String| {
        let api = &api;
        async move { api.call(ROOT, Method::GET, &path, None).await }
    };

    // Against the version before it, by default.
    let (status, d) = get(format!("/api/v1/dags/etl/versions/{v2}/diff")).await;
    assert_eq!(status, StatusCode::OK, "{d}");
    assert_eq!(d["from"], v1.as_str());
    assert_eq!(d["to"], v2.as_str());
    assert_eq!(d["tasks_added"], json!(["b"]));
    assert_eq!(d["tasks_removed"], json!([]));

    // The first version has nothing before it.
    let (_, d) = get(format!("/api/v1/dags/etl/versions/{v1}/diff")).await;
    assert_eq!(d["from"], Value::Null);
    assert_eq!(d["tasks_added"], json!(["a"]));

    // Or against any other.
    let (_, d) = get(format!("/api/v1/dags/etl/versions/{v1}/diff?against={v2}")).await;
    assert_eq!(d["tasks_removed"], json!(["b"]));

    // A version that was current again later still compares with what
    // came before it the last time.
    api.call(
        ROOT,
        Method::POST,
        &format!("/api/v1/dags/etl/versions/{v1}/activate"),
        None,
    )
    .await;
    let (_, d) = get(format!("/api/v1/dags/etl/versions/{v1}/diff")).await;
    assert_eq!(d["from"], v2.as_str());
    assert_eq!(d["tasks_removed"], json!(["b"]));

    for path in [
        "/api/v1/dags/etl/versions/0000/diff".to_owned(),
        format!("/api/v1/dags/etl/versions/{v1}/diff?against=0000"),
    ] {
        assert_eq!(get(path.clone()).await.0, StatusCode::NOT_FOUND, "{path}");
    }
}

#[tokio::test]
async fn pushing_a_dag_that_writes_an_asset_needs_rights_on_the_asset() {
    let api = Api::new().await;
    let writes = |asset: &str| json!({ "name": "team_x", "tasks": [{ "id": "t", "outputs": [asset], "run": { "type": "empty" } }] });
    // Carol may push `team_*`, but the DAG would write finance's asset,
    // and trigger whatever waits on it.
    let (status, body) = api.push("carol", "team_x", writes("finance/revenue")).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(
        body["detail"].as_str().unwrap().contains("finance/revenue"),
        "{body}"
    );
    assert!(api.store.get_dag("team_x").await.unwrap().is_none());
    // Given the right to write her team's assets, she may.
    api.store
        .add_policy_rule(&PolicyRule {
            ptype: "p".into(),
            values: vec![
                "carol".into(),
                "asset/lake/team_x/*".into(),
                "materialize".into(),
            ],
        })
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    let (status, body) = api.push("carol", "team_x", writes("lake/team_x/out")).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    // Going back to a version is a push too.
    let (status, _) = api
        .push("carol", "team_x", writes("lake/team_x/other"))
        .await;
    assert_eq!(status, StatusCode::OK);
    api.store
        .remove_policy_rule(&PolicyRule {
            ptype: "p".into(),
            values: vec![
                "carol".into(),
                "asset/lake/team_x/*".into(),
                "materialize".into(),
            ],
        })
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    let first = api.versions("team_x").await.last().unwrap()["dag_hash"]
        .as_str()
        .unwrap()
        .to_owned();
    let (status, _) = api
        .call(
            "carol",
            Method::POST,
            &format!("/api/v1/dags/team_x/versions/{first}/activate"),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

/// `type: slow`: a runner whose `prepare` takes its time (a plugin that
/// shells out, say), saying when it has started.
struct Slow(Arc<std::sync::atomic::AtomicBool>);

impl TaskRunner for Slow {
    fn kind(&self) -> &str {
        "slow"
    }

    fn prepare(&self, _: &mut RunConfig, _: &Path) -> Result<(), ConfigError> {
        self.0.store(true, std::sync::atomic::Ordering::SeqCst);
        std::thread::sleep(std::time::Duration::from_millis(1500));
        Ok(())
    }

    fn run<'a>(&'a self, _: &'a RunConfig, _: &'a TaskContext) -> RunFuture<'a> {
        Box::pin(std::future::ready(TaskOutcome::Success))
    }
}

#[tokio::test]
async fn a_slow_check_doesnt_hold_up_other_requests() {
    let started = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut r = RunnerRegistry::new();
    r.register(Slow(started.clone()));
    let api = Arc::new(
        Api::with(ApiConfig::new(Auth::Token(ROOT.into())).with_dags(Arc::new(r), DAG_ROOT)).await,
    );
    let begun = std::time::Instant::now();
    let push = tokio::spawn({
        let api = api.clone();
        async move {
            api.push(
                ROOT,
                "etl",
                etl(json!([{ "id": "a", "run": { "type": "slow" } }])),
            )
            .await
        }
    });
    while !started.load(std::sync::atomic::Ordering::SeqCst) {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    let (status, _) = api.call(ROOT, Method::GET, "/api/v1/dags", None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        begun.elapsed() < std::time::Duration::from_millis(1000),
        "{:?}",
        begun.elapsed()
    );
    let (status, body) = push.await.unwrap();
    assert_eq!(status, StatusCode::CREATED, "{body}");
}
