//! Handlers. Every path is spelled out in full so the OpenAPI spec and the
//! router agree by construction (`utoipa_axum::routes!` uses the same
//! attribute for both).

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use chrono::Utc;
use serde::Deserialize;
use sewers_core::{Dag, RunCursor, RunQuery};
use utoipa::IntoParams;

use crate::auth::{Action, Principal, Resource, SESSION_TTL, SharedAuth};
use crate::dto::{
    Asset, AssetList, DagDetail, DagList, DagSummary, Graph, Grid, GridCell, GridRun, Health,
    Login, Materialization, NewMaterialization, Run, RunList, RunState, TaskRun, TaskRunList,
};
use crate::error::{ApiError, ApiResult, Problem};
use crate::store::DynStore;

/// Shared by every handler.
#[derive(Clone)]
pub(crate) struct AppState {
    pub store: Arc<dyn DynStore>,
    pub auth: SharedAuth,
    pub logs: Option<Arc<dyn sewers_core::LogStore>>,
}

impl AppState {
    pub(crate) fn authorize(
        &self,
        principal: &Principal,
        action: Action,
        resource: Resource,
    ) -> ApiResult<()> {
        if self.auth.authorizer.allows(principal, action, &resource) {
            Ok(())
        } else {
            Err(ApiError::new(StatusCode::FORBIDDEN, "not allowed"))
        }
    }

    /// The registered DAG `name` with its current definition.
    async fn dag(&self, name: &str) -> ApiResult<(sewers_core::DagRecord, Dag)> {
        let record = self
            .store
            .get_dag(name)
            .await?
            .ok_or_else(|| ApiError::not_found(format!("DAG `{name}` is not registered")))?;
        let dag = self.snapshot(&record.dag_hash).await?;
        Ok((record, dag))
    }

    async fn snapshot(&self, hash: &str) -> ApiResult<Dag> {
        let spec = self.store.dag_snapshot(hash).await?.ok_or_else(|| {
            ApiError::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("DAG snapshot {hash} is missing"),
            )
        })?;
        Dag::from_spec(spec).map_err(|e| {
            ApiError::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("stored DAG snapshot {hash} is invalid: {e}"),
            )
        })
    }
}

pub(crate) const DEFAULT_LIMIT: usize = 50;
pub(crate) const MAX_LIMIT: usize = 500;

fn encode_cursor(c: &RunCursor) -> String {
    let raw = format!("{}|{}", c.created_at.to_rfc3339(), c.run_id);
    URL_SAFE_NO_PAD.encode(raw)
}

fn decode_cursor(s: &str) -> ApiResult<RunCursor> {
    let invalid = || ApiError::bad_request("invalid cursor");
    let raw = URL_SAFE_NO_PAD.decode(s).map_err(|_| invalid())?;
    let raw = String::from_utf8(raw).map_err(|_| invalid())?;
    let (at, run_id) = raw.split_once('|').ok_or_else(invalid)?;
    Ok(RunCursor {
        created_at: at.parse().map_err(|_| invalid())?,
        run_id: run_id.to_owned(),
    })
}

fn parse_states(states: Option<&str>) -> ApiResult<Vec<sewers_core::RunState>> {
    let Some(states) = states.filter(|s| !s.is_empty()) else {
        return Ok(Vec::new());
    };
    states
        .split(',')
        .map(|s| {
            serde_json::from_value::<RunState>(serde_json::Value::String(s.trim().to_owned()))
                .map(Into::into)
                .map_err(|_| ApiError::bad_request(format!("unknown run state `{s}`")))
        })
        .collect()
}

/// Filters and paging for run listings.
#[derive(Debug, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub(crate) struct RunsParams {
    /// Only runs of this DAG.
    dag: Option<String>,
    /// Comma-separated run states, e.g. `running,queued`.
    state: Option<String>,
    partition: Option<String>,
    /// From the previous page's `next`.
    cursor: Option<String>,
    /// Page size (default 50, at most 500).
    limit: Option<usize>,
}

/// Paging and filters for a DAG's runs (the DAG comes from the path).
#[derive(Debug, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub(crate) struct DagRunsParams {
    /// Comma-separated run states, e.g. `running,queued`.
    state: Option<String>,
    partition: Option<String>,
    /// From the previous page's `next`.
    cursor: Option<String>,
    /// Page size (default 50, at most 500).
    limit: Option<usize>,
}

#[derive(Debug, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub(crate) struct GridParams {
    /// How many recent runs (default 25, at most 500).
    limit: Option<usize>,
}

async fn list(state: &AppState, params: RunsParams) -> ApiResult<RunList> {
    let query = RunQuery {
        dag: params.dag,
        states: parse_states(params.state.as_deref())?,
        partition: params.partition,
        after: params.cursor.as_deref().map(decode_cursor).transpose()?,
        limit: params.limit.unwrap_or(DEFAULT_LIMIT).min(MAX_LIMIT),
    };
    let page = state.store.query_runs(query).await?;
    Ok(RunList {
        next: page.next.as_ref().map(encode_cursor),
        runs: page.runs.into_iter().map(Run::from).collect(),
    })
}

/// Liveness: the API answers and can reach the store.
#[utoipa::path(get, path = "/api/v1/health", tag = "meta", security(()),
    responses((status = OK, body = Health), (status = INTERNAL_SERVER_ERROR, body = Problem)))]
pub(crate) async fn health(State(state): State<AppState>) -> ApiResult<Json<Health>> {
    state.store.change_head().await?;
    Ok(Json(Health {
        status: "ok".into(),
    }))
}

/// Exchanges the API token for a session cookie (for browsers).
#[utoipa::path(post, path = "/api/v1/auth/session", tag = "auth", security(()),
    request_body = Login,
    responses(
        (status = NO_CONTENT, description = "Logged in; the session cookie is set",
            headers(("Set-Cookie" = String))),
        (status = UNAUTHORIZED, body = Problem)))]
pub(crate) async fn login(
    State(state): State<AppState>,
    Json(login): Json<Login>,
) -> ApiResult<Response> {
    if !state.auth.token_matches(&login.token) {
        return Err(ApiError::new(StatusCode::UNAUTHORIZED, "wrong token"));
    }
    let value = state.auth.session_value(Utc::now() + SESSION_TTL);
    let cookie = state.auth.set_cookie(&value, SESSION_TTL.num_seconds());
    Ok((StatusCode::NO_CONTENT, [(header::SET_COOKIE, cookie)]).into_response())
}

/// Clears the session cookie.
#[utoipa::path(delete, path = "/api/v1/auth/session", tag = "auth",
    responses((status = NO_CONTENT, description = "Logged out"),
        (status = UNAUTHORIZED, body = Problem)))]
pub(crate) async fn logout(State(state): State<AppState>) -> Response {
    let cookie = state.auth.set_cookie("", 0);
    (StatusCode::NO_CONTENT, [(header::SET_COOKIE, cookie)]).into_response()
}

/// Registered DAGs, by name, with each one's latest run.
#[utoipa::path(get, path = "/api/v1/dags", tag = "dags",
    responses((status = OK, body = DagList), (status = UNAUTHORIZED, body = Problem)))]
pub(crate) async fn list_dags(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
) -> ApiResult<Json<DagList>> {
    state.authorize(&principal, Action::Read, Resource::All)?;
    let mut dags = Vec::new();
    for record in state.store.list_dags().await? {
        let dag = state.snapshot(&record.dag_hash).await?;
        let latest = state
            .store
            .query_runs(RunQuery {
                dag: Some(record.name.clone()),
                limit: 1,
                ..RunQuery::default()
            })
            .await?
            .runs
            .pop()
            .map(Run::from);
        dags.push(DagSummary::new(record, &dag, latest));
    }
    Ok(Json(DagList { dags }))
}

/// A DAG's current definition and settings.
#[utoipa::path(get, path = "/api/v1/dags/{dag}", tag = "dags",
    params(("dag" = String, Path, description = "DAG name")),
    responses((status = OK, body = DagDetail), (status = NOT_FOUND, body = Problem)))]
pub(crate) async fn get_dag(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Path(name): Path<String>,
) -> ApiResult<Json<DagDetail>> {
    state.authorize(&principal, Action::Read, Resource::Dag(name.clone()))?;
    let (record, dag) = state.dag(&name).await?;
    Ok(Json(DagDetail::new(record, &dag)))
}

/// A DAG's tasks and dependencies.
#[utoipa::path(get, path = "/api/v1/dags/{dag}/graph", tag = "dags",
    params(("dag" = String, Path, description = "DAG name")),
    responses((status = OK, body = Graph), (status = NOT_FOUND, body = Problem)))]
pub(crate) async fn get_graph(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Path(name): Path<String>,
) -> ApiResult<Json<Graph>> {
    state.authorize(&principal, Action::Read, Resource::Dag(name.clone()))?;
    let (_, dag) = state.dag(&name).await?;
    Ok(Json(Graph::of(&dag)))
}

/// Recent runs of a DAG by task, in one response.
#[utoipa::path(get, path = "/api/v1/dags/{dag}/grid", tag = "dags",
    params(("dag" = String, Path, description = "DAG name"), GridParams),
    responses((status = OK, body = Grid), (status = NOT_FOUND, body = Problem)))]
pub(crate) async fn get_grid(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Path(name): Path<String>,
    Query(params): Query<GridParams>,
) -> ApiResult<Json<Grid>> {
    state.authorize(&principal, Action::Read, Resource::Dag(name.clone()))?;
    let (_, dag) = state.dag(&name).await?;
    let runs = state
        .store
        .query_runs(RunQuery {
            dag: Some(name),
            limit: params.limit.unwrap_or(25).min(MAX_LIMIT),
            ..RunQuery::default()
        })
        .await?
        .runs;
    let ids: Vec<String> = runs.iter().map(|r| r.run_id.clone()).collect();
    let mut instances = state.store.task_instances_for(&ids).await?;
    let runs = runs
        .into_iter()
        .map(|run| {
            let tasks: BTreeMap<String, GridCell> = instances
                .remove(&run.run_id)
                .unwrap_or_default()
                .into_iter()
                .map(|(id, ti)| {
                    let cell = GridCell {
                        state: ti.state.into(),
                        try_number: ti.try_number,
                    };
                    (id, cell)
                })
                .collect();
            GridRun {
                run: run.into(),
                tasks,
            }
        })
        .collect();
    Ok(Json(Grid {
        tasks: dag.topological_order().map(str::to_owned).collect(),
        runs,
    }))
}

/// A DAG's runs, newest first.
#[utoipa::path(get, path = "/api/v1/dags/{dag}/runs", tag = "runs",
    params(("dag" = String, Path, description = "DAG name"), DagRunsParams),
    responses((status = OK, body = RunList), (status = BAD_REQUEST, body = Problem),
        (status = NOT_FOUND, body = Problem)))]
pub(crate) async fn list_dag_runs(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Path(name): Path<String>,
    Query(params): Query<DagRunsParams>,
) -> ApiResult<Json<RunList>> {
    state.authorize(&principal, Action::Read, Resource::Dag(name.clone()))?;
    state.dag(&name).await?;
    let params = RunsParams {
        dag: Some(name),
        state: params.state,
        partition: params.partition,
        cursor: params.cursor,
        limit: params.limit,
    };
    Ok(Json(list(&state, params).await?))
}

/// Runs of every DAG, newest first.
#[utoipa::path(get, path = "/api/v1/runs", tag = "runs", params(RunsParams),
    responses((status = OK, body = RunList), (status = BAD_REQUEST, body = Problem)))]
pub(crate) async fn list_runs(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Query(params): Query<RunsParams>,
) -> ApiResult<Json<RunList>> {
    let resource = params.dag.clone().map_or(Resource::All, Resource::Dag);
    state.authorize(&principal, Action::Read, resource)?;
    Ok(Json(list(&state, params).await?))
}

async fn find_run(state: &AppState, run_id: &str) -> ApiResult<sewers_core::RunRecord> {
    state
        .store
        .get_run(run_id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("run `{run_id}` not found")))
}

/// One run.
#[utoipa::path(get, path = "/api/v1/runs/{run}", tag = "runs",
    params(("run" = String, Path, description = "Run id")),
    responses((status = OK, body = Run), (status = NOT_FOUND, body = Problem)))]
pub(crate) async fn get_run(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Path(run_id): Path<String>,
) -> ApiResult<Json<Run>> {
    let run = find_run(&state, &run_id).await?;
    state.authorize(
        &principal,
        Action::Read,
        Resource::Dag(run.dag_name.clone()),
    )?;
    Ok(Json(run.into()))
}

/// A run's task instances, in execution order.
#[utoipa::path(get, path = "/api/v1/runs/{run}/tasks", tag = "runs",
    params(("run" = String, Path, description = "Run id")),
    responses((status = OK, body = TaskRunList), (status = NOT_FOUND, body = Problem)))]
pub(crate) async fn get_run_tasks(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Path(run_id): Path<String>,
) -> ApiResult<Json<TaskRunList>> {
    let run = find_run(&state, &run_id).await?;
    state.authorize(
        &principal,
        Action::Read,
        Resource::Dag(run.dag_name.clone()),
    )?;
    let dag = state.snapshot(&run.dag_hash).await?;
    let mut instances = state.store.task_instances(&run_id).await?;
    let tasks = dag
        .topological_order()
        .filter_map(|id| instances.remove(id))
        .map(TaskRun::from)
        .collect();
    Ok(Json(TaskRunList { tasks }))
}

/// Every known asset: DAG outputs and assets written outside sewers.
#[utoipa::path(get, path = "/api/v1/assets", tag = "assets",
    responses((status = OK, body = AssetList)))]
pub(crate) async fn list_assets(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
) -> ApiResult<Json<AssetList>> {
    state.authorize(&principal, Action::Read, Resource::All)?;
    let assets = state.store.list_assets().await?;
    Ok(Json(AssetList {
        assets: assets.into_iter().map(Asset::from).collect(),
    }))
}

/// Report that a system outside sewers wrote (a partition of) an external
/// asset. Asset-scheduled DAGs that read it are triggered as usual.
#[utoipa::path(post, path = "/api/v1/assets/{key}/materializations", tag = "assets",
    params(("key" = String, Path, description = "Asset key, percent-encoded (`lake%2Ffx`)")),
    request_body = NewMaterialization,
    responses(
        (status = CREATED, body = Materialization),
        (status = BAD_REQUEST, body = Problem, description = "The partition doesn't fit the asset"),
        (status = NOT_FOUND, body = Problem, description = "No such asset"),
        (status = CONFLICT, body = Problem, description = "A DAG writes this asset"),
    ))]
pub(crate) async fn report_materialization(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Path(key): Path<String>,
    Json(body): Json<NewMaterialization>,
) -> ApiResult<(StatusCode, Json<Materialization>)> {
    state.authorize(
        &principal,
        Action::Materialize,
        Resource::Asset(key.clone()),
    )?;
    let asset = state
        .store
        .assets(std::slice::from_ref(&key))
        .await?
        .pop()
        .ok_or_else(|| ApiError::not_found(format!("asset `{key}` is not known")))?;
    if let Some(dag) = asset.producer {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            format!("asset `{key}` is written by DAG `{dag}`, which records its materializations"),
        ));
    }
    match (&asset.partitions, &body.partition) {
        (Some(def), Some(p)) => {
            let partitions = sewers_core::Partitions::new(def)
                .map_err(|e| ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
            partitions
                .partition(p)
                .map_err(|e| ApiError::bad_request(e.to_string()))?;
        }
        (Some(_), None) => {
            return Err(ApiError::bad_request(format!(
                "asset `{key}` is partitioned: say which partition was written"
            )));
        }
        (None, Some(_)) => {
            return Err(ApiError::bad_request(format!(
                "asset `{key}` is not partitioned"
            )));
        }
        (None, None) => {}
    }
    let by = body.by.as_deref().unwrap_or("api");
    let m = state
        .store
        .record_external_materialization(&key, body.partition.as_deref(), by)
        .await?;
    Ok((StatusCode::CREATED, Json(m.into())))
}
