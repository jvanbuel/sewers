//! Handlers. Every path is spelled out in full so the OpenAPI spec and the
//! router agree by construction (`utoipa_axum::routes!` uses the same
//! attribute for both).

use std::collections::{BTreeMap, HashMap};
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
    Asset, AssetDetail, AssetList, Backfill, BackfillCancelled, BackfillDetail, BackfillList,
    ClearTask, CommandAccepted, DagDefinition, DagDetail, DagList, DagPatch, DagSummary,
    DagVersion, DagVersionList, Graph, Grid, GridCell, GridRun, Health, IssuedTokenList, Login,
    MarkTask, Materialization, MaterializationList, NewBackfill, NewMaterialization, NewRun,
    PartitionStatus, PartitionStatusList, Purged, PushedDag, Run, RunList, RunState, TaskRun,
    TaskRunList,
};
use crate::error::{ApiError, ApiResult, Problem};
use crate::store::DynStore;

/// Shared by every handler.
#[derive(Clone)]
pub(crate) struct AppState {
    pub store: Arc<dyn DynStore>,
    pub auth: SharedAuth,
    pub logs: Option<Arc<dyn sewers_core::LogStore>>,
    pub dags: Option<Arc<crate::DagChecks>>,
    #[cfg(feature = "sso")]
    pub sso: Option<Arc<crate::sso::Sso>>,
}

impl AppState {
    pub(crate) fn authorize(
        &self,
        principal: &Principal,
        action: Action,
        resource: Resource,
    ) -> ApiResult<()> {
        if self.auth.allows(principal, action, &resource) {
            Ok(())
        } else {
            Err(ApiError::new(StatusCode::FORBIDDEN, "not allowed"))
        }
    }

    /// The actions (other than admin) `principal` may perform on DAG `name`.
    pub(crate) fn allowed_on_dag(&self, principal: &Principal, name: &str) -> Vec<String> {
        let resource = Resource::Dag(name.to_owned());
        let mut allowed: Vec<String> = Action::ALL
            .into_iter()
            .filter(|a| *a != Action::Admin && self.auth.allows(principal, *a, &resource))
            .map(|a| a.name().to_owned())
            .collect();
        // Deleting a DAG's history is for admins.
        if self.auth.allows(principal, Action::Admin, &Resource::All) {
            allowed.push("purge".to_owned());
        }
        allowed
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

    /// Makes `spec` its DAG's current definition, registered by
    /// `principal`: `201` if the DAG is new, and whether it changed.
    async fn register(
        &self,
        principal: &Principal,
        spec: &sewers_core::DagSpec,
    ) -> ApiResult<(StatusCode, bool)> {
        // A DAG that writes an asset triggers whatever waits on it: pushing
        // one takes the right to write (materialize) each of its outputs.
        for asset in sewers_core::dag_outputs(spec) {
            if !self.auth.allows(
                principal,
                Action::Materialize,
                &Resource::Asset(asset.to_owned()),
            ) {
                return Err(ApiError::new(
                    StatusCode::FORBIDDEN,
                    format!("not allowed to write asset `{asset}` (needs `materialize` on it)"),
                ));
            }
        }
        let before = self.store.get_dag(&spec.name).await?;
        let after = self.store.register_dag(spec, principal.name()).await?;
        let status = match before {
            None => StatusCode::CREATED,
            Some(_) => StatusCode::OK,
        };
        let changed = before.is_none_or(|b| b.dag_hash != after.dag_hash);
        Ok((status, changed))
    }

    /// The definition `hash` of DAG `name`.
    async fn version(&self, name: &str, hash: &str) -> ApiResult<sewers_core::DagSpec> {
        let missing = || ApiError::not_found(format!("DAG `{name}` has no version {hash}"));
        let spec = self.store.dag_snapshot(hash).await?.ok_or_else(missing)?;
        if spec.name != name {
            return Err(missing());
        }
        Ok(spec)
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
    /// Only runs with a task whose last failure was of this kind.
    failure: Option<crate::dto::FailureKind>,
    /// Only the runs of this backfill.
    backfill: Option<String>,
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
    /// Only runs with a task whose last failure was of this kind.
    failure: Option<crate::dto::FailureKind>,
    /// Only the runs of this backfill.
    backfill: Option<String>,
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
        backfill: params.backfill,
        failure: params.failure.map(Into::into),
        after: params.cursor.as_deref().map(decode_cursor).transpose()?,
        limit: params.limit.unwrap_or(DEFAULT_LIMIT).min(MAX_LIMIT),
    };
    let page = state.store.query_runs(query).await?;
    Ok(RunList {
        next: page.next.as_ref().map(encode_cursor),
        runs: page.runs.into_iter().map(Run::from).collect(),
    })
}

/// Store pages read at most for one page of runs a caller may partly read
/// (a page can then be short, with `next` to continue).
const MAX_FILTERED_PAGES: usize = 10;

/// Like [`list`], keeping only runs of DAGs `principal` may read.
async fn list_readable(
    state: &AppState,
    principal: &Principal,
    params: RunsParams,
) -> ApiResult<RunList> {
    let limit = params.limit.unwrap_or(DEFAULT_LIMIT).min(MAX_LIMIT);
    let mut query = RunQuery {
        dag: None,
        states: parse_states(params.state.as_deref())?,
        partition: params.partition,
        backfill: params.backfill,
        failure: params.failure.map(Into::into),
        after: params.cursor.as_deref().map(decode_cursor).transpose()?,
        limit,
    };
    let mut runs = Vec::new();
    for _ in 0..MAX_FILTERED_PAGES {
        let page = state.store.query_runs(query.clone()).await?;
        let exhausted = page.next.is_none();
        for run in page.runs {
            query.after = Some(RunCursor {
                created_at: run.created_at,
                run_id: run.run_id.clone(),
            });
            if state.auth.allows(
                principal,
                Action::Read,
                &Resource::Dag(run.dag_name.clone()),
            ) {
                runs.push(Run::from(run));
                if runs.len() == limit {
                    break;
                }
            }
        }
        if exhausted && runs.len() < limit {
            return Ok(RunList { runs, next: None });
        }
        if runs.len() == limit {
            break;
        }
    }
    Ok(RunList {
        next: query.after.as_ref().map(encode_cursor),
        runs,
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
    let Some(principal) = state.auth.principal_for_token(&login.token).await? else {
        return Err(ApiError::new(StatusCode::UNAUTHORIZED, "wrong token"));
    };
    let value = state
        .auth
        .session_for_token(&principal, &login.token, Utc::now() + SESSION_TTL);
    let cookie = state.auth.set_cookie(&value, SESSION_TTL.num_seconds());
    Ok((StatusCode::NO_CONTENT, [(header::SET_COOKIE, cookie)]).into_response())
}

/// Clears the session cookie; for people whose provider says so, also
/// says where to sign out at the provider.
#[utoipa::path(delete, path = "/api/v1/auth/session", tag = "auth",
    responses((status = OK, body = crate::dto::Logout, description = "Logged out; the session cookie is cleared"),
        (status = UNAUTHORIZED, body = Problem)))]
pub(crate) async fn logout(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    headers: axum::http::HeaderMap,
) -> Response {
    let redirect = crate::sso::sign_out_url(&state, &principal, &headers).await;
    let secure = state.auth.secure_cookies;
    let mut res = Json(crate::dto::Logout { redirect }).into_response();
    for c in [
        state.auth.set_cookie("", 0),
        crate::sso::id_token_cookie(secure, "", 0),
    ] {
        if let Ok(v) = c.parse() {
            res.headers_mut().append(header::SET_COOKIE, v);
        }
    }
    res
}

#[derive(Debug, Deserialize, IntoParams)]
pub(crate) struct DagsQuery {
    /// Include archived DAGs.
    #[serde(default)]
    archived: bool,
}

/// Registered DAGs, by name, with each one's latest run. Archived ones only
/// with `archived=true`.
#[utoipa::path(get, path = "/api/v1/dags", tag = "dags",
    params(DagsQuery),
    responses((status = OK, body = DagList), (status = UNAUTHORIZED, body = Problem)))]
pub(crate) async fn list_dags(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Query(query): Query<DagsQuery>,
) -> ApiResult<Json<DagList>> {
    let mut dags = Vec::new();
    for record in state.store.list_dags().await? {
        if record.archived && !query.archived {
            continue;
        }
        let resource = Resource::Dag(record.name.clone());
        if !state.auth.allows(&principal, Action::Read, &resource) {
            continue;
        }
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
    let allowed = state.allowed_on_dag(&principal, &name);
    Ok(Json(DagDetail::new(record, &dag, allowed)))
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
                        started_at: ti.started_at,
                        ended_at: ti.ended_at,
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
        failure: params.failure,
        backfill: params.backfill,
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
    match &params.dag {
        Some(dag) => state.authorize(&principal, Action::Read, Resource::Dag(dag.clone()))?,
        None if !state.auth.allows(&principal, Action::Read, &Resource::All) => {
            return Ok(Json(list_readable(&state, &principal, params).await?));
        }
        None => {}
    }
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

/// Which tokens of a run to list.
#[derive(Debug, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub(crate) struct TokensParams {
    /// Only this task's.
    task: Option<String>,
}

/// The tokens sewers signed for a run's attempts (workload identity),
/// refreshes included, oldest first: who could act as its tasks, and when.
#[utoipa::path(get, path = "/api/v1/runs/{run}/tokens", tag = "runs",
    params(("run" = String, Path, description = "Run id"), TokensParams),
    responses((status = OK, body = IssuedTokenList), (status = NOT_FOUND, body = Problem)))]
pub(crate) async fn get_run_tokens(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Path(run_id): Path<String>,
    Query(params): Query<TokensParams>,
) -> ApiResult<Json<IssuedTokenList>> {
    let run = find_run(&state, &run_id).await?;
    state.authorize(
        &principal,
        Action::Read,
        Resource::Dag(run.dag_name.clone()),
    )?;
    let tokens = state
        .store
        .issued_tokens(&run_id)
        .await?
        .into_iter()
        .filter(|t| params.task.as_ref().is_none_or(|task| &t.task_id == task))
        .map(Into::into)
        .collect();
    Ok(Json(IssuedTokenList { tokens }))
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
    let spec = dag.spec();
    let tasks = dag
        .topological_order()
        .filter_map(|id| instances.remove(id))
        .map(|ti| {
            // When a task waiting to retry will (the same time every
            // scheduler computes).
            let retry_at = (ti.state == sewers_core::TaskState::UpForRetry)
                .then(|| {
                    let task = dag.task(&ti.task_id)?;
                    let delay = task.retry_delay(&spec.defaults, &run.run_id, ti.try_number);
                    Some(ti.ended_at? + chrono::TimeDelta::from_std(delay).ok()?)
                })
                .flatten();
            TaskRun {
                retry_at,
                ..TaskRun::from(ti)
            }
        })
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
    let assets = state.store.list_assets().await?;
    Ok(Json(AssetList {
        assets: assets
            .into_iter()
            .filter(|a| {
                let resource = Resource::Asset(a.key.clone());
                state.auth.allows(&principal, Action::Read, &resource)
            })
            .map(Asset::from)
            .collect(),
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

/// Pause or unpause a DAG: while paused, no scheduler creates or starts its
/// runs (running ones continue). Archive or restore it (needs `push`).
#[utoipa::path(patch, path = "/api/v1/dags/{dag}", tag = "dags",
    params(("dag" = String, Path, description = "DAG name")),
    request_body = DagPatch,
    responses((status = OK, body = DagDetail), (status = NOT_FOUND, body = Problem)))]
pub(crate) async fn patch_dag(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Path(name): Path<String>,
    Json(patch): Json<DagPatch>,
) -> ApiResult<Json<DagDetail>> {
    let resource = || Resource::Dag(name.clone());
    if patch.paused.is_some() || patch.archived.is_none() {
        state.authorize(&principal, Action::Pause, resource())?;
    }
    if patch.archived.is_some() {
        state.authorize(&principal, Action::Push, resource())?;
    }
    if let Some(paused) = patch.paused {
        state.store.set_dag_paused(&name, paused).await?;
    }
    if let Some(archived) = patch.archived {
        state.store.set_dag_archived(&name, archived).await?;
    }
    let (record, dag) = state.dag(&name).await?;
    let allowed = state.allowed_on_dag(&principal, &name);
    Ok(Json(DagDetail::new(record, &dag, allowed)))
}

/// Push a DAG: make this its current definition, which schedulers serve
/// from then on (runs already created keep theirs). It is checked as a DAG
/// file is, relative paths resolved against the API's DAG root. `201` for
/// a new DAG.
#[utoipa::path(put, path = "/api/v1/dags/{dag}", tag = "dags",
    params(("dag" = String, Path, description = "DAG name")),
    request_body(content = serde_json::Value, description = "The DAG, in the format of a DAG file (see `sewers schema`)"),
    responses(
        (status = OK, body = PushedDag),
        (status = CREATED, body = PushedDag, description = "A new DAG"),
        (status = BAD_REQUEST, body = Problem, description = "Not a valid DAG"),
        (status = CONFLICT, body = Problem, description = "One of its outputs is written by another DAG or claims a location overlapping another asset's, a pool it names doesn't exist, or it is scheduled on an asset no DAG writes and no asset file declares"),
        (status = NOT_IMPLEMENTED, body = Problem, description = "This API has no runners to check DAGs with"),
    ))]
pub(crate) async fn push_dag(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Path(name): Path<String>,
    Json(body): Json<serde_json::Value>,
) -> ApiResult<(StatusCode, Json<PushedDag>)> {
    state.authorize(&principal, Action::Push, Resource::Dag(name.clone()))?;
    let Some(checks) = &state.dags else {
        return Err(ApiError::new(
            StatusCode::NOT_IMPLEMENTED,
            "this API can't check DAGs: push through a `sewers serve --listen` or `sewers api` with the schedulers' runners",
        ));
    };
    let mut spec: sewers_core::DagSpec = serde_json::from_value(body)
        .map_err(|e| ApiError::bad_request(format!("invalid DAG: {e}")))?;
    if spec.name != name {
        return Err(ApiError::bad_request(format!(
            "the DAG is named `{}`, not `{name}`",
            spec.name
        )));
    }
    // Runners may call out (plugins run processes): off the async threads.
    let checks = checks.clone();
    let spec = tokio::task::spawn_blocking(move || {
        checks.runners.prepare(&mut spec, &checks.base_dir)?;
        Ok::<_, sewers_core::DagError>(spec)
    })
    .await
    .map_err(|e| {
        ApiError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("checking the DAG failed: {e}"),
        )
    })?
    .map_err(|e| ApiError::bad_request(e.to_string()))?;
    Dag::from_spec(spec.clone()).map_err(|e| ApiError::bad_request(e.to_string()))?;
    let (status, changed) = state.register(&principal, &spec).await?;
    let (record, dag) = state.dag(&name).await?;
    let allowed = state.allowed_on_dag(&principal, &name);
    Ok((
        status,
        Json(PushedDag {
            changed,
            dag: DagDetail::new(record, &dag, allowed),
        }),
    ))
}

#[derive(Debug, Deserialize, IntoParams)]
pub(crate) struct VersionsQuery {
    /// At most this many (default 50, at most 500).
    limit: Option<usize>,
}

/// A DAG's definitions, newest (the current one) first: one per push that
/// changed it, going back to an earlier one included.
#[utoipa::path(get, path = "/api/v1/dags/{dag}/versions", tag = "dags",
    params(("dag" = String, Path, description = "DAG name"), VersionsQuery),
    responses((status = OK, body = DagVersionList), (status = NOT_FOUND, body = Problem)))]
pub(crate) async fn list_dag_versions(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Path(name): Path<String>,
    Query(query): Query<VersionsQuery>,
) -> ApiResult<Json<DagVersionList>> {
    state.authorize(&principal, Action::Read, Resource::Dag(name.clone()))?;
    let (record, _) = state.dag(&name).await?;
    let limit = query.limit.unwrap_or(DEFAULT_LIMIT).min(MAX_LIMIT);
    let mut versions = Vec::new();
    for v in state.store.dag_versions(&name, limit).await? {
        let dag = state.snapshot(&v.dag_hash).await?;
        versions.push(DagVersion {
            current: v.dag_hash == record.dag_hash,
            task_count: dag.len(),
            schedule: dag.spec().schedule.as_ref().map(ToString::to_string),
            dag_hash: v.dag_hash,
            registered_at: v.registered_at,
            registered_by: v.registered_by,
        });
    }
    Ok(Json(DagVersionList { versions }))
}

/// One definition of a DAG, as stored.
#[utoipa::path(get, path = "/api/v1/dags/{dag}/versions/{hash}", tag = "dags",
    params(
        ("dag" = String, Path, description = "DAG name"),
        ("hash" = String, Path, description = "The version's `dag_hash`"),
    ),
    responses((status = OK, body = DagDefinition), (status = NOT_FOUND, body = Problem)))]
pub(crate) async fn get_dag_version(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Path((name, hash)): Path<(String, String)>,
) -> ApiResult<Json<DagDefinition>> {
    state.authorize(&principal, Action::Read, Resource::Dag(name.clone()))?;
    let spec = state.version(&name, &hash).await?;
    let definition = serde_json::to_value(&spec)
        .map_err(|e| ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    Ok(Json(DagDefinition {
        dag_hash: hash,
        definition,
    }))
}

#[derive(Debug, Deserialize, IntoParams)]
pub(crate) struct DiffQuery {
    /// The version to compare with; default: the one current before
    /// `hash` (the last time it became current).
    against: Option<String>,
}

/// What a version of a DAG changed.
#[utoipa::path(get, path = "/api/v1/dags/{dag}/versions/{hash}/diff", tag = "dags",
    params(
        ("dag" = String, Path, description = "DAG name"),
        ("hash" = String, Path, description = "The version's `dag_hash`"),
        DiffQuery,
    ),
    responses((status = OK, body = crate::dto::DagDiff), (status = NOT_FOUND, body = Problem)))]
pub(crate) async fn diff_dag_version(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Path((name, hash)): Path<(String, String)>,
    Query(query): Query<DiffQuery>,
) -> ApiResult<Json<crate::dto::DagDiff>> {
    state.authorize(&principal, Action::Read, Resource::Dag(name.clone()))?;
    let to = state.version(&name, &hash).await?;
    let from = match query.against {
        Some(against) => Some(against),
        None => {
            let versions = state.store.dag_versions(&name, usize::MAX).await?;
            versions
                .iter()
                .position(|v| v.dag_hash == hash)
                .and_then(|i| versions.get(i + 1))
                .map(|v| v.dag_hash.clone())
        }
    };
    let before = match &from {
        Some(h) => Some(state.version(&name, h).await?),
        None => None,
    };
    let d = sewers_core::diff::diff(before.as_ref(), &to);
    Ok(Json(crate::dto::DagDiff::new(from, hash, d)))
}

/// Make an earlier definition of a DAG its current one again (a new
/// version, like a push).
#[utoipa::path(post, path = "/api/v1/dags/{dag}/versions/{hash}/activate", tag = "dags",
    params(
        ("dag" = String, Path, description = "DAG name"),
        ("hash" = String, Path, description = "The version's `dag_hash`"),
    ),
    responses(
        (status = OK, body = PushedDag),
        (status = BAD_REQUEST, body = Problem, description = "This API's runners can't run it"),
        (status = NOT_FOUND, body = Problem),
        (status = CONFLICT, body = Problem, description = "One of its outputs is now written by another DAG"),
    ))]
pub(crate) async fn activate_dag_version(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Path((name, hash)): Path<(String, String)>,
) -> ApiResult<Json<PushedDag>> {
    state.authorize(&principal, Action::Push, Resource::Dag(name.clone()))?;
    let spec = state.version(&name, &hash).await?;
    if let Some(checks) = &state.dags {
        checks
            .runners
            .check(&spec)
            .map_err(|e| ApiError::bad_request(e.to_string()))?;
    }
    let (_, changed) = state.register(&principal, &spec).await?;
    let (record, dag) = state.dag(&name).await?;
    let allowed = state.allowed_on_dag(&principal, &name);
    Ok(Json(PushedDag {
        changed,
        dag: DagDetail::new(record, &dag, allowed),
    }))
}

/// Archive a DAG: schedulers stop serving it and lists leave it out; its
/// runs and versions are kept. Pushing it again, or `PATCH` with
/// `{"archived": false}`, restores it.
#[utoipa::path(delete, path = "/api/v1/dags/{dag}", tag = "dags",
    params(("dag" = String, Path, description = "DAG name")),
    responses((status = OK, body = DagDetail), (status = NOT_FOUND, body = Problem)))]
pub(crate) async fn archive_dag(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Path(name): Path<String>,
) -> ApiResult<Json<DagDetail>> {
    state.authorize(&principal, Action::Push, Resource::Dag(name.clone()))?;
    state.store.set_dag_archived(&name, true).await?;
    let (record, dag) = state.dag(&name).await?;
    let allowed = state.allowed_on_dag(&principal, &name);
    Ok(Json(DagDetail::new(record, &dag, allowed)))
}

/// Delete an archived DAG and its history for good: its versions, runs,
/// backfills and the materializations its tasks wrote; the assets it
/// wrote are released. Admins only. Attempt logs are left to the log
/// store.
#[utoipa::path(post, path = "/api/v1/dags/{dag}/purge", tag = "dags",
    params(("dag" = String, Path, description = "DAG name")),
    responses(
        (status = OK, body = Purged),
        (status = NOT_FOUND, body = Problem),
        (status = CONFLICT, body = Problem, description = "Not archived, or a run of it is active"),
    ))]
pub(crate) async fn purge_dag(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Path(name): Path<String>,
) -> ApiResult<Json<Purged>> {
    state.authorize(&principal, Action::Admin, Resource::All)?;
    let r = state.store.purge_dag(&name).await?;
    tracing::info!(dag = %name, by = %principal.name(), runs = r.runs, "purged a DAG");
    Ok(Json(Purged {
        dag: name,
        runs: r.runs,
        versions: r.versions,
        backfills: r.backfills,
        materializations: r.materializations,
        assets: r.assets,
    }))
}

/// Queue a run of a DAG's current definition, for a scheduler to start.
#[utoipa::path(post, path = "/api/v1/dags/{dag}/runs", tag = "runs",
    params(("dag" = String, Path, description = "DAG name")),
    request_body = NewRun,
    responses(
        (status = ACCEPTED, body = Run, description = "Queued"),
        (status = BAD_REQUEST, body = Problem, description = "Missing or unknown partition"),
        (status = NOT_FOUND, body = Problem),
    ))]
pub(crate) async fn trigger_run(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Path(name): Path<String>,
    Json(body): Json<NewRun>,
) -> ApiResult<(StatusCode, Json<Run>)> {
    state.authorize(&principal, Action::Trigger, Resource::Dag(name.clone()))?;
    let (_, dag) = state.dag(&name).await?;
    let run = state
        .store
        .queue_manual_run(&dag, body.partition.as_deref(), &body.params)
        .await?;
    Ok((StatusCode::ACCEPTED, Json(run.into())))
}

/// Queue a run for each partition in a range (a scheduler starts them,
/// `max_active_runs` at a time).
#[utoipa::path(post, path = "/api/v1/dags/{dag}/backfills", tag = "runs",
    params(("dag" = String, Path, description = "DAG name")),
    request_body = NewBackfill,
    responses(
        (status = ACCEPTED, body = Backfill),
        (status = BAD_REQUEST, body = Problem, description = "Not partitioned, or a bad range"),
        (status = NOT_FOUND, body = Problem),
    ))]
pub(crate) async fn create_backfill(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Path(name): Path<String>,
    Json(body): Json<NewBackfill>,
) -> ApiResult<(StatusCode, Json<Backfill>)> {
    state.authorize(&principal, Action::Backfill, Resource::Dag(name.clone()))?;
    let (_, dag) = state.dag(&name).await?;
    let backfill = state
        .store
        .backfill(
            &dag,
            &sewers_core::ops::BackfillRequest {
                from: body.from,
                to: body.to,
                missing_only: body.missing_only,
                params: body.params,
                by: principal.name().to_owned(),
            },
        )
        .await?;
    let runs = backfill_runs(&state, &backfill).await?;
    Ok((StatusCode::ACCEPTED, Json(Backfill::new(backfill, &runs))))
}

/// The runs of `backfill`, in partition order.
async fn backfill_runs(
    state: &AppState,
    backfill: &sewers_core::ops::Backfill,
) -> ApiResult<Vec<sewers_core::RunRecord>> {
    let page = state
        .store
        .query_runs(RunQuery {
            dag: Some(backfill.dag.clone()),
            backfill: Some(backfill.id.clone()),
            limit: backfill.queued.len(),
            ..RunQuery::default()
        })
        .await?;
    let mut by_id: HashMap<String, sewers_core::RunRecord> = page
        .runs
        .into_iter()
        .map(|r| (r.run_id.clone(), r))
        .collect();
    Ok(backfill
        .queued
        .iter()
        .filter_map(|id| by_id.remove(id))
        .collect())
}

/// The backfill `id`, if the caller may read its DAG.
async fn find_backfill(
    state: &AppState,
    principal: &Principal,
    id: &str,
) -> ApiResult<sewers_core::ops::Backfill> {
    let backfill = state
        .store
        .get_backfill(id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("backfill `{id}` not found")))?;
    state.authorize(principal, Action::Read, Resource::Dag(backfill.dag.clone()))?;
    Ok(backfill)
}

#[derive(Debug, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub(crate) struct BackfillsParams {
    /// How many (default 20, at most 100).
    limit: Option<usize>,
}

/// A DAG's backfills, newest first, with their progress.
#[utoipa::path(get, path = "/api/v1/dags/{dag}/backfills", tag = "runs",
    params(("dag" = String, Path, description = "DAG name"), BackfillsParams),
    responses((status = OK, body = BackfillList), (status = NOT_FOUND, body = Problem)))]
pub(crate) async fn list_backfills(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Path(name): Path<String>,
    Query(params): Query<BackfillsParams>,
) -> ApiResult<Json<BackfillList>> {
    state.authorize(&principal, Action::Read, Resource::Dag(name.clone()))?;
    state.dag(&name).await?;
    let limit = params.limit.unwrap_or(20).min(100);
    let mut backfills = Vec::new();
    for b in state.store.list_backfills(Some(&name), limit).await? {
        let runs = backfill_runs(&state, &b).await?;
        backfills.push(Backfill::new(b, &runs));
    }
    Ok(Json(BackfillList { backfills }))
}

/// A backfill, its progress and its runs.
#[utoipa::path(get, path = "/api/v1/backfills/{id}", tag = "runs",
    params(("id" = String, Path, description = "Backfill id")),
    responses((status = OK, body = BackfillDetail), (status = NOT_FOUND, body = Problem)))]
pub(crate) async fn get_backfill(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Path(id): Path<String>,
) -> ApiResult<Json<BackfillDetail>> {
    let backfill = find_backfill(&state, &principal, &id).await?;
    let runs = backfill_runs(&state, &backfill).await?;
    Ok(Json(BackfillDetail {
        backfill: Backfill::new(backfill, &runs),
        runs: runs.into_iter().map(Run::from).collect(),
    }))
}

/// Cancel a backfill: each of its runs that hasn't finished is cancelled
/// (see `POST /runs/{run}/cancel`).
#[utoipa::path(post, path = "/api/v1/backfills/{id}/cancel", tag = "runs",
    params(("id" = String, Path, description = "Backfill id")),
    responses((status = ACCEPTED, body = BackfillCancelled), (status = NOT_FOUND, body = Problem)))]
pub(crate) async fn cancel_backfill(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Path(id): Path<String>,
) -> ApiResult<(StatusCode, Json<BackfillCancelled>)> {
    let backfill = find_backfill(&state, &principal, &id).await?;
    state.authorize(
        &principal,
        Action::Cancel,
        Resource::Dag(backfill.dag.clone()),
    )?;
    let mut cancelled = Vec::new();
    for run in backfill_runs(&state, &backfill).await? {
        if run.state.is_terminal() {
            continue;
        }
        match state
            .store
            .push_command(
                &run.run_id,
                sewers_core::RunCommand::Cancel,
                principal.name(),
            )
            .await
        {
            Ok(_) => cancelled.push(run.run_id),
            // It finished in the meantime.
            Err(sewers_core::StoreError::RunFinished(_)) => {}
            Err(e) => return Err(e.into()),
        }
    }
    Ok((StatusCode::ACCEPTED, Json(BackfillCancelled { cancelled })))
}

/// The run `run_id`, or 404.
async fn run_of(state: &AppState, run_id: &str) -> ApiResult<sewers_core::RunRecord> {
    state
        .store
        .get_run(run_id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("run `{run_id}` not found")))
}

/// Cancel a queued or running run: the scheduler driving it aborts its
/// attempts and fails it.
#[utoipa::path(post, path = "/api/v1/runs/{run}/cancel", tag = "runs",
    params(("run" = String, Path, description = "Run id")),
    responses(
        (status = ACCEPTED, body = CommandAccepted),
        (status = NOT_FOUND, body = Problem),
        (status = CONFLICT, body = Problem, description = "The run has finished"),
    ))]
pub(crate) async fn cancel_run(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Path(run_id): Path<String>,
) -> ApiResult<(StatusCode, Json<CommandAccepted>)> {
    let run = run_of(&state, &run_id).await?;
    state.authorize(&principal, Action::Cancel, Resource::Dag(run.dag_name))?;
    let command = state
        .store
        .push_command(&run_id, sewers_core::RunCommand::Cancel, "api")
        .await?;
    Ok((
        StatusCode::ACCEPTED,
        Json(CommandAccepted {
            id: command.id,
            run_id,
        }),
    ))
}

/// Applies `command` to a run: through the scheduler driving it while it
/// is active (202, the run as it was), or at once to a finished one (200,
/// the run after). A run that finishes in between is caught either way.
async fn apply_to_run(
    state: &AppState,
    run: sewers_core::RunRecord,
    command: sewers_core::RunCommand,
) -> ApiResult<(StatusCode, Json<Run>)> {
    use sewers_core::{RunCommand, StoreError};
    if !run.state.is_terminal() {
        match state
            .store
            .push_command(&run.run_id, command.clone(), "api")
            .await
        {
            Ok(_) => return Ok((StatusCode::ACCEPTED, Json(run.into()))),
            Err(StoreError::RunFinished(_)) => {}
            Err(e) => return Err(e.into()),
        }
    }
    let run = match command {
        RunCommand::Clear { tasks } => state.store.clear_tasks(&run.run_id, &tasks).await?,
        RunCommand::Mark { tasks, state: to } => {
            state.store.mark_tasks(&run.run_id, &tasks, to).await?
        }
        other => unreachable!("only clears and marks come here, not {other:?}"),
    };
    Ok((StatusCode::OK, Json(run.into())))
}

/// Set a task of a run (and optionally everything downstream of it) back
/// to pending, so it runs again. A running attempt is stopped first.
#[utoipa::path(post, path = "/api/v1/runs/{run}/tasks/{task}/clear", tag = "runs",
    params(("run" = String, Path, description = "Run id"), ("task" = String, Path, description = "Task id")),
    request_body = ClearTask,
    responses(
        (status = OK, body = Run, description = "Cleared (a finished run: it is queued again)"),
        (status = ACCEPTED, body = Run, description = "The scheduler driving the run will clear it"),
        (status = NOT_FOUND, body = Problem),
    ))]
pub(crate) async fn clear_task(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Path((run_id, task)): Path<(String, String)>,
    Json(body): Json<ClearTask>,
) -> ApiResult<(StatusCode, Json<Run>)> {
    let run = run_of(&state, &run_id).await?;
    state.authorize(
        &principal,
        Action::Clear,
        Resource::Dag(run.dag_name.clone()),
    )?;
    let dag = state.snapshot(&run.dag_hash).await?;
    if dag.task(&task).is_none() {
        return Err(ApiError::not_found(format!(
            "run `{run_id}` has no task `{task}`"
        )));
    }
    let tasks = if body.downstream {
        dag.with_downstream([task.as_str()])
            .map_err(|e| ApiError::not_found(e.to_string()))?
    } else {
        vec![task]
    };
    apply_to_run(&state, run, sewers_core::RunCommand::Clear { tasks }).await
}

/// Set a task of a run to a finished state (e.g. `success` after fixing its
/// output by hand, or `skipped` before it starts). A running attempt is
/// stopped first; downstream tasks go on from there, and a finished run's
/// state follows.
#[utoipa::path(post, path = "/api/v1/runs/{run}/tasks/{task}/mark", tag = "runs",
    params(("run" = String, Path, description = "Run id"), ("task" = String, Path, description = "Task id")),
    request_body = MarkTask,
    responses(
        (status = OK, body = Run, description = "Marked (a finished run)"),
        (status = ACCEPTED, body = Run, description = "The scheduler driving the run will mark it"),
        (status = BAD_REQUEST, body = Problem, description = "Not a finished state"),
        (status = NOT_FOUND, body = Problem),
    ))]
pub(crate) async fn mark_task(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Path((run_id, task)): Path<(String, String)>,
    Json(body): Json<MarkTask>,
) -> ApiResult<(StatusCode, Json<Run>)> {
    let run = run_of(&state, &run_id).await?;
    state.authorize(
        &principal,
        Action::Mark,
        Resource::Dag(run.dag_name.clone()),
    )?;
    let target: sewers_core::TaskState = body.state.into();
    if !target.is_terminal() {
        return Err(ApiError::bad_request(format!(
            "`{target}` is not a finished state"
        )));
    }
    let dag = state.snapshot(&run.dag_hash).await?;
    if dag.task(&task).is_none() {
        return Err(ApiError::not_found(format!(
            "run `{run_id}` has no task `{task}`"
        )));
    }
    let command = sewers_core::RunCommand::Mark {
        tasks: vec![task],
        state: target,
    };
    apply_to_run(&state, run, command).await
}

/// An asset: who writes it, which DAGs it triggers, and its latest
/// materialization.
#[utoipa::path(get, path = "/api/v1/assets/{key}", tag = "assets",
    params(("key" = String, Path, description = "Asset key, percent-encoded (`lake%2Forders`)")),
    responses((status = OK, body = AssetDetail), (status = NOT_FOUND, body = Problem)))]
pub(crate) async fn get_asset(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Path(key): Path<String>,
) -> ApiResult<Json<AssetDetail>> {
    state.authorize(&principal, Action::Read, Resource::Asset(key.clone()))?;
    let asset = asset_of(&state, &key).await?;
    let mut consumers = Vec::new();
    for record in state.store.list_dags().await? {
        let dag = state.snapshot(&record.dag_hash).await?;
        if dag
            .asset_schedule()
            .is_some_and(|a| a.assets.contains(&key))
        {
            consumers.push(record.name);
        }
    }
    let latest = state
        .store
        .materializations(sewers_core::MaterializationQuery::asset(key.clone()).limit(1))
        .await?
        .pop()
        .map(Materialization::from);
    Ok(Json(AssetDetail {
        key: asset.key,
        producer: asset.producer,
        partitions: asset.partitions.as_ref().map(ToString::to_string),
        description: asset.description,
        location: asset.location,
        consumers,
        latest,
    }))
}

async fn asset_of(state: &AppState, key: &str) -> ApiResult<sewers_core::AssetRecord> {
    state
        .store
        .assets(&[key.to_owned()])
        .await?
        .pop()
        .ok_or_else(|| ApiError::not_found(format!("asset `{key}` is not known")))
}

#[derive(Debug, Deserialize, IntoParams)]
pub(crate) struct PartitionRange {
    /// First partition; defaults to 30 partitions before `to` (every
    /// static partition).
    from: Option<String>,
    /// Last partition, included; defaults to the current one.
    to: Option<String>,
}

/// Whether each partition in a range is missing, materialized, or stale
/// (an input it was built from was written again since).
#[utoipa::path(get, path = "/api/v1/assets/{key}/partitions", tag = "assets",
    params(("key" = String, Path, description = "Asset key, percent-encoded"), PartitionRange),
    responses(
        (status = OK, body = PartitionStatusList),
        (status = BAD_REQUEST, body = Problem, description = "A bad range"),
        (status = NOT_FOUND, body = Problem),
    ))]
pub(crate) async fn asset_partitions(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Path(key): Path<String>,
    Query(range): Query<PartitionRange>,
) -> ApiResult<Json<PartitionStatusList>> {
    const DEFAULT_SPAN: usize = 30;
    const MAX_SPAN: usize = 1000;
    state.authorize(&principal, Action::Read, Resource::Asset(key.clone()))?;
    let asset = asset_of(&state, &key).await?;
    let keys: Vec<Option<String>> = match &asset.partitions {
        None => vec![None],
        Some(def) => {
            let partitions = sewers_core::Partitions::new(def)
                .map_err(|e| ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
            let bad = |e: sewers_core::PartitionError| ApiError::bad_request(e.to_string());
            let list = match (&range.from, &range.to) {
                (Some(from), Some(to)) => {
                    partitions.range_at_most(from, to, MAX_SPAN).map_err(bad)?
                }
                _ if !partitions.is_time_based() => partitions.all().unwrap_or_default(),
                (None, to) => {
                    let last = match to {
                        Some(to) => partitions.partition(to).map_err(bad)?,
                        None => match partitions.containing(Utc::now()) {
                            Some(p) => p,
                            None => {
                                return Ok(Json(PartitionStatusList {
                                    partitions: Vec::new(),
                                }));
                            }
                        },
                    };
                    let mut list = vec![last];
                    while list.len() < DEFAULT_SPAN {
                        match partitions.previous(&list[0]) {
                            Some(p) => list.insert(0, p),
                            None => break,
                        }
                    }
                    list
                }
                (Some(_), None) => {
                    return Err(ApiError::bad_request("give `to` with `from`"));
                }
            };
            if list.len() > MAX_SPAN {
                return Err(ApiError::bad_request(format!(
                    "at most {MAX_SPAN} partitions at a time"
                )));
            }
            list.into_iter().map(|p| Some(p.key)).collect()
        }
    };
    let mut out = Vec::with_capacity(keys.len());
    for p in keys {
        let status = state.store.partition_status(&key, p.as_deref()).await?;
        out.push(PartitionStatus::new(p, status));
    }
    Ok(Json(PartitionStatusList { partitions: out }))
}

#[derive(Debug, Deserialize, IntoParams)]
pub(crate) struct MaterializationPage {
    /// From a previous page's `next`.
    cursor: Option<String>,
    /// Page size (default 50, at most 500).
    limit: Option<usize>,
}

/// An asset's materializations, newest first.
#[utoipa::path(get, path = "/api/v1/assets/{key}/materializations", tag = "assets",
    params(("key" = String, Path, description = "Asset key, percent-encoded"), MaterializationPage),
    responses((status = OK, body = MaterializationList), (status = NOT_FOUND, body = Problem)))]
pub(crate) async fn asset_materializations(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Path(key): Path<String>,
    Query(page): Query<MaterializationPage>,
) -> ApiResult<Json<MaterializationList>> {
    state.authorize(&principal, Action::Read, Resource::Asset(key.clone()))?;
    asset_of(&state, &key).await?;
    let limit = page.limit.unwrap_or(DEFAULT_LIMIT).clamp(1, MAX_LIMIT);
    let before = page
        .cursor
        .map(|c| c.parse::<u64>())
        .transpose()
        .map_err(|_| ApiError::bad_request("invalid cursor"))?;
    let list = state
        .store
        .materializations(sewers_core::MaterializationQuery {
            asset: Some(key),
            partition: None,
            before,
            limit,
        })
        .await?;
    let next = (list.len() == limit)
        .then(|| list.last().map(|m| m.id.to_string()))
        .flatten();
    Ok(Json(MaterializationList {
        materializations: list.into_iter().map(Materialization::from).collect(),
        next,
    }))
}
