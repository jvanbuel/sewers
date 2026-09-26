//! Pools: shared limits on running tasks. Everyone who may read
//! everything sees them; admins manage them.

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use sewers_core::Pool;

use crate::auth::{Action, Principal, Resource};
use crate::dto::{PoolInfo, PoolList, PoolSettings};
use crate::error::{ApiError, ApiResult, Problem};
use crate::routes::AppState;

/// Pools, by name, with their use.
#[utoipa::path(get, path = "/api/v1/pools", tag = "pools",
    responses((status = OK, body = PoolList), (status = FORBIDDEN, body = Problem)))]
pub(crate) async fn list_pools(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
) -> ApiResult<Json<PoolList>> {
    state.authorize(&principal, Action::Read, Resource::All)?;
    let pools = state.store.pools().await?;
    Ok(Json(PoolList {
        pools: pools.into_iter().map(PoolInfo::from).collect(),
    }))
}

/// Create a pool, or change its size, description or breaker.
#[utoipa::path(put, path = "/api/v1/pools/{name}", tag = "pools",
    params(("name" = String, Path, description = "Pool name")),
    request_body = PoolSettings,
    responses(
        (status = OK, body = PoolInfo),
        (status = BAD_REQUEST, body = Problem, description = "An invalid name or breaker"),
        (status = FORBIDDEN, body = Problem),
    ))]
pub(crate) async fn set_pool(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Path(name): Path<String>,
    Json(body): Json<PoolSettings>,
) -> ApiResult<Json<PoolInfo>> {
    state.authorize(&principal, Action::Admin, Resource::All)?;
    if let Some(b) = &body.breaker {
        if b.failures == 0 {
            return Err(ApiError::bad_request(
                "a breaker needs at least 1 failure to trip",
            ));
        }
        if b.window_secs == 0 {
            return Err(ApiError::bad_request("a breaker's window can't be empty"));
        }
    }
    state
        .store
        .set_pool(&Pool {
            name: name.clone(),
            slots: body.slots,
            description: body.description,
            breaker: body.breaker.map(Into::into),
        })
        .await?;
    let status = state
        .store
        .pools()
        .await?
        .into_iter()
        .find(|p| p.pool.name == name)
        .ok_or_else(|| ApiError::not_found(format!("pool `{name}` was deleted meanwhile")))?;
    Ok(Json(status.into()))
}

/// Delete a pool. Its tasks that hold slots finish; waiting ones fail
/// when they ask again.
#[utoipa::path(delete, path = "/api/v1/pools/{name}", tag = "pools",
    params(("name" = String, Path, description = "Pool name")),
    responses(
        (status = NO_CONTENT, description = "Deleted"),
        (status = FORBIDDEN, body = Problem),
        (status = NOT_FOUND, body = Problem),
    ))]
pub(crate) async fn delete_pool(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Path(name): Path<String>,
) -> ApiResult<StatusCode> {
    state.authorize(&principal, Action::Admin, Resource::All)?;
    if !state.store.delete_pool(&name).await? {
        return Err(ApiError::not_found(format!("no pool `{name}`")));
    }
    Ok(StatusCode::NO_CONTENT)
}
