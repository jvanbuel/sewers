//! Who the caller is, and managing users and access policies (admins only).

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use sewers_core::{PolicyRule, User};

use crate::auth::{Action, Principal, Resource};
use crate::dto::{CreatedUser, Me, NewUser, Policy, PolicyList, UserInfo, UserList};
use crate::error::{ApiError, ApiResult, Problem};
use crate::routes::AppState;

/// A new random API token (256 bits, hex encoded).
pub fn new_token() -> String {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).expect("the OS has a random source");
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Names of the built-in roles, which users can't take.
const BUILT_IN_ROLES: [&str; 3] = ["viewer", "operator", "admin"];

fn check_user_name(name: &str) -> ApiResult<()> {
    let valid = !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '@' | '-'));
    if !valid {
        return Err(ApiError::bad_request(format!(
            "invalid user name `{name}`: use letters, digits and `_ . @ -`"
        )));
    }
    if BUILT_IN_ROLES.contains(&name) {
        return Err(ApiError::bad_request(format!(
            "`{name}` is a built-in role, not a user name"
        )));
    }
    Ok(())
}

/// Who the caller is and which roles they have.
#[utoipa::path(get, path = "/api/v1/me", tag = "access",
    responses((status = OK, body = Me), (status = UNAUTHORIZED, body = Problem)))]
pub(crate) async fn me(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
) -> Json<Me> {
    let admin = state.auth.allows(&principal, Action::Admin, &Resource::All);
    Json(match &*principal {
        Principal::User(name) => Me {
            user: Some(name.clone()),
            admin,
            roles: state.auth.roles(name),
        },
        Principal::Admin | Principal::Anonymous => Me {
            user: None,
            admin,
            roles: Vec::new(),
        },
    })
}

fn admin_only(state: &AppState, principal: &Principal) -> ApiResult<()> {
    state.authorize(principal, Action::Admin, Resource::All)
}

/// Users, by name.
#[utoipa::path(get, path = "/api/v1/users", tag = "access",
    responses((status = OK, body = UserList), (status = FORBIDDEN, body = Problem)))]
pub(crate) async fn list_users(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
) -> ApiResult<Json<UserList>> {
    admin_only(&state, &principal)?;
    let rules = state.store.policy_rules().await?;
    let users = state
        .store
        .list_users()
        .await?
        .into_iter()
        .map(|u| UserInfo {
            roles: rules
                .iter()
                .filter(|r| r.ptype == "g" && r.values[0] == u.name)
                .map(|r| r.values[1].clone())
                .collect(),
            name: u.name,
            created_at: u.created_at,
        })
        .collect();
    Ok(Json(UserList { users }))
}

/// Create a user with a new token (returned only this once) and grant
/// them roles.
#[utoipa::path(post, path = "/api/v1/users", tag = "access",
    request_body = NewUser,
    responses(
        (status = CREATED, body = CreatedUser),
        (status = BAD_REQUEST, body = Problem, description = "An invalid name or role"),
        (status = FORBIDDEN, body = Problem),
        (status = CONFLICT, body = Problem, description = "The user exists"),
    ))]
pub(crate) async fn create_user(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Json(body): Json<NewUser>,
) -> ApiResult<(StatusCode, Json<CreatedUser>)> {
    admin_only(&state, &principal)?;
    check_user_name(&body.name)?;
    let grants: Vec<PolicyRule> = body
        .roles
        .iter()
        .map(|role| PolicyRule {
            ptype: "g".into(),
            values: vec![body.name.clone(), role.clone()],
        })
        .collect();
    for rule in &grants {
        rule.check()?;
    }
    let token = new_token();
    state
        .store
        .create_user(&User {
            name: body.name.clone(),
            token_hash: sewers_core::token_hash(&token),
            created_at: chrono::Utc::now(),
        })
        .await?;
    for rule in &grants {
        state.store.add_policy_rule(rule).await?;
    }
    state.auth.refresh(true).await?;
    Ok((
        StatusCode::CREATED,
        Json(CreatedUser {
            name: body.name,
            token,
        }),
    ))
}

/// Delete a user, their rules and their sessions.
#[utoipa::path(delete, path = "/api/v1/users/{name}", tag = "access",
    params(("name" = String, Path, description = "User name")),
    responses(
        (status = NO_CONTENT, description = "Deleted"),
        (status = FORBIDDEN, body = Problem),
        (status = NOT_FOUND, body = Problem),
    ))]
pub(crate) async fn delete_user(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Path(name): Path<String>,
) -> ApiResult<StatusCode> {
    admin_only(&state, &principal)?;
    if !state.store.delete_user(&name).await? {
        return Err(ApiError::not_found(format!("no user `{name}`")));
    }
    state.auth.refresh(true).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Access policy rules (the built-in roles' rules are not listed).
#[utoipa::path(get, path = "/api/v1/policies", tag = "access",
    responses((status = OK, body = PolicyList), (status = FORBIDDEN, body = Problem)))]
pub(crate) async fn list_policies(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
) -> ApiResult<Json<PolicyList>> {
    admin_only(&state, &principal)?;
    let rules = state.store.policy_rules().await?;
    Ok(Json(PolicyList {
        rules: rules.into_iter().map(Policy::from).collect(),
    }))
}

/// Add a rule; it applies at once here and within a second or so in other
/// API processes.
#[utoipa::path(post, path = "/api/v1/policies", tag = "access",
    request_body = Policy,
    responses(
        (status = CREATED, body = Policy),
        (status = BAD_REQUEST, body = Problem, description = "Not a valid rule"),
        (status = FORBIDDEN, body = Problem),
    ))]
pub(crate) async fn add_policy(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Json(body): Json<Policy>,
) -> ApiResult<(StatusCode, Json<Policy>)> {
    admin_only(&state, &principal)?;
    let rule = PolicyRule::from(body.clone());
    rule.check()?;
    state.store.add_policy_rule(&rule).await?;
    state.auth.refresh(true).await?;
    Ok((StatusCode::CREATED, Json(body)))
}

/// Remove a rule.
#[utoipa::path(delete, path = "/api/v1/policies", tag = "access",
    request_body = Policy,
    responses(
        (status = NO_CONTENT, description = "Removed"),
        (status = FORBIDDEN, body = Problem),
        (status = NOT_FOUND, body = Problem, description = "No such rule"),
    ))]
pub(crate) async fn remove_policy(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    Json(body): Json<Policy>,
) -> ApiResult<StatusCode> {
    admin_only(&state, &principal)?;
    if !state.store.remove_policy_rule(&body.into()).await? {
        return Err(ApiError::not_found("no such rule"));
    }
    state.auth.refresh(true).await?;
    Ok(StatusCode::NO_CONTENT)
}
