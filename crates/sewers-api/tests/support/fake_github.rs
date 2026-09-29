//! A fake GitHub: the OAuth app endpoints (web) and the REST API calls
//! sign-in makes (`/user`, `/user/orgs`, `/user/teams`, paged).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use axum::extract::{Form, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

pub const CLIENT_ID: &str = "gh-client";
pub const CLIENT_SECRET: &str = "gh-secret";

/// Who signs in: their account's id and login, orgs, and teams as
/// (org, slug).
#[derive(Clone, Default)]
pub struct GithubUser {
    pub id: u64,
    pub login: String,
    pub orgs: Vec<String>,
    pub teams: Vec<(String, String)>,
}

#[derive(Default)]
struct Inner {
    user: GithubUser,
    /// code -> (user, code challenge)
    codes: HashMap<String, (GithubUser, String)>,
    tokens: HashMap<String, GithubUser>,
    counter: u64,
}

#[derive(Clone)]
pub struct FakeGithub {
    pub url: String,
    inner: Arc<Mutex<Inner>>,
}

impl FakeGithub {
    pub async fn start() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let gh = Self {
            url,
            inner: Arc::new(Mutex::new(Inner::default())),
        };
        let app = Router::new()
            .route("/login/oauth/authorize", get(authorize))
            .route("/login/oauth/access_token", post(access_token))
            .route("/api/user", get(user))
            .route("/api/user/orgs", get(orgs))
            .route("/api/user/teams", get(teams))
            .with_state(gh.clone());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        gh
    }

    pub fn sign_in_as(&self, user: GithubUser) {
        self.inner.lock().unwrap().user = user;
    }
}

async fn authorize(
    State(gh): State<FakeGithub>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    assert_eq!(q["client_id"], CLIENT_ID);
    assert!(q["scope"].contains("read:org"), "{q:?}");
    let mut inner = gh.inner.lock().unwrap();
    inner.counter += 1;
    let code = format!("gh-code-{}", inner.counter);
    let user = inner.user.clone();
    inner
        .codes
        .insert(code.clone(), (user, q["code_challenge"].clone()));
    Redirect::to(&format!(
        "{}?code={code}&state={}",
        q["redirect_uri"], q["state"]
    ))
    .into_response()
}

async fn access_token(
    State(gh): State<FakeGithub>,
    headers: HeaderMap,
    Form(form): Form<HashMap<String, String>>,
) -> Response {
    assert_eq!(
        headers.get(header::ACCEPT).and_then(|a| a.to_str().ok()),
        Some("application/json")
    );
    // GitHub answers 200 with an error body.
    if form.get("client_secret").map(String::as_str) != Some(CLIENT_SECRET) {
        return Json(json!({ "error": "incorrect_client_credentials" })).into_response();
    }
    let mut inner = gh.inner.lock().unwrap();
    let Some((user, challenge)) = inner.codes.remove(&form["code"]) else {
        return Json(json!({ "error": "bad_verification_code" })).into_response();
    };
    let computed = URL_SAFE_NO_PAD.encode(Sha256::digest(form["code_verifier"].as_bytes()));
    if computed != challenge {
        return Json(json!({ "error": "bad_verification_code" })).into_response();
    }
    inner.counter += 1;
    let token = format!("gho_{}", inner.counter);
    inner.tokens.insert(token.clone(), user);
    Json(json!({ "access_token": token, "token_type": "bearer", "scope": "read:org" }))
        .into_response()
}

fn caller(gh: &FakeGithub, headers: &HeaderMap) -> Option<GithubUser> {
    // GitHub refuses API requests without a User-Agent.
    headers.get(header::USER_AGENT)?;
    let token = headers
        .get(header::AUTHORIZATION)?
        .to_str()
        .ok()?
        .strip_prefix("Bearer ")?;
    gh.inner.lock().unwrap().tokens.get(token).cloned()
}

async fn user(State(gh): State<FakeGithub>, headers: HeaderMap) -> Response {
    match caller(&gh, &headers) {
        Some(u) => Json(json!({ "login": u.login, "id": u.id })).into_response(),
        None => StatusCode::UNAUTHORIZED.into_response(),
    }
}

/// One item per page, to make the caller follow `Link: rel="next"`.
fn paged(gh: &FakeGithub, path: &str, items: Vec<Value>, page: usize) -> Response {
    let mut res = Json(json!(
        items.get(page - 1).cloned().into_iter().collect::<Vec<_>>()
    ))
    .into_response();
    if page < items.len() {
        let next = format!(
            "<{}{path}?per_page=100&page={}>; rel=\"next\"",
            gh.url,
            page + 1
        );
        res.headers_mut()
            .insert(header::LINK, next.parse().unwrap());
    }
    res
}

async fn orgs(
    State(gh): State<FakeGithub>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let Some(u) = caller(&gh, &headers) else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    let page = q.get("page").and_then(|p| p.parse().ok()).unwrap_or(1);
    let items = u.orgs.iter().map(|o| json!({ "login": o })).collect();
    paged(&gh, "/api/user/orgs", items, page)
}

async fn teams(
    State(gh): State<FakeGithub>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let Some(u) = caller(&gh, &headers) else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    let page = q.get("page").and_then(|p| p.parse().ok()).unwrap_or(1);
    let items = u
        .teams
        .iter()
        .map(|(org, slug)| json!({ "slug": slug, "organization": { "login": org } }))
        .collect();
    paged(&gh, "/api/user/teams", items, page)
}
