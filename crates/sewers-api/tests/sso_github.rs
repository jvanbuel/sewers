//! Signing in with GitHub (a fake one): organizations and teams become
//! groups, and sign-in can be kept to members of some organizations.
#![cfg(feature = "sso")]

#[path = "support/fake_github.rs"]
mod fake_github;

use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use fake_github::{CLIENT_ID, CLIENT_SECRET, FakeGithub, GithubUser};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use sewers_api::sso::SsoConfig;
use sewers_api::{ApiConfig, Auth};
use sewers_core::{MemoryStore, MetadataStore, PolicyRule};
use tower::ServiceExt;

const PUBLIC: &str = "http://sewers.test";

fn rule(ptype: &str, values: &[&str]) -> PolicyRule {
    PolicyRule {
        ptype: ptype.into(),
        values: values.iter().map(|v| (*v).to_owned()).collect(),
    }
}

async fn api(extra: &str, secret: &str) -> (Router, FakeGithub) {
    let (app, gh, _) = api_with_store(extra, secret).await;
    (app, gh)
}

/// [`api`], and its store (to change it as another instance would).
async fn api_with_store(extra: &str, secret: &str) -> (Router, FakeGithub, MemoryStore) {
    let gh = FakeGithub::start().await;
    let store = MemoryStore::new();
    for r in [
        rule("g", &["group:gh/acme/data-eng", "operator"]),
        rule("g", &["group:gh/acme", "viewer"]),
    ] {
        store.add_policy_rule(&r).await.unwrap();
    }
    let yaml = format!(
        "public_url: {PUBLIC}\nproviders:\n  - id: gh\n    type: github\n    client_id: {CLIENT_ID}\n    client_secret: {secret}\n    web_url: {url}\n    api_url: {url}/api\n{extra}",
        url = gh.url
    );
    let config = ApiConfig::new(Auth::Token("root".into()))
        .with_sso(SsoConfig::from_yaml(&yaml).unwrap())
        .unwrap();
    (sewers_api::router(store.clone(), config), gh, store)
}

async fn get(
    app: &Router,
    uri: &str,
    cookie: Option<&str>,
) -> (StatusCode, Option<String>, Vec<String>, Value) {
    let mut req = Request::builder().method(Method::GET).uri(uri);
    if let Some(c) = cookie {
        req = req.header(header::COOKIE, c);
    }
    let res = app
        .clone()
        .oneshot(req.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = res.status();
    let location = res
        .headers()
        .get(header::LOCATION)
        .map(|l| l.to_str().unwrap().to_owned());
    let cookies = res
        .headers()
        .get_all(header::SET_COOKIE)
        .iter()
        .map(|c| c.to_str().unwrap().split(';').next().unwrap().to_owned())
        .collect();
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        location,
        cookies,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

/// Signs in; the callback's redirect and the session cookie, if any.
async fn sign_in(app: &Router) -> (String, Option<String>) {
    let (status, to_github, cookies, _) = get(app, "/api/v1/auth/sso/gh/login", None).await;
    assert_eq!(status, StatusCode::SEE_OTHER);
    let flow = cookies
        .iter()
        .find(|c| c.starts_with("sewers_sso="))
        .unwrap()
        .clone();
    let back = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap()
        .get(to_github.unwrap())
        .send()
        .await
        .unwrap();
    let callback = back.headers()[header::LOCATION]
        .to_str()
        .unwrap()
        .to_owned();
    let path = callback.strip_prefix(PUBLIC).unwrap();
    let (_, location, cookies, _) = get(app, path, Some(&flow)).await;
    let session = cookies
        .into_iter()
        .find(|c| c.starts_with("sewers_session=") && c.len() > "sewers_session=".len());
    (location.unwrap(), session)
}

fn octocat() -> GithubUser {
    GithubUser {
        id: 583231,
        login: "octocat".into(),
        orgs: vec!["acme".into(), "other-org".into()],
        teams: vec![
            ("acme".into(), "data-eng".into()),
            ("acme".into(), "lunch".into()),
        ],
    }
}

#[tokio::test]
async fn organizations_and_teams_are_groups() {
    let (app, gh) = api("", CLIENT_SECRET).await;
    gh.sign_in_as(octocat());
    let (location, session) = sign_in(&app).await;
    assert_eq!(location, "/");
    let session = session.expect("signed in");
    let (_, _, _, me) = get(&app, "/api/v1/me", Some(&session)).await;
    // Named by their account's id: logins can be renamed, and taken by
    // someone else.
    assert_eq!(me["user"], "gh:583231");
    // Every page of orgs and teams was read; only groups rules name kept.
    assert_eq!(
        me["groups"],
        json!(["group:gh/acme", "group:gh/acme/data-eng"])
    );
    let mut roles: Vec<String> = serde_json::from_value(me["roles"].clone()).unwrap();
    roles.sort();
    assert_eq!(roles, ["operator", "viewer"]);
}

#[tokio::test]
async fn sign_in_can_be_kept_to_members_of_some_organizations() {
    let (app, gh) = api("    allowed_orgs: [acme]\n", CLIENT_SECRET).await;
    gh.sign_in_as(GithubUser {
        id: 1,
        login: "stranger".into(),
        orgs: vec!["elsewhere".into()],
        teams: Vec::new(),
    });
    let (location, session) = sign_in(&app).await;
    assert!(location.starts_with("/?sso_error="), "{location}");
    assert!(location.contains("acme"), "{location}");
    assert!(session.is_none());
    gh.sign_in_as(octocat());
    let (_, session) = sign_in(&app).await;
    assert!(session.is_some());
}

#[tokio::test]
async fn a_refused_code_is_a_failed_sign_in() {
    let (app, gh) = api("", "wrong-secret").await;
    gh.sign_in_as(octocat());
    let (location, session) = sign_in(&app).await;
    assert!(location.starts_with("/?sso_error="), "{location}");
    assert!(
        location.contains("incorrect_client_credentials"),
        "{location}"
    );
    assert!(session.is_none());
}

#[tokio::test]
async fn access_changes_made_elsewhere_apply_to_people_signed_in() {
    let (app, gh, store) = api_with_store("", CLIENT_SECRET).await;
    gh.sign_in_as(octocat());
    let (_, session) = sign_in(&app).await;
    let session = session.expect("signed in");
    let (_, _, _, me) = get(&app, "/api/v1/me", Some(&session)).await;
    assert_eq!(me["admin"], false);
    // Another API instance makes them an admin: this one follows within
    // about a second.
    store
        .add_policy_rule(&rule("g", &["gh:583231", "admin"]))
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    let (_, _, _, me) = get(&app, "/api/v1/me", Some(&session)).await;
    assert_eq!(me["admin"], true, "{me}");
}

#[tokio::test]
async fn a_login_taken_over_by_another_account_gets_nothing() {
    let (app, gh, store) = api_with_store("", CLIENT_SECRET).await;
    store
        .add_policy_rule(&rule("g", &["gh:583231", "admin"]))
        .await
        .unwrap();
    // Octocat renamed their account; someone else registered `octocat`.
    gh.sign_in_as(GithubUser {
        id: 999,
        login: "octocat".into(),
        orgs: vec![],
        teams: vec![],
    });
    let (_, session) = sign_in(&app).await;
    let (_, _, _, me) = get(&app, "/api/v1/me", Some(&session.unwrap())).await;
    assert_eq!(me["user"], "gh:999");
    assert_eq!(me["admin"], false);
}

#[tokio::test]
async fn people_can_be_named_by_login_instead() {
    let (app, gh) = api("    username: login\n", CLIENT_SECRET).await;
    gh.sign_in_as(octocat());
    let (_, session) = sign_in(&app).await;
    let (_, _, _, me) = get(&app, "/api/v1/me", Some(&session.unwrap())).await;
    assert_eq!(me["user"], "gh:octocat");
}
