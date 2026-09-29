//! Signing in (and out) through a real Keycloak, with the realm in
//! `fixtures/keycloak-realm.json`, which sends back-channel logouts to
//! sewers at 127.0.0.1:18095. Skipped unless `SEWERS_TEST_KEYCLOAK`
//! is its URL (`scripts/keycloak-test.sh` starts one in Docker and runs
//! this).
#![cfg(feature = "sso")]

use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use sewers_api::sso::SsoConfig;
use sewers_api::{ApiConfig, Auth};
use sewers_core::{MemoryStore, MetadataStore, PolicyRule};
use std::future::IntoFuture;
use tower::ServiceExt;

const PUBLIC: &str = "http://sewers.test";

/// The `action` of Keycloak's login form, unescaped.
fn form_action(html: &str) -> String {
    let form = &html[html.find("id=\"kc-form-login\"").expect("a login form")..];
    let start = form.find("action=\"").unwrap() + "action=\"".len();
    let end = start + form[start..].find('"').unwrap();
    form[start..end].replace("&amp;", "&")
}

async fn request(
    app: &axum::Router,
    method: Method,
    uri: String,
    cookie: Option<String>,
) -> axum::response::Response {
    let mut req = Request::builder().method(method).uri(uri);
    if let Some(c) = cookie {
        req = req.header(header::COOKIE, c);
    }
    app.clone()
        .oneshot(req.body(Body::empty()).unwrap())
        .await
        .unwrap()
}

#[tokio::test]
async fn people_sign_in_and_out_through_keycloak_with_their_groups() {
    let Ok(keycloak) = std::env::var("SEWERS_TEST_KEYCLOAK") else {
        eprintln!("skipped: set SEWERS_TEST_KEYCLOAK (see scripts/keycloak-test.sh)");
        return;
    };
    let store = MemoryStore::new();
    store
        .add_policy_rule(&PolicyRule {
            ptype: "g".into(),
            values: vec!["group:kc/data-eng".into(), "operator".into()],
        })
        .await
        .unwrap();
    let yaml = format!(
        "public_url: {PUBLIC}\nproviders:\n  - id: kc\n    type: oidc\n    issuer: {keycloak}/realms/sewers\n    client_id: sewers\n    client_secret: sewers-secret\n    username_claim: preferred_username\n    sign_out_at_provider: true\n"
    );
    let config = ApiConfig::new(Auth::Token("root".into()))
        .with_sso(SsoConfig::from_yaml(&yaml).unwrap())
        .unwrap();
    let app = sewers_api::router(store, config);
    // Where Keycloak sends back-channel logouts.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:18095")
        .await
        .unwrap();
    tokio::spawn(axum::serve(listener, app.clone()).into_future());
    let call = |uri: String, cookie: Option<String>| request(&app, Method::GET, uri, cookie);

    // sewers sends the browser to Keycloak...
    let res = call("/api/v1/auth/sso/kc/login?next=/runs".into(), None).await;
    assert_eq!(res.status(), StatusCode::SEE_OTHER);
    let to_keycloak = res.headers()[header::LOCATION].to_str().unwrap().to_owned();
    let flow = res.headers()[header::SET_COOKIE]
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_owned();

    // ...where the person fills in the login form...
    let browser = reqwest::Client::builder()
        .cookie_store(true)
        .redirect(reqwest::redirect::Policy::custom(|attempt| {
            if attempt.url().as_str().starts_with(PUBLIC) {
                attempt.stop()
            } else {
                attempt.follow()
            }
        }))
        .build()
        .unwrap();
    let page = browser.get(&to_keycloak).send().await.unwrap();
    assert!(page.status().is_success(), "{}", page.status());
    let action = form_action(&page.text().await.unwrap());
    let back = browser
        .post(&action)
        .form(&[("username", "alice"), ("password", "alice-password")])
        .send()
        .await
        .unwrap();
    assert_eq!(
        back.status(),
        StatusCode::FOUND,
        "{}",
        back.text().await.unwrap()
    );
    let callback = back.headers()[header::LOCATION]
        .to_str()
        .unwrap()
        .to_owned();

    // ...and Keycloak sends them back to sewers, signed in.
    let res = call(
        callback.strip_prefix(PUBLIC).unwrap().to_owned(),
        Some(flow),
    )
    .await;
    assert_eq!(res.status(), StatusCode::SEE_OTHER);
    assert_eq!(res.headers()[header::LOCATION], "/runs");
    let cookies: Vec<String> = res
        .headers()
        .get_all(header::SET_COOKIE)
        .iter()
        .map(|c| c.to_str().unwrap().split(';').next().unwrap().to_owned())
        .collect();
    let session = cookies
        .iter()
        .find(|c| c.starts_with("sewers_session=") && c.len() > 16)
        .expect("a session")
        .clone();
    let id_token = cookies
        .iter()
        .find(|c| c.starts_with("sewers_id_token=") && c.len() > 17)
        .expect("the ID token, to sign out with")
        .clone();
    let res = call("/api/v1/me".into(), Some(session.clone())).await;
    let me: Value =
        serde_json::from_slice(&res.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(
        me,
        json!({
            "user": "kc:alice", "kind": "person",
            "groups": ["group:kc/data-eng"],
            "admin": false, "roles": ["operator"],
        })
    );

    // Signing out ends the session at Keycloak too...
    let res = request(
        &app,
        Method::DELETE,
        "/api/v1/auth/session".into(),
        Some(format!("{session}; {id_token}")),
    )
    .await;
    assert_eq!(res.status(), StatusCode::OK);
    let out: Value =
        serde_json::from_slice(&res.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let at_keycloak = out["redirect"].as_str().expect("a redirect to Keycloak");
    let back = browser.get(at_keycloak).send().await.unwrap();
    let location = back
        .headers()
        .get(header::LOCATION)
        .map(|l| l.to_str().unwrap().to_owned());
    assert_eq!(
        location.as_deref(),
        Some(format!("{PUBLIC}/").as_str()),
        "{}",
        back.text().await.unwrap()
    );
    // ...so signing in again asks for the password.
    let res = call("/api/v1/auth/sso/kc/login".into(), None).await;
    let to_keycloak = res.headers()[header::LOCATION].to_str().unwrap().to_owned();
    let flow = res.headers()[header::SET_COOKIE]
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_owned();
    let page = browser.get(&to_keycloak).send().await.unwrap();
    assert!(page.status().is_success(), "{}", page.status());
    let action = form_action(&page.text().await.unwrap());

    // Signed in again; then an admin signs them out at Keycloak, which
    // tells sewers (back-channel logout), ending that session too.
    let back = browser
        .post(&action)
        .form(&[("username", "alice"), ("password", "alice-password")])
        .send()
        .await
        .unwrap();
    let callback = back.headers()[header::LOCATION].to_str().unwrap();
    let res = call(
        callback.strip_prefix(PUBLIC).unwrap().to_owned(),
        Some(flow),
    )
    .await;
    let session = res
        .headers()
        .get_all(header::SET_COOKIE)
        .iter()
        .map(|c| c.to_str().unwrap().split(';').next().unwrap().to_owned())
        .find(|c| c.starts_with("sewers_session=") && c.len() > 16)
        .expect("a session");
    let me = call("/api/v1/me".into(), Some(session.clone())).await;
    assert_eq!(me.status(), StatusCode::OK);

    let admin = reqwest::Client::new();
    let token: Value = admin
        .post(format!(
            "{keycloak}/realms/master/protocol/openid-connect/token"
        ))
        .form(&[
            ("grant_type", "password"),
            ("client_id", "admin-cli"),
            ("username", "admin"),
            ("password", "admin"),
        ])
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let token = token["access_token"].as_str().unwrap();
    let users: Value = admin
        .get(format!(
            "{keycloak}/admin/realms/sewers/users?username=alice&exact=true"
        ))
        .bearer_auth(token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = users[0]["id"].as_str().unwrap();
    let out = admin
        .post(format!("{keycloak}/admin/realms/sewers/users/{id}/logout"))
        .bearer_auth(token)
        .send()
        .await
        .unwrap();
    assert!(out.status().is_success(), "{}", out.status());
    let mut status = StatusCode::OK;
    for _ in 0..50 {
        status = call("/api/v1/me".into(), Some(session.clone()))
            .await
            .status();
        if status == StatusCode::UNAUTHORIZED {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    assert_eq!(status, StatusCode::UNAUTHORIZED, "still signed in");
}
