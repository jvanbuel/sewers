//! Signing in through an OpenID Connect provider (a fake one): the
//! redirect dance, what is checked, and what the person may do after.
#![cfg(feature = "sso")]

#[path = "support/fake_idp.rs"]
mod fake_idp;

use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use fake_idp::{CLIENT_ID, CLIENT_SECRET, FakeIdp, Quirks};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use sewers_api::sso::SsoConfig;
use sewers_api::{ApiConfig, Auth};
use sewers_core::{Dag, MemoryStore, MetadataStore, PolicyRule, RunnerRegistry};
use tower::ServiceExt;

const PUBLIC: &str = "http://sewers.test";

struct Api {
    app: Router,
    idp: FakeIdp,
}

fn rule(ptype: &str, values: &[&str]) -> PolicyRule {
    PolicyRule {
        ptype: ptype.into(),
        values: values.iter().map(|v| (*v).to_owned()).collect(),
    }
}

/// The API with one provider, `kc`, configured with `extra` YAML.
async fn api(extra: &str) -> Api {
    let idp = FakeIdp::start().await;
    let store = MemoryStore::new();
    let spec = Dag::from_yaml_str(
        "name: etl\ntasks:\n  - { id: a, run: { type: empty } }\n",
        std::path::Path::new("/"),
        &RunnerRegistry::new(),
    )
    .unwrap()
    .spec()
    .clone();
    store.register_dag(&spec, "t").await.unwrap();
    store
        .add_policy_rule(&rule("g", &["group:kc/data-eng", "operator"]))
        .await
        .unwrap();
    store
        .add_policy_rule(&rule("g", &["kc:carol", "viewer"]))
        .await
        .unwrap();
    let yaml = format!(
        "public_url: {PUBLIC}\nproviders:\n  - id: kc\n    name: Keycloak\n    type: oidc\n    issuer: {}\n    client_id: {CLIENT_ID}\n    client_secret: {CLIENT_SECRET}\n{extra}",
        idp.issuer
    );
    let sso: SsoConfig = SsoConfig::from_yaml(&yaml).unwrap();
    let config = ApiConfig::new(Auth::Token("root".into()))
        .with_sso(sso)
        .unwrap();
    Api {
        app: sewers_api::router(store, config),
        idp,
    }
}

struct Reply {
    status: StatusCode,
    location: Option<String>,
    cookies: Vec<String>,
    body: Value,
}

impl Api {
    async fn call(&self, method: Method, uri: &str, cookie: Option<&str>) -> Reply {
        let mut req = Request::builder().method(method).uri(uri);
        if let Some(c) = cookie {
            req = req.header(header::COOKIE, c);
        }
        let res = self
            .app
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
            .map(|c| c.to_str().unwrap().to_owned())
            .collect();
        let bytes = res.into_body().collect().await.unwrap().to_bytes();
        Reply {
            status,
            location,
            cookies,
            body: serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        }
    }

    /// Signs in through the provider, landing on `next`: the reply to the
    /// callback.
    async fn sign_in(&self, next: &str) -> Reply {
        let login = self
            .call(
                Method::GET,
                &format!("/api/v1/auth/sso/kc/login?next={}", urlencode(next)),
                None,
            )
            .await;
        assert_eq!(login.status, StatusCode::SEE_OTHER, "{:?}", login.body);
        let to_idp = login.location.unwrap();
        assert!(to_idp.starts_with(&self.idp.issuer), "{to_idp}");
        let flow = cookie_pair(&login.cookies, "sewers_sso").expect("a flow cookie");
        // The browser at the provider, which sends it back.
        let back = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap()
            .get(&to_idp)
            .send()
            .await
            .unwrap();
        let callback = back.headers()[header::LOCATION]
            .to_str()
            .unwrap()
            .to_owned();
        let path = callback
            .strip_prefix(PUBLIC)
            .unwrap_or_else(|| panic!("{callback}"));
        self.call(Method::GET, path, Some(&flow)).await
    }
}

fn urlencode(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

/// `name=value` of the cookie `name` among `Set-Cookie` headers.
fn cookie_pair(cookies: &[String], name: &str) -> Option<String> {
    cookies
        .iter()
        .find(|c| c.starts_with(&format!("{name}=")))
        .map(|c| c.split(';').next().unwrap().to_owned())
}

fn alice() -> Value {
    json!({
        "sub": "f3a1",
        "preferred_username": "alice",
        "email": "alice@acme.com",
        "email_verified": true,
        "groups": ["/data-eng", "/lunch-club"],
    })
}

#[tokio::test]
async fn people_sign_in_and_their_groups_grant_access() {
    let api = api("    username_claim: preferred_username\n").await;
    api.idp.sign_in_as(alice());
    let done = api.sign_in("/dags/etl").await;
    assert_eq!(done.status, StatusCode::SEE_OTHER);
    assert_eq!(done.location.as_deref(), Some("/dags/etl"));
    let session = cookie_pair(&done.cookies, "sewers_session").expect("a session");

    let me = api.call(Method::GET, "/api/v1/me", Some(&session)).await;
    assert_eq!(
        me.body,
        json!({
            "user": "kc:alice", "kind": "person",
            // Only the groups some rule names.
            "groups": ["group:kc/data-eng"],
            "admin": false, "roles": ["operator"],
        })
    );
    // An operator, through their group.
    let dags = api.call(Method::GET, "/api/v1/dags", Some(&session)).await;
    assert_eq!(dags.body["dags"][0]["name"], "etl", "{:?}", dags.body);
    let detail = api
        .call(Method::GET, "/api/v1/dags/etl", Some(&session))
        .await;
    assert!(
        detail.body["allowed"]
            .as_array()
            .unwrap()
            .contains(&json!("trigger")),
        "{:?}",
        detail.body
    );

    // Someone without a group rule gets only their own rules.
    api.idp.sign_in_as(json!({
        "preferred_username": "carol", "email": "carol@acme.com", "email_verified": true,
        "groups": ["/lunch-club"],
    }));
    let done = api.sign_in("/").await;
    let session = cookie_pair(&done.cookies, "sewers_session").unwrap();
    let me = api.call(Method::GET, "/api/v1/me", Some(&session)).await;
    assert_eq!(me.body["user"], "kc:carol");
    assert_eq!(me.body["groups"], json!([]));
    assert_eq!(me.body["roles"], json!(["viewer"]));
}

#[tokio::test]
async fn providers_are_listed_for_the_sign_in_page() {
    let api = api("").await;
    let list = api.call(Method::GET, "/api/v1/auth/sso", None).await;
    assert_eq!(list.status, StatusCode::OK);
    assert_eq!(
        list.body,
        json!({ "providers": [{
            "id": "kc", "name": "Keycloak",
            "login": "/api/v1/auth/sso/kc/login",
        }] })
    );
    let unknown = api
        .call(Method::GET, "/api/v1/auth/sso/nope/login", None)
        .await;
    assert_eq!(unknown.status, StatusCode::NOT_FOUND);
}

/// A failed sign-in: back to the UI with the reason, and no session.
fn refused(reply: &Reply, says: &str) {
    assert_eq!(reply.status, StatusCode::SEE_OTHER, "{:?}", reply.body);
    let to = reply.location.as_deref().unwrap();
    assert!(to.starts_with("/?sso_error="), "{to}");
    let reason = to.to_lowercase().replace("%20", " ");
    assert!(reason.contains(says), "{to}");
    assert!(cookie_pair(&reply.cookies, "sewers_session").is_none());
}

#[tokio::test]
async fn forged_or_mismatched_callbacks_are_refused() {
    let api = api("").await;
    api.idp.sign_in_as(alice());

    // A callback nobody started here (no flow cookie), or for another flow.
    let bare = api
        .call(
            Method::GET,
            "/api/v1/auth/sso/kc/callback?code=x&state=y",
            None,
        )
        .await;
    refused(&bare, "sign-in");
    let login = api
        .call(Method::GET, "/api/v1/auth/sso/kc/login", None)
        .await;
    let flow = cookie_pair(&login.cookies, "sewers_sso").unwrap();
    let wrong_state = api
        .call(
            Method::GET,
            "/api/v1/auth/sso/kc/callback?code=x&state=y",
            Some(&flow),
        )
        .await;
    refused(&wrong_state, "state");
    // The provider said no.
    let denied = api
        .call(
            Method::GET,
            "/api/v1/auth/sso/kc/callback?error=access_denied&state=y",
            Some(&flow),
        )
        .await;
    refused(&denied, "access_denied");

    // ID tokens that aren't for us, aren't current, don't answer our
    // nonce, or aren't signed by the provider's keys.
    for (quirks, says) in [
        (json!({ "aud": "someone-else" }), "id token"),
        (json!({ "iss": "http://evil.test" }), "id token"),
        (json!({ "exp": 1000 }), "id token"),
        (json!({ "nonce": "replayed" }), "nonce"),
    ] {
        api.idp.sign_in_as(alice());
        api.idp.quirks(Quirks {
            id_token: quirks.as_object().unwrap().clone(),
            ..Quirks::default()
        });
        refused(&api.sign_in("/").await, says);
    }
    api.idp.sign_in_as(alice());
    api.idp.quirks(Quirks {
        unknown_key: true,
        ..Quirks::default()
    });
    refused(&api.sign_in("/").await, "id token");
}

#[tokio::test]
async fn emails_must_be_verified_and_in_an_allowed_domain() {
    let api = api("    allowed_domains: [acme.com]\n").await;
    // The username is the email by default.
    api.idp.sign_in_as(alice());
    let done = api.sign_in("/").await;
    let session = cookie_pair(&done.cookies, "sewers_session").expect("signed in");
    let me = api.call(Method::GET, "/api/v1/me", Some(&session)).await;
    assert_eq!(me.body["user"], "kc:alice@acme.com");

    api.idp
        .sign_in_as(json!({ "email": "mallory@evil.com", "email_verified": true }));
    refused(&api.sign_in("/").await, "domain");
    api.idp
        .sign_in_as(json!({ "email": "alice@acme.com", "email_verified": false }));
    refused(&api.sign_in("/").await, "verified");
    api.idp.sign_in_as(json!({ "name": "no email" }));
    refused(&api.sign_in("/").await, "email");
}

#[tokio::test]
async fn groups_come_from_userinfo_when_the_id_token_lacks_them() {
    let api = api("    username_claim: preferred_username\n").await;
    api.idp.sign_in_as(alice());
    api.idp.quirks(Quirks {
        groups_in_userinfo_only: true,
        ..Quirks::default()
    });
    let done = api.sign_in("/").await;
    let session = cookie_pair(&done.cookies, "sewers_session").expect("signed in");
    let me = api.call(Method::GET, "/api/v1/me", Some(&session)).await;
    assert_eq!(me.body["groups"], json!(["group:kc/data-eng"]));
}

#[tokio::test]
async fn sign_in_only_returns_to_pages_of_this_server() {
    let api = api("").await;
    for next in [
        "https://evil.test/x",
        "//evil.test/x",
        "javascript:alert(1)",
    ] {
        api.idp.sign_in_as(alice());
        let done = api.sign_in(next).await;
        assert_eq!(done.location.as_deref(), Some("/"), "{next}");
    }
}
