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

/// The API with one provider, `kc`, configured with `extra` YAML (in
/// which `GRAPH` is the fake Microsoft Graph's URL, and `CLOUD_IDENTITY`
/// the fake Cloud Identity's).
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
        "public_url: {PUBLIC}\nproviders:\n  - id: kc\n    name: Keycloak\n    type: oidc\n    issuer: {}\n    client_id: {CLIENT_ID}\n    client_secret: {CLIENT_SECRET}\n{}",
        idp.issuer,
        extra
            .replace("GRAPH", &format!("{}/graph", idp.issuer))
            .replace("CLOUD_IDENTITY", &format!("{}/cloudidentity", idp.issuer)),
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
    // A provider that doesn't say whether it verified the email: not
    // trusted with a name or a domain.
    api.idp.sign_in_as(json!({ "email": "alice@acme.com" }));
    refused(&api.sign_in("/").await, "verified");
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

#[tokio::test]
async fn entras_group_overage_is_followed_through_graph() {
    let api = api("    username_claim: preferred_username\n    graph_url: GRAPH\n").await;
    // Too many groups for the token: Graph has them.
    api.idp.sign_in_as(alice());
    api.idp.quirks(Quirks {
        overage: true,
        ..Quirks::default()
    });
    let done = api.sign_in("/").await;
    let session = cookie_pair(&done.cookies, "sewers_session").expect("signed in");
    let me = api.call(Method::GET, "/api/v1/me", Some(&session)).await;
    assert_eq!(me.body["groups"], json!(["group:kc/data-eng"]));
    assert_eq!(me.body["roles"], json!(["operator"]));
    assert_eq!(api.idp.graph_calls(), 1);

    // Graph refuses: signed in, without the groups.
    api.idp.sign_in_as(alice());
    api.idp.quirks(Quirks {
        overage: true,
        graph_refuses: true,
        ..Quirks::default()
    });
    let done = api.sign_in("/").await;
    let session = cookie_pair(&done.cookies, "sewers_session").expect("signed in");
    let me = api.call(Method::GET, "/api/v1/me", Some(&session)).await;
    assert_eq!(me.body["user"], "kc:alice");
    assert_eq!(me.body["groups"], json!([]));
}

#[tokio::test]
async fn only_microsofts_overage_goes_to_graph() {
    // Neither a Microsoft issuer nor a `graph_url`: the access token stays
    // here.
    let api = api("    username_claim: preferred_username\n").await;
    api.idp.sign_in_as(alice());
    api.idp.quirks(Quirks {
        overage: true,
        ..Quirks::default()
    });
    let done = api.sign_in("/").await;
    let session = cookie_pair(&done.cookies, "sewers_session").expect("signed in");
    let me = api.call(Method::GET, "/api/v1/me", Some(&session)).await;
    assert_eq!(me.body["groups"], json!([]));
    assert_eq!(api.idp.graph_calls(), 0);
}

/// All `name=value` pairs of `Set-Cookie` headers, joined for a `Cookie`.
fn cookie_header(cookies: &[String]) -> String {
    cookies
        .iter()
        .map(|c| c.split(';').next().unwrap())
        .filter(|c| !c.ends_with('='))
        .collect::<Vec<_>>()
        .join("; ")
}

#[tokio::test]
async fn signing_out_ends_the_session_at_the_provider_too() {
    let api = api("    sign_out_at_provider: true\n").await;
    api.idp.sign_in_as(alice());
    let done = api.sign_in("/").await;
    let cookies = cookie_header(&done.cookies);
    assert!(cookies.contains("sewers_id_token="), "{cookies}");

    let out = api
        .call(Method::DELETE, "/api/v1/auth/session", Some(&cookies))
        .await;
    assert_eq!(out.status, StatusCode::OK, "{:?}", out.body);
    // Both cookies are dropped here...
    for name in ["sewers_session", "sewers_id_token"] {
        let c = out
            .cookies
            .iter()
            .find(|c| c.starts_with(&format!("{name}=;")))
            .unwrap_or_else(|| panic!("{name} cleared: {:?}", out.cookies));
        assert!(c.contains("Max-Age=0"), "{c}");
    }
    // ...and the browser goes on to the provider, which sends it back.
    let at_idp = out.body["redirect"].as_str().expect("a redirect");
    assert!(at_idp.starts_with(&format!("{}/logout?", api.idp.issuer)));
    let back = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap()
        .get(at_idp)
        .send()
        .await
        .unwrap();
    assert_eq!(back.headers()[header::LOCATION], format!("{PUBLIC}/"));
    assert_eq!(api.idp.signed_out(), ["f3a1"]);
}

#[tokio::test]
async fn by_default_signing_out_ends_only_the_sewers_session() {
    let plain = api("").await;
    plain.idp.sign_in_as(alice());
    let done = plain.sign_in("/").await;
    let cookies = cookie_header(&done.cookies);
    assert!(!cookies.contains("sewers_id_token"), "{cookies}");
    let out = plain
        .call(Method::DELETE, "/api/v1/auth/session", Some(&cookies))
        .await;
    assert_eq!(out.status, StatusCode::OK);
    assert_eq!(out.body, json!({ "redirect": null }));

    // Nor for tokens, whatever the providers say.
    let other = api("    sign_out_at_provider: true\n").await;
    let login = other
        .app
        .clone()
        .oneshot(
            Request::post("/api/v1/auth/session")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"token":"root"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    let session = login.headers()[header::SET_COOKIE].to_str().unwrap();
    let session = session.split(';').next().unwrap();
    let out = other
        .call(Method::DELETE, "/api/v1/auth/session", Some(session))
        .await;
    assert_eq!(out.status, StatusCode::OK);
    assert_eq!(out.body, json!({ "redirect": null }));
}

const GROUPS_SCOPE: &str = "https://www.googleapis.com/auth/cloud-identity.groups.readonly";

fn bob_at_google() -> Value {
    json!({
        "sub": "g-bob", "email": "bob@acme.com", "email_verified": true,
        // At Google, only Cloud Identity has these.
        "groups": ["lunch-club", "data-eng"],
    })
}

#[tokio::test]
async fn google_workspace_groups_come_from_cloud_identity() {
    let api = api(&format!(
        "    scopes: [openid, email, '{GROUPS_SCOPE}']\n    cloud_identity_url: CLOUD_IDENTITY\n"
    ))
    .await;
    api.idp.sign_in_as(bob_at_google());
    api.idp.quirks(Quirks {
        google: true,
        ..Quirks::default()
    });
    let done = api.sign_in("/").await;
    let session = cookie_pair(&done.cookies, "sewers_session").expect("signed in");
    let me = api.call(Method::GET, "/api/v1/me", Some(&session)).await;
    assert_eq!(me.body["user"], "kc:bob@acme.com");
    // Both pages read; the group a rule names kept.
    assert_eq!(me.body["groups"], json!(["group:kc/data-eng"]));
    assert_eq!(api.idp.cloud_identity_calls(), 2);
}

#[tokio::test]
async fn cloud_identity_is_only_asked_with_its_scope_and_for_google() {
    // Without the scope, the access token can't read groups: not asked.
    let no_scope = api("    cloud_identity_url: CLOUD_IDENTITY\n").await;
    no_scope.idp.sign_in_as(bob_at_google());
    no_scope.idp.quirks(Quirks {
        google: true,
        ..Quirks::default()
    });
    let done = no_scope.sign_in("/").await;
    let session = cookie_pair(&done.cookies, "sewers_session").expect("signed in");
    let me = no_scope
        .call(Method::GET, "/api/v1/me", Some(&session))
        .await;
    assert_eq!(me.body["groups"], json!([]));
    assert_eq!(no_scope.idp.cloud_identity_calls(), 0);

    // Nor for an issuer other than Google's, unless `cloud_identity_url`
    // says: the access token stays here.
    let api = api(&format!("    scopes: [openid, email, '{GROUPS_SCOPE}']\n")).await;
    api.idp.sign_in_as(bob_at_google());
    api.idp.quirks(Quirks {
        google: true,
        ..Quirks::default()
    });
    let done = api.sign_in("/").await;
    assert!(cookie_pair(&done.cookies, "sewers_session").is_some());
    assert_eq!(api.idp.cloud_identity_calls(), 0);
}

impl Api {
    /// The provider's back-channel logout request.
    async fn backchannel_logout(&self, token: &str) -> Reply {
        let res = self
            .app
            .clone()
            .oneshot(
                Request::post("/api/v1/auth/sso/kc/backchannel-logout")
                    .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                    .body(Body::from(format!("logout_token={token}")))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = res.status();
        let cache = res.headers().get(header::CACHE_CONTROL).cloned();
        let bytes = res.into_body().collect().await.unwrap().to_bytes();
        if status == StatusCode::OK {
            assert_eq!(cache.unwrap(), "no-store");
        }
        Reply {
            status,
            location: None,
            cookies: Vec::new(),
            body: serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        }
    }

    /// Signs `claims` in; their session cookie.
    async fn session_of(&self, claims: Value) -> String {
        self.idp.sign_in_as(claims);
        let done = self.sign_in("/").await;
        cookie_pair(&done.cookies, "sewers_session").expect("signed in")
    }

    async fn status_of(&self, session: &str) -> StatusCode {
        self.call(Method::GET, "/api/v1/me", Some(session))
            .await
            .status
    }
}

fn alice_in(sid: &str) -> Value {
    let mut claims = alice();
    claims["sid"] = json!(sid);
    claims
}

#[tokio::test]
async fn the_provider_signs_people_out_of_sewers() {
    let api = api("").await;
    let laptop = api.session_of(alice_in("sid-laptop")).await;
    let phone = api.session_of(alice_in("sid-phone")).await;
    assert_eq!(api.status_of(&laptop).await, StatusCode::OK);

    // Signed out on the laptop at the provider: that session ends.
    let token = api
        .idp
        .logout_token(json!({ "sub": "f3a1", "sid": "sid-laptop" }));
    assert_eq!(api.backchannel_logout(&token).await.status, StatusCode::OK);
    assert_eq!(api.status_of(&laptop).await, StatusCode::UNAUTHORIZED);
    assert_eq!(api.status_of(&phone).await, StatusCode::OK);

    // Without a session id: all of theirs started until now.
    let token = api.idp.logout_token(json!({ "sub": "f3a1" }));
    assert_eq!(api.backchannel_logout(&token).await.status, StatusCode::OK);
    assert_eq!(api.status_of(&phone).await, StatusCode::UNAUTHORIZED);
    // Signing in again works.
    let again = api.session_of(alice_in("sid-laptop-2")).await;
    assert_eq!(api.status_of(&again).await, StatusCode::OK);
}

#[tokio::test]
async fn only_genuine_logout_tokens_sign_anyone_out() {
    let api = api("").await;
    let session = api.session_of(alice_in("sid-1")).await;
    for (claims, why) in [
        (json!({ "sub": "f3a1", "aud": "someone-else" }), "audience"),
        (
            json!({ "sub": "f3a1", "iss": "http://evil.test" }),
            "issuer",
        ),
        (
            json!({ "sub": "f3a1", "nonce": "n" }),
            "a nonce: an ID token",
        ),
        (json!({ "sub": "f3a1", "events": null }), "no logout event"),
        (
            json!({ "sub": "f3a1", "events": { "other": {} } }),
            "another event",
        ),
        (json!({ "iat": null, "sub": "f3a1" }), "no iat"),
        // Without an expiry, a captured token could be replayed forever.
        (json!({ "exp": null, "sub": "f3a1" }), "no exp"),
        (json!({}), "neither sub nor sid"),
    ] {
        let token = api.idp.logout_token(claims);
        let reply = api.backchannel_logout(&token).await;
        assert_eq!(reply.status, StatusCode::BAD_REQUEST, "{why}");
        assert_eq!(reply.body["error"], "invalid_request", "{why}");
    }
    // Not signed by the provider.
    let token = api.idp.logout_token(json!({ "sub": "f3a1" }));
    let (head, rest) = token.split_once('.').unwrap();
    let (_, sig) = rest.split_once('.').unwrap();
    let forged = format!(
        "{head}.{}.{sig}",
        base64::Engine::encode(
            &base64::engine::general_purpose::URL_SAFE_NO_PAD,
            br#"{"sub":"f3a1","aud":"sewers","iss":"x","iat":1,"events":{"http://schemas.openid.net/event/backchannel-logout":{}}}"#
        )
    );
    assert_eq!(
        api.backchannel_logout(&forged).await.status,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        api.backchannel_logout("not-a-jwt").await.status,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(api.status_of(&session).await, StatusCode::OK);
}

#[tokio::test]
async fn open_event_streams_end_when_the_provider_signs_people_out() {
    let api = api("").await;
    let session = api.session_of(alice_in("sid-1")).await;
    let res = api
        .app
        .clone()
        .oneshot(
            Request::get("/api/v1/events")
                .header(header::COOKIE, &session)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let mut body = res.into_body();
    // The stream's greeting...
    let hello = tokio::time::timeout(std::time::Duration::from_secs(2), body.frame())
        .await
        .expect("a hello")
        .unwrap()
        .unwrap();
    assert!(
        String::from_utf8_lossy(hello.data_ref().unwrap()).contains("hello"),
        "{hello:?}"
    );
    // ...then signed out at the provider: the stream ends, soon.
    let token = api
        .idp
        .logout_token(json!({ "sub": "f3a1", "sid": "sid-1" }));
    assert_eq!(api.backchannel_logout(&token).await.status, StatusCode::OK);
    let ended = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            match body.frame().await {
                None => break,
                Some(Ok(_)) => continue,
                Some(Err(e)) => panic!("{e}"),
            }
        }
    })
    .await;
    assert!(ended.is_ok(), "the stream is still open");
}
