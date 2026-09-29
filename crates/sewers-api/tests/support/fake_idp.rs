//! A fake OpenID Connect provider: discovery, JWKS, an authorization
//! endpoint that signs the configured person in at once, a token endpoint
//! that checks the client secret and PKCE, and userinfo. ID tokens are
//! RS256, signed with `fixtures/idp-key.pem`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use axum::extract::{Form, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::Engine;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

pub const CLIENT_ID: &str = "sewers";
pub const CLIENT_SECRET: &str = "s3cret";

/// How the provider misbehaves, for tests of what sewers refuses.
#[derive(Default, Clone)]
pub struct Quirks {
    /// Claims to set on (or, with null, remove from) the ID token.
    pub id_token: serde_json::Map<String, Value>,
    /// Sign with a key the JWKS doesn't have.
    pub unknown_key: bool,
    /// Leave groups out of the ID token (userinfo still has them).
    pub groups_in_userinfo_only: bool,
}

#[derive(Default)]
struct Inner {
    /// Who signs in next: their claims.
    person: Value,
    quirks: Quirks,
    /// code -> (claims, nonce, code challenge, redirect uri)
    codes: HashMap<String, (Value, String, String, String)>,
    /// access token -> claims
    tokens: HashMap<String, Value>,
    counter: u64,
}

#[derive(Clone)]
pub struct FakeIdp {
    pub issuer: String,
    inner: Arc<Mutex<Inner>>,
}

impl FakeIdp {
    pub async fn start() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let issuer = format!("http://{}", listener.local_addr().unwrap());
        let idp = Self {
            issuer,
            inner: Arc::new(Mutex::new(Inner::default())),
        };
        let app = Router::new()
            .route("/.well-known/openid-configuration", get(discovery))
            .route("/jwks", get(jwks))
            .route("/authorize", get(authorize))
            .route("/token", post(token))
            .route("/userinfo", get(userinfo))
            .with_state(idp.clone());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        idp
    }

    /// The person who signs in next, by their claims (`sub` is filled in).
    pub fn sign_in_as(&self, claims: Value) {
        let mut inner = self.inner.lock().unwrap();
        inner.person = claims;
        inner.quirks = Quirks::default();
    }

    pub fn quirks(&self, quirks: Quirks) {
        self.inner.lock().unwrap().quirks = quirks;
    }
}

async fn discovery(State(idp): State<FakeIdp>) -> Json<Value> {
    let i = &idp.issuer;
    Json(json!({
        "issuer": i,
        "authorization_endpoint": format!("{i}/authorize"),
        "token_endpoint": format!("{i}/token"),
        "userinfo_endpoint": format!("{i}/userinfo"),
        "jwks_uri": format!("{i}/jwks"),
        "response_types_supported": ["code"],
        "id_token_signing_alg_values_supported": ["RS256"],
        "token_endpoint_auth_methods_supported": ["client_secret_basic", "client_secret_post"],
    }))
}

async fn jwks() -> Json<Value> {
    Json(serde_json::from_str(include_str!("../fixtures/idp-jwk.json")).unwrap())
}

async fn authorize(
    State(idp): State<FakeIdp>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    assert_eq!(q["response_type"], "code");
    assert_eq!(q["client_id"], CLIENT_ID);
    assert_eq!(q["code_challenge_method"], "S256");
    assert!(q["scope"].split(' ').any(|s| s == "openid"), "{q:?}");
    let mut inner = idp.inner.lock().unwrap();
    inner.counter += 1;
    let code = format!("code-{}", inner.counter);
    let person = inner.person.clone();
    inner.codes.insert(
        code.clone(),
        (
            person,
            q["nonce"].clone(),
            q["code_challenge"].clone(),
            q["redirect_uri"].clone(),
        ),
    );
    let sep = if q["redirect_uri"].contains('?') {
        '&'
    } else {
        '?'
    };
    Redirect::to(&format!(
        "{}{sep}code={code}&state={}",
        q["redirect_uri"], q["state"]
    ))
    .into_response()
}

fn client_ok(headers: &HeaderMap, form: &HashMap<String, String>) -> bool {
    let basic = headers
        .get(header::AUTHORIZATION)
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.strip_prefix("Basic "))
        .and_then(|b| STANDARD.decode(b).ok())
        .map(|b| String::from_utf8(b).unwrap());
    match basic {
        Some(pair) => pair == format!("{CLIENT_ID}:{CLIENT_SECRET}"),
        None => {
            form.get("client_id").map(String::as_str) == Some(CLIENT_ID)
                && form.get("client_secret").map(String::as_str) == Some(CLIENT_SECRET)
        }
    }
}

async fn token(
    State(idp): State<FakeIdp>,
    headers: HeaderMap,
    Form(form): Form<HashMap<String, String>>,
) -> Response {
    if !client_ok(&headers, &form) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "invalid_client"})),
        )
            .into_response();
    }
    let mut inner = idp.inner.lock().unwrap();
    let Some((claims, nonce, challenge, redirect_uri)) = inner.codes.remove(&form["code"]) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "invalid_grant"})),
        )
            .into_response();
    };
    let verifier = form.get("code_verifier").cloned().unwrap_or_default();
    let computed = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
    if computed != challenge || form["redirect_uri"] != redirect_uri {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "invalid_grant"})),
        )
            .into_response();
    }
    inner.counter += 1;
    let access = format!("access-{}", inner.counter);
    inner.tokens.insert(access.clone(), claims.clone());

    let now = chrono::Utc::now().timestamp();
    let mut id = claims.as_object().cloned().unwrap_or_default();
    if inner.quirks.groups_in_userinfo_only {
        id.remove("groups");
    }
    id.entry("sub").or_insert(json!("subject-1"));
    id.insert("iss".into(), json!(idp.issuer));
    id.insert("aud".into(), json!(CLIENT_ID));
    id.insert("iat".into(), json!(now));
    id.insert("exp".into(), json!(now + 300));
    id.insert("nonce".into(), json!(nonce));
    for (k, v) in &inner.quirks.id_token {
        if v.is_null() {
            id.remove(k);
        } else {
            id.insert(k.clone(), v.clone());
        }
    }
    let mut head = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256);
    head.kid = Some(
        if inner.quirks.unknown_key {
            "other-key"
        } else {
            "test-key"
        }
        .into(),
    );
    let key =
        jsonwebtoken::EncodingKey::from_rsa_pem(include_bytes!("../fixtures/idp-key.pem")).unwrap();
    let id_token = jsonwebtoken::encode(&head, &Value::Object(id), &key).unwrap();
    Json(json!({
        "access_token": access,
        "token_type": "Bearer",
        "expires_in": 300,
        "id_token": id_token,
    }))
    .into_response()
}

async fn userinfo(State(idp): State<FakeIdp>, headers: HeaderMap) -> Response {
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.strip_prefix("Bearer "))
        .unwrap_or_default()
        .to_owned();
    match idp.inner.lock().unwrap().tokens.get(&token) {
        Some(claims) => {
            let mut claims = claims.clone();
            claims["sub"] = claims.get("sub").cloned().unwrap_or(json!("subject-1"));
            Json(claims).into_response()
        }
        None => StatusCode::UNAUTHORIZED.into_response(),
    }
}
