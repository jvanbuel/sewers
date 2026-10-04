//! The issuer's documents: with an identity, the API serves its discovery
//! document and the store's public keys, to anyone, where the issuer URL
//! says, for cloud providers and Vault to verify tasks' tokens with.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use sewers_api::{ApiConfig, Auth};
use sewers_core::{IdentityConfig, KeyAddition, MemoryStore, MetadataStore};
use tower::ServiceExt;

fn config(issuer: &str) -> IdentityConfig {
    serde_yaml_ng::from_str(&format!("issuer: {issuer}\n")).unwrap()
}

async fn get(app: &axum::Router, uri: &str) -> (StatusCode, serde_json::Value) {
    let res = app
        .clone()
        .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = res.status();
    let body = res.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&body).unwrap_or_default())
}

#[tokio::test]
async fn the_issuer_publishes_its_documents_without_authentication() {
    let store = MemoryStore::new();
    let key = sewers_identity::generate_key().unwrap();
    store
        .add_identity_key(key.clone(), KeyAddition::IfNone)
        .await
        .unwrap();
    let app = sewers_api::router(
        store,
        ApiConfig::new(Auth::Token("root".into()))
            .with_identity(config("https://sewers.example.com")),
    );
    let (status, doc) = get(&app, "/.well-known/openid-configuration").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(doc["issuer"], "https://sewers.example.com");
    assert_eq!(
        doc["jwks_uri"],
        "https://sewers.example.com/.well-known/jwks.json"
    );

    let (status, jwks) = get(&app, "/.well-known/jwks.json").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(jwks["keys"].as_array().unwrap().len(), 1);
    assert_eq!(jwks["keys"][0]["kid"], key.kid.as_str());
    assert_eq!(jwks["keys"][0], key.public_jwk);
}

#[tokio::test]
async fn an_issuer_with_a_path_is_served_under_it() {
    let app = sewers_api::router(
        MemoryStore::new(),
        ApiConfig::new(Auth::Token("root".into()))
            .with_identity(config("https://example.com/sewers/oidc")),
    );
    let (status, doc) = get(&app, "/sewers/oidc/.well-known/openid-configuration").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        doc["jwks_uri"],
        "https://example.com/sewers/oidc/.well-known/jwks.json"
    );
    // No keys yet (no scheduler has needed one): an empty set.
    let (status, jwks) = get(&app, "/sewers/oidc/.well-known/jwks.json").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(jwks, serde_json::json!({ "keys": [] }));
}

#[tokio::test]
async fn without_an_identity_there_is_no_issuer() {
    let app = sewers_api::router(
        MemoryStore::new(),
        ApiConfig::new(Auth::Token("root".into())),
    );
    // Not found (or the web UI's page, when it is served).
    let (_, doc) = get(&app, "/.well-known/openid-configuration").await;
    assert!(doc.get("issuer").is_none(), "{doc}");
}
