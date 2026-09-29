//! Browser sessions: signed with a secret the store keeps (so every API
//! process sharing it accepts them, and they say nothing about the root
//! token), and bound to the token they were opened with.

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use sewers_api::{ApiConfig, Auth};
use sewers_core::{MemoryStore, MetadataStore, User};
use tower::ServiceExt;

const ROOT: &str = "root-token";

fn api(store: &MemoryStore) -> Router {
    sewers_api::router(store.clone(), ApiConfig::new(Auth::Token(ROOT.into())))
}

/// Logs in with `token`: the session cookie (`name=value`).
async fn log_in(app: &Router, token: &str) -> Option<String> {
    let res = app
        .clone()
        .oneshot(
            Request::post("/api/v1/auth/session")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(format!(r#"{{"token":"{token}"}}"#)))
                .unwrap(),
        )
        .await
        .unwrap();
    if res.status() != StatusCode::NO_CONTENT {
        return None;
    }
    let cookie = res.headers()[header::SET_COOKIE].to_str().unwrap();
    Some(cookie.split(';').next().unwrap().to_owned())
}

async fn me(app: &Router, cookie: &str) -> StatusCode {
    app.clone()
        .oneshot(
            Request::get("/api/v1/me")
                .header(header::COOKIE, cookie)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap()
        .status()
}

async fn add_user(store: &MemoryStore, name: &str, token: &str) {
    store
        .create_user(&User {
            name: name.into(),
            token_hash: sewers_core::token_hash(token),
            created_at: chrono::Utc::now(),
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn processes_sharing_a_store_accept_each_others_sessions() {
    let store = MemoryStore::new();
    let (a, b) = (api(&store), api(&store));
    let session = log_in(&a, ROOT).await.expect("logged in");
    assert_eq!(me(&b, &session).await, StatusCode::OK);
}

#[tokio::test]
async fn the_root_token_alone_cant_make_a_session() {
    // Same root token, another store (so another secret): what one signs,
    // the other refuses. Knowing, or guessing, the token isn't enough.
    let (ours, theirs) = (MemoryStore::new(), MemoryStore::new());
    let forged = log_in(&api(&theirs), ROOT).await.expect("logged in");
    assert_eq!(me(&api(&ours), &forged).await, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn a_recreated_service_account_doesnt_get_its_old_sessions() {
    let store = MemoryStore::new();
    let app = api(&store);
    add_user(&store, "ci", "leaked-token").await;
    let stolen = log_in(&app, "leaked-token").await.expect("logged in");
    assert_eq!(me(&app, &stolen).await, StatusCode::OK);
    // The token leaked: the account is removed and made again, with a new
    // token. The session opened with the old one stays dead.
    store.delete_user("ci").await.unwrap();
    add_user(&store, "ci", "new-token").await;
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    assert_eq!(me(&app, &stolen).await, StatusCode::UNAUTHORIZED);
    let fresh = log_in(&app, "new-token").await.expect("logged in");
    assert_eq!(me(&app, &fresh).await, StatusCode::OK);
}
