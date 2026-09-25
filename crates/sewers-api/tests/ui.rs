//! The web UI served next to the API (feature `ui`).
#![cfg(feature = "ui")]

use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use http_body_util::BodyExt;
use sewers_api::{ApiConfig, Auth};
use sewers_core::MemoryStore;
use tower::ServiceExt;

async fn get(uri: &str) -> (StatusCode, axum::http::HeaderMap, String) {
    let app = sewers_api::router(MemoryStore::new(), ApiConfig::new(Auth::Token("t".into())));
    let res = app
        .oneshot(Request::get(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let (status, headers) = (res.status(), res.headers().clone());
    let body = res.into_body().collect().await.unwrap().to_bytes();
    (status, headers, String::from_utf8_lossy(&body).into_owned())
}

#[tokio::test]
async fn serves_the_app_at_the_root_without_a_token() {
    let (status, headers, body) = get("/").await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        headers[header::CONTENT_TYPE]
            .to_str()
            .unwrap()
            .starts_with("text/html")
    );
    assert!(body.contains("<html"), "{body}");
    // Always revalidated, so a new release is picked up at once.
    assert_eq!(headers[header::CACHE_CONTROL], "no-cache");
}

#[tokio::test]
async fn client_side_routes_get_the_app() {
    let (_, _, index) = get("/").await;
    for path in ["/dags/etl", "/runs/etl__1?task=a", "/runs"] {
        let (status, _, body) = get(path).await;
        assert_eq!(status, StatusCode::OK, "{path}");
        assert_eq!(body, index, "{path}");
    }
}

#[tokio::test]
async fn missing_assets_and_api_paths_are_not_the_app() {
    let (status, _, body) = get("/_app/immutable/nope.js").await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let (status, headers, _) = get("/api/v1/nope").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(headers[header::CONTENT_TYPE], "application/problem+json");
    // The API still needs its token.
    assert_eq!(get("/api/v1/dags").await.0, StatusCode::UNAUTHORIZED);
}

#[test]
fn hashed_assets_are_cached_for_good() {
    assert_eq!(
        sewers_api::ui::cache_control("_app/immutable/chunks/x.1a2b.js"),
        "public, max-age=31536000, immutable"
    );
    assert_eq!(sewers_api::ui::cache_control("index.html"), "no-cache");
    assert_eq!(sewers_api::ui::cache_control("favicon.png"), "no-cache");
}
