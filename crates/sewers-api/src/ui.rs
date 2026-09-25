//! Serves the web UI (feature `ui`): the SvelteKit build, embedded at
//! compile time (see build.rs).
//!
//! Files are served as they are; any other non-API path gets `index.html`,
//! so client-side routes like `/dags/etl` work on reload. Hashed assets
//! under `_app/immutable/` can be cached for good; everything else is
//! revalidated so a new release shows up at once.

use axum::http::{StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};

use crate::error::ApiError;

#[derive(rust_embed::Embed)]
#[folder = "$OUT_DIR/ui"]
struct Assets;

/// The `Cache-Control` for an embedded file at `path` (no leading `/`).
pub fn cache_control(path: &str) -> &'static str {
    if path.starts_with("_app/immutable/") {
        "public, max-age=31536000, immutable"
    } else {
        "no-cache"
    }
}

fn file(path: &str) -> Option<Response> {
    let asset = Assets::get(path)?;
    let mime = mime_guess::from_path(path).first_or_octet_stream();
    Some(
        (
            [
                (header::CONTENT_TYPE, mime.as_ref().to_owned()),
                (header::CACHE_CONTROL, cache_control(path).to_owned()),
            ],
            asset.data.into_owned(),
        )
            .into_response(),
    )
}

/// The router's fallback: API paths that matched nothing are problems;
/// the rest is the UI.
pub(crate) async fn serve(uri: Uri) -> Response {
    let path = uri.path().trim_start_matches('/');
    if path == "api" || path.starts_with("api/") {
        return ApiError::not_found("no such endpoint").into_response();
    }
    if !path.is_empty()
        && let Some(res) = file(path)
    {
        return res;
    }
    if path.starts_with("_app/") {
        return (StatusCode::NOT_FOUND, "not found").into_response();
    }
    file("index.html").expect("build.rs always stages index.html")
}
