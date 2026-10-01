//! Errors as RFC 9457 `application/problem+json` responses.

use axum::Json;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use sewers_core::StoreError;
use utoipa::ToSchema;

/// An RFC 9457 problem document.
#[derive(Debug, serde::Serialize, serde::Deserialize, ToSchema)]
pub struct Problem {
    /// Always `about:blank`: the status says what kind of problem it is.
    #[serde(rename = "type")]
    pub kind: String,
    pub title: String,
    pub status: u16,
    pub detail: String,
}

/// A failed request; rendered as a [`Problem`].
#[derive(Debug)]
pub struct ApiError {
    pub status: StatusCode,
    pub detail: String,
}

impl ApiError {
    pub fn new(status: StatusCode, detail: impl Into<String>) -> Self {
        Self {
            status,
            detail: detail.into(),
        }
    }

    pub fn not_found(detail: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, detail)
    }

    pub fn bad_request(detail: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, detail)
    }

    pub fn unauthorized() -> Self {
        Self::new(
            StatusCode::UNAUTHORIZED,
            "send `Authorization: Bearer <token>` or log in at /api/v1/auth/session",
        )
    }
}

impl From<StoreError> for ApiError {
    fn from(e: StoreError) -> Self {
        let status = match &e {
            StoreError::UnknownRun(_)
            | StoreError::UnknownDag(_)
            | StoreError::UnknownAsset(_)
            | StoreError::UnknownTask { .. } => StatusCode::NOT_FOUND,
            StoreError::Invalid(_) => StatusCode::BAD_REQUEST,
            StoreError::DuplicateRun(_)
            | StoreError::Conflict { .. }
            | StoreError::RunActive(_)
            | StoreError::RunFinished(_)
            | StoreError::ExternalAsset(_)
            | StoreError::DuplicateUser(_)
            | StoreError::DuplicateBackfill(_)
            | StoreError::NotArchived(_)
            | StoreError::UnknownPool(_)
            | StoreError::UnknownInput(_)
            | StoreError::LocationTaken { .. }
            | StoreError::AssetProducedElsewhere { .. } => StatusCode::CONFLICT,
            _ => {
                tracing::error!("store error: {e}");
                return Self::new(StatusCode::INTERNAL_SERVER_ERROR, "storage error");
            }
        };
        Self::new(status, e.to_string())
    }
}

impl From<sewers_core::ops::OpsError> for ApiError {
    fn from(e: sewers_core::ops::OpsError) -> Self {
        use sewers_core::ops::OpsError as E;
        match e {
            E::Store(e) => e.into(),
            e => Self::bad_request(e.to_string()),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let problem = Problem {
            kind: "about:blank".into(),
            title: self.status.canonical_reason().unwrap_or("Error").to_owned(),
            status: self.status.as_u16(),
            detail: self.detail,
        };
        (
            self.status,
            [(header::CONTENT_TYPE, "application/problem+json")],
            Json(problem),
        )
            .into_response()
    }
}

pub type ApiResult<T> = Result<T, ApiError>;
