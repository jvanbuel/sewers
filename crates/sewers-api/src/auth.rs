//! Authentication (API token or session cookie) and the authorisation hook.
//!
//! API clients send `Authorization: Bearer <token>`. The UI posts the token
//! once to `/api/v1/auth/session` and gets an HttpOnly session cookie: an
//! expiry signed with a key derived from the token, so rotating the token
//! invalidates every session and the server keeps no session state.

use std::sync::Arc;

use axum::extract::{Request, State};
use axum::http::{HeaderMap, Method, StatusCode, header};
use axum::middleware::Next;
use axum::response::Response;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, KeyInit, Mac};
use sha2::{Digest, Sha256};

use crate::error::ApiError;

pub(crate) const SESSION_COOKIE: &str = "sewers_session";
/// How long a session lasts.
pub(crate) const SESSION_TTL: chrono::TimeDelta = chrono::TimeDelta::hours(12);

/// How callers authenticate.
#[derive(Clone)]
pub enum Auth {
    /// One shared token (e.g. from `SEWERS_API_TOKEN`).
    Token(String),
    /// Everyone may do everything; only for listening on loopback.
    Disabled,
}

/// Who is calling, as established by [`authenticate`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Principal {
    /// Auth is disabled.
    Anonymous,
    /// Holds the API token (bearer header or session cookie).
    TokenHolder,
}

/// What a request wants to do; checked by an [`Authorizer`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    /// Read DAGs, runs and task instances.
    Read,
    /// Report that an external asset was written.
    Materialize,
    /// Pause or unpause a DAG.
    Pause,
    /// Queue a run by hand.
    Trigger,
    /// Queue runs for a range of partitions.
    Backfill,
    /// Cancel a running run.
    Cancel,
    /// Clear tasks of a finished run, to run them again.
    Clear,
    /// Set tasks of a finished run to success or failure.
    Mark,
}

/// What an action applies to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Resource {
    /// Everything (e.g. listing all runs).
    All,
    Dag(String),
    Asset(String),
}

/// Decides whether a principal may perform an action. Every handler asks,
/// so role-based access control (phase 8, casbin-rs) only replaces this.
pub trait Authorizer: Send + Sync + 'static {
    fn allows(&self, principal: &Principal, action: Action, resource: &Resource) -> bool;
}

/// Anyone who authenticated may do anything.
pub struct AllowAll;

impl Authorizer for AllowAll {
    fn allows(&self, _: &Principal, _: Action, _: &Resource) -> bool {
        true
    }
}

pub(crate) struct AuthState {
    pub auth: Auth,
    /// HMAC key for session cookies, derived from the token.
    session_key: [u8; 32],
    pub authorizer: Arc<dyn Authorizer>,
    pub secure_cookies: bool,
}

impl AuthState {
    pub fn new(auth: Auth, authorizer: Arc<dyn Authorizer>, secure_cookies: bool) -> Self {
        let token = match &auth {
            Auth::Token(t) => t.as_str(),
            Auth::Disabled => "",
        };
        let session_key = Sha256::new()
            .chain_update(b"sewers-session-v1\0")
            .chain_update(token.as_bytes())
            .finalize()
            .into();
        Self {
            auth,
            session_key,
            authorizer,
            secure_cookies,
        }
    }

    /// Constant-time token check (compares digests, so lengths don't leak).
    pub fn token_matches(&self, candidate: &str) -> bool {
        let Auth::Token(token) = &self.auth else {
            return false;
        };
        let a: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        let b: [u8; 32] = Sha256::digest(candidate.as_bytes()).into();
        a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
    }

    fn mac(&self) -> Hmac<Sha256> {
        <Hmac<Sha256> as KeyInit>::new_from_slice(&self.session_key).expect("any key length")
    }

    /// A signed session value valid until `expires`.
    pub fn session_value(&self, expires: chrono::DateTime<chrono::Utc>) -> String {
        let expiry = expires.timestamp().to_string();
        let sig = self
            .mac()
            .chain_update(expiry.as_bytes())
            .finalize()
            .into_bytes();
        format!("{expiry}.{}", URL_SAFE_NO_PAD.encode(sig))
    }

    fn session_is_valid(&self, value: &str) -> bool {
        let Some((expiry, sig)) = value.split_once('.') else {
            return false;
        };
        let Ok(sig) = URL_SAFE_NO_PAD.decode(sig) else {
            return false;
        };
        let signed = self
            .mac()
            .chain_update(expiry.as_bytes())
            .verify_slice(&sig)
            .is_ok();
        signed
            && expiry
                .parse::<i64>()
                .is_ok_and(|t| t > chrono::Utc::now().timestamp())
    }

    pub fn set_cookie(&self, value: &str, max_age: i64) -> String {
        let secure = if self.secure_cookies { "; Secure" } else { "" };
        format!(
            "{SESSION_COOKIE}={value}; Path=/; HttpOnly; SameSite=Strict; Max-Age={max_age}{secure}"
        )
    }
}

pub(crate) type SharedAuth = Arc<AuthState>;

fn bearer(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(header::AUTHORIZATION)?
        .to_str()
        .ok()?
        .strip_prefix("Bearer ")
}

fn session_cookie(headers: &HeaderMap) -> Option<&str> {
    headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(';'))
        .find_map(|pair| pair.trim().strip_prefix(SESSION_COOKIE)?.strip_prefix('='))
}

/// Browsers send `Origin` with every non-GET request; when they do, it
/// must be this server (the `Host` it was asked for). Together with
/// `SameSite=Strict` this stops cross-site requests riding on the cookie.
fn same_origin(headers: &HeaderMap) -> bool {
    let Some(origin) = headers.get(header::ORIGIN).and_then(|o| o.to_str().ok()) else {
        return true;
    };
    let origin_host = origin.split_once("://").map_or(origin, |(_, rest)| rest);
    headers
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .is_some_and(|host| host == origin_host)
}

/// Establishes the [`Principal`] of every request that reaches it.
pub(crate) async fn authenticate(
    State(auth): State<SharedAuth>,
    mut req: Request,
    next: Next,
) -> Result<Response, ApiError> {
    let principal = match &auth.auth {
        Auth::Disabled => Principal::Anonymous,
        Auth::Token(_) => {
            let headers = req.headers();
            if let Some(token) = bearer(headers) {
                if !auth.token_matches(token) {
                    return Err(ApiError::unauthorized());
                }
            } else if let Some(session) = session_cookie(headers) {
                if !auth.session_is_valid(session) {
                    return Err(ApiError::unauthorized());
                }
                let reads = matches!(*req.method(), Method::GET | Method::HEAD | Method::OPTIONS);
                if !reads && !same_origin(headers) {
                    return Err(ApiError::new(
                        StatusCode::FORBIDDEN,
                        "cross-origin request refused",
                    ));
                }
            } else {
                return Err(ApiError::unauthorized());
            }
            Principal::TokenHolder
        }
    };
    req.extensions_mut().insert(principal);
    Ok(next.run(req).await)
}
