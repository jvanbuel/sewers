//! Authentication (API token or session cookie) and who may do what.
//!
//! API clients send `Authorization: Bearer <token>`: the root token (from
//! `SEWERS_API_TOKEN`, which may do anything) or a user's token (see
//! `sewers user add`; only its hash is stored). The UI posts a token once
//! to `/api/v1/auth/session` and gets an HttpOnly session cookie naming the
//! caller and an expiry, signed with a key derived from the root token, so
//! rotating it invalidates every session and the server keeps no session
//! state. What users may do is decided by [`crate::authz`].

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::{Request, State};
use axum::http::{HeaderMap, Method, StatusCode, header};
use axum::middleware::Next;
use axum::response::Response;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, KeyInit, Mac};
use sha2::{Digest, Sha256};

use crate::authz::Rbac;
use crate::error::{ApiError, ApiResult};
use crate::store::DynStore;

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
    /// Auth is disabled: may do anything.
    Anonymous,
    /// Holds the root API token: may do anything.
    Admin,
    /// A service account (see `sewers user add`), limited by the access
    /// policy.
    User(String),
    /// A person signed in through single sign-on: `name` is
    /// `<provider>:<username>`, `groups` their groups as policy subjects
    /// (`group:<provider>/<group>`). Limited by the access policy.
    Person { name: String, groups: Vec<String> },
}

impl Principal {
    /// Who this is, as recorded (e.g. as who registered a DAG version).
    pub fn name(&self) -> &str {
        match self {
            Principal::Anonymous => "anonymous",
            Principal::Admin => "admin",
            Principal::User(name) | Principal::Person { name, .. } => name,
        }
    }

    /// The policy subjects the caller may act as: their name, and a
    /// person's groups.
    pub fn subjects(&self) -> Vec<String> {
        match self {
            Principal::Person { name, groups } => std::iter::once(name.clone())
                .chain(groups.iter().cloned())
                .collect(),
            other => vec![other.name().to_owned()],
        }
    }
}

/// What a request wants to do.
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
    /// Register a new definition of a DAG (push one, or go back to an
    /// earlier one). Only admins have it unless granted.
    Push,
    /// Manage users and access policies.
    Admin,
}

/// What an action applies to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Resource {
    /// Everything (e.g. listing all runs).
    All,
    Dag(String),
    Asset(String),
}

/// How long access rules loaded from the store are trusted before they
/// are read again (so changes made elsewhere apply within about this long).
const RULES_TTL: Duration = Duration::from_secs(1);

pub(crate) struct AuthState {
    pub auth: Auth,
    /// HMAC key for session cookies: from the store's secret (so every
    /// process sharing it agrees, and a cookie says nothing about the root
    /// token) and the root token (so rotating it ends every session).
    /// Loaded before the first request is handled
    /// ([`AuthState::ensure_session_key`]).
    session_key: std::sync::OnceLock<[u8; 32]>,
    pub secure_cookies: bool,
    store: Arc<dyn DynStore>,
    rbac: Rbac,
    /// When the rules were last loaded.
    loaded: tokio::sync::Mutex<Option<Instant>>,
    /// Sessions providers ended: key -> sessions started until then are void.
    revocations:
        std::sync::RwLock<std::collections::HashMap<String, chrono::DateTime<chrono::Utc>>>,
    /// Service accounts' token hashes, by name: a session opened with a
    /// token only lasts while the account has that token.
    user_tokens: std::sync::RwLock<std::collections::HashMap<String, String>>,
}

/// How much of a token's hash a service account's session names.
const TOKEN_PREFIX: usize = 16;

/// What a person's session says about where it came from.
#[derive(Debug, Default, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Origin {
    /// Keys under which the provider may end it (see
    /// [`sewers_core::SessionRevocation`]).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub revoke: Vec<String>,
    /// When it started, in microseconds.
    #[serde(default)]
    pub iat: i64,
    /// When it ends (Unix seconds); `None` for a token, which doesn't.
    #[serde(skip)]
    pub expires: Option<i64>,
    /// For a service account's session, the start of its token's hash.
    #[serde(skip)]
    pub token: Option<String>,
}

impl AuthState {
    pub fn new(auth: Auth, store: Arc<dyn DynStore>, secure_cookies: bool) -> Self {
        Self {
            auth,
            session_key: std::sync::OnceLock::new(),
            secure_cookies,
            store,
            rbac: Rbac::new(),
            loaded: tokio::sync::Mutex::new(None),
            revocations: std::sync::RwLock::default(),
            user_tokens: std::sync::RwLock::default(),
        }
    }

    /// Loads the session key (once): see [`AuthState::session_key`].
    pub async fn ensure_session_key(&self) -> ApiResult<()> {
        if self.session_key.get().is_some() {
            return Ok(());
        }
        let mut fresh = [0u8; 32];
        getrandom::fill(&mut fresh).map_err(|e| {
            ApiError::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("no random source: {e}"),
            )
        })?;
        let secret = self.store.session_secret(fresh).await?;
        let root = match &self.auth {
            Auth::Token(t) => t.as_str(),
            Auth::Disabled => "",
        };
        let key = Sha256::new()
            .chain_update(b"sewers-session-v3\0")
            .chain_update(secret)
            .chain_update(root.as_bytes())
            .finalize()
            .into();
        // Racing loads find the same secret, so the same key.
        let _ = self.session_key.set(key);
        Ok(())
    }

    /// Reloads users and rules from the store if they are older than
    /// [`RULES_TTL`], or now if `force`.
    pub async fn refresh(&self, force: bool) -> ApiResult<()> {
        let mut loaded = self.loaded.lock().await;
        if !force && loaded.is_some_and(|at| at.elapsed() < RULES_TTL) {
            return Ok(());
        }
        let rules = self.store.policy_rules().await?;
        let accounts = self.store.list_users().await?;
        let users = accounts.iter().map(|u| u.name.clone()).collect();
        let tokens = accounts
            .into_iter()
            .map(|u| (u.name, u.token_hash))
            .collect();
        let revocations = self
            .store
            .session_revocations()
            .await?
            .into_iter()
            .map(|r| (r.key, r.at))
            .collect();
        self.rbac.load(&rules, users).await.map_err(|e| {
            ApiError::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("cannot load the access policy: {e}"),
            )
        })?;
        *self.revocations.write().expect("not poisoned") = revocations;
        *self.user_tokens.write().expect("not poisoned") = tokens;
        *loaded = Some(Instant::now());
        Ok(())
    }

    /// Whether `principal` may perform `action` on `resource`.
    pub fn allows(&self, principal: &Principal, action: Action, resource: &Resource) -> bool {
        match principal {
            Principal::Anonymous | Principal::Admin => true,
            Principal::User(name) => self.rbac.allows(name, action, resource),
            Principal::Person { .. } => {
                self.rbac
                    .allows_any(&principal.subjects(), action, resource)
            }
        }
    }

    /// The roles `user` has, directly or through other roles.
    pub fn roles(&self, user: &str) -> Vec<String> {
        self.rbac.roles(user)
    }

    /// The roles any of `subjects` has.
    pub fn roles_of(&self, subjects: &[String]) -> Vec<String> {
        self.rbac.roles_of(subjects)
    }

    /// Who holds `token`: the root token or a user's; `None` for anyone
    /// else.
    pub async fn principal_for_token(&self, token: &str) -> ApiResult<Option<Principal>> {
        if self.token_matches(token) {
            return Ok(Some(Principal::Admin));
        }
        if matches!(self.auth, Auth::Disabled) {
            return Ok(None);
        }
        let user = self
            .store
            .user_by_token_hash(&sewers_core::token_hash(token))
            .await?;
        Ok(user.map(|u| Principal::User(u.name)))
    }

    /// Constant-time root token check (compares digests, so lengths don't
    /// leak).
    fn token_matches(&self, candidate: &str) -> bool {
        let Auth::Token(token) = &self.auth else {
            return false;
        };
        let a: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        let b: [u8; 32] = Sha256::digest(candidate.as_bytes()).into();
        a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
    }

    fn mac(&self, subject: &str, expiry: &str) -> Hmac<Sha256> {
        let key = self
            .session_key
            .get()
            .expect("the session key is loaded before any request is handled");
        <Hmac<Sha256> as KeyInit>::new_from_slice(key)
            .expect("any key length")
            .chain_update(subject.as_bytes())
            .chain_update(b"\0")
            .chain_update(expiry.as_bytes())
    }

    #[cfg(feature = "sso")]
    /// `payload`, signed: `<payload>.<signature>`, both base64url-encoded
    /// (for state kept in the browser, e.g. a sign-in in progress).
    pub fn sign(&self, payload: &str) -> String {
        let sig = self.mac("signed", payload).finalize().into_bytes();
        format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(payload),
            URL_SAFE_NO_PAD.encode(sig)
        )
    }

    #[cfg(feature = "sso")]
    /// The payload of a [`AuthState::sign`]ed value, if it is genuine.
    pub fn verified(&self, value: &str) -> Option<String> {
        let (payload, sig) = value.split_once('.')?;
        let payload = String::from_utf8(URL_SAFE_NO_PAD.decode(payload).ok()?).ok()?;
        let sig = URL_SAFE_NO_PAD.decode(sig).ok()?;
        self.mac("signed", &payload).verify_slice(&sig).ok()?;
        Some(payload)
    }

    #[cfg(feature = "sso")]
    /// Whether some policy rule names `subject`.
    pub fn names(&self, subject: &str) -> bool {
        self.rbac.names(subject)
    }

    /// A signed session for `principal` valid until `expires`:
    /// `<subject>.<expiry>.<signature>`, the subject base64url-encoded.
    #[cfg(test)]
    pub fn session_value(
        &self,
        principal: &Principal,
        expires: chrono::DateTime<chrono::Utc>,
    ) -> String {
        self.person_session_value(principal, &Origin::default(), expires)
    }

    /// [`Self::session_value`] for a session opened with `token`: a service
    /// account's lasts only while the account has that token.
    pub fn session_for_token(
        &self,
        principal: &Principal,
        token: &str,
        expires: chrono::DateTime<chrono::Utc>,
    ) -> String {
        let origin = Origin {
            token: Some(sewers_core::token_hash(token)[..TOKEN_PREFIX].to_owned()),
            ..Origin::default()
        };
        self.person_session_value(principal, &origin, expires)
    }

    /// Whether service account `name` still exists, and (for a session
    /// opened with a token) still has that token.
    fn user_holds(&self, name: &str, origin: &Origin) -> bool {
        if !self.rbac.has_user(name) {
            return false;
        }
        let Some(prefix) = &origin.token else {
            return true;
        };
        self.user_tokens
            .read()
            .expect("not poisoned")
            .get(name)
            .is_some_and(|hash| hash.starts_with(prefix.as_str()))
    }

    /// [`Self::session_value`], for a person with where it came from.
    pub(crate) fn person_session_value(
        &self,
        principal: &Principal,
        origin: &Origin,
        expires: chrono::DateTime<chrono::Utc>,
    ) -> String {
        let subject = match principal {
            // Names can't hold a `#`.
            Principal::User(name) => {
                let token = origin.token.clone().unwrap_or_else(|| {
                    self.user_tokens
                        .read()
                        .expect("not poisoned")
                        .get(name)
                        .map(|h| h[..TOKEN_PREFIX.min(h.len())].to_owned())
                        .unwrap_or_default()
                });
                format!("user:{name}#{token}")
            }
            Principal::Person { name, groups } => {
                let mut person = serde_json::json!({ "name": name, "groups": groups });
                if !origin.revoke.is_empty() {
                    person["revoke"] = serde_json::json!(origin.revoke);
                    person["iat"] = serde_json::json!(origin.iat);
                }
                format!("person:{person}")
            }
            Principal::Admin | Principal::Anonymous => "admin".to_owned(),
        };
        let expiry = expires.timestamp().to_string();
        let sig = self.mac(&subject, &expiry).finalize().into_bytes();
        format!(
            "{}.{expiry}.{}",
            URL_SAFE_NO_PAD.encode(&subject),
            URL_SAFE_NO_PAD.encode(sig)
        )
    }

    /// The principal a session value names, if it is genuine and current.
    #[cfg(test)]
    fn session_principal(&self, value: &str) -> Option<Principal> {
        self.session(value).map(|(p, _)| p)
    }

    /// Whether a provider ended the session `origin` describes.
    fn revoked(&self, origin: &Origin) -> bool {
        let revocations = self.revocations.read().expect("not poisoned");
        origin.revoke.iter().any(|key| {
            revocations
                .get(key)
                .is_some_and(|at| origin.iat <= at.timestamp_micros())
        })
    }

    /// The principal a session value names, and where it came from, if it
    /// is genuine and current.
    fn session(&self, value: &str) -> Option<(Principal, Origin)> {
        let mut parts = value.split('.');
        let (subject, expiry, sig) = (parts.next()?, parts.next()?, parts.next()?);
        if parts.next().is_some() {
            return None;
        }
        let subject = String::from_utf8(URL_SAFE_NO_PAD.decode(subject).ok()?).ok()?;
        let sig = URL_SAFE_NO_PAD.decode(sig).ok()?;
        self.mac(&subject, expiry).verify_slice(&sig).ok()?;
        let expires = expiry.parse::<i64>().ok()?;
        if expires <= chrono::Utc::now().timestamp() {
            return None;
        }
        if let Some(person) = subject.strip_prefix("person:") {
            #[derive(serde::Deserialize)]
            struct Person {
                name: String,
                groups: Vec<String>,
                #[serde(flatten)]
                origin: Origin,
            }
            let mut p: Person = serde_json::from_str(person).ok()?;
            p.origin.expires = Some(expires);
            let principal = Principal::Person {
                name: p.name,
                groups: p.groups,
            };
            return Some((principal, p.origin));
        }
        let mut origin = Origin {
            expires: Some(expires),
            ..Origin::default()
        };
        let principal = match subject.strip_prefix("user:") {
            // Sessions from before they named the token don't count.
            Some(user) => {
                let (name, token) = user.split_once('#')?;
                origin.token = Some(token.to_owned());
                Principal::User(name.to_owned())
            }
            None if subject == "admin" => Principal::Admin,
            None => return None,
        };
        Some((principal, origin))
    }

    /// Whether a request authenticated as `principal` (with a session
    /// described by `origin`) would still be let in: for streams that
    /// outlive the request that opened them.
    pub(crate) async fn still_valid(&self, principal: &Principal, origin: &Origin) -> bool {
        if origin
            .expires
            .is_some_and(|at| at <= chrono::Utc::now().timestamp())
        {
            return false;
        }
        if matches!(principal, Principal::Admin | Principal::Anonymous) {
            return true;
        }
        if let Err(e) = self.refresh(false).await {
            // Keep going on what was loaded last.
            tracing::warn!("cannot reload the access policy: {}", e.detail);
        }
        if self.revoked(origin) {
            return false;
        }
        match principal {
            Principal::User(name) => self.user_holds(name, origin),
            _ => true,
        }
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

/// Loads the session key before the request is handled.
pub(crate) async fn with_session_key(
    State(auth): State<SharedAuth>,
    req: Request,
    next: Next,
) -> Result<Response, ApiError> {
    auth.ensure_session_key().await?;
    Ok(next.run(req).await)
}

/// Establishes the [`Principal`] of every request that reaches it.
pub(crate) async fn authenticate(
    State(auth): State<SharedAuth>,
    mut req: Request,
    next: Next,
) -> Result<Response, ApiError> {
    let mut session_origin = Origin::default();
    let principal = match &auth.auth {
        Auth::Disabled => Principal::Anonymous,
        Auth::Token(_) => {
            let headers = req.headers();
            let principal = if let Some(token) = bearer(headers) {
                auth.principal_for_token(token)
                    .await?
                    .ok_or_else(ApiError::unauthorized)?
            } else if let Some(session) = session_cookie(headers) {
                let (principal, origin) =
                    auth.session(session).ok_or_else(ApiError::unauthorized)?;
                if !origin.revoke.is_empty() {
                    auth.refresh(false).await?;
                    // Signed out at the provider.
                    if auth.revoked(&origin) {
                        return Err(ApiError::unauthorized());
                    }
                }
                let reads = matches!(*req.method(), Method::GET | Method::HEAD | Method::OPTIONS);
                if !reads && !same_origin(headers) {
                    return Err(ApiError::new(
                        StatusCode::FORBIDDEN,
                        "cross-origin request refused",
                    ));
                }
                session_origin = origin;
                principal
            } else {
                return Err(ApiError::unauthorized());
            };
            // What anyone but the root may do is decided by the policy as
            // it is now (at most a second old), wherever it was changed.
            if !matches!(principal, Principal::Admin | Principal::Anonymous) {
                auth.refresh(false).await?;
            }
            if let Principal::User(name) = &principal {
                // A deleted user's sessions end with them, and a session
                // with the token it was opened with.
                if !auth.user_holds(name, &session_origin) {
                    return Err(ApiError::unauthorized());
                }
            }
            principal
        }
    };
    req.extensions_mut().insert(principal);
    req.extensions_mut().insert(session_origin);
    Ok(next.run(req).await)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn state() -> AuthState {
        let store: Arc<dyn DynStore> = Arc::new(sewers_core::MemoryStore::new());
        let auth = AuthState::new(Auth::Token("root".into()), store, false);
        // As `ensure_session_key` would, with some secret.
        auth.session_key.set([7; 32]).unwrap();
        auth
    }

    #[test]
    fn sessions_carry_a_person_and_their_groups() {
        let auth = state();
        let person = Principal::Person {
            name: "kc:alice".into(),
            groups: vec!["group:kc/data-eng".into(), "group:kc/on-call".into()],
        };
        let later = chrono::Utc::now() + chrono::TimeDelta::hours(1);
        let value = auth.session_value(&person, later);
        assert_eq!(auth.session_principal(&value), Some(person.clone()));
        assert_eq!(person.name(), "kc:alice");
        assert_eq!(
            person.subjects(),
            ["kc:alice", "group:kc/data-eng", "group:kc/on-call"]
        );

        // Tampered with, or expired: no one.
        let mut forged = value.clone();
        forged.replace_range(0..1, if value.starts_with('A') { "B" } else { "A" });
        assert_eq!(auth.session_principal(&forged), None);
        let past = chrono::Utc::now() - chrono::TimeDelta::seconds(1);
        assert_eq!(
            auth.session_principal(&auth.session_value(&person, past)),
            None
        );
        // Another key (another root token or secret: see
        // `tests/sessions.rs`) signs differently.
        let other = AuthState::new(
            Auth::Token("other".into()),
            Arc::new(sewers_core::MemoryStore::new()),
            false,
        );
        other.session_key.set([8; 32]).unwrap();
        assert_eq!(other.session_principal(&value), None);
    }
}
