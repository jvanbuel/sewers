//! Single sign-on for people: providers send them back with a code, which
//! becomes a session naming them and their groups (see
//! `docs/design/sso.md`). Service accounts keep using tokens.

use axum::http::HeaderMap;
#[cfg(feature = "sso")]
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
#[cfg(feature = "sso")]
use serde::Serialize;

#[cfg(feature = "sso")]
use crate::dto::SsoProvider;
use crate::dto::SsoProviders;
use crate::routes::AppState;

#[cfg(feature = "sso")]
pub mod config;
#[cfg(feature = "sso")]
mod github;
#[cfg(feature = "sso")]
mod oidc;

#[cfg(feature = "sso")]
pub use config::{GithubConfig, GithubUsername, OidcConfig, ProviderConfig, SsoConfig};

/// The cookie holding a sign-in in progress.
#[cfg(feature = "sso")]
const FLOW_COOKIE: &str = "sewers_sso";
/// How long a sign-in may take.
#[cfg(feature = "sso")]
const FLOW_TTL: i64 = 600;
/// The cookie holding a person's ID token, the hint for signing out at
/// their provider.
pub(crate) const ID_TOKEN_COOKIE: &str = "sewers_id_token";
/// ID tokens longer than this aren't kept (cookies hold about 4 KiB); the
/// provider then asks whether to sign out.
#[cfg(feature = "sso")]
const MAX_ID_TOKEN: usize = 3800;

#[cfg(feature = "sso")]
/// Who signed in, as the provider says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Identity {
    pub username: String,
    /// As the provider names them.
    pub groups: Vec<String>,
    /// The ID token, kept to sign out at the provider with.
    pub id_token: Option<String>,
    /// Who they are at the provider (`sub`), and their session there
    /// (`sid`): what a back-channel logout names.
    pub sub: Option<String>,
    pub sid: Option<String>,
}

#[cfg(feature = "sso")]
/// A sign-in in progress, kept (signed) in [`FLOW_COOKIE`].
#[derive(Serialize, Deserialize)]
struct Flow {
    provider: String,
    state: String,
    nonce: String,
    verifier: String,
    next: String,
    /// Unix seconds.
    exp: i64,
}

#[derive(Debug, Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
#[cfg_attr(not(feature = "sso"), allow(dead_code))]
pub(crate) struct LoginParams {
    /// Where to go once signed in: a path on this server (default `/`).
    next: Option<String>,
}

#[derive(Debug, Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
#[cfg_attr(not(feature = "sso"), allow(dead_code))]
pub(crate) struct CallbackParams {
    code: Option<String>,
    state: Option<String>,
    /// Set by the provider when it refused.
    error: Option<String>,
    error_description: Option<String>,
}

/// The providers people can sign in with (none without single sign-on).
#[utoipa::path(get, path = "/api/v1/auth/sso", tag = "auth", security(()),
    responses((status = OK, body = SsoProviders)))]
pub(crate) async fn providers(
    axum::extract::State(state): axum::extract::State<AppState>,
) -> axum::Json<SsoProviders> {
    #[cfg(feature = "sso")]
    if let Some(sso) = &state.sso {
        return axum::Json(SsoProviders {
            providers: sso
                .config
                .providers
                .iter()
                .map(|p| SsoProvider {
                    id: p.id().to_owned(),
                    name: p.display_name(),
                    login: format!("/api/v1/auth/sso/{}/login", p.id()),
                })
                .collect(),
        });
    }
    let _ = state;
    axum::Json(SsoProviders {
        providers: Vec::new(),
    })
}

/// Starts signing in with `provider`: redirects to it.
#[utoipa::path(get, path = "/api/v1/auth/sso/{provider}/login", tag = "auth", security(()),
    params(("provider" = String, Path, description = "Provider id"), LoginParams),
    responses((status = SEE_OTHER, description = "To the provider"),
        (status = NOT_FOUND, body = crate::Problem)))]
pub(crate) async fn login(
    axum::extract::State(state): axum::extract::State<AppState>,
    axum::extract::Path(provider): axum::extract::Path<String>,
    axum::extract::Query(params): axum::extract::Query<LoginParams>,
) -> Response {
    #[cfg(feature = "sso")]
    if let Some(sso) = &state.sso {
        return sso.login(&state, &provider, params.next.as_deref()).await;
    }
    let _ = (state, params);
    crate::ApiError::not_found(format!("no single sign-on provider `{provider}`")).into_response()
}

/// Where the provider sends people back: sets their session.
#[utoipa::path(get, path = "/api/v1/auth/sso/{provider}/callback", tag = "auth", security(()),
    params(("provider" = String, Path, description = "Provider id"), CallbackParams),
    responses((status = SEE_OTHER, description = "Signed in (the session cookie is set), or back to the UI with `sso_error`"),
        (status = NOT_FOUND, body = crate::Problem)))]
pub(crate) async fn callback(
    axum::extract::State(state): axum::extract::State<AppState>,
    axum::extract::Path(provider): axum::extract::Path<String>,
    axum::extract::Query(params): axum::extract::Query<CallbackParams>,
    headers: HeaderMap,
) -> Response {
    #[cfg(feature = "sso")]
    if let Some(sso) = &state.sso {
        return sso.callback(&state, &provider, params, &headers).await;
    }
    let _ = (state, params, headers);
    crate::ApiError::not_found(format!("no single sign-on provider `{provider}`")).into_response()
}

/// A back-channel logout request.
#[derive(Debug, Deserialize, utoipa::ToSchema)]
#[cfg_attr(not(feature = "sso"), allow(dead_code))]
pub(crate) struct LogoutRequest {
    /// A JWT signed by the provider naming whose sessions end.
    logout_token: String,
}

/// The provider ends sessions it signed people out of (OpenID Connect
/// Back-Channel Logout): those of the token's `sid`, or else all of its
/// `sub`'s started until now.
#[utoipa::path(post, path = "/api/v1/auth/sso/{provider}/backchannel-logout", tag = "auth", security(()),
    params(("provider" = String, Path, description = "Provider id")),
    request_body(content = LogoutRequest, content_type = "application/x-www-form-urlencoded"),
    responses((status = OK, description = "The sessions are ended"),
        (status = BAD_REQUEST, description = "Not a valid logout token (`{\"error\": \"invalid_request\"}`)"),
        (status = NOT_FOUND, body = crate::Problem)))]
pub(crate) async fn backchannel_logout(
    axum::extract::State(state): axum::extract::State<AppState>,
    axum::extract::Path(provider): axum::extract::Path<String>,
    axum::extract::Form(request): axum::extract::Form<LogoutRequest>,
) -> Response {
    #[cfg(feature = "sso")]
    if let Some(sso) = &state.sso {
        return sso
            .backchannel_logout(&state, &provider, &request.logout_token)
            .await;
    }
    let _ = (state, request);
    crate::ApiError::not_found(format!("no single sign-on provider `{provider}`")).into_response()
}

#[cfg(feature = "sso")]
/// The key under which a provider ends sessions: `<provider> sid <sid>`
/// or `<provider> sub <sub>`.
fn revocation_key(provider: &str, kind: &str, value: &str) -> String {
    format!("{provider} {kind} {value}")
}

#[cfg(feature = "sso")]
/// A path on this server to go to after signing in: `next` if it is one.
fn safe_next(next: Option<&str>) -> String {
    match next {
        Some(n)
            if n.starts_with('/')
                && !n.starts_with("//")
                && !n.contains('\\')
                && !n.chars().any(char::is_control) =>
        {
            n.to_owned()
        }
        _ => "/".to_owned(),
    }
}

#[cfg(feature = "sso")]
/// A redirect to `location`, setting `cookies`.
fn redirect(location: &str, cookies: &[String]) -> Response {
    let mut res = (
        StatusCode::SEE_OTHER,
        [(header::LOCATION, location.to_owned())],
    )
        .into_response();
    for c in cookies {
        if let Ok(v) = c.parse() {
            res.headers_mut().append(header::SET_COOKIE, v);
        }
    }
    res
}

/// A cookie holding `value` (none, with an empty one) for signing out.
pub(crate) fn id_token_cookie(secure: bool, value: &str, max_age: i64) -> String {
    let secure = if secure { "; Secure" } else { "" };
    format!(
        "{ID_TOKEN_COOKIE}={value}; Path=/api/v1/auth/session; HttpOnly; SameSite=Strict; Max-Age={max_age}{secure}"
    )
}

/// Where to send `principal` to sign out at their provider too, if it
/// says to.
pub(crate) async fn sign_out_url(
    state: &AppState,
    principal: &crate::Principal,
    headers: &HeaderMap,
) -> Option<String> {
    #[cfg(feature = "sso")]
    if let (Some(sso), crate::Principal::Person { name, .. }) = (&state.sso, principal) {
        let provider = name.split_once(':')?.0;
        let Some(Provider::Oidc(o)) = sso.providers.get(provider) else {
            return None;
        };
        if !o.signs_out_at_provider() {
            return None;
        }
        let hint = cookie(headers, ID_TOKEN_COOKIE).filter(|t| !t.is_empty());
        let back = format!("{}/", sso.config.base());
        return match o.sign_out_url(hint.as_deref(), &back).await {
            Ok(Some(url)) => Some(url),
            Ok(None) => {
                tracing::warn!(%provider, "the provider has no end session endpoint; signed out of sewers only");
                None
            }
            Err(e) => {
                tracing::warn!(%provider, "cannot sign out at the provider: {e}");
                None
            }
        };
    }
    let _ = (state, principal, headers);
    None
}

#[cfg(feature = "sso")]
fn cookie(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(';'))
        .find_map(|pair| {
            pair.trim()
                .strip_prefix(name)?
                .strip_prefix('=')
                .map(str::to_owned)
        })
}

/// URL-safe random text, `bytes` long before encoding.
#[cfg(feature = "sso")]
fn random(bytes: usize) -> String {
    use base64::Engine;
    let mut buf = vec![0u8; bytes];
    getrandom::fill(&mut buf).expect("the OS has a random source");
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(buf)
}

#[cfg(feature = "sso")]
enum Provider {
    Oidc(Box<oidc::Oidc>),
    Github(Box<github::Github>),
}

/// Single sign-on, configured.
#[cfg(feature = "sso")]
pub(crate) struct Sso {
    config: SsoConfig,
    providers: std::collections::HashMap<String, Provider>,
}

#[cfg(feature = "sso")]
impl Sso {
    pub(crate) fn new(config: SsoConfig) -> Result<Self, String> {
        let http = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(15))
            .build()
            .map_err(|e| e.to_string())?;
        let mut providers = std::collections::HashMap::new();
        for p in &config.providers {
            let secret = p.client_secret()?;
            let provider = match p {
                ProviderConfig::Oidc(c) => {
                    Provider::Oidc(Box::new(oidc::Oidc::new(c.clone(), secret, http.clone())))
                }
                ProviderConfig::Github(c) => Provider::Github(Box::new(github::Github::new(
                    c.clone(),
                    secret,
                    http.clone(),
                ))),
            };
            providers.insert(p.id().to_owned(), provider);
        }
        Ok(Self { config, providers })
    }

    fn session_ttl(&self) -> chrono::TimeDelta {
        chrono::TimeDelta::hours(i64::from(self.config.session_hours.unwrap_or(8)))
    }

    async fn backchannel_logout(&self, state: &AppState, provider: &str, token: &str) -> Response {
        let Some(p) = self.providers.get(provider) else {
            return crate::ApiError::not_found(format!("no single sign-on provider `{provider}`"))
                .into_response();
        };
        let refuse = |why: String| {
            tracing::info!(%provider, "back-channel logout refused: {why}");
            (
                StatusCode::BAD_REQUEST,
                [(header::CACHE_CONTROL, "no-store")],
                axum::Json(serde_json::json!({
                    "error": "invalid_request", "error_description": why,
                })),
            )
                .into_response()
        };
        let Provider::Oidc(o) = p else {
            return refuse("this provider doesn't sign people out here".into());
        };
        let (sub, sid) = match o.verify_logout(token).await {
            Ok(who) => who,
            Err(e) => return refuse(e),
        };
        // A session id ends that session; else all of the person's so far.
        let key = match (&sid, &sub) {
            (Some(sid), _) => revocation_key(provider, "sid", sid),
            (None, Some(sub)) => revocation_key(provider, "sub", sub),
            (None, None) => unreachable!("verify_logout checks"),
        };
        let now = chrono::Utc::now();
        if let Err(e) = state
            .store
            .revoke_sessions(&key, now, now + self.session_ttl())
            .await
        {
            tracing::error!(%provider, "cannot record a back-channel logout: {e}");
            return crate::ApiError::from(e).into_response();
        }
        // At once here; other instances within a second.
        if let Err(e) = state.auth.refresh(true).await {
            tracing::warn!(%provider, "cannot reload the access policy: {}", e.detail);
        }
        tracing::info!(%provider, sub = ?sub, sid = ?sid, "signed out by the provider");
        (StatusCode::OK, [(header::CACHE_CONTROL, "no-store")]).into_response()
    }

    fn redirect_uri(&self, provider: &str) -> String {
        format!("{}/api/v1/auth/sso/{provider}/callback", self.config.base())
    }

    fn flow_cookie(&self, state: &AppState, value: &str, max_age: i64) -> String {
        let secure = if state.auth.secure_cookies {
            "; Secure"
        } else {
            ""
        };
        // Lax, not Strict: it must come back on the provider's redirect.
        format!(
            "{FLOW_COOKIE}={value}; Path=/api/v1/auth/sso; HttpOnly; SameSite=Lax; Max-Age={max_age}{secure}"
        )
    }

    async fn login(&self, state: &AppState, provider: &str, next: Option<&str>) -> Response {
        let Some(p) = self.providers.get(provider) else {
            return crate::ApiError::not_found(format!("no single sign-on provider `{provider}`"))
                .into_response();
        };
        let flow = Flow {
            provider: provider.to_owned(),
            state: random(24),
            nonce: random(24),
            verifier: random(48),
            next: safe_next(next),
            exp: chrono::Utc::now().timestamp() + FLOW_TTL,
        };
        let challenge = {
            use base64::Engine;
            use sha2::Digest;
            base64::engine::general_purpose::URL_SAFE_NO_PAD
                .encode(sha2::Sha256::digest(flow.verifier.as_bytes()))
        };
        let url = match p {
            Provider::Oidc(o) => {
                o.authorize_url(
                    &self.redirect_uri(provider),
                    &flow.state,
                    &flow.nonce,
                    &challenge,
                )
                .await
            }
            Provider::Github(g) => {
                g.authorize_url(&self.redirect_uri(provider), &flow.state, &challenge)
            }
        };
        let url = match url {
            Ok(u) => u,
            Err(e) => {
                tracing::error!(%provider, "cannot start signing in: {e}");
                return redirect(&error_location(&e), &[]);
            }
        };
        let payload = serde_json::to_string(&flow).expect("serialises");
        let value = state.auth.sign(&payload);
        redirect(&url, &[self.flow_cookie(state, &value, FLOW_TTL)])
    }

    async fn callback(
        &self,
        state: &AppState,
        provider: &str,
        params: CallbackParams,
        headers: &HeaderMap,
    ) -> Response {
        let Some(p) = self.providers.get(provider) else {
            return crate::ApiError::not_found(format!("no single sign-on provider `{provider}`"))
                .into_response();
        };
        let clear = self.flow_cookie(state, "", 0);
        let refuse = |why: String| {
            tracing::info!(%provider, "sign-in refused: {why}");
            redirect(&error_location(&why), std::slice::from_ref(&clear))
        };
        let flow: Option<Flow> = cookie(headers, FLOW_COOKIE)
            .and_then(|v| state.auth.verified(&v))
            .and_then(|payload| serde_json::from_str(&payload).ok());
        let Some(flow) =
            flow.filter(|f| f.provider == provider && f.exp > chrono::Utc::now().timestamp())
        else {
            return refuse("this sign-in expired or wasn't started here; try again".into());
        };
        if let Some(error) = params.error {
            let detail = params.error_description.unwrap_or_default();
            return refuse(
                format!("the provider refused: {error} {detail}")
                    .trim()
                    .to_owned(),
            );
        }
        if params.state.as_deref() != Some(flow.state.as_str()) {
            return refuse("the sign-in's state doesn't match; try again".into());
        }
        let Some(code) = params.code else {
            return refuse("the provider sent no code".into());
        };
        let identity = match p {
            Provider::Oidc(o) => {
                o.identify(
                    &code,
                    &flow.verifier,
                    &flow.nonce,
                    &self.redirect_uri(provider),
                )
                .await
            }
            Provider::Github(g) => {
                g.identify(&code, &flow.verifier, &self.redirect_uri(provider))
                    .await
            }
        };
        let identity = match identity {
            Ok(i) => i,
            Err(e) => return refuse(e),
        };
        if let Err(e) = state.auth.refresh(false).await {
            return refuse(format!("cannot read the access policy: {}", e.detail));
        }
        let groups = identity
            .groups
            .iter()
            .map(|g| format!("group:{provider}/{}", g.trim_start_matches('/')))
            .filter(|g| state.auth.names(g))
            .collect();
        let principal = crate::Principal::Person {
            name: format!("{provider}:{}", identity.username),
            groups,
        };
        tracing::info!(%provider, who = %principal.name(), "signed in");
        let ttl = self.session_ttl();
        // Where the provider can end it: by session id, and by who.
        let mut revoke = Vec::new();
        if let Some(sid) = &identity.sid {
            revoke.push(revocation_key(provider, "sid", sid));
        }
        if let Some(sub) = &identity.sub {
            revoke.push(revocation_key(provider, "sub", sub));
        }
        let now = chrono::Utc::now();
        let origin = crate::auth::Origin {
            revoke,
            iat: now.timestamp_micros(),
            ..crate::auth::Origin::default()
        };
        let session = state
            .auth
            .person_session_value(&principal, &origin, now + ttl);
        let session = state.auth.set_cookie(&session, ttl.num_seconds());
        // Kept for signing out at the provider; any older one goes.
        let id_token = match identity.id_token {
            Some(t) if t.len() <= MAX_ID_TOKEN => {
                id_token_cookie(state.auth.secure_cookies, &t, ttl.num_seconds())
            }
            Some(_) => {
                tracing::info!(%provider, "the ID token is too long to keep; the provider will ask whether to sign out");
                id_token_cookie(state.auth.secure_cookies, "", 0)
            }
            None => id_token_cookie(state.auth.secure_cookies, "", 0),
        };
        redirect(&flow.next, &[clear, session, id_token])
    }
}

#[cfg(feature = "sso")]
/// Back to the UI's sign-in page, saying why.
fn error_location(why: &str) -> String {
    let encoded: String = why
        .bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect();
    format!("/?sso_error={encoded}")
}

#[cfg(feature = "sso")]
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_paths_on_this_server_are_next() {
        for (next, want) in [
            (Some("/dags/etl?tab=grid"), "/dags/etl?tab=grid"),
            (None, "/"),
            (Some("https://evil.test"), "/"),
            (Some("//evil.test"), "/"),
            (Some("/\\evil.test"), "/"),
            (Some("dags"), "/"),
        ] {
            assert_eq!(safe_next(next), want, "{next:?}");
        }
    }
}
