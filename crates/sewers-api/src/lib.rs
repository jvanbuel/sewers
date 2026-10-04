//! The sewers REST API: axum handlers over any [`MetadataStore`], with an
//! OpenAPI spec generated from the same code (utoipa).
//!
//! It only talks to the store, so it can run inside `sewers serve` or as a
//! separate process next to (or away from) the schedulers.
//!
//! ```ignore
//! let app = sewers_api::router(store, ApiConfig::new(Auth::Token(token)));
//! axum::serve(listener, app).await?;
//! ```

mod access;
mod auth;
pub mod authz;
pub mod dto;
mod error;
mod events;
mod logs;
mod metrics;
mod pools;
mod routes;
pub mod sso;
mod store;
#[cfg(feature = "ui")]
pub mod ui;

use std::sync::Arc;

use axum::Router;
use axum::http::header;
use axum::routing::get;
use sewers_core::MetadataStore;
use utoipa::openapi::security::{ApiKey, ApiKeyValue, HttpAuthScheme, HttpBuilder, SecurityScheme};
use utoipa::{Modify, OpenApi};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;
use utoipa_scalar::{Scalar, Servable};

pub use access::new_token;
pub use auth::{Action, Auth, Principal, Resource};
pub use error::{ApiError, Problem};

use crate::auth::AuthState;
use crate::routes::AppState;

/// How the API authenticates and authorises callers.
pub struct ApiConfig {
    pub auth: Auth,
    /// Mark session cookies `Secure` (HTTPS only). On by default; turn off
    /// only for plain-HTTP setups other than localhost.
    pub secure_cookies: bool,
    /// Where attempt logs are read from; without one the log endpoints
    /// answer 501.
    pub logs: Option<Arc<dyn sewers_core::LogStore>>,
    /// What pushed DAGs are checked with; without it, pushing answers 501.
    pub dags: Option<DagChecks>,
    /// Tasks' tokens' issuer: its discovery document and public keys are
    /// served under its path (see `sewers_core::identity`).
    pub identity: Option<sewers_core::IdentityConfig>,
    /// Single sign-on for people.
    #[cfg(feature = "sso")]
    sso: Option<Arc<sso::Sso>>,
}

/// How the API checks a pushed DAG, as a scheduler loads a file: every
/// task's settings by its runner, with relative paths resolved against
/// `base_dir` (where the files they name are on the schedulers' hosts).
#[derive(Clone)]
pub struct DagChecks {
    pub runners: Arc<sewers_core::RunnerRegistry>,
    pub base_dir: std::path::PathBuf,
}

impl ApiConfig {
    pub fn new(auth: Auth) -> Self {
        Self {
            auth,
            secure_cookies: true,
            logs: None,
            dags: None,
            identity: None,
            #[cfg(feature = "sso")]
            sso: None,
        }
    }

    /// Serve the discovery document and public keys of tasks' tokens'
    /// issuer.
    pub fn with_identity(mut self, config: sewers_core::IdentityConfig) -> Self {
        self.identity = Some(config);
        self
    }

    /// Let people sign in through the providers in `config`.
    #[cfg(feature = "sso")]
    pub fn with_sso(mut self, config: sso::SsoConfig) -> Result<Self, String> {
        self.sso = Some(Arc::new(sso::Sso::new(config)?));
        Ok(self)
    }

    /// Accept pushed DAGs, checked with `runners` (relative paths resolved
    /// against `base_dir`).
    pub fn with_dags(
        mut self,
        runners: Arc<sewers_core::RunnerRegistry>,
        base_dir: impl Into<std::path::PathBuf>,
    ) -> Self {
        self.dags = Some(DagChecks {
            runners,
            base_dir: base_dir.into(),
        });
        self
    }

    pub fn with_logs(mut self, logs: Arc<dyn sewers_core::LogStore>) -> Self {
        self.logs = Some(logs);
        self
    }
}

#[derive(OpenApi)]
#[openapi(
    info(title = "sewers", description = "Event-driven DAG scheduler: DAGs, runs and tasks."),
    modifiers(&SecuritySchemes),
    security(("token" = []), ("session" = [])),
    tags(
        (name = "meta", description = "Health and documentation"),
        (name = "auth", description = "Browser sessions"),
        (name = "dags", description = "Registered DAGs"),
        (name = "runs", description = "Runs and their task instances"),
        (name = "events", description = "Live changes (Server-Sent Events)"),
        (name = "assets", description = "Assets and their materializations"),
        (name = "access", description = "Users and access policies"),
        (name = "pools", description = "Shared limits on running tasks"),
    )
)]
struct ApiDoc;

struct SecuritySchemes;

impl Modify for SecuritySchemes {
    fn modify(&self, openapi: &mut utoipa::openapi::OpenApi) {
        let components = openapi.components.get_or_insert_with(Default::default);
        components.add_security_scheme(
            "token",
            SecurityScheme::Http(HttpBuilder::new().scheme(HttpAuthScheme::Bearer).build()),
        );
        components.add_security_scheme(
            "session",
            SecurityScheme::ApiKey(ApiKey::Cookie(ApiKeyValue::new(auth::SESSION_COOKIE))),
        );
    }
}

/// Routes that need no credentials, and those that do.
fn api_routes() -> (OpenApiRouter<AppState>, OpenApiRouter<AppState>) {
    let public = OpenApiRouter::with_openapi(ApiDoc::openapi())
        .routes(routes!(routes::health))
        .routes(routes!(routes::login))
        .routes(routes!(sso::providers))
        .routes(routes!(sso::login))
        .routes(routes!(sso::callback))
        .routes(routes!(sso::backchannel_logout));
    let protected = OpenApiRouter::new()
        .routes(routes!(routes::logout))
        .routes(routes!(routes::list_dags))
        .routes(routes!(routes::get_dag))
        .routes(routes!(routes::get_graph))
        .routes(routes!(routes::get_grid))
        .routes(routes!(routes::list_dag_runs))
        .routes(routes!(routes::list_runs))
        .routes(routes!(routes::get_run))
        .routes(routes!(routes::get_run_tasks))
        .routes(routes!(routes::get_run_tokens))
        .routes(routes!(events::events))
        .routes(routes!(logs::attempt_log))
        .routes(routes!(routes::list_assets))
        .routes(routes!(routes::report_materialization))
        .routes(routes!(
            routes::patch_dag,
            routes::push_dag,
            routes::archive_dag
        ))
        .routes(routes!(routes::list_dag_versions))
        .routes(routes!(routes::get_dag_version))
        .routes(routes!(routes::diff_dag_version))
        .routes(routes!(routes::activate_dag_version))
        .routes(routes!(routes::purge_dag))
        .routes(routes!(routes::trigger_run))
        .routes(routes!(routes::create_backfill, routes::list_backfills))
        .routes(routes!(routes::get_backfill))
        .routes(routes!(routes::cancel_backfill))
        .routes(routes!(routes::cancel_run))
        .routes(routes!(routes::clear_task))
        .routes(routes!(routes::mark_task))
        .routes(routes!(routes::get_asset))
        .routes(routes!(routes::asset_partitions))
        .routes(routes!(routes::asset_materializations))
        .routes(routes!(metrics::metrics))
        .routes(routes!(access::me))
        .routes(routes!(access::list_users, access::create_user))
        .routes(routes!(access::delete_user))
        .routes(routes!(
            access::list_policies,
            access::add_policy,
            access::remove_policy
        ))
        .routes(routes!(pools::list_pools))
        .routes(routes!(pools::set_pool, pools::delete_pool));
    (public, protected)
}

/// The OpenAPI document.
pub fn openapi() -> utoipa::openapi::OpenApi {
    let (public, protected) = api_routes();
    public.merge(protected).split_for_parts().1
}

/// The OpenAPI document as pretty-printed JSON (what's committed as
/// `crates/sewers-api/openapi.json`).
pub fn openapi_json() -> String {
    openapi().to_pretty_json().expect("the spec serialises")
}

#[cfg(feature = "ui")]
async fn fallback(uri: axum::http::Uri) -> axum::response::Response {
    ui::serve(uri).await
}

#[cfg(not(feature = "ui"))]
async fn fallback() -> axum::response::Response {
    use axum::response::IntoResponse;
    ApiError::not_found("no such endpoint").into_response()
}

/// The issuer's discovery document and keys, under the issuer URL's path
/// (`https://host/oidc` → `/oidc/.well-known/…`), for anyone.
fn issuer_routes(
    routes: Router<AppState>,
    identity: sewers_core::IdentityConfig,
) -> Router<AppState> {
    let base = identity
        .issuer
        .splitn(4, '/')
        .nth(3)
        .map(|path| format!("/{path}"))
        .unwrap_or_default();
    let discovery = identity.discovery_document().to_string();
    routes
        .route(
            &format!("{base}/.well-known/openid-configuration"),
            get(move || async move { ([(header::CONTENT_TYPE, "application/json")], discovery) }),
        )
        .route(
            &format!("{base}/.well-known/jwks.json"),
            get(
                |axum::extract::State(state): axum::extract::State<AppState>| async move {
                    let keys = state.store.identity_keys().await?;
                    Ok::<_, ApiError>((
                        [(header::CONTENT_TYPE, "application/json")],
                        sewers_core::identity::jwks(&keys).to_string(),
                    ))
                },
            ),
        )
}

/// The API over `store`, under `/api/v1` (and the web UI at `/` with
/// feature `ui`).
pub fn router(store: impl MetadataStore, config: ApiConfig) -> Router {
    let store: Arc<dyn store::DynStore> = Arc::new(store);
    let auth = Arc::new(AuthState::new(
        config.auth,
        store.clone(),
        config.secure_cookies,
    ));
    let state = AppState {
        store,
        auth: auth.clone(),
        logs: config.logs,
        dags: config.dags.map(Arc::new),
        #[cfg(feature = "sso")]
        sso: config.sso,
    };
    let (public, protected) = api_routes();
    let protected = protected.layer(axum::middleware::from_fn_with_state(
        auth,
        auth::authenticate,
    ));
    let (routes, spec) = public.merge(protected).split_for_parts();
    // Every route may sign or check a session: the key first.
    let routes = routes.layer(axum::middleware::from_fn_with_state(
        state.auth.clone(),
        auth::with_session_key,
    ));
    let spec_json = openapi_json();
    let routes = match config.identity {
        Some(identity) => issuer_routes(routes, identity),
        None => routes,
    };
    routes
        .route(
            "/api/v1/openapi.json",
            get(move || async move { ([(header::CONTENT_TYPE, "application/json")], spec_json) }),
        )
        .merge(Scalar::with_url("/api/v1/docs", spec))
        .fallback(fallback)
        .with_state(state)
}
