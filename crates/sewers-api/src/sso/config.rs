//! The single sign-on file (`sewers serve --sso sso.yaml`):
//!
//! ```yaml
//! public_url: https://sewers.example.com   # where browsers reach sewers
//! session_hours: 8                         # default 8
//! providers:
//!   - id: keycloak                         # in subjects: keycloak:alice
//!     name: Keycloak                       # on the sign-in button
//!     type: oidc
//!     issuer: https://kc.example.com/realms/main
//!     client_id: sewers
//!     client_secret_env: KEYCLOAK_SECRET   # or client_secret: …
//!     username_claim: preferred_username   # default email
//!     groups_claim: groups                 # default groups
//!     allowed_domains: [example.com]       # optional
//!     sign_out_at_provider: true           # optional, default false
//!     # graph_url / cloud_identity_url: where Entra's and Google's groups
//!     # are read (defaults for their issuers)
//!   - id: github
//!     type: github
//!     client_id: Iv1.abc
//!     client_secret_env: GITHUB_SECRET
//!     allowed_orgs: [acme]                 # optional
//! ```

use serde::Deserialize;

/// Single sign-on: where sewers is, and the identity providers.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SsoConfig {
    /// The URL browsers reach sewers at; providers redirect back to
    /// `<public_url>/api/v1/auth/sso/<id>/callback`.
    pub public_url: String,
    /// How long a person's session lasts (default 8).
    #[serde(default)]
    pub session_hours: Option<u32>,
    pub providers: Vec<ProviderConfig>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ProviderConfig {
    /// Any OpenID Connect provider (Keycloak, Okta, Entra ID, Google).
    Oidc(OidcConfig),
    /// GitHub (or GitHub Enterprise Server) OAuth apps.
    Github(GithubConfig),
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OidcConfig {
    pub id: String,
    #[serde(default)]
    pub name: Option<String>,
    /// Found at `<issuer>/.well-known/openid-configuration`.
    pub issuer: String,
    pub client_id: String,
    #[serde(default)]
    pub client_secret: Option<String>,
    /// An environment variable holding the client secret.
    #[serde(default)]
    pub client_secret_env: Option<String>,
    /// Default `openid profile email`.
    #[serde(default)]
    pub scopes: Option<Vec<String>>,
    #[serde(default = "default_username_claim")]
    pub username_claim: String,
    #[serde(default = "default_groups_claim")]
    pub groups_claim: String,
    /// Only people with an email in these domains may sign in.
    #[serde(default)]
    pub allowed_domains: Vec<String>,
    /// Microsoft Graph, asked for the groups of someone in too many to fit
    /// the ID token (Entra's "overage"). Default `https://graph.microsoft.com`
    /// for issuers at `login.microsoftonline.com`; others have none.
    #[serde(default)]
    pub graph_url: Option<String>,
    /// Google's Cloud Identity API, asked for a person's Google Workspace
    /// groups when the scopes include
    /// `https://www.googleapis.com/auth/cloud-identity.groups.readonly`.
    /// Default `https://cloudidentity.googleapis.com` for the issuer
    /// `https://accounts.google.com`; others have none.
    #[serde(default)]
    pub cloud_identity_url: Option<String>,
    /// Signing out of sewers also signs out at the provider (its
    /// `end_session_endpoint`, with `<public_url>/` to come back to).
    #[serde(default)]
    pub sign_out_at_provider: bool,
}

impl OidcConfig {
    /// Where to ask for someone's Google Workspace groups, if anywhere:
    /// only with the scope that lets their access token read them.
    pub(crate) fn cloud_identity(&self) -> Option<String> {
        let scoped = self
            .scopes
            .as_ref()
            .is_some_and(|s| s.iter().any(|s| s == CLOUD_IDENTITY_SCOPE));
        if !scoped {
            return None;
        }
        if let Some(url) = &self.cloud_identity_url {
            return Some(url.trim_end_matches('/').to_owned());
        }
        (self.issuer.trim_end_matches('/') == "https://accounts.google.com")
            .then(|| "https://cloudidentity.googleapis.com".to_owned())
    }

    /// Where to ask for the groups an overage leaves out, if anywhere.
    pub(crate) fn graph(&self) -> Option<String> {
        if let Some(url) = &self.graph_url {
            return Some(url.trim_end_matches('/').to_owned());
        }
        let issuer = url::Url::parse(&self.issuer).ok()?;
        (issuer.scheme() == "https" && issuer.host_str() == Some("login.microsoftonline.com"))
            .then(|| "https://graph.microsoft.com".to_owned())
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GithubConfig {
    pub id: String,
    #[serde(default)]
    pub name: Option<String>,
    pub client_id: String,
    #[serde(default)]
    pub client_secret: Option<String>,
    #[serde(default)]
    pub client_secret_env: Option<String>,
    /// Only members of these organizations may sign in.
    #[serde(default)]
    pub allowed_orgs: Vec<String>,
    /// What names a person: their account's `id` (the default: it never
    /// changes), or their `login` (readable, but a login given up can be
    /// registered by someone else, who would get its rules).
    #[serde(default)]
    pub username: GithubUsername,
    /// Default `https://api.github.com`.
    #[serde(default = "default_github_api")]
    pub api_url: String,
    /// Default `https://github.com`.
    #[serde(default = "default_github_web")]
    pub web_url: String,
}

/// The scope letting an access token read its person's Google groups.
pub(crate) const CLOUD_IDENTITY_SCOPE: &str =
    "https://www.googleapis.com/auth/cloud-identity.groups.readonly";

/// What names a GitHub person in policy rules.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GithubUsername {
    #[default]
    Id,
    Login,
}

fn default_username_claim() -> String {
    "email".into()
}
fn default_groups_claim() -> String {
    "groups".into()
}
fn default_github_api() -> String {
    "https://api.github.com".into()
}
fn default_github_web() -> String {
    "https://github.com".into()
}

impl ProviderConfig {
    pub fn id(&self) -> &str {
        match self {
            Self::Oidc(c) => &c.id,
            Self::Github(c) => &c.id,
        }
    }

    /// What the sign-in button says.
    pub fn display_name(&self) -> String {
        match self {
            Self::Oidc(c) => c.name.clone().unwrap_or_else(|| c.id.clone()),
            Self::Github(c) => c.name.clone().unwrap_or_else(|| "GitHub".into()),
        }
    }

    fn secret_sources(&self) -> (&Option<String>, &Option<String>) {
        match self {
            Self::Oidc(c) => (&c.client_secret, &c.client_secret_env),
            Self::Github(c) => (&c.client_secret, &c.client_secret_env),
        }
    }

    /// The client secret, from the file or its environment variable.
    pub fn client_secret(&self) -> Result<String, String> {
        let id = self.id();
        match self.secret_sources() {
            (Some(secret), None) => Ok(secret.clone()),
            (None, Some(var)) => std::env::var(var).map_err(|_| {
                format!(
                    "provider `{id}`: environment variable `{var}` (its client secret) is not set"
                )
            }),
            _ => Err(format!(
                "provider `{id}`: give exactly one of `client_secret` and `client_secret_env`"
            )),
        }
    }
}

impl SsoConfig {
    /// Parses and checks a single sign-on file.
    pub fn from_yaml(yaml: &str) -> Result<Self, String> {
        let config: Self = serde_yaml_ng::from_str(yaml).map_err(|e| e.to_string())?;
        config.check()?;
        Ok(config)
    }

    fn check(&self) -> Result<(), String> {
        let url = url::Url::parse(&self.public_url)
            .map_err(|e| format!("`public_url` {:?}: {e}", self.public_url))?;
        if !matches!(url.scheme(), "http" | "https") {
            return Err(format!("`public_url` {:?} is not http(s)", self.public_url));
        }
        if self.providers.is_empty() {
            return Err("no `providers`".into());
        }
        let mut seen = std::collections::HashSet::new();
        for p in &self.providers {
            let id = p.id();
            let valid = id.starts_with(|c: char| c.is_ascii_lowercase() || c.is_ascii_digit())
                && id
                    .chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-');
            if !valid {
                return Err(format!(
                    "provider id `{id}`: use lowercase letters, digits and `-`"
                ));
            }
            if !seen.insert(id) {
                return Err(format!("provider id `{id}` is used twice"));
            }
            p.client_secret()?;
            if let ProviderConfig::Oidc(c) = p {
                url::Url::parse(&c.issuer)
                    .map_err(|e| format!("provider `{id}`: `issuer` {:?}: {e}", c.issuer))?;
                for (key, value) in [
                    ("graph_url", &c.graph_url),
                    ("cloud_identity_url", &c.cloud_identity_url),
                ] {
                    if let Some(v) = value {
                        url::Url::parse(v)
                            .map_err(|e| format!("provider `{id}`: `{key}` {v:?}: {e}"))?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Where `<public_url>` is, without a trailing `/`.
    pub(crate) fn base(&self) -> &str {
        self.public_url.trim_end_matches('/')
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const OK: &str = "public_url: https://sewers.example.com/\nproviders:\n  - { id: kc, type: oidc, issuer: 'https://kc.example.com/realms/x', client_id: s, client_secret: x }\n  - { id: gh, type: github, client_id: c, client_secret_env: SEWERS_TEST_GH_SECRET }\n";

    #[test]
    fn reads_providers_with_their_defaults() {
        // SAFETY: only this test reads the variable.
        unsafe { std::env::set_var("SEWERS_TEST_GH_SECRET", "from-env") };
        let c = SsoConfig::from_yaml(OK).unwrap();
        assert_eq!(c.base(), "https://sewers.example.com");
        let ProviderConfig::Oidc(kc) = &c.providers[0] else {
            panic!()
        };
        assert_eq!(kc.username_claim, "email");
        assert_eq!(kc.groups_claim, "groups");
        assert_eq!(kc.graph(), None);
        assert!(!kc.sign_out_at_provider);
        assert_eq!(c.providers[0].display_name(), "kc");
        let ProviderConfig::Github(gh) = &c.providers[1] else {
            panic!()
        };
        assert_eq!(gh.api_url, "https://api.github.com");
        assert_eq!(c.providers[1].display_name(), "GitHub");
        assert_eq!(c.providers[1].client_secret().unwrap(), "from-env");
    }

    #[test]
    fn entra_issuers_have_graph() {
        let oidc = |extra: &str| -> OidcConfig {
            serde_yaml_ng::from_str(&format!(
                "{{ id: e, client_id: c, client_secret: s, {extra} }}"
            ))
            .unwrap()
        };
        let entra = oidc("issuer: 'https://login.microsoftonline.com/t1/v2.0'");
        assert_eq!(
            entra.graph().as_deref(),
            Some("https://graph.microsoft.com")
        );
        let gov = oidc(
            "issuer: 'https://login.microsoftonline.us/t1/v2.0', graph_url: 'https://graph.microsoft.us/'",
        );
        assert_eq!(gov.graph().as_deref(), Some("https://graph.microsoft.us"));
        let other = oidc("issuer: 'https://login.microsoftonline.com.evil.test/t1/v2.0'");
        assert_eq!(other.graph(), None);
    }

    #[test]
    fn google_has_cloud_identity_with_its_scope() {
        let oidc = |extra: &str| -> OidcConfig {
            serde_yaml_ng::from_str(&format!(
                "{{ id: g, issuer: 'https://accounts.google.com', client_id: c, client_secret: s{extra} }}"
            ))
            .unwrap()
        };
        assert_eq!(oidc("").cloud_identity(), None);
        assert_eq!(
            oidc(&format!(
                ", scopes: [openid, email, '{CLOUD_IDENTITY_SCOPE}']"
            ))
            .cloud_identity()
            .as_deref(),
            Some("https://cloudidentity.googleapis.com")
        );
    }

    #[test]
    fn refuses_mistakes() {
        for (yaml, says) in [
            ("public_url: nope\nproviders: []\n", "public_url"),
            ("public_url: https://x\nproviders: []\n", "providers"),
            (
                "public_url: https://x\nproviders:\n  - { id: Kc, type: oidc, issuer: 'https://i', client_id: s, client_secret: x }\n",
                "lowercase",
            ),
            (
                "public_url: https://x\nproviders:\n  - { id: kc, type: oidc, issuer: 'https://i', client_id: s, client_secret: x }\n  - { id: kc, type: github, client_id: c, client_secret: y }\n",
                "twice",
            ),
            (
                "public_url: https://x\nproviders:\n  - { id: kc, type: oidc, issuer: 'https://i', client_id: s }\n",
                "exactly one",
            ),
            (
                "public_url: https://x\nproviders:\n  - { id: kc, type: oidc, issuer: 'https://i', client_id: s, client_secret_env: SEWERS_TEST_UNSET_VAR }\n",
                "SEWERS_TEST_UNSET_VAR",
            ),
            (
                "public_url: https://x\nproviders:\n  - { id: kc, type: saml, client_id: s, client_secret: x }\n",
                "saml",
            ),
            (
                "public_url: https://x\nproviders:\n  - { id: kc, type: oidc, issuer: 'https://i', client_id: s, client_secret: x, colour: red }\n",
                "colour",
            ),
        ] {
            let err = SsoConfig::from_yaml(yaml).unwrap_err();
            assert!(err.contains(says), "{yaml}: {err}");
        }
    }
}
