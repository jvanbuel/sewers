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
    /// Default `https://api.github.com`.
    #[serde(default = "default_github_api")]
    pub api_url: String,
    /// Default `https://github.com`.
    #[serde(default = "default_github_web")]
    pub web_url: String,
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
        assert_eq!(c.providers[0].display_name(), "kc");
        let ProviderConfig::Github(gh) = &c.providers[1] else {
            panic!()
        };
        assert_eq!(gh.api_url, "https://api.github.com");
        assert_eq!(c.providers[1].display_name(), "GitHub");
        assert_eq!(c.providers[1].client_secret().unwrap(), "from-env");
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
