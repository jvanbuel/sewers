//! Secret references: a task names where a secret's value is, and the value
//! is resolved where the task runs, so sewers never stores, logs or
//! records it (see `docs/design/no-ghosts.md`). For systems that can't
//! trust the attempt's own token ([`crate::identity`]):
//!
//! ```yaml
//! tasks:
//!   - id: load
//!     secrets:
//!       DB_PASSWORD: { vault: "secret/data/etl/db#password" }  # read with the attempt's own Vault login
//!       API_KEY: { k8s: "etl-creds/api-key" }                  # a Kubernetes Secret's key, by the kubelet
//!     run: { type: k8s, image: etl:1.4 }
//! ```
//!
//! Each runner says which kinds it resolves ([`crate::TaskRunner::secret_kinds`]);
//! a DAG naming a kind its runner can't resolve is refused when it's loaded.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// Where a secret's value is: exactly one of the fields.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SecretRef {
    /// A key of a Kubernetes Secret in the pod's namespace:
    /// `<secret>/<key>`. Resolved by the kubelet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub k8s: Option<String>,
    /// A field of a Vault secret: `<path>#<field>`, the path as `vault read`
    /// takes it (`secret/data/etl/db` for version 2 of the key-value
    /// engine, `database/creds/etl` for dynamic credentials). Read with the
    /// attempt's own Vault login (the environment's `identity.vault`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vault: Option<String>,
}

/// The kinds of [`SecretRef`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SecretKind {
    K8s,
    Vault,
}

impl std::fmt::Display for SecretKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::K8s => "k8s",
            Self::Vault => "vault",
        })
    }
}

impl SecretRef {
    pub fn k8s(reference: &str) -> Self {
        Self {
            k8s: Some(reference.to_owned()),
            vault: None,
        }
    }

    pub fn vault(reference: &str) -> Self {
        Self {
            k8s: None,
            vault: Some(reference.to_owned()),
        }
    }

    /// Its kind, if exactly one field is set.
    pub fn kind(&self) -> Option<SecretKind> {
        match (&self.k8s, &self.vault) {
            (Some(_), None) => Some(SecretKind::K8s),
            (None, Some(_)) => Some(SecretKind::Vault),
            _ => None,
        }
    }

    /// `(secret, key)` of a Kubernetes reference.
    pub fn k8s_parts(&self) -> Option<(&str, &str)> {
        self.k8s.as_deref()?.split_once('/')
    }

    /// `(path, field)` of a Vault reference.
    pub fn vault_parts(&self) -> Option<(&str, &str)> {
        self.vault.as_deref()?.rsplit_once('#')
    }

    /// How it reads, for records and messages (never the value).
    pub fn describe(&self) -> String {
        match (&self.k8s, &self.vault) {
            (Some(r), _) => format!("k8s {r}"),
            (_, Some(r)) => format!("vault {r}"),
            _ => "nothing".into(),
        }
    }

    /// Checks one reference of a task (`name` is the variable it sets).
    pub fn check(&self, name: &str) -> Result<(), String> {
        let valid_name = name
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
            && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
        if !valid_name {
            return Err(format!(
                "`{name}` isn't a variable name (letters, digits and `_`, not starting with a digit)"
            ));
        }
        if name.starts_with("SEWERS_") {
            return Err(format!(
                "`{name}`: variables starting with SEWERS_ are sewers' own"
            ));
        }
        match self.kind() {
            None => Err(format!(
                "`{name}` must name exactly one of `k8s` or `vault`"
            )),
            Some(SecretKind::K8s) => {
                let reference = self.k8s.as_deref().unwrap_or_default();
                let Some((secret, key)) = self.k8s_parts() else {
                    return Err(format!("`{name}`: `{reference}` must be <secret>/<key>"));
                };
                // A DNS subdomain, as Kubernetes names Secrets.
                let dns = !secret.is_empty()
                    && secret.len() <= 253
                    && secret.split('.').all(|label| {
                        !label.is_empty()
                            && label
                                .chars()
                                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
                            && !label.starts_with('-')
                            && !label.ends_with('-')
                    });
                if !dns {
                    return Err(format!(
                        "`{name}`: `{secret}` isn't a Kubernetes secret name (lower case letters, digits, `-` and `.`)"
                    ));
                }
                let key_ok = !key.is_empty()
                    && key
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric() || "-._".contains(c));
                if !key_ok {
                    return Err(format!(
                        "`{name}`: `{key}` isn't a Kubernetes secret key (letters, digits, `-`, `_` and `.`)"
                    ));
                }
                Ok(())
            }
            Some(SecretKind::Vault) => {
                let reference = self.vault.as_deref().unwrap_or_default();
                let Some((path, field)) = self.vault_parts() else {
                    return Err(format!(
                        "`{name}`: `{reference}` must be <path>#<field>, e.g. secret/data/etl/db#password"
                    ));
                };
                if path.trim_matches('/').is_empty() {
                    return Err(format!("`{name}`: `{reference}` has no path before `#`"));
                }
                if field.is_empty() {
                    return Err(format!("`{name}`: `{reference}` has no field after `#`"));
                }
                Ok(())
            }
        }
    }
}

/// Checks a task's `secrets` (names and references, not the runner).
pub fn check_secrets(secrets: &BTreeMap<String, SecretRef>) -> Result<(), String> {
    secrets.iter().try_for_each(|(name, r)| r.check(name))
}

/// Words that make a variable look like a secret.
const SECRET_WORDS: &[&str] = &[
    "PASSWORD",
    "PASSWD",
    "SECRET",
    "TOKEN",
    "API_KEY",
    "APIKEY",
    "PRIVATE_KEY",
    "CREDENTIAL",
];

/// Variables in tasks' `env` whose names look like secrets, given in
/// plain text: `(task, variable)`. They work; this is a nudge towards
/// `secrets:`.
pub fn plaintext_secrets(spec: &crate::DagSpec) -> Vec<(String, String)> {
    let mut found = Vec::new();
    for task in &spec.tasks {
        let Some(serde_json::Value::Object(env)) = task.run.config.get("env") else {
            continue;
        };
        for (name, value) in env {
            let upper = name.to_ascii_uppercase();
            if value.is_string() && SECRET_WORDS.iter().any(|w| upper.contains(w)) {
                found.push((task.id.clone(), name.clone()));
            }
        }
    }
    found
}

/// How an attempt logs in to Vault (from its identity): to read its
/// `vault` secrets.
#[derive(Clone, PartialEq, Eq)]
pub struct VaultLogin {
    pub address: String,
    pub mount: String,
    pub role: String,
    /// The attempt's token for Vault (audience `vault`).
    pub jwt: String,
}

impl std::fmt::Debug for VaultLogin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VaultLogin")
            .field("address", &self.address)
            .field("mount", &self.mount)
            .field("role", &self.role)
            .finish_non_exhaustive()
    }
}

impl VaultLogin {
    /// From an identity's variables and files, as runners and plugins get
    /// them ([`crate::Credentials::env`], [`crate::Credentials::files`]):
    /// `None` if the identity has no `vault`.
    pub fn from_identity(
        env: &BTreeMap<String, String>,
        files: &BTreeMap<String, String>,
    ) -> Option<Self> {
        Some(Self {
            address: env.get("VAULT_ADDR")?.clone(),
            mount: env.get("SEWERS_VAULT_MOUNT")?.clone(),
            role: env.get("SEWERS_VAULT_ROLE")?.clone(),
            jwt: files.get("vault.jwt")?.clone(),
        })
    }
}

/// A Vault field to read: `(variable, path, field)`.
pub type VaultField = (String, String, String);

/// What reading `secrets`' Vault fields takes: the attempt's login and the
/// fields, `None` if none are in Vault; an error if some are but the
/// attempt has no Vault login (the environment's identity has no `vault`).
pub fn vault_plan(
    secrets: &BTreeMap<String, SecretRef>,
    login: Option<VaultLogin>,
) -> Result<Option<(VaultLogin, Vec<VaultField>)>, String> {
    let fields = vault_fields(secrets);
    let Some((name, _, _)) = fields.first() else {
        return Ok(None);
    };
    match login {
        Some(login) => Ok(Some((login, fields))),
        None => Err(format!(
            "secret `{name}` is in Vault, but the attempt has no Vault login: the environment's identity needs a `vault` section"
        )),
    }
}

/// Which of `secrets` are in Vault: `(variable, path, field)`.
pub fn vault_fields(secrets: &BTreeMap<String, SecretRef>) -> Vec<VaultField> {
    secrets
        .iter()
        .filter_map(|(name, r)| {
            let (path, field) = r.vault_parts()?;
            Some((name.clone(), path.to_owned(), field.to_owned()))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn secrets(yaml: &str) -> BTreeMap<String, SecretRef> {
        serde_yaml_ng::from_str(yaml).unwrap()
    }

    #[test]
    fn references_are_read_and_checked() {
        let s = secrets(
            "DB_PASSWORD: { vault: 'secret/data/etl/db#password' }\nAPI_KEY: { k8s: etl-creds/api-key }\n",
        );
        assert_eq!(check_secrets(&s), Ok(()));
        assert_eq!(s["DB_PASSWORD"].kind(), Some(SecretKind::Vault));
        assert_eq!(
            s["DB_PASSWORD"].vault_parts(),
            Some(("secret/data/etl/db", "password"))
        );
        assert_eq!(s["API_KEY"].k8s_parts(), Some(("etl-creds", "api-key")));
        assert_eq!(s["API_KEY"].describe(), "k8s etl-creds/api-key");

        for (yaml, needle) in [
            ("X: {}", "one of"),
            ("X: { k8s: a/b, vault: 'p#f' }", "one of"),
            ("X: { vault: secret/data/db }", "#"),
            ("X: { vault: '#password' }", "path"),
            ("X: { vault: 'secret/data/db#' }", "field"),
            ("X: { k8s: creds }", "<secret>/<key>"),
            ("X: { k8s: Creds/key }", "secret name"),
            ("X: { k8s: creds/k$y }", "key"),
            ("1X: { k8s: a/b }", "variable name"),
            ("A-B: { k8s: a/b }", "variable name"),
            ("SEWERS_X: { k8s: a/b }", "SEWERS_"),
        ] {
            let err = check_secrets(&secrets(yaml)).unwrap_err();
            assert!(err.contains(needle), "{yaml}: {err}");
        }
        assert!(serde_yaml_ng::from_str::<SecretRef>("{ aws: x }").is_err());
    }

    #[test]
    fn plaintext_secrets_in_env_are_pointed_out() {
        let spec = crate::DagSpec::parse(
            "name: d\ntasks:\n\
             - { id: a, run: { type: process, command: [x], env: { API_TOKEN: abc, REGION: eu, db_password: x } } }\n\
             - { id: b, run: { type: empty } }\n",
        )
        .unwrap();
        assert_eq!(
            plaintext_secrets(&spec),
            [
                ("a".into(), "API_TOKEN".into()),
                ("a".into(), "db_password".into())
            ]
        );
    }

    #[test]
    fn an_identity_with_vault_says_how_to_log_in() {
        let creds = crate::identity::testing::credentials_with_vault("https://vault.internal");
        let env: BTreeMap<_, _> = creds.env("/x").into_iter().collect();
        let files = creds.files("/x", chrono::Utc::now()).unwrap();
        let login = VaultLogin::from_identity(&env, &files).unwrap();
        assert_eq!(login.address, "https://vault.internal");
        assert_eq!(login.mount, "jwt");
        assert_eq!(login.role, "sewers-orders");
        assert_eq!(
            crate::identity::testing::claims_of(&login.jwt)["aud"],
            "vault"
        );
        assert!(!format!("{login:?}").contains(&login.jwt));
        // Without vault in the identity, there's no login.
        let plain = crate::identity::testing::credentials("https://sewers.example.com");
        let env: BTreeMap<_, _> = plain.env("/x").into_iter().collect();
        let files = plain.files("/x", chrono::Utc::now()).unwrap();
        assert_eq!(VaultLogin::from_identity(&env, &files), None);
    }

    #[test]
    fn vault_fields_are_what_to_read() {
        let s =
            secrets("A: { vault: 'kv/data/x#a' }\nB: { k8s: c/k }\nC: { vault: 'kv/data/x#c' }\n");
        assert_eq!(
            vault_fields(&s),
            [
                ("A".into(), "kv/data/x".into(), "a".into()),
                ("C".into(), "kv/data/x".into(), "c".into())
            ]
        );
    }
}
