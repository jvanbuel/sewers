//! A small blocking Vault client, for what sewers asks of Vault: logging
//! in as an attempt with its token (JWT auth), reading the secrets a task
//! names, and signing tokens with a key Vault holds (Transit). Blocking,
//! so plugins (which have no async runtime) can use it as they are.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

#[cfg(feature = "testing")]
pub mod testing;

#[cfg(feature = "tasks")]
pub mod tasks;

/// How long one call to Vault may take.
const TIMEOUT: Duration = Duration::from_secs(30);

/// Why a call to Vault failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VaultError {
    /// Vault couldn't be reached, or failed (5xx): it may work later.
    Unavailable(String),
    /// Vault refused (403, a bad role, a token it didn't accept): the
    /// setup's fault, not Vault's.
    Denied(String),
    /// Nothing at that path, or no such field.
    NotFound(String),
    /// An answer it couldn't make sense of.
    Invalid(String),
}

impl std::fmt::Display for VaultError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unavailable(e) => write!(f, "Vault is unavailable: {e}"),
            Self::Denied(e) => write!(f, "Vault refused: {e}"),
            Self::NotFound(e) => write!(f, "not in Vault: {e}"),
            Self::Invalid(e) => write!(f, "Vault answered something unexpected: {e}"),
        }
    }
}

impl std::error::Error for VaultError {}

impl VaultError {
    /// Whether trying again later may help: Vault was down, or answered
    /// oddly. Being refused, or a secret that isn't there, won't change by
    /// itself.
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::Unavailable(_) | Self::Invalid(_))
    }
}

/// Logs in once (JWT auth at `mount` as `role`, with `jwt`) and reads each
/// `(name, path, field)`, each path once: the values by name. A field
/// that's a string is given as is; any other value as JSON.
pub fn resolve(
    address: &str,
    mount: &str,
    role: &str,
    jwt: &str,
    fields: &[(String, String, String)],
) -> Result<BTreeMap<String, String>, VaultError> {
    let vault = Vault::new(address);
    let token = vault.login_jwt(mount, role, jwt)?;
    let mut read: BTreeMap<&str, serde_json::Map<String, serde_json::Value>> = BTreeMap::new();
    let mut values = BTreeMap::new();
    for (name, path, field) in fields {
        if !read.contains_key(path.as_str()) {
            read.insert(path, vault.read(&token, path)?);
        }
        let value = read[path.as_str()].get(field).ok_or_else(|| {
            VaultError::NotFound(format!("{path} has no field `{field}` (for {name})"))
        })?;
        let value = match value {
            serde_json::Value::String(s) => s.clone(),
            other => other.to_string(),
        };
        values.insert(name.clone(), value);
    }
    Ok(values)
}

/// A Vault token. Its `Debug` doesn't show it.
#[derive(Clone, PartialEq, Eq)]
pub struct Token(String);

impl Token {
    pub fn new(token: impl Into<String>) -> Self {
        Self(token.into())
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for Token {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Token(…)")
    }
}

/// A Transit key's versions, by number, each with its public key (PEM).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransitKey {
    pub latest_version: u32,
    pub public_pems: BTreeMap<u32, String>,
}

/// A Vault server.
#[derive(Clone)]
pub struct Vault {
    address: String,
    agent: ureq::Agent,
}

impl std::fmt::Debug for Vault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Vault")
            .field("address", &self.address)
            .finish_non_exhaustive()
    }
}

impl Vault {
    /// `address` as in `VAULT_ADDR` (`https://vault.internal:8200`).
    pub fn new(address: &str) -> Self {
        let tls = ureq::tls::TlsConfig::builder()
            .provider(ureq::tls::TlsProvider::Rustls)
            .root_certs(ureq::tls::RootCerts::PlatformVerifier)
            .unversioned_rustls_crypto_provider(Arc::new(
                rustls::crypto::aws_lc_rs::default_provider(),
            ))
            .build();
        let agent = ureq::Agent::config_builder()
            .tls_config(tls)
            .timeout_global(Some(TIMEOUT))
            .http_status_as_error(false)
            .build()
            .new_agent();
        Self {
            address: address.trim_end_matches('/').to_owned(),
            agent,
        }
    }

    pub fn address(&self) -> &str {
        &self.address
    }

    /// Logs in with JWT auth (mounted at `mount`) as `role`, with `jwt`.
    pub fn login_jwt(&self, mount: &str, role: &str, jwt: &str) -> Result<Token, VaultError> {
        let answer = self.call(
            "POST",
            &format!("auth/{mount}/login"),
            None,
            Some(serde_json::json!({ "role": role, "jwt": jwt })),
        )?;
        answer["auth"]["client_token"]
            .as_str()
            .map(Token::new)
            .ok_or_else(|| VaultError::Invalid("a login without a client_token".into()))
    }

    /// The secret at `path` (as `vault read` takes it: `secret/data/db` for
    /// version 2 of the key-value engine, `database/creds/etl` for dynamic
    /// credentials). A version-2 secret's fields are unwrapped.
    pub fn read(
        &self,
        token: &Token,
        path: &str,
    ) -> Result<serde_json::Map<String, serde_json::Value>, VaultError> {
        let answer = self.call("GET", path, Some(token), None)?;
        let data = &answer["data"];
        // Version 2 of the key-value engine wraps the fields, next to
        // their metadata.
        let fields = match (&data["data"], &data["metadata"]) {
            (serde_json::Value::Object(fields), serde_json::Value::Object(_)) => fields,
            _ => match data {
                serde_json::Value::Object(fields) => fields,
                // A deleted version-2 secret: data is null.
                _ => return Err(VaultError::NotFound(format!("{path} has no data"))),
            },
        };
        Ok(fields.clone())
    }

    /// The versions of Transit key `key` (Transit mounted at `mount`).
    pub fn transit_key(
        &self,
        token: &Token,
        mount: &str,
        key: &str,
    ) -> Result<TransitKey, VaultError> {
        let answer = self.call("GET", &format!("{mount}/keys/{key}"), Some(token), None)?;
        let data = &answer["data"];
        let invalid = |what: &str| VaultError::Invalid(format!("Transit key {key}: {what}"));
        let latest_version = data["latest_version"]
            .as_u64()
            .ok_or_else(|| invalid("no latest_version"))? as u32;
        let keys = data["keys"].as_object().ok_or_else(|| invalid("no keys"))?;
        let mut public_pems = BTreeMap::new();
        for (version, key) in keys {
            let version: u32 = version
                .parse()
                .map_err(|_| invalid("a version that isn't a number"))?;
            let pem = key["public_key"]
                .as_str()
                .ok_or_else(|| invalid("a version without a public key (not an RSA key?)"))?;
            public_pems.insert(version, pem.to_owned());
        }
        Ok(TransitKey {
            latest_version,
            public_pems,
        })
    }

    /// Signs `input` with version `version` of Transit key `key`: RSA
    /// PKCS#1 v1.5 with SHA-256 (RS256). The raw signature.
    pub fn transit_sign(
        &self,
        token: &Token,
        mount: &str,
        key: &str,
        version: u32,
        input: &[u8],
    ) -> Result<Vec<u8>, VaultError> {
        let answer = self.call(
            "POST",
            &format!("{mount}/sign/{key}"),
            Some(token),
            Some(serde_json::json!({
                "input": base64_encode(input),
                "key_version": version,
                "hash_algorithm": "sha2-256",
                "signature_algorithm": "pkcs1v15",
            })),
        )?;
        // `vault:v<version>:<base64>`.
        let signature = answer["data"]["signature"].as_str().unwrap_or_default();
        signature
            .rsplit_once(':')
            .and_then(|(_, b64)| base64_decode(b64))
            .ok_or_else(|| VaultError::Invalid(format!("a signature like `{signature}`")))
    }

    /// Adds a version to Transit key `key`, which signs from then on.
    pub fn transit_rotate(&self, token: &Token, mount: &str, key: &str) -> Result<(), VaultError> {
        self.call(
            "POST",
            &format!("{mount}/keys/{key}/rotate"),
            Some(token),
            None,
        )
        .map(|_| ())
    }

    /// One call to `/v1/<path>`; the answer, or why there is none.
    fn call(
        &self,
        method: &str,
        path: &str,
        token: Option<&Token>,
        body: Option<serde_json::Value>,
    ) -> Result<serde_json::Value, VaultError> {
        let url = format!("{}/v1/{}", self.address, path.trim_start_matches('/'));
        let sent = match (method, body) {
            ("GET", _) => {
                let mut request = self.agent.get(&url);
                if let Some(t) = token {
                    request = request.header("X-Vault-Token", t.expose());
                }
                request.call()
            }
            (_, body) => {
                let mut request = self.agent.post(&url);
                if let Some(t) = token {
                    request = request.header("X-Vault-Token", t.expose());
                }
                request.send_json(body.unwrap_or_else(|| serde_json::json!({})))
            }
        };
        let mut response = sent.map_err(|e| VaultError::Unavailable(format!("{url}: {e}")))?;
        let status = response.status().as_u16();
        let text = response
            .body_mut()
            .read_to_string()
            .map_err(|e| VaultError::Unavailable(format!("{url}: {e}")))?;
        let answer: serde_json::Value = if text.trim().is_empty() {
            serde_json::Value::Null
        } else {
            serde_json::from_str(&text)
                .map_err(|e| VaultError::Invalid(format!("{path}: not JSON ({e})")))?
        };
        if (200..300).contains(&status) {
            return Ok(answer);
        }
        let errors = answer["errors"]
            .as_array()
            .map(|e| {
                e.iter()
                    .filter_map(|m| m.as_str())
                    .collect::<Vec<_>>()
                    .join("; ")
            })
            .unwrap_or_default();
        let why = if errors.is_empty() {
            format!("{path}: HTTP {status}")
        } else {
            format!("{path}: {errors}")
        };
        Err(match status {
            404 => VaultError::NotFound(why),
            400 | 401 | 403 => VaultError::Denied(why),
            s if s >= 500 => VaultError::Unavailable(why),
            _ => VaultError::Invalid(why),
        })
    }
}

const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Standard base64, with padding (what Vault takes and gives).
fn base64_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let n = (u32::from(chunk[0]) << 16)
            | (u32::from(*chunk.get(1).unwrap_or(&0)) << 8)
            | u32::from(*chunk.get(2).unwrap_or(&0));
        for i in 0..4 {
            if i <= chunk.len() {
                out.push(ALPHABET[(n >> (18 - 6 * i) & 63) as usize] as char);
            } else {
                out.push('=');
            }
        }
    }
    out
}

fn base64_decode(text: &str) -> Option<Vec<u8>> {
    let text = text.trim_end_matches('=');
    let mut out = Vec::with_capacity(text.len() * 3 / 4);
    let (mut acc, mut bits) = (0u32, 0);
    for c in text.bytes() {
        let v = ALPHABET.iter().position(|&a| a == c)? as u32;
        acc = (acc << 6) | v;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
            acc &= (1 << bits) - 1;
        }
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_round_trips() {
        for input in [
            &b""[..],
            b"f",
            b"fo",
            b"foo",
            b"foob",
            b"fooba",
            b"foobar",
            &[0, 255, 7],
        ] {
            let encoded = base64_encode(input);
            assert_eq!(base64_decode(&encoded).unwrap(), input, "{encoded}");
        }
        assert_eq!(base64_encode(b"foobar"), "Zm9vYmFy");
        assert_eq!(base64_encode(b"fo"), "Zm8=");
    }
}
