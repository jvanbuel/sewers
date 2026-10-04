//! Workload identity: a short-lived token per attempt, signed by sewers,
//! that cloud providers and Vault trust through federation, so tasks hold
//! no standing credentials. See `docs/design/no-ghosts.md`.
//!
//! The environment file says who issues the tokens and what each target
//! needs; each owner's own policy decides what a token may do:
//!
//! ```yaml
//! identity:
//!   issuer: https://sewers.example.com
//!   ttl: 15m
//!   aws: { role: "arn:aws:iam::123456789012:role/sewers-{dag}" }
//!   vault: { address: https://vault.internal, role: "sewers-{dag}" }
//! ```
//!
//! A token's claims come from the stored run and DAG ([`AttemptClaims`]),
//! never from the task. Its subject is `dag:<dag>:task:<task>`. Each target
//! gets its own token (its own audience) in a file, and the variables its
//! SDKs already read point at it: a task needs no code to use them. Runners
//! write the files ([`Credentials::write`]) into the attempt's `identity/`
//! directory and rewrite them before they expire ([`Refresher`]).

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Where in an attempt's directory (`/sewers` in a container, the scratch
/// directory of a process) its token files are.
pub const IDENTITY_DIR: &str = "identity";

/// How long a token lives unless the environment says otherwise.
pub const DEFAULT_TTL_SECS: u64 = 900;

/// The `identity` section of an environment file.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IdentityConfig {
    /// The tokens' `iss`: where the discovery document and the public keys
    /// are (`<issuer>/.well-known/openid-configuration`), served by the API
    /// or published as static files (`sewers identity publish`).
    pub issuer: String,
    /// How long a token lives (default 15m); files are rewritten at half
    /// of it.
    #[serde(
        default,
        deserialize_with = "crate::duration::opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub ttl: Option<u64>,
    /// The audience of the general token, `token.jwt` (default: the
    /// issuer), for your own services.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audience: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub aws: Option<AwsIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gcp: Option<GcpIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub azure: Option<AzureIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vault: Option<VaultIdentity>,
    /// Where the signing key is. Without it, keys are made and kept in the
    /// store; with it, the private key never leaves the KMS, and the
    /// store keeps only its public part, for the JWK set.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "serde_yaml_ng::with::singleton_map"
    )]
    pub signing: Option<SigningConfig>,
}

/// A signing key held outside the store.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SigningConfig {
    /// An RSA key in Vault's Transit engine (`type=rsa-2048` or larger),
    /// signing with its latest version.
    VaultTransit(VaultTransit),
    /// Any other KMS, through a program: sewers runs it with `public`
    /// appended (it prints the current public key, PEM) and with `sign`
    /// (it reads what to sign on stdin and prints the RS256 signature,
    /// base64). See `examples/signers`.
    Command(Vec<String>),
}

/// Vault Transit, as the scheduler itself (not as a task).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VaultTransit {
    pub address: String,
    /// The Transit key's name.
    pub key: String,
    /// Where Transit is mounted (default `transit`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mount: Option<String>,
    /// A file with the scheduler's Vault token, read at each signature
    /// (a Vault agent keeps it fresh). Default: `VAULT_TOKEN`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_file: Option<std::path::PathBuf>,
}

impl VaultTransit {
    pub fn mount(&self) -> &str {
        self.mount.as_deref().unwrap_or("transit")
    }
}

/// AWS: `AssumeRoleWithWebIdentity`, which the SDKs do by themselves.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AwsIdentity {
    /// The role to assume; `{dag}` and `{task}` are filled in.
    pub role: String,
    /// Default `sts.amazonaws.com`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audience: Option<String>,
}

/// GCP: workload identity federation, through an external-account
/// credentials file.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GcpIdentity {
    /// The pool's provider:
    /// `projects/<number>/locations/global/workloadIdentityPools/<pool>/providers/<provider>`.
    pub provider: String,
    /// A service account to impersonate; `{dag}` and `{task}` are filled
    /// in. Without one, the federated identity itself is granted roles.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_account: Option<String>,
    /// Default: the provider's own (`https://iam.googleapis.com/<provider>`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audience: Option<String>,
}

/// Azure: a federated identity credential on an app registration or a
/// managed identity.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AzureIdentity {
    pub tenant: String,
    /// The client id; `{dag}` and `{task}` are filled in.
    pub client: String,
    /// Default `api://AzureADTokenExchange`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audience: Option<String>,
}

/// Vault: JWT auth, and through it whatever Vault hands out (database
/// credentials, cloud credentials, secrets).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VaultIdentity {
    pub address: String,
    /// The JWT auth role; `{dag}` and `{task}` are filled in.
    pub role: String,
    /// Where the JWT auth method is mounted (default `jwt`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mount: Option<String>,
    /// Default `vault`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audience: Option<String>,
}

impl IdentityConfig {
    /// How long tokens live.
    pub fn ttl(&self) -> Duration {
        Duration::from_secs(self.ttl.unwrap_or(DEFAULT_TTL_SECS))
    }

    /// Checks the section when the environment file is loaded.
    pub fn check(&self) -> Result<(), String> {
        let issuer = &self.issuer;
        if !(issuer.starts_with("https://") || issuer.starts_with("http://")) {
            return Err(format!(
                "the issuer `{issuer}` must be a URL starting with https:// (or http:// to try it out)"
            ));
        }
        if issuer.ends_with('/') {
            return Err(format!("the issuer `{issuer}` must not end with `/`"));
        }
        if issuer.contains(['?', '#']) {
            return Err(format!(
                "the issuer `{issuer}` must not have a query or a fragment"
            ));
        }
        let ttl = self.ttl().as_secs();
        if ttl < 60 {
            return Err(format!("ttl is {ttl}s; it must be at least 60s"));
        }
        if ttl > 86_400 {
            return Err(format!("ttl is {ttl}s; it must be at most a day"));
        }
        let mut templates = Vec::new();
        if let Some(aws) = &self.aws {
            templates.push(("aws.role", aws.role.as_str()));
        }
        if let Some(gcp) = &self.gcp {
            if !gcp.provider.starts_with("projects/")
                || !gcp.provider.contains("/workloadIdentityPools/")
                || !gcp.provider.contains("/providers/")
            {
                return Err(format!(
                    "gcp.provider `{}` must be projects/<number>/locations/global/workloadIdentityPools/<pool>/providers/<provider>",
                    gcp.provider
                ));
            }
            if let Some(sa) = &gcp.service_account {
                templates.push(("gcp.service_account", sa.as_str()));
            }
        }
        if let Some(azure) = &self.azure {
            templates.push(("azure.client", azure.client.as_str()));
        }
        if let Some(vault) = &self.vault {
            if !(vault.address.starts_with("https://") || vault.address.starts_with("http://")) {
                return Err(format!(
                    "vault.address `{}` must start with https:// or http://",
                    vault.address
                ));
            }
            templates.push(("vault.role", vault.role.as_str()));
        }
        for (name, template) in templates {
            check_template(template).map_err(|e| format!("{name}: {e}"))?;
        }
        match &self.signing {
            Some(SigningConfig::Command(argv)) if argv.is_empty() => {
                return Err("signing.command must name a program".into());
            }
            Some(SigningConfig::VaultTransit(t))
                if !(t.address.starts_with("https://") || t.address.starts_with("http://")) =>
            {
                return Err(format!(
                    "signing.vault_transit.address `{}` must start with https:// or http://",
                    t.address
                ));
            }
            _ => {}
        }
        Ok(())
    }

    /// The discovery document (`/.well-known/openid-configuration`).
    pub fn discovery_document(&self) -> serde_json::Value {
        serde_json::json!({
            "issuer": self.issuer,
            "jwks_uri": format!("{}/.well-known/jwks.json", self.issuer),
            "response_types_supported": ["id_token"],
            "subject_types_supported": ["public"],
            "id_token_signing_alg_values_supported": ["RS256"],
            "claims_supported": [
                "sub", "aud", "exp", "iat", "iss", "jti", "nbf",
                "dag", "task", "run", "attempt", "try", "partition", "outputs",
            ],
        })
    }
}

/// The public keys tokens are signed with, as a JWK set
/// (`/.well-known/jwks.json`).
pub fn jwks(keys: &[IdentityKey]) -> serde_json::Value {
    serde_json::json!({ "keys": keys.iter().map(|k| &k.public_jwk).collect::<Vec<_>>() })
}

/// A key tokens are signed with, as the store keeps it.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdentityKey {
    /// Names the key in a token's header (`kid`) and in the JWK set.
    pub kid: String,
    pub created_at: DateTime<Utc>,
    /// The private key, PKCS#8 DER; empty when it is held elsewhere
    /// ([`IdentityConfig::signing`]).
    #[serde(with = "hex_bytes")]
    pub private_der: Vec<u8>,
    /// The public key as a JWK (with `kid`, `alg` and `use`).
    pub public_jwk: serde_json::Value,
}

impl IdentityKey {
    /// Whether the private key is held elsewhere (a KMS), the store
    /// keeping only the public one.
    pub fn is_held_elsewhere(&self) -> bool {
        self.private_der.is_empty()
    }
}

impl std::fmt::Debug for IdentityKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IdentityKey")
            .field("kid", &self.kid)
            .field("created_at", &self.created_at)
            .finish_non_exhaustive()
    }
}

mod hex_bytes {
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(bytes: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&bytes.iter().map(|b| format!("{b:02x}")).collect::<String>())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        let text = String::deserialize(d)?;
        if text.len() % 2 != 0 {
            return Err(serde::de::Error::custom("odd number of hex digits"));
        }
        (0..text.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&text[i..i + 2], 16).map_err(serde::de::Error::custom))
            .collect()
    }
}

/// A token sewers signed for an attempt, as the store logs it: every
/// token, refreshes included, so who could act as a task, and when, is a
/// matter of record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IssuedToken {
    /// The token's `jti`.
    pub jti: String,
    pub run_id: String,
    pub task_id: String,
    pub try_number: u32,
    pub attempt: String,
    pub subject: String,
    pub audience: String,
    /// The key that signed it.
    pub kid: String,
    pub issued_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

/// How [`crate::MetadataStore::add_identity_key`] adds a key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyAddition {
    /// Only if there is none yet: the first scheduler's key wins.
    IfNone,
    /// Always: it signs from now on, the one before it stays published
    /// for tokens it signed, and older ones are dropped.
    Rotate,
}

/// Signs a token's claims (a JWT: header, claims, signature).
pub trait TokenSigner: Send + Sync {
    fn sign(&self, claims: &serde_json::Map<String, serde_json::Value>) -> Result<String, String>;
}

/// What an attempt's tokens say about it, from the stored run and DAG.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AttemptClaims {
    pub dag: String,
    pub task: String,
    pub run: String,
    /// [`crate::TaskContext::attempt_id`].
    pub attempt: String,
    #[serde(rename = "try")]
    pub try_number: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partition: Option<String>,
    /// The assets the task writes.
    pub outputs: Vec<String>,
}

/// An attempt's identity: issues its tokens, and says what files and
/// variables hand them to the task.
#[derive(Clone)]
pub struct Credentials {
    config: Arc<IdentityConfig>,
    signer: Arc<dyn TokenSigner>,
    claims: AttemptClaims,
}

impl std::fmt::Debug for Credentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Credentials")
            .field("issuer", &self.config.issuer)
            .field("claims", &self.claims)
            .finish_non_exhaustive()
    }
}

impl Credentials {
    pub fn new(
        config: Arc<IdentityConfig>,
        signer: Arc<dyn TokenSigner>,
        claims: AttemptClaims,
    ) -> Self {
        Self {
            config,
            signer,
            claims,
        }
    }

    pub fn claims(&self) -> &AttemptClaims {
        &self.claims
    }

    /// `dag:<dag>:task:<task>`: what trust policies match on.
    pub fn subject(&self) -> String {
        format!("dag:{}:task:{}", self.claims.dag, self.claims.task)
    }

    /// A token for `audience`, issued at `now`.
    pub fn token(&self, audience: &str, now: DateTime<Utc>) -> Result<String, String> {
        static ISSUED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = ISSUED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let iat = now.timestamp();
        let exp = iat + self.config.ttl().as_secs() as i64;
        let serde_json::Value::Object(mut claims) = serde_json::json!({
            "iss": self.config.issuer,
            "sub": self.subject(),
            "aud": audience,
            "iat": iat,
            "nbf": iat,
            "exp": exp,
            "jti": format!("{}-{iat}-{n}", self.claims.attempt),
        }) else {
            unreachable!("an object")
        };
        if let serde_json::Value::Object(attempt) =
            serde_json::to_value(&self.claims).map_err(|e| e.to_string())?
        {
            claims.extend(attempt);
        }
        let token = self.signer.sign(&claims)?;
        Ok(token)
    }

    /// The files to put in the attempt's identity directory, by name, with
    /// fresh tokens; `dir` is where the task sees that directory.
    pub fn files(&self, dir: &str, now: DateTime<Utc>) -> Result<BTreeMap<String, String>, String> {
        let mut files = BTreeMap::new();
        for (file, audience) in self.audiences() {
            files.insert(file.to_owned(), self.token(&audience, now)?);
        }
        if let Some(gcp) = &self.config.gcp {
            let mut config = serde_json::json!({
                "type": "external_account",
                "audience": format!("//iam.googleapis.com/{}", gcp.provider),
                "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
                "token_url": "https://sts.googleapis.com/v1/token",
                "credential_source": {
                    "file": format!("{dir}/gcp.jwt"),
                    "format": { "type": "text" },
                },
            });
            if let Some(sa) = &gcp.service_account {
                config["service_account_impersonation_url"] = format!(
                    "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/{}:generateAccessToken",
                    self.fill(sa)
                )
                .into();
            }
            files.insert("gcp.json".to_owned(), config.to_string());
        }
        Ok(files)
    }

    /// The variables that point the task's SDKs at the files in `dir`.
    pub fn env(&self, dir: &str) -> Vec<(String, String)> {
        let mut env = vec![(
            "SEWERS_IDENTITY_TOKEN_FILE".to_owned(),
            format!("{dir}/token.jwt"),
        )];
        let mut set = |name: &str, value: String| env.push((name.to_owned(), value));
        if let Some(aws) = &self.config.aws {
            set("AWS_WEB_IDENTITY_TOKEN_FILE", format!("{dir}/aws.jwt"));
            set("AWS_ROLE_ARN", self.fill(&aws.role));
            set("AWS_ROLE_SESSION_NAME", self.claims.attempt.clone());
        }
        if self.config.gcp.is_some() {
            set("GOOGLE_APPLICATION_CREDENTIALS", format!("{dir}/gcp.json"));
        }
        if let Some(azure) = &self.config.azure {
            set("AZURE_FEDERATED_TOKEN_FILE", format!("{dir}/azure.jwt"));
            set("AZURE_CLIENT_ID", self.fill(&azure.client));
            set("AZURE_TENANT_ID", azure.tenant.clone());
        }
        if let Some(vault) = &self.config.vault {
            set("VAULT_ADDR", vault.address.clone());
            set("SEWERS_VAULT_ROLE", self.fill(&vault.role));
            set(
                "SEWERS_VAULT_MOUNT",
                vault.mount.clone().unwrap_or_else(|| "jwt".to_owned()),
            );
            set("SEWERS_VAULT_JWT_FILE", format!("{dir}/vault.jwt"));
        }
        env
    }

    /// How the attempt logs in to Vault, with a fresh token: `None` if the
    /// identity has no `vault`.
    pub fn vault_login(&self) -> Result<Option<crate::secrets::VaultLogin>, String> {
        let Some(vault) = &self.config.vault else {
            return Ok(None);
        };
        let audience = vault.audience.as_deref().unwrap_or("vault");
        Ok(Some(crate::secrets::VaultLogin {
            address: vault.address.clone(),
            mount: vault.mount.clone().unwrap_or_else(|| "jwt".to_owned()),
            role: self.fill(&vault.role),
            jwt: self.token(audience, Utc::now())?,
        }))
    }

    /// How often the files are rewritten: at half a token's life.
    pub fn refresh_every(&self) -> Duration {
        self.config.ttl() / 2
    }

    /// What the attempt's record says about its identity (no tokens).
    pub fn summary(&self) -> serde_json::Value {
        let mut summary = serde_json::json!({
            "issuer": self.config.issuer,
            "subject": self.subject(),
        });
        if let Some(aws) = &self.config.aws {
            summary["aws_role"] = self.fill(&aws.role).into();
        }
        if let Some(gcp) = &self.config.gcp {
            summary["gcp_provider"] = gcp.provider.clone().into();
            if let Some(sa) = &gcp.service_account {
                summary["gcp_service_account"] = self.fill(sa).into();
            }
        }
        if let Some(azure) = &self.config.azure {
            summary["azure_client"] = self.fill(&azure.client).into();
        }
        if let Some(vault) = &self.config.vault {
            summary["vault_role"] = self.fill(&vault.role).into();
        }
        summary
    }

    /// Writes [`Credentials::files`] into `host_dir` (created, readable only
    /// by its owner), each by renaming a new file over the old one, so a
    /// reader sees either. `seen_dir` is where the task sees `host_dir`.
    pub fn write(&self, host_dir: &Path, seen_dir: &str) -> std::io::Result<()> {
        let files = self
            .files(seen_dir, Utc::now())
            .map_err(std::io::Error::other)?;
        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(true);
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        builder.create(host_dir)?;
        for (name, content) in files {
            let part = host_dir.join(format!(".{name}.new"));
            std::fs::write(&part, content)?;
            std::fs::rename(&part, host_dir.join(name))?;
        }
        Ok(())
    }
}

impl Credentials {
    /// `template` with `{dag}` and `{task}` filled in.
    fn fill(&self, template: &str) -> String {
        template
            .replace("{dag}", &self.claims.dag)
            .replace("{task}", &self.claims.task)
    }

    /// Each token file, with its audience.
    fn audiences(&self) -> Vec<(&'static str, String)> {
        let c = &*self.config;
        let mut out = vec![(
            "token.jwt",
            c.audience.clone().unwrap_or_else(|| c.issuer.clone()),
        )];
        if let Some(aws) = &c.aws {
            let aud = aws.audience.as_deref().unwrap_or("sts.amazonaws.com");
            out.push(("aws.jwt", aud.to_owned()));
        }
        if let Some(gcp) = &c.gcp {
            let aud = gcp
                .audience
                .clone()
                .unwrap_or_else(|| format!("https://iam.googleapis.com/{}", gcp.provider));
            out.push(("gcp.jwt", aud));
        }
        if let Some(azure) = &c.azure {
            let aud = azure
                .audience
                .as_deref()
                .unwrap_or("api://AzureADTokenExchange");
            out.push(("azure.jwt", aud.to_owned()));
        }
        if let Some(vault) = &c.vault {
            out.push((
                "vault.jwt",
                vault.audience.as_deref().unwrap_or("vault").to_owned(),
            ));
        }
        out
    }
}

/// Checks that a template uses no variable but `{dag}` and `{task}`.
fn check_template(template: &str) -> Result<(), String> {
    let mut rest = template;
    while let Some(i) = rest.find('{') {
        let Some(len) = rest[i..].find('}') else {
            return Err(format!("`{template}` has a `{{` that is never closed"));
        };
        let var = &rest[i..i + len + 1];
        if var != "{dag}" && var != "{task}" {
            return Err(format!(
                "`{var}` is not a variable it can use (only `{{dag}}` and `{{task}}`)"
            ));
        }
        rest = &rest[i + len + 1..];
    }
    Ok(())
}

/// Rewrites an attempt's token files every [`Credentials::refresh_every`],
/// on a thread of its own, until dropped.
pub struct Refresher {
    stop: Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Refresher {
    pub fn start(credentials: Credentials, host_dir: &Path, seen_dir: &str) -> Self {
        let stop = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
        let (host_dir, seen_dir) = (host_dir.to_owned(), seen_dir.to_owned());
        let every = credentials.refresh_every();
        let thread = {
            let stop = stop.clone();
            std::thread::Builder::new()
                .name("sewers-identity".into())
                .spawn(move || {
                    let (stopped, wake) = &*stop;
                    let mut done = stopped.lock().unwrap_or_else(|e| e.into_inner());
                    loop {
                        let (guard, _) = wake
                            .wait_timeout_while(done, every, |stopped| !*stopped)
                            .unwrap_or_else(|e| e.into_inner());
                        done = guard;
                        if *done {
                            return;
                        }
                        // A failed rewrite leaves the old files, still
                        // valid for half their life: try again next time.
                        let _ = credentials.write(&host_dir, &seen_dir);
                    }
                })
                .ok()
        };
        Self { stop, thread }
    }
}

impl Drop for Refresher {
    fn drop(&mut self) {
        let (stopped, wake) = &*self.stop;
        *stopped.lock().unwrap_or_else(|e| e.into_inner()) = true;
        wake.notify_all();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Credentials whose tokens tests can read back without a key.
#[cfg(any(test, feature = "testing"))]
pub mod testing {
    use super::*;

    /// "Signs" without a key: JWT-shaped (base64url header, claims and a
    /// dummy signature), the header counting tokens so each differs, so
    /// tests can read the claims back and fakes can log in with them.
    pub struct FakeSigner(pub std::sync::atomic::AtomicU64);

    impl TokenSigner for FakeSigner {
        fn sign(
            &self,
            claims: &serde_json::Map<String, serde_json::Value>,
        ) -> Result<String, String> {
            let n = self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let header = serde_json::json!({ "alg": "none", "n": n });
            Ok(format!(
                "{}.{}.fake",
                base64url(header.to_string().as_bytes()),
                base64url(
                    serde_json::Value::Object(claims.clone())
                        .to_string()
                        .as_bytes()
                )
            ))
        }
    }

    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

    fn base64url(bytes: &[u8]) -> String {
        let mut out = String::new();
        for chunk in bytes.chunks(3) {
            let n = (u32::from(chunk[0]) << 16)
                | (u32::from(*chunk.get(1).unwrap_or(&0)) << 8)
                | u32::from(*chunk.get(2).unwrap_or(&0));
            for i in 0..=chunk.len() {
                out.push(ALPHABET[(n >> (18 - 6 * i) & 63) as usize] as char);
            }
        }
        out
    }

    fn unbase64url(text: &str) -> Vec<u8> {
        let (mut acc, mut bits, mut out) = (0u32, 0, Vec::new());
        for c in text.bytes() {
            let v = ALPHABET.iter().position(|&a| a == c).expect("base64url") as u32;
            acc = (acc << 6) | v;
            bits += 6;
            if bits >= 8 {
                bits -= 8;
                out.push((acc >> bits) as u8);
                acc &= (1 << bits) - 1;
            }
        }
        out
    }

    /// The claims of a token [`FakeSigner`] made.
    pub fn claims_of(token: &str) -> serde_json::Value {
        let claims = token.split('.').nth(1).expect("a fake token");
        serde_json::from_slice(&unbase64url(claims)).expect("claims")
    }

    /// Credentials of an attempt of task `load` of DAG `orders`, from
    /// `issuer` with an AWS role, signed by a [`FakeSigner`].
    pub fn credentials(issuer: &str) -> Credentials {
        living(issuer, DEFAULT_TTL_SECS)
    }

    /// [`credentials`] with Vault at `address` (role `sewers-{dag}`).
    pub fn credentials_with_vault(address: &str) -> Credentials {
        let config: IdentityConfig = serde_yaml_ng::from_str(&format!(
            "issuer: https://sewers.example.com\nvault: {{ address: \"{address}\", role: \"sewers-{{dag}}\" }}\n"
        ))
        .expect("an identity");
        Credentials::new(
            Arc::new(config),
            Arc::new(FakeSigner(0.into())),
            AttemptClaims {
                dag: "orders".into(),
                task: "load".into(),
                run: "r1".into(),
                attempt: "sewers-0123456789abcdef".into(),
                try_number: 1,
                partition: None,
                outputs: Vec::new(),
            },
        )
    }

    /// [`credentials`] whose tokens live `ttl` seconds (and are refreshed
    /// at half of it).
    pub fn living(issuer: &str, ttl: u64) -> Credentials {
        let config: IdentityConfig = serde_yaml_ng::from_str(&format!(
            "issuer: {issuer}\nttl: {ttl}\naws: {{ role: \"arn:aws:iam::1:role/{{dag}}\" }}\n"
        ))
        .expect("an identity");
        Credentials::new(
            Arc::new(config),
            Arc::new(FakeSigner(0.into())),
            AttemptClaims {
                dag: "orders".into(),
                task: "load".into(),
                run: "r1".into(),
                attempt: "sewers-0123456789abcdef".into(),
                try_number: 1,
                partition: None,
                outputs: Vec::new(),
            },
        )
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::testing::{FakeSigner, claims_of};
    use super::*;

    pub(crate) fn credentials(config: IdentityConfig) -> Credentials {
        Credentials::new(
            Arc::new(config),
            Arc::new(FakeSigner(0.into())),
            AttemptClaims {
                dag: "orders".into(),
                task: "load".into(),
                run: "r1".into(),
                attempt: "sewers-0123456789abcdef".into(),
                try_number: 2,
                partition: Some("2026-10-01".into()),
                outputs: vec!["lake/orders".into()],
            },
        )
    }

    pub(crate) fn just_an_issuer() -> IdentityConfig {
        IdentityConfig {
            issuer: "https://sewers.example.com".into(),
            ttl: None,
            audience: None,
            aws: None,
            gcp: None,
            azure: None,
            vault: None,
            signing: None,
        }
    }

    fn everything() -> IdentityConfig {
        serde_yaml_ng::from_str(
            r#"
issuer: https://sewers.example.com
ttl: 10m
aws: { role: "arn:aws:iam::123456789012:role/sewers-{dag}" }
gcp:
  provider: projects/42/locations/global/workloadIdentityPools/sewers/providers/prod
  service_account: "{dag}@data.iam.gserviceaccount.com"
azure: { tenant: t-1, client: "c-{dag}-{task}" }
vault: { address: "https://vault.internal", role: "sewers-{dag}" }
"#,
        )
        .unwrap()
    }

    #[test]
    fn the_section_is_read_with_defaults() {
        let config = everything();
        assert_eq!(config.ttl(), Duration::from_secs(600));
        assert_eq!(config.check(), Ok(()));
        let config = just_an_issuer();
        assert_eq!(config.ttl(), Duration::from_secs(DEFAULT_TTL_SECS));
        assert_eq!(config.check(), Ok(()));
    }

    #[test]
    fn signing_keys_can_be_held_elsewhere() {
        let config: IdentityConfig = serde_yaml_ng::from_str(
            "issuer: https://sewers.example.com\n\
             signing: { vault_transit: { address: https://vault.internal, key: sewers } }\n",
        )
        .unwrap();
        let Some(SigningConfig::VaultTransit(transit)) = &config.signing else {
            panic!("{config:?}")
        };
        assert_eq!(transit.mount(), "transit");
        assert_eq!(config.check(), Ok(()));
        let config: IdentityConfig = serde_yaml_ng::from_str(
            "issuer: https://sewers.example.com\nsigning: { command: [/opt/sign, arn:key] }\n",
        )
        .unwrap();
        assert_eq!(
            config.signing,
            Some(SigningConfig::Command(vec![
                "/opt/sign".into(),
                "arn:key".into()
            ]))
        );
        // Without it, keys are made and kept in the store.
        assert_eq!(just_an_issuer().signing, None);
        // A key held elsewhere is in the store without its private part.
        let mut key = IdentityKey {
            kid: "k".into(),
            created_at: Utc::now(),
            private_der: Vec::new(),
            public_jwk: serde_json::json!({ "kid": "k" }),
        };
        assert!(key.is_held_elsewhere());
        key.private_der = vec![1];
        assert!(!key.is_held_elsewhere());
    }

    #[test]
    fn the_section_is_checked() {
        type Change = Box<dyn Fn(&mut IdentityConfig)>;
        let cases: Vec<(Change, &str)> = vec![
            (
                Box::new(|c| c.issuer = "sewers.example.com".into()),
                "https://",
            ),
            (
                Box::new(|c| c.issuer = "https://sewers.example.com/".into()),
                "end with `/`",
            ),
            (
                Box::new(|c| c.issuer = "https://sewers.example.com?x=1".into()),
                "query",
            ),
            (Box::new(|c| c.ttl = Some(30)), "at least"),
            (Box::new(|c| c.ttl = Some(2 * 86_400)), "at most"),
            (
                Box::new(|c| c.aws.as_mut().unwrap().role = "arn:…/{run}".into()),
                "`{run}`",
            ),
            (
                Box::new(|c| c.gcp.as_mut().unwrap().provider = "pools/x".into()),
                "projects/",
            ),
            (
                Box::new(|c| c.vault.as_mut().unwrap().address = "vault".into()),
                "vault",
            ),
            (
                Box::new(|c| c.signing = Some(SigningConfig::Command(Vec::new()))),
                "signing.command",
            ),
            (
                Box::new(|c| {
                    c.signing = Some(SigningConfig::VaultTransit(VaultTransit {
                        address: "vault".into(),
                        key: "k".into(),
                        mount: None,
                        token_file: None,
                    }))
                }),
                "signing.vault_transit.address",
            ),
        ];
        for (change, needle) in cases {
            let mut config = everything();
            change(&mut config);
            let err = config.check().unwrap_err();
            assert!(err.contains(needle), "{needle}: {err}");
        }
        // Plain http is for trying it out on one machine.
        let mut config = just_an_issuer();
        config.issuer = "http://127.0.0.1:8080".into();
        assert_eq!(config.check(), Ok(()));
    }

    #[test]
    fn tokens_say_which_attempt_they_are_for_and_expire() {
        let creds = credentials(everything());
        assert_eq!(creds.subject(), "dag:orders:task:load");
        let now: DateTime<Utc> = "2026-10-02T10:00:00Z".parse().unwrap();
        let claims = claims_of(&creds.token("sts.amazonaws.com", now).unwrap());
        let iat = now.timestamp();
        assert_eq!(claims["iss"], "https://sewers.example.com");
        assert_eq!(claims["sub"], "dag:orders:task:load");
        assert_eq!(claims["aud"], "sts.amazonaws.com");
        assert_eq!(claims["iat"], iat);
        assert_eq!(claims["nbf"], iat);
        assert_eq!(claims["exp"], iat + 600);
        assert_eq!(claims["dag"], "orders");
        assert_eq!(claims["task"], "load");
        assert_eq!(claims["run"], "r1");
        assert_eq!(claims["attempt"], "sewers-0123456789abcdef");
        assert_eq!(claims["try"], 2);
        assert_eq!(claims["partition"], "2026-10-01");
        assert_eq!(claims["outputs"], serde_json::json!(["lake/orders"]));
        // Each token has its own id.
        let again = claims_of(&creds.token("sts.amazonaws.com", now).unwrap());
        assert_ne!(claims["jti"], again["jti"]);
        assert!(
            claims["jti"]
                .as_str()
                .unwrap()
                .starts_with("sewers-0123456789abcdef")
        );
    }

    #[test]
    fn each_target_gets_its_token_and_its_variables() {
        let creds = credentials(everything());
        let now = Utc::now();
        let files = creds.files("/sewers/identity", now).unwrap();
        assert_eq!(
            files.keys().map(String::as_str).collect::<Vec<_>>(),
            [
                "aws.jwt",
                "azure.jwt",
                "gcp.json",
                "gcp.jwt",
                "token.jwt",
                "vault.jwt"
            ]
        );
        let aud = |file: &str| claims_of(&files[file])["aud"].clone();
        assert_eq!(aud("token.jwt"), "https://sewers.example.com");
        assert_eq!(aud("aws.jwt"), "sts.amazonaws.com");
        let provider = "projects/42/locations/global/workloadIdentityPools/sewers/providers/prod";
        assert_eq!(
            aud("gcp.jwt"),
            format!("https://iam.googleapis.com/{provider}")
        );
        assert_eq!(aud("azure.jwt"), "api://AzureADTokenExchange");
        assert_eq!(aud("vault.jwt"), "vault");

        let gcp: serde_json::Value = serde_json::from_str(&files["gcp.json"]).unwrap();
        assert_eq!(gcp["type"], "external_account");
        assert_eq!(gcp["audience"], format!("//iam.googleapis.com/{provider}"));
        assert_eq!(
            gcp["subject_token_type"],
            "urn:ietf:params:oauth:token-type:jwt"
        );
        assert_eq!(gcp["token_url"], "https://sts.googleapis.com/v1/token");
        assert_eq!(gcp["credential_source"]["file"], "/sewers/identity/gcp.jwt");
        assert_eq!(
            gcp["service_account_impersonation_url"],
            "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/orders@data.iam.gserviceaccount.com:generateAccessToken"
        );

        let env: BTreeMap<String, String> = creds.env("/sewers/identity").into_iter().collect();
        let expected: BTreeMap<String, String> = [
            ("SEWERS_IDENTITY_TOKEN_FILE", "/sewers/identity/token.jwt"),
            ("AWS_WEB_IDENTITY_TOKEN_FILE", "/sewers/identity/aws.jwt"),
            (
                "AWS_ROLE_ARN",
                "arn:aws:iam::123456789012:role/sewers-orders",
            ),
            ("AWS_ROLE_SESSION_NAME", "sewers-0123456789abcdef"),
            (
                "GOOGLE_APPLICATION_CREDENTIALS",
                "/sewers/identity/gcp.json",
            ),
            ("AZURE_FEDERATED_TOKEN_FILE", "/sewers/identity/azure.jwt"),
            ("AZURE_CLIENT_ID", "c-orders-load"),
            ("AZURE_TENANT_ID", "t-1"),
            ("VAULT_ADDR", "https://vault.internal"),
            ("SEWERS_VAULT_ROLE", "sewers-orders"),
            ("SEWERS_VAULT_MOUNT", "jwt"),
            ("SEWERS_VAULT_JWT_FILE", "/sewers/identity/vault.jwt"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .collect();
        assert_eq!(env, expected);

        let summary = creds.summary();
        assert_eq!(summary["subject"], "dag:orders:task:load");
        assert_eq!(summary["issuer"], "https://sewers.example.com");
        assert_eq!(
            summary["aws_role"],
            "arn:aws:iam::123456789012:role/sewers-orders"
        );
        assert_eq!(summary["vault_role"], "sewers-orders");
    }

    #[test]
    fn without_targets_there_is_only_the_general_token() {
        let creds = credentials(just_an_issuer());
        let files = creds.files("/x", Utc::now()).unwrap();
        assert_eq!(files.keys().collect::<Vec<_>>(), ["token.jwt"]);
        assert_eq!(
            creds.env("/x"),
            [(
                "SEWERS_IDENTITY_TOKEN_FILE".to_owned(),
                "/x/token.jwt".to_owned()
            )]
        );
        assert_eq!(
            creds.refresh_every(),
            Duration::from_secs(DEFAULT_TTL_SECS / 2)
        );
    }

    #[test]
    fn files_are_written_and_kept_fresh_until_the_refresher_is_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let host = dir.path().join(IDENTITY_DIR);
        let mut config = just_an_issuer();
        config.ttl = Some(2); // rewritten every second
        let creds = credentials(config);
        creds.write(&host, "/seen").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&host).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o700);
        }
        let read = || std::fs::read_to_string(host.join("token.jwt")).unwrap();
        let first = read();
        let refresher = Refresher::start(creds, &host, "/seen");
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while read() == first {
            assert!(std::time::Instant::now() < deadline, "never refreshed");
            std::thread::sleep(Duration::from_millis(50));
        }
        // No temporary files are left behind.
        let names: Vec<_> = std::fs::read_dir(&host)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        assert_eq!(names, ["token.jwt"]);
        drop(refresher);
        let last = read();
        std::thread::sleep(Duration::from_millis(1500));
        assert_eq!(read(), last, "refreshed after being dropped");
    }

    #[test]
    fn the_issuer_publishes_its_discovery_document_and_keys() {
        let doc = just_an_issuer().discovery_document();
        assert_eq!(doc["issuer"], "https://sewers.example.com");
        assert_eq!(
            doc["jwks_uri"],
            "https://sewers.example.com/.well-known/jwks.json"
        );
        assert_eq!(
            doc["id_token_signing_alg_values_supported"],
            serde_json::json!(["RS256"])
        );
        assert_eq!(
            doc["response_types_supported"],
            serde_json::json!(["id_token"])
        );
        assert_eq!(
            doc["subject_types_supported"],
            serde_json::json!(["public"])
        );
        assert_eq!(doc["claims_supported"][0], "sub");

        let key = |kid: &str| IdentityKey {
            kid: kid.into(),
            created_at: Utc::now(),
            private_der: vec![1, 2, 3],
            public_jwk: serde_json::json!({"kty": "RSA", "kid": kid, "n": "x", "e": "AQAB"}),
        };
        let set = jwks(&[key("a"), key("b")]);
        assert_eq!(set["keys"][1]["kid"], "b");
        assert!(!set.to_string().contains("private"));
        // The private part is never printed.
        assert!(!format!("{:?}", key("a")).contains("[1, 2, 3]"));
        // Stored as JSON, the private key as hex.
        let json = serde_json::to_string(&key("a")).unwrap();
        let back: IdentityKey = serde_json::from_str(&json).unwrap();
        assert_eq!(back.private_der, [1, 2, 3]);
        assert_eq!(back.public_jwk, key("a").public_jwk);
    }
}
