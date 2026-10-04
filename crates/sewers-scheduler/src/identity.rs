//! Tokens for attempts (see `sewers_core::identity`): every attempt's
//! credentials sign with the store's newest key, whichever scheduler
//! started it, and pick up a rotated key the next time they refresh. With
//! `identity.signing`, the key is held elsewhere (Vault Transit, a KMS
//! behind a program): schedulers publish its public part to the store and
//! sign through it.

use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use sewers_core::MetadataStore;
use sewers_core::identity::{
    AttemptClaims, Credentials, IdentityConfig, IdentityKey, IssuedToken, KeyAddition, TokenSigner,
};
use sewers_identity::{HeldKey, RsaSigner};
use tokio::sync::mpsc;

use crate::SchedulerError;

/// How often a held key is asked whether it changed (a rotation in the
/// KMS).
const HELD_KEY_CHECK: Duration = Duration::from_secs(60);

pub(crate) struct Issuer {
    config: Arc<IdentityConfig>,
    signer: Arc<Current>,
    held: Option<HeldKey>,
    checked: Mutex<Option<Instant>>,
}

/// Signs with the newest key it has been given, and logs every token it
/// signs.
#[derive(Default)]
struct Current {
    key: RwLock<Option<(String, Arc<dyn TokenSigner>)>>,
    log: Mutex<Option<mpsc::UnboundedSender<Logged>>>,
}

/// What the token log's writer is sent.
enum Logged {
    Token(IssuedToken),
    /// Answered once everything sent before is written.
    Flush(tokio::sync::oneshot::Sender<()>),
}

impl Current {
    fn kid(&self) -> Option<String> {
        let current = self.key.read().unwrap_or_else(|e| e.into_inner());
        current.as_ref().map(|(kid, _)| kid.clone())
    }

    fn set(&self, kid: &str, signer: Arc<dyn TokenSigner>) {
        tracing::info!(%kid, "signing tasks' tokens with this key");
        *self.key.write().unwrap_or_else(|e| e.into_inner()) = Some((kid.to_owned(), signer));
    }

    /// Starts the writer of the token log, once.
    fn log_to(&self, store: &impl MetadataStore) {
        let mut log = self.log.lock().unwrap_or_else(|e| e.into_inner());
        if log.is_none() {
            let (tx, rx) = mpsc::unbounded_channel();
            tokio::spawn(write_log(store.clone(), rx));
            *log = Some(tx);
        }
    }
}

impl TokenSigner for Current {
    fn sign(&self, claims: &serde_json::Map<String, serde_json::Value>) -> Result<String, String> {
        // Not holding the lock while signing: a held key's signature is a
        // call to the KMS.
        let Some((kid, signer)) = self.key.read().unwrap_or_else(|e| e.into_inner()).clone() else {
            return Err("no signing key loaded yet".to_owned());
        };
        let token = signer.sign(claims)?;
        let issued = issued(&kid, claims)
            .ok_or_else(|| "a token without the claims the log needs".to_owned())?;
        tracing::debug!(jti = %issued.jti, run = %issued.run_id, task = %issued.task_id,
            audience = %issued.audience, "issued a token");
        if let Some(log) = &*self.log.lock().unwrap_or_else(|e| e.into_inner()) {
            let _ = log.send(Logged::Token(issued));
        }
        Ok(token)
    }
}

/// What the log says about a token with `claims`, signed by `kid`.
fn issued(kid: &str, claims: &serde_json::Map<String, serde_json::Value>) -> Option<IssuedToken> {
    let text = |name: &str| claims.get(name)?.as_str().map(str::to_owned);
    let time = |name: &str| chrono::DateTime::from_timestamp(claims.get(name)?.as_i64()?, 0);
    Some(IssuedToken {
        jti: text("jti")?,
        run_id: text("run")?,
        task_id: text("task")?,
        try_number: u32::try_from(claims.get("try")?.as_u64()?).ok()?,
        attempt: text("attempt")?,
        subject: text("sub")?,
        audience: text("aud")?,
        kid: kid.to_owned(),
        issued_at: time("iat")?,
        expires_at: time("exp")?,
    })
}

/// Logs issued tokens in the store, in batches, retrying a failed write a
/// few times; the scheduler's own log has each one regardless (`debug`).
async fn write_log(store: impl MetadataStore, mut issued: mpsc::UnboundedReceiver<Logged>) {
    let mut flushes = Vec::new();
    while let Some(first) = issued.recv().await {
        let mut batch = Vec::new();
        let mut next = Some(first);
        while let Some(message) = next.take() {
            match message {
                Logged::Token(token) => batch.push(token),
                Logged::Flush(done) => flushes.push(done),
            }
            if batch.len() < 500 {
                next = issued.try_recv().ok();
            }
        }
        if batch.is_empty() {
            for done in flushes.drain(..) {
                let _ = done.send(());
            }
            continue;
        }
        let mut wait = Duration::from_millis(200);
        for tries in 1.. {
            match store.record_issued_tokens(&batch).await {
                Ok(()) => break,
                Err(e) if tries < 6 => {
                    tracing::warn!(
                        tokens = batch.len(),
                        "cannot log issued tokens, retrying: {e}"
                    );
                    tokio::time::sleep(wait).await;
                    wait *= 2;
                }
                Err(e) => {
                    let jtis: Vec<&str> = batch.iter().map(|t| t.jti.as_str()).collect();
                    tracing::error!(jtis = ?jtis, "gave up logging issued tokens: {e}");
                    break;
                }
            }
        }
        for done in flushes.drain(..) {
            let _ = done.send(());
        }
    }
}

impl Issuer {
    pub(crate) fn new(config: IdentityConfig) -> Self {
        let held = config.signing.as_ref().map(HeldKey::new);
        Self {
            config: Arc::new(config),
            signer: Arc::default(),
            held,
            checked: Mutex::new(None),
        }
    }

    /// Signs with the store's newest key from now on; makes the first key
    /// if the store has none (the first scheduler's wins). With a held
    /// key, signs with it, publishing it first if it's new.
    pub(crate) async fn load(&self, store: &impl MetadataStore) -> Result<(), SchedulerError> {
        self.signer.log_to(store);
        if let Some(held) = &self.held {
            {
                let checked = self.checked.lock().unwrap_or_else(|e| e.into_inner());
                if checked.is_some_and(|at| at.elapsed() < HELD_KEY_CHECK)
                    && self.signer.kid().is_some()
                {
                    return Ok(());
                }
            }
            let (key, signer) = held_current(held).await?;
            publish(store, key.clone()).await?;
            if self.signer.kid().as_deref() != Some(key.kid.as_str()) {
                self.signer.set(&key.kid, signer);
            }
            *self.checked.lock().unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
            return Ok(());
        }
        let keys = stored_keys(store).await?;
        let newest = &keys[0];
        if self.signer.kid().as_deref() == Some(newest.kid.as_str()) {
            return Ok(());
        }
        if newest.is_held_elsewhere() {
            return Err(SchedulerError::Identity(format!(
                "the newest signing key ({}) is held outside the store: give this scheduler the environment's identity.signing",
                newest.kid
            )));
        }
        let signer = RsaSigner::new(newest).map_err(SchedulerError::Identity)?;
        self.signer.set(&newest.kid, Arc::new(signer));
        Ok(())
    }

    /// Waits until the tokens signed so far are in the log (or the writer
    /// gave up on them).
    pub(crate) async fn flush(&self) {
        let (done, flushed) = tokio::sync::oneshot::channel();
        let sent = {
            let log = self.signer.log.lock().unwrap_or_else(|e| e.into_inner());
            log.as_ref()
                .is_some_and(|log| log.send(Logged::Flush(done)).is_ok())
        };
        if sent {
            let _ = flushed.await;
        }
    }

    pub(crate) fn credentials(&self, claims: AttemptClaims) -> Credentials {
        Credentials::new(self.config.clone(), self.signer.clone(), claims)
    }
}

/// The held key's current version, asked off the async threads.
async fn held_current(
    held: &HeldKey,
) -> Result<(IdentityKey, Arc<dyn TokenSigner>), SchedulerError> {
    let held = held.clone();
    tokio::task::spawn_blocking(move || held.current())
        .await
        .map_err(|e| SchedulerError::Identity(e.to_string()))?
        .map_err(SchedulerError::Identity)
}

/// Makes `key` the newest published one, unless it already is.
async fn publish(
    store: &impl MetadataStore,
    key: IdentityKey,
) -> Result<Vec<IdentityKey>, SchedulerError> {
    let keys = store.identity_keys().await?;
    if keys.first().is_some_and(|k| k.kid == key.kid) {
        return Ok(keys);
    }
    tracing::info!(kid = %key.kid, "publishing the held signing key");
    Ok(store.add_identity_key(key, KeyAddition::Rotate).await?)
}

/// The store's keys, newest first; the first one made if there are none.
async fn stored_keys(store: &impl MetadataStore) -> Result<Vec<IdentityKey>, SchedulerError> {
    let mut keys = store.identity_keys().await?;
    if keys.is_empty() {
        let fresh = sewers_identity::generate_key().map_err(SchedulerError::Identity)?;
        keys = store.add_identity_key(fresh, KeyAddition::IfNone).await?;
    }
    if keys.is_empty() {
        return Err(SchedulerError::Identity(
            "the store kept no identity key".into(),
        ));
    }
    Ok(keys)
}

/// The keys tokens are verified with, as the issuer publishes them: with
/// `identity.signing`, the held key's current version is published first;
/// otherwise the store's first key is made if there is none.
pub async fn published_identity_keys(
    store: &impl MetadataStore,
    config: &IdentityConfig,
) -> Result<Vec<IdentityKey>, SchedulerError> {
    match &config.signing {
        Some(signing) => {
            let (key, _) = held_current(&HeldKey::new(signing)).await?;
            publish(store, key).await
        }
        None => stored_keys(store).await,
    }
}

/// Signs with a new key from now on: a new version of a Transit key, or a
/// new key in the store. The previous one stays published. A KMS behind a
/// program rotates there instead (an error says so).
pub async fn rotate_identity_key(
    store: &impl MetadataStore,
    config: &IdentityConfig,
) -> Result<Vec<IdentityKey>, SchedulerError> {
    match &config.signing {
        Some(signing) => {
            let held = HeldKey::new(signing);
            let rotating = held.clone();
            tokio::task::spawn_blocking(move || rotating.rotate())
                .await
                .map_err(|e| SchedulerError::Identity(e.to_string()))?
                .map_err(SchedulerError::Identity)?;
            let (key, _) = held_current(&held).await?;
            publish(store, key).await
        }
        None => {
            let fresh = sewers_identity::generate_key().map_err(SchedulerError::Identity)?;
            Ok(store.add_identity_key(fresh, KeyAddition::Rotate).await?)
        }
    }
}
