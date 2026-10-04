//! Tokens for attempts (see `sewers_core::identity`): every attempt's
//! credentials sign with the store's newest key, whichever scheduler
//! started it, and pick up a rotated key the next time they refresh.

use std::sync::{Arc, RwLock};

use sewers_core::MetadataStore;
use sewers_core::identity::{AttemptClaims, Credentials, IdentityConfig, KeyAddition, TokenSigner};
use sewers_identity::RsaSigner;

use crate::SchedulerError;

pub(crate) struct Issuer {
    config: Arc<IdentityConfig>,
    signer: Arc<Current>,
}

/// Signs with the newest key it has been given.
#[derive(Default)]
struct Current(RwLock<Option<RsaSigner>>);

impl TokenSigner for Current {
    fn sign(&self, claims: &serde_json::Map<String, serde_json::Value>) -> Result<String, String> {
        match &*self.0.read().unwrap_or_else(|e| e.into_inner()) {
            Some(signer) => signer.sign(claims),
            None => Err("no signing key loaded yet".to_owned()),
        }
    }
}

impl Issuer {
    pub(crate) fn new(config: IdentityConfig) -> Self {
        Self {
            config: Arc::new(config),
            signer: Arc::default(),
        }
    }

    /// Signs with the store's newest key from now on; makes the first key
    /// if the store has none (the first scheduler's wins).
    pub(crate) async fn load(&self, store: &impl MetadataStore) -> Result<(), SchedulerError> {
        let mut keys = store.identity_keys().await?;
        if keys.is_empty() {
            let fresh = sewers_identity::generate_key().map_err(SchedulerError::Identity)?;
            keys = store.add_identity_key(fresh, KeyAddition::IfNone).await?;
        }
        let Some(newest) = keys.first() else {
            return Err(SchedulerError::Identity(
                "the store kept no identity key".into(),
            ));
        };
        let current = self.signer.0.read().unwrap_or_else(|e| e.into_inner());
        if current.as_ref().is_some_and(|s| s.kid() == newest.kid) {
            return Ok(());
        }
        drop(current);
        let signer = RsaSigner::new(newest).map_err(SchedulerError::Identity)?;
        tracing::info!(kid = %newest.kid, "signing tasks' tokens with this key");
        *self.signer.0.write().unwrap_or_else(|e| e.into_inner()) = Some(signer);
        Ok(())
    }

    pub(crate) fn credentials(&self, claims: AttemptClaims) -> Credentials {
        Credentials::new(self.config.clone(), self.signer.clone(), claims)
    }
}
