//! Tasks' Vault secrets (`sewers_core::secrets`), read as the attempt
//! itself: what runners and plugins call before starting a task.

use std::collections::BTreeMap;

use sewers_core::secrets::{SecretRef, VaultLogin, vault_plan};
use sewers_core::{FailureKind, TaskContext};

/// Why an attempt's secrets couldn't be read: the kind of failure (`user`
/// when retrying won't help) and a message naming the variables, never a
/// value.
pub type SecretFailure = (FailureKind, String);

/// The values of `secrets`' Vault fields, read with `login`, by variable.
pub fn vault_values(
    secrets: &BTreeMap<String, SecretRef>,
    login: Option<VaultLogin>,
) -> Result<BTreeMap<String, String>, SecretFailure> {
    let Some((login, fields)) = vault_plan(secrets, login).map_err(|e| (FailureKind::User, e))?
    else {
        return Ok(BTreeMap::new());
    };
    crate::resolve(
        &login.address,
        &login.mount,
        &login.role,
        &login.jwt,
        &fields,
    )
    .map_err(|e| {
        let names: Vec<&str> = fields.iter().map(|(n, _, _)| n.as_str()).collect();
        let reason = format!(
            "cannot read secrets `{}` from Vault: {e}",
            names.join("`, `")
        );
        let kind = if e.is_retryable() {
            FailureKind::External
        } else {
            FailureKind::User
        };
        (kind, reason)
    })
}

/// [`vault_values`] for an attempt, logging in with its identity (a fresh
/// token). Blocking: call it off async threads.
pub fn attempt_values(ctx: &TaskContext) -> Result<BTreeMap<String, String>, SecretFailure> {
    let login = match &ctx.identity {
        Some(identity) => identity.vault_login().map_err(|e| {
            (
                FailureKind::Unknown,
                format!("cannot issue its Vault token: {e}"),
            )
        })?,
        None => None,
    };
    vault_values(&ctx.secrets, login)
}
