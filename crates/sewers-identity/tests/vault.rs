//! Against a real Vault (`scripts/vault-test.sh` starts one in Docker;
//! skipped unless SEWERS_TEST_VAULT is its address, with root token
//! `root`): tokens signed by a Transit key, accepted by Vault's own JWT
//! auth (configured with that key's public part), reading what the role's
//! policy allows and nothing else.

use sewers_core::{SigningConfig, VaultTransit};
use sewers_identity::HeldKey;
use sewers_vault::{Token, Vault, VaultError};

fn vault() -> Option<String> {
    match std::env::var("SEWERS_TEST_VAULT") {
        Ok(address) => Some(address),
        Err(_) => {
            eprintln!(
                "skipped: set SEWERS_TEST_VAULT to a dev Vault's address (root token `root`)"
            );
            None
        }
    }
}

/// An admin call with the root token.
fn admin(address: &str, method: &str, path: &str, body: serde_json::Value) {
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .http_status_as_error(false)
        .build()
        .into();
    let url = format!("{address}/v1/{path}");
    let mut response = match method {
        "PUT" => agent
            .put(&url)
            .header("X-Vault-Token", "root")
            .send_json(body),
        _ => agent
            .post(&url)
            .header("X-Vault-Token", "root")
            .send_json(body),
    }
    .unwrap();
    let status = response.status().as_u16();
    let text = response.body_mut().read_to_string().unwrap_or_default();
    assert!(status < 300, "{method} {path}: {status} {text}");
}

fn claims(sub: &str) -> serde_json::Map<String, serde_json::Value> {
    let now = chrono::Utc::now().timestamp();
    serde_json::from_value(serde_json::json!({
        "iss": "https://sewers.example.com",
        "sub": sub,
        "aud": "vault",
        "iat": now,
        "nbf": now,
        "exp": now + 300,
    }))
    .unwrap()
}

#[test]
fn transit_signed_tokens_log_in_to_vault_and_read_their_secrets() {
    let Some(address) = vault() else {
        return;
    };
    let id = format!("t{}", chrono::Utc::now().timestamp_micros());
    let (transit, jwt, path) = (
        format!("transit-{id}"),
        format!("jwt-{id}"),
        format!("sewers-{id}"),
    );
    admin(
        &address,
        "POST",
        &format!("sys/mounts/{transit}"),
        serde_json::json!({ "type": "transit" }),
    );
    admin(
        &address,
        "POST",
        &format!("{transit}/keys/tokens"),
        serde_json::json!({ "type": "rsa-2048" }),
    );

    let dir = tempfile::tempdir().unwrap();
    let token_file = dir.path().join("token");
    std::fs::write(&token_file, "root").unwrap();
    let held = HeldKey::new(&SigningConfig::VaultTransit(VaultTransit {
        address: address.clone(),
        key: "tokens".into(),
        mount: Some(transit.clone()),
        token_file: Some(token_file),
    }));
    let (key, signer) = held.current().unwrap();

    // Vault trusts the key's public part, for one task's subject.
    let pem = Vault::new(&address)
        .transit_key(&Token::new("root"), &transit, "tokens")
        .unwrap()
        .public_pems[&1]
        .clone();
    admin(
        &address,
        "POST",
        &format!("sys/auth/{jwt}"),
        serde_json::json!({ "type": "jwt" }),
    );
    admin(
        &address,
        "POST",
        &format!("auth/{jwt}/config"),
        serde_json::json!({ "jwt_validation_pubkeys": [pem], "bound_issuer": "https://sewers.example.com" }),
    );
    admin(
        &address,
        "PUT",
        &format!("sys/policies/acl/{id}"),
        serde_json::json!({ "policy": format!("path \"secret/data/{path}/*\" {{ capabilities = [\"read\"] }}") }),
    );
    admin(
        &address,
        "POST",
        &format!("auth/{jwt}/role/sewers-orders"),
        serde_json::json!({
            "role_type": "jwt",
            "bound_audiences": ["vault"],
            "bound_subject": "dag:orders:task:load",
            "user_claim": "sub",
            "token_policies": [id],
            "token_ttl": 300,
        }),
    );
    admin(
        &address,
        "POST",
        &format!("secret/data/{path}/db"),
        serde_json::json!({ "data": { "password": "s3cret" } }),
    );
    admin(
        &address,
        "POST",
        &format!("secret/data/other-{id}"),
        serde_json::json!({ "data": { "password": "no" } }),
    );

    let client = Vault::new(&address);
    let token = signer.sign(&claims("dag:orders:task:load")).unwrap();
    assert_eq!(
        jsonwebtoken_kid(&token),
        key.kid,
        "signed by the key the store would publish"
    );
    let vault_token = client.login_jwt(&jwt, "sewers-orders", &token).unwrap();
    let secret = client
        .read(&vault_token, &format!("secret/data/{path}/db"))
        .unwrap();
    assert_eq!(secret["password"], "s3cret");
    assert!(matches!(
        client.read(&vault_token, &format!("secret/data/other-{id}")),
        Err(VaultError::Denied(_))
    ));

    // Another task's token doesn't log in as this role.
    let other = signer.sign(&claims("dag:orders:task:other")).unwrap();
    assert!(matches!(
        client.login_jwt(&jwt, "sewers-orders", &other),
        Err(VaultError::Denied(_))
    ));
    // Nor does one signed by a key Vault wasn't given.
    let stranger =
        sewers_identity::RsaSigner::new(&sewers_identity::generate_key().unwrap()).unwrap();
    use sewers_core::TokenSigner;
    let forged = stranger.sign(&claims("dag:orders:task:load")).unwrap();
    assert!(matches!(
        client.login_jwt(&jwt, "sewers-orders", &forged),
        Err(VaultError::Denied(_))
    ));

    // After a rotation, the new version signs.
    held.rotate().unwrap();
    let (rotated, _) = held.current().unwrap();
    assert_ne!(rotated.kid, key.kid);
}

fn jsonwebtoken_kid(token: &str) -> String {
    use base64::Engine;
    let header = token.split('.').next().unwrap();
    let header: serde_json::Value = serde_json::from_slice(
        &base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(header)
            .unwrap(),
    )
    .unwrap();
    header["kid"].as_str().unwrap().to_owned()
}
