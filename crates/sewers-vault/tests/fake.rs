//! The client against the fake Vault (`testing::FakeVault`); the real-Vault
//! tests are in `sewers-identity/tests/vault.rs`.

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde_json::json;
use sewers_vault::testing::{FakeVault, ROOT_TOKEN};
use sewers_vault::{Token, Vault, VaultError};

/// A token with these claims (the fake doesn't check signatures).
fn jwt(sub: &str, aud: &str) -> String {
    let part = |v: serde_json::Value| URL_SAFE_NO_PAD.encode(v.to_string());
    format!(
        "{}.{}.sig",
        part(json!({ "alg": "RS256" })),
        part(json!({ "sub": sub, "aud": aud }))
    )
}

fn fake() -> (FakeVault, Vault) {
    let fake = FakeVault::start();
    fake.role(
        "jwt",
        "sewers-etl",
        "dag:etl:task:load",
        "vault",
        &["secret/data/etl/", "database/creds/etl"],
    );
    fake.kv2(
        "secret",
        "etl/db",
        json!({ "password": "s3cret", "user": "etl" }),
    );
    fake.kv2("secret", "other/db", json!({ "password": "not yours" }));
    fake.secret(
        "database/creds/etl",
        json!({ "username": "v-etl-1", "password": "dyn" }),
    );
    let vault = Vault::new(fake.address());
    (fake, vault)
}

#[test]
fn an_attempt_logs_in_and_reads_what_its_role_may() {
    let (fake, vault) = fake();
    let token = vault
        .login_jwt("jwt", "sewers-etl", &jwt("dag:etl:task:load", "vault"))
        .unwrap();
    assert_eq!(format!("{token:?}"), "Token(…)", "never shown");
    let kv = vault.read(&token, "secret/data/etl/db").unwrap();
    assert_eq!(
        kv["password"], "s3cret",
        "a version-2 secret's fields: {kv:?}"
    );
    let dynamic = vault.read(&token, "database/creds/etl").unwrap();
    assert_eq!(dynamic["username"], "v-etl-1");
    assert_eq!(fake.reads(), ["secret/data/etl/db", "database/creds/etl"]);

    // Not another DAG's secrets, and nothing that isn't there.
    assert!(matches!(
        vault.read(&token, "secret/data/other/db"),
        Err(VaultError::Denied(_))
    ));
    assert!(matches!(
        vault.read(&token, "secret/data/etl/gone"),
        Err(VaultError::NotFound(_))
    ));
}

#[test]
fn a_token_for_another_task_or_audience_doesnt_log_in() {
    let (_fake, vault) = fake();
    for bad in [
        jwt("dag:etl:task:other", "vault"),
        jwt("dag:etl:task:load", "sts.amazonaws.com"),
    ] {
        let e = vault.login_jwt("jwt", "sewers-etl", &bad).unwrap_err();
        assert!(
            matches!(e, VaultError::Denied(ref m) if m.contains("claim")),
            "{e:?}"
        );
    }
    let e = vault
        .login_jwt("jwt", "nobody", &jwt("dag:etl:task:load", "vault"))
        .unwrap_err();
    assert!(matches!(e, VaultError::Denied(_)), "{e:?}");
}

#[test]
fn a_vault_that_isnt_there_is_unavailable() {
    let address = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        format!("http://{}", l.local_addr().unwrap())
    };
    let e = Vault::new(&address)
        .login_jwt("jwt", "r", &jwt("s", "vault"))
        .unwrap_err();
    assert!(matches!(e, VaultError::Unavailable(_)), "{e:?}");
}

#[test]
fn transit_signs_with_the_latest_version_and_rotates() {
    let fake = FakeVault::start();
    fake.transit_key("transit", "sewers");
    let vault = Vault::new(fake.address());
    let root = Token::new(ROOT_TOKEN);
    let key = vault.transit_key(&root, "transit", "sewers").unwrap();
    assert_eq!(key.latest_version, 1);
    assert!(key.public_pems[&1].starts_with("-----BEGIN PUBLIC KEY-----"));
    let signature = vault
        .transit_sign(&root, "transit", "sewers", 1, b"header.claims")
        .unwrap();
    assert_eq!(signature.len(), 256, "RSA-2048");
    assert_eq!(fake.signs(), 1);

    vault.transit_rotate(&root, "transit", "sewers").unwrap();
    let key = vault.transit_key(&root, "transit", "sewers").unwrap();
    assert_eq!(key.latest_version, 2);
    assert_ne!(key.public_pems[&1], key.public_pems[&2]);
    assert!(matches!(
        vault.transit_key(&Token::new("t-nobody"), "transit", "sewers"),
        Err(VaultError::Denied(_))
    ));
}

#[test]
fn an_attempts_fields_are_read_with_one_login() {
    let (fake, _) = fake();
    let fields = [
        (
            "DB_PASSWORD".to_owned(),
            "secret/data/etl/db".to_owned(),
            "password".to_owned(),
        ),
        (
            "DB_USER".to_owned(),
            "secret/data/etl/db".to_owned(),
            "user".to_owned(),
        ),
        (
            "DYN".to_owned(),
            "database/creds/etl".to_owned(),
            "password".to_owned(),
        ),
    ];
    let values = sewers_vault::resolve(
        fake.address(),
        "jwt",
        "sewers-etl",
        &jwt("dag:etl:task:load", "vault"),
        &fields,
    )
    .unwrap();
    assert_eq!(values["DB_PASSWORD"], "s3cret");
    assert_eq!(values["DB_USER"], "etl");
    assert_eq!(values["DYN"], "dyn");
    assert_eq!(fake.logins().len(), 1);
    assert_eq!(
        fake.reads(),
        ["secret/data/etl/db", "database/creds/etl"],
        "each path once"
    );

    // A field that isn't there names the variable, and isn't worth a retry.
    let missing = [(
        "X".to_owned(),
        "secret/data/etl/db".to_owned(),
        "nope".to_owned(),
    )];
    let e = sewers_vault::resolve(
        fake.address(),
        "jwt",
        "sewers-etl",
        &jwt("dag:etl:task:load", "vault"),
        &missing,
    )
    .unwrap_err();
    assert!(
        matches!(e, VaultError::NotFound(ref m) if m.contains("nope")),
        "{e:?}"
    );
    assert!(!e.is_retryable());
    assert!(VaultError::Unavailable("down".into()).is_retryable());
}
