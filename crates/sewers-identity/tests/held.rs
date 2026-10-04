//! Signing keys held outside the store (`identity.signing`): Vault Transit
//! (against the fake Vault) and signer programs (the reference one with
//! openssl, and the AWS KMS one against a fake `aws`). Every token verifies
//! against the public key the store publishes.
#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;

use jsonwebtoken::{Algorithm, DecodingKey, Validation, jwk::Jwk};
use sewers_core::{IdentityKey, SigningConfig, VaultTransit};
use sewers_identity::HeldKey;
use sewers_vault::testing::{FakeVault, ROOT_TOKEN};

fn claims() -> serde_json::Map<String, serde_json::Value> {
    let now = chrono::Utc::now().timestamp();
    serde_json::from_value(serde_json::json!({
        "iss": "https://sewers.example.com",
        "sub": "dag:orders:task:load",
        "aud": "vault",
        "iat": now,
        "exp": now + 600,
    }))
    .unwrap()
}

/// Signs with the current key, and checks the token against the key's
/// published part.
fn signs_verifiably(held: &HeldKey) -> IdentityKey {
    let (key, signer) = held.current().unwrap();
    assert!(key.is_held_elsewhere(), "only the public part");
    assert_eq!(key.public_jwk["kid"], key.kid.as_str());
    assert_eq!(key.public_jwk["alg"], "RS256");
    let token = signer.sign(&claims()).unwrap();
    let header = jsonwebtoken::decode_header(&token).unwrap();
    assert_eq!(header.kid.as_deref(), Some(key.kid.as_str()));
    let jwk: Jwk = serde_json::from_value(key.public_jwk.clone()).unwrap();
    let mut validation = Validation::new(Algorithm::RS256);
    validation.set_audience(&["vault"]);
    let back = jsonwebtoken::decode::<serde_json::Value>(
        &token,
        &DecodingKey::from_jwk(&jwk).unwrap(),
        &validation,
    )
    .unwrap();
    assert_eq!(back.claims["sub"], "dag:orders:task:load");
    key
}

fn signers() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/signers")
}

fn write_script(dir: &Path, name: &str, text: &str) -> PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, text).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    path
}

fn openssl_key(dir: &Path, name: &str, args: &[&str]) -> PathBuf {
    let path = dir.join(name);
    let out = Command::new("openssl")
        .arg("genpkey")
        .args(args)
        .arg("-out")
        .arg(&path)
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    path
}

#[test]
fn vault_transit_signs_and_rotates() {
    let fake = FakeVault::start();
    fake.transit_key("transit", "sewers");
    let dir = tempfile::tempdir().unwrap();
    let token_file = dir.path().join("token");
    std::fs::write(&token_file, format!("{ROOT_TOKEN}\n")).unwrap();
    let held = HeldKey::new(&SigningConfig::VaultTransit(VaultTransit {
        address: fake.address().to_owned(),
        key: "sewers".into(),
        mount: None,
        token_file: Some(token_file.clone()),
    }));
    let first = signs_verifiably(&held);
    assert!(fake.signs() >= 2, "a probe, then the token");

    held.rotate().unwrap();
    let second = signs_verifiably(&held);
    assert_ne!(first.kid, second.kid);

    // The scheduler's token is read at each signature: a revoked one
    // stops signing.
    std::fs::write(&token_file, "t-revoked").unwrap();
    let e = held.current().err().expect("refused");
    assert!(e.contains("Vault refused"), "{e}");
}

#[test]
fn a_signer_program_holds_the_key() {
    let dir = tempfile::tempdir().unwrap();
    let key = openssl_key(
        dir.path(),
        "key.pem",
        &["-algorithm", "RSA", "-pkeyopt", "rsa_keygen_bits:2048"],
    );
    let held = HeldKey::new(&SigningConfig::Command(vec![
        signers().join("openssl").to_string_lossy().into_owned(),
        key.to_string_lossy().into_owned(),
    ]));
    let first = signs_verifiably(&held);
    // The same key, the same kid, wherever it is asked.
    assert_eq!(held.current().unwrap().0.kid, first.kid);
    // A program can't be told to rotate.
    let e = held.rotate().unwrap_err();
    assert!(e.contains("KMS"), "{e}");
}

#[test]
fn keys_that_cant_sign_rs256_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let ec = openssl_key(
        dir.path(),
        "ec.pem",
        &["-algorithm", "EC", "-pkeyopt", "ec_paramgen_curve:P-256"],
    );
    let held = HeldKey::new(&SigningConfig::Command(vec![
        signers().join("openssl").to_string_lossy().into_owned(),
        ec.to_string_lossy().into_owned(),
    ]));
    let e = held.current().err().expect("refused");
    assert!(e.contains("RSA"), "{e}");

    // A program whose signatures don't match the key it publishes.
    let a = openssl_key(dir.path(), "a.pem", &["-algorithm", "RSA"]);
    let b = openssl_key(dir.path(), "b.pem", &["-algorithm", "RSA"]);
    let liar = write_script(
        dir.path(),
        "liar",
        &format!(
            "#!/bin/sh\ncase $1 in public) openssl pkey -in '{}' -pubout ;; sign) openssl dgst -sha256 -sign '{}' | openssl base64 -A ;; esac\n",
            a.display(),
            b.display()
        ),
    );
    let held = HeldKey::new(&SigningConfig::Command(vec![
        liar.to_string_lossy().into_owned(),
    ]));
    let e = held.current().err().expect("refused");
    assert!(e.contains("don't verify"), "{e}");

    // A program that fails says what it printed.
    let broken = write_script(
        dir.path(),
        "broken",
        "#!/bin/sh\necho 'no credentials' >&2\nexit 1\n",
    );
    let held = HeldKey::new(&SigningConfig::Command(vec![
        broken.to_string_lossy().into_owned(),
    ]));
    let e = held.current().err().expect("refused");
    assert!(e.contains("no credentials"), "{e}");
}

/// examples/signers/aws-kms, with a fake `aws` that does what KMS would
/// with a key in a file.
#[test]
fn the_aws_kms_signer_speaks_the_protocol() {
    let dir = tempfile::tempdir().unwrap();
    let key = openssl_key(dir.path(), "kms.pem", &["-algorithm", "RSA"]);
    let bin = dir.path().join("bin");
    std::fs::create_dir(&bin).unwrap();
    write_script(
        &bin,
        "aws",
        &format!(
            r#"#!/bin/sh
# aws kms get-public-key|sign --key-id ID [--message fileb://F] ... --output text
key='{}'
[ "$2" = get-public-key ] && {{ openssl pkey -in "$key" -pubout -outform DER | openssl base64 -A; echo; exit; }}
for a in "$@"; do case $a in fileb://*) msg=${{a#fileb://}} ;; esac; done
[ "$4" = alias/sewers ] || {{ echo "no such key $4" >&2; exit 254; }}
openssl dgst -sha256 -sign "$key" "$msg" | openssl base64 -A; echo
"#,
            key.display()
        ),
    );
    let path = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());
    let held = HeldKey::new(&SigningConfig::Command(vec![
        "env".into(),
        format!("PATH={path}"),
        signers().join("aws-kms").to_string_lossy().into_owned(),
        "alias/sewers".into(),
    ]));
    signs_verifiably(&held);
}
