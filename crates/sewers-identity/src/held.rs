//! Signing keys held outside the store: the private key stays in Vault
//! Transit, or with a signer program (any KMS), and sewers only ever sees
//! its public part and signatures.

use std::io::{Read, Write};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine;
use sewers_core::{IdentityKey, SigningConfig, TokenSigner, VaultTransit};
use sewers_vault::{Token, Vault};

/// How long a signer program may take.
const PROGRAM_TIMEOUT: Duration = Duration::from_secs(30);

/// A signing key held elsewhere.
#[derive(Clone)]
pub struct HeldKey {
    source: Arc<Source>,
}

enum Source {
    Transit { vault: Vault, transit: VaultTransit },
    Program(Vec<String>),
}

impl HeldKey {
    pub fn new(config: &SigningConfig) -> Self {
        let source = match config {
            SigningConfig::VaultTransit(transit) => Source::Transit {
                vault: Vault::new(&transit.address),
                transit: transit.clone(),
            },
            SigningConfig::Command(argv) => Source::Program(argv.clone()),
        };
        Self {
            source: Arc::new(source),
        }
    }

    /// The key that signs now (its public part, to publish) and a signer
    /// for it. Its signatures are checked against it first.
    pub fn current(&self) -> Result<(IdentityKey, Arc<dyn TokenSigner>), String> {
        let (pem, version) = match &*self.source {
            Source::Transit { vault, transit } => {
                let key = vault
                    .transit_key(&transit_token(transit)?, transit.mount(), &transit.key)
                    .map_err(|e| format!("Transit key `{}`: {e}", transit.key))?;
                let pem = key
                    .public_pems
                    .get(&key.latest_version)
                    .cloned()
                    .ok_or_else(|| {
                        format!(
                            "Transit key `{}` has no version {}",
                            transit.key, key.latest_version
                        )
                    })?;
                (pem, key.latest_version)
            }
            Source::Program(argv) => (
                String::from_utf8_lossy(&run(argv, "public", b"")?).into_owned(),
                0,
            ),
        };
        let spki = pem_body(&pem)?;
        let rsa = rsa_public_key(&spki)?;
        let key = crate::public_key(&rsa.modulus, &rsa.exponent);
        let signer = HeldSigner {
            kid: key.kid.clone(),
            source: self.source.clone(),
            version,
        };
        // Before publishing a key, make sure it's the one that signs.
        let probe = format!("sewers checks {}", key.kid);
        let signature = signer.raw_sign(probe.as_bytes())?;
        aws_lc_rs::signature::UnparsedPublicKey::new(
            &aws_lc_rs::signature::RSA_PKCS1_2048_8192_SHA256,
            &rsa.pkcs1,
        )
        .verify(probe.as_bytes(), &signature)
        .map_err(|_| {
            format!(
                "signatures from {} don't verify against the public key it gives ({}): not RS256 with that key",
                self.describe(),
                key.kid
            )
        })?;
        Ok((key, Arc::new(signer)))
    }

    /// Makes a new key sign from now on, where that is sewers' to do
    /// (Transit). A KMS behind a program rotates on its own terms.
    pub fn rotate(&self) -> Result<(), String> {
        match &*self.source {
            Source::Transit { vault, transit } => vault
                .transit_rotate(&transit_token(transit)?, transit.mount(), &transit.key)
                .map_err(|e| format!("rotating Transit key `{}`: {e}", transit.key)),
            Source::Program(argv) => Err(format!(
                "the key is in the KMS behind `{}`: rotate it there (schedulers publish the new one when they next sign)",
                argv.join(" ")
            )),
        }
    }

    fn describe(&self) -> String {
        match &*self.source {
            Source::Transit { transit, .. } => format!("Transit key `{}`", transit.key),
            Source::Program(argv) => format!("`{}`", argv.join(" ")),
        }
    }
}

/// Signs with one version of a held key.
struct HeldSigner {
    kid: String,
    source: Arc<Source>,
    version: u32,
}

impl HeldSigner {
    fn raw_sign(&self, message: &[u8]) -> Result<Vec<u8>, String> {
        match &*self.source {
            Source::Transit { vault, transit } => vault
                .transit_sign(
                    &transit_token(transit)?,
                    transit.mount(),
                    &transit.key,
                    self.version,
                    message,
                )
                .map_err(|e| format!("Transit key `{}`: {e}", transit.key)),
            Source::Program(argv) => {
                let out = run(argv, "sign", message)?;
                let text: String = String::from_utf8_lossy(&out)
                    .chars()
                    .filter(|c| !c.is_whitespace())
                    .map(|c| match c {
                        '-' => '+',
                        '_' => '/',
                        c => c,
                    })
                    .collect();
                lenient_base64()
                    .decode(text.trim_end_matches('='))
                    .map_err(|e| {
                        format!(
                            "`{}` printed a signature that isn't base64: {e}",
                            argv.join(" ")
                        )
                    })
            }
        }
    }
}

impl TokenSigner for HeldSigner {
    fn sign(&self, claims: &serde_json::Map<String, serde_json::Value>) -> Result<String, String> {
        crate::jwt(&self.kid, claims, |message| self.raw_sign(message))
    }
}

fn lenient_base64() -> base64::engine::GeneralPurpose {
    base64::engine::GeneralPurpose::new(
        &base64::alphabet::STANDARD,
        base64::engine::GeneralPurposeConfig::new()
            .with_decode_padding_mode(base64::engine::DecodePaddingMode::Indifferent),
    )
}

/// The scheduler's own Vault token: the file's, or `VAULT_TOKEN`.
fn transit_token(transit: &VaultTransit) -> Result<Token, String> {
    let token = match &transit.token_file {
        Some(path) => std::fs::read_to_string(path)
            .map_err(|e| format!("cannot read the Vault token in {}: {e}", path.display()))?,
        None => std::env::var("VAULT_TOKEN").map_err(|_| {
            "signing with Vault Transit needs the scheduler's Vault token: set VAULT_TOKEN or signing.vault_transit.token_file".to_owned()
        })?,
    };
    Ok(Token::new(token.trim()))
}

/// Runs the signer program with `call` appended, `input` on stdin; its
/// stdout.
fn run(argv: &[String], call: &str, input: &[u8]) -> Result<Vec<u8>, String> {
    let shown = format!("`{} {call}`", argv.join(" "));
    let (program, args) = argv.split_first().ok_or("signing.command is empty")?;
    let mut child = Command::new(program)
        .args(args)
        .arg(call)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("cannot run {shown}: {e}"))?;
    let mut stdin = child.stdin.take().expect("piped");
    let input = input.to_vec();
    let writer = std::thread::spawn(move || {
        let _ = stdin.write_all(&input);
    });
    let mut stdout = child.stdout.take().expect("piped");
    let mut stderr = child.stderr.take().expect("piped");
    let reader = std::thread::spawn(move || {
        let mut out = Vec::new();
        let _ = stdout.read_to_end(&mut out);
        out
    });
    let errors = std::thread::spawn(move || {
        let mut err = Vec::new();
        let _ = (&mut stderr).take(64 << 10).read_to_end(&mut err);
        err
    });
    let deadline = Instant::now() + PROGRAM_TIMEOUT;
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(5)),
            Ok(None) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!("{shown} took over {}s", PROGRAM_TIMEOUT.as_secs()));
            }
            Err(e) => return Err(format!("{shown}: {e}")),
        }
    };
    let _ = writer.join();
    let out = reader.join().unwrap_or_default();
    let err = errors.join().unwrap_or_default();
    if !status.success() {
        return Err(format!(
            "{shown} failed ({status}): {}",
            String::from_utf8_lossy(&err).trim()
        ));
    }
    Ok(out)
}

/// The DER inside a `PUBLIC KEY` PEM.
fn pem_body(pem: &str) -> Result<Vec<u8>, String> {
    let begin = "-----BEGIN PUBLIC KEY-----";
    let end = "-----END PUBLIC KEY-----";
    let body = pem
        .split_once(begin)
        .and_then(|(_, rest)| rest.split_once(end))
        .map(|(body, _)| body)
        .ok_or_else(|| {
            format!(
                "expected a {begin} PEM, got {:?}",
                pem.chars().take(60).collect::<String>()
            )
        })?;
    let text: String = body.chars().filter(|c| !c.is_whitespace()).collect();
    lenient_base64()
        .decode(text)
        .map_err(|e| format!("the public key's PEM isn't base64: {e}"))
}

struct RsaPublic {
    modulus: Vec<u8>,
    exponent: Vec<u8>,
    /// PKCS#1 `RSAPublicKey`, what signatures are checked with.
    pkcs1: Vec<u8>,
}

/// The RSA key in a SubjectPublicKeyInfo.
fn rsa_public_key(spki: &[u8]) -> Result<RsaPublic, String> {
    const RSA_ENCRYPTION: &[u8] = &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x01];
    let bad = |what: &str| format!("not an RSA public key ({what})");
    let (info, _) = der(spki, 0x30).ok_or_else(|| bad("no SubjectPublicKeyInfo"))?;
    let (algorithm, rest) = der(info, 0x30).ok_or_else(|| bad("no algorithm"))?;
    let (oid, _) = der(algorithm, 0x06).ok_or_else(|| bad("no algorithm"))?;
    if oid != RSA_ENCRYPTION {
        return Err("not an RSA key; RS256 needs one (2048 bits or more)".into());
    }
    let (bits, _) = der(rest, 0x03).ok_or_else(|| bad("no key"))?;
    let pkcs1 = bits.get(1..).ok_or_else(|| bad("an empty key"))?;
    let (sequence, _) = der(pkcs1, 0x30).ok_or_else(|| bad("no RSAPublicKey"))?;
    let (modulus, rest) = der(sequence, 0x02).ok_or_else(|| bad("no modulus"))?;
    let (exponent, _) = der(rest, 0x02).ok_or_else(|| bad("no exponent"))?;
    let significant = modulus.iter().skip_while(|&&b| b == 0).count();
    if significant * 8 < 2040 {
        return Err(format!(
            "the RSA key has about {} bits; RS256 needs 2048 or more",
            significant * 8
        ));
    }
    Ok(RsaPublic {
        modulus: modulus.to_vec(),
        exponent: exponent.to_vec(),
        pkcs1: pkcs1.to_vec(),
    })
}

/// One DER element with tag `tag` at the start of `input`: its contents and
/// what follows it.
fn der(input: &[u8], tag: u8) -> Option<(&[u8], &[u8])> {
    let (&found, rest) = input.split_first()?;
    if found != tag {
        return None;
    }
    let (&first, mut rest) = rest.split_first()?;
    let len = if first < 0x80 {
        usize::from(first)
    } else {
        let count = usize::from(first & 0x7f);
        if count == 0 || count > 4 || rest.len() < count {
            return None;
        }
        let len = rest[..count]
            .iter()
            .fold(0usize, |acc, &b| (acc << 8) | usize::from(b));
        rest = &rest[count..];
        len
    };
    (rest.len() >= len).then(|| rest.split_at(len))
}
