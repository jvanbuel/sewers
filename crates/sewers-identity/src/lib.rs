//! Signing keys and signatures for the tokens sewers issues to tasks (see
//! `sewers_core::identity`): RSA keys (RS256, what every cloud provider's
//! federation accepts), generated here and kept in the store, or held
//! elsewhere ([`HeldKey`]: Vault Transit, or a signer program for any
//! KMS), the store then keeping only their public part.

use std::sync::Arc;

use aws_lc_rs::encoding::AsDer;
use aws_lc_rs::signature::KeyPair as _;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use sewers_core::{IdentityKey, TokenSigner};

/// A new key, named by its JWK thumbprint (RFC 7638).
pub fn generate_key() -> Result<IdentityKey, String> {
    let key = aws_lc_rs::rsa::KeyPair::generate(aws_lc_rs::rsa::KeySize::Rsa2048)
        .map_err(|_| "cannot generate an RSA key".to_owned())?;
    let der = AsDer::<aws_lc_rs::encoding::Pkcs8V1Der>::as_der(&key)
        .map_err(|_| "cannot encode the RSA key".to_owned())?;
    let public = key.public_key();
    let mut key = public_key(
        public.modulus().big_endian_without_leading_zero(),
        public.exponent().big_endian_without_leading_zero(),
    );
    key.private_der = der.as_ref().to_vec();
    Ok(key)
}

/// A key with only its public part, named by its JWK thumbprint (RFC 7638).
fn public_key(modulus: &[u8], exponent: &[u8]) -> IdentityKey {
    use sha2::Digest;
    let strip = |b: &[u8]| -> Vec<u8> {
        let first = b.iter().position(|&x| x != 0).unwrap_or(b.len());
        b[first..].to_vec()
    };
    let n = URL_SAFE_NO_PAD.encode(strip(modulus));
    let e = URL_SAFE_NO_PAD.encode(strip(exponent));
    // The members RFC 7638 hashes, in its order.
    let thumbprint = format!(r#"{{"e":"{e}","kty":"RSA","n":"{n}"}}"#);
    let kid = URL_SAFE_NO_PAD.encode(sha2::Sha256::digest(thumbprint));
    IdentityKey {
        public_jwk: serde_json::json!({
            "kty": "RSA",
            "alg": "RS256",
            "use": "sig",
            "kid": kid,
            "n": n,
            "e": e,
        }),
        kid,
        created_at: chrono::Utc::now(),
        private_der: Vec::new(),
    }
}

/// A JWT with `claims`, its header naming `kid`, signed by `sign` (RS256
/// over the header and claims).
fn jwt(
    kid: &str,
    claims: &serde_json::Map<String, serde_json::Value>,
    sign: impl FnOnce(&[u8]) -> Result<Vec<u8>, String>,
) -> Result<String, String> {
    let header = serde_json::json!({ "alg": "RS256", "typ": "JWT", "kid": kid });
    let message = format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(header.to_string()),
        URL_SAFE_NO_PAD.encode(serde_json::Value::Object(claims.clone()).to_string())
    );
    let signature = sign(message.as_bytes())?;
    Ok(format!("{message}.{}", URL_SAFE_NO_PAD.encode(signature)))
}

/// Signs tokens with one key.
pub struct RsaSigner {
    kid: String,
    key: aws_lc_rs::rsa::KeyPair,
}

impl RsaSigner {
    pub fn new(key: &IdentityKey) -> Result<Self, String> {
        let pair = aws_lc_rs::rsa::KeyPair::from_pkcs8(&key.private_der)
            .map_err(|e| format!("identity key `{}` can't be used: {e}", key.kid))?;
        Ok(Self {
            kid: key.kid.clone(),
            key: pair,
        })
    }

    /// The key it signs with.
    pub fn kid(&self) -> &str {
        &self.kid
    }

    pub fn shared(self) -> Arc<dyn TokenSigner> {
        Arc::new(self)
    }
}

impl TokenSigner for RsaSigner {
    fn sign(&self, claims: &serde_json::Map<String, serde_json::Value>) -> Result<String, String> {
        jwt(&self.kid, claims, |message| {
            let mut signature = vec![0; self.key.public_modulus_len()];
            self.key
                .sign(
                    &aws_lc_rs::signature::RSA_PKCS1_SHA256,
                    &aws_lc_rs::rand::SystemRandom::new(),
                    message,
                    &mut signature,
                )
                .map_err(|_| "cannot sign the token".to_owned())?;
            Ok(signature)
        })
    }
}

mod held;
pub use held::HeldKey;

#[cfg(test)]
mod tests {
    use super::*;
    use jsonwebtoken::{Algorithm, DecodingKey, Validation, jwk::Jwk};

    fn claims(aud: &str) -> serde_json::Map<String, serde_json::Value> {
        let now = chrono::Utc::now().timestamp();
        serde_json::from_value(serde_json::json!({
            "iss": "https://sewers.example.com",
            "sub": "dag:orders:task:load",
            "aud": aud,
            "iat": now,
            "exp": now + 600,
            "dag": "orders",
        }))
        .unwrap()
    }

    fn verify(token: &str, jwk: &serde_json::Value, aud: &str) -> serde_json::Value {
        let jwk: Jwk = serde_json::from_value(jwk.clone()).unwrap();
        let mut validation = Validation::new(Algorithm::RS256);
        validation.set_audience(&[aud]);
        validation.set_issuer(&["https://sewers.example.com"]);
        jsonwebtoken::decode::<serde_json::Value>(
            token,
            &DecodingKey::from_jwk(&jwk).unwrap(),
            &validation,
        )
        .unwrap()
        .claims
    }

    #[test]
    fn tokens_verify_against_the_published_key() {
        let key = generate_key().unwrap();
        let jwk = &key.public_jwk;
        assert_eq!(jwk["kty"], "RSA");
        assert_eq!(jwk["alg"], "RS256");
        assert_eq!(jwk["use"], "sig");
        assert_eq!(jwk["kid"], key.kid);
        assert_eq!(jwk["e"], "AQAB");
        assert!(jwk.get("d").is_none(), "no private parts: {jwk}");

        let signer = RsaSigner::new(&key).unwrap();
        assert_eq!(signer.kid(), key.kid);
        let token = signer.sign(&claims("sts.amazonaws.com")).unwrap();
        let header = jsonwebtoken::decode_header(&token).unwrap();
        assert_eq!(header.kid.as_deref(), Some(key.kid.as_str()));
        assert_eq!(header.alg, Algorithm::RS256);
        let back = verify(&token, jwk, "sts.amazonaws.com");
        assert_eq!(back["sub"], "dag:orders:task:load");
        assert_eq!(back["dag"], "orders");
    }

    #[test]
    fn another_keys_tokens_dont_verify() {
        let (a, b) = (generate_key().unwrap(), generate_key().unwrap());
        assert_ne!(a.kid, b.kid);
        let token = RsaSigner::new(&a).unwrap().sign(&claims("x")).unwrap();
        let jwk: Jwk = serde_json::from_value(b.public_jwk.clone()).unwrap();
        let mut validation = Validation::new(Algorithm::RS256);
        validation.set_audience(&["x"]);
        assert!(
            jsonwebtoken::decode::<serde_json::Value>(
                &token,
                &DecodingKey::from_jwk(&jwk).unwrap(),
                &validation,
            )
            .is_err()
        );
    }

    #[test]
    fn a_key_is_named_by_its_thumbprint() {
        // RFC 7638's example key.
        let n = URL_SAFE_NO_PAD
            .decode("0vx7agoebGcQSuuPiLJXZptN9nndrQmbXEps2aiAFbWhM78LhWx4cbbfAAtVT86zwu1RK7aPFFxuhDR1L6tSoc_BJECPebWKRXjBZCiFV4n3oknjhMstn64tZ_2W-5JsGY4Hc5n9yBXArwl93lqt7_RN5w6Cf0h4QyQ5v-65YGjQR0_FDW2QvzqY368QQMicAtaSqzs8KJZgnYb9c7d0zgdAZHzu6qMQvRL5hajrn1n91CbOpbISD08qNLyrdkt-bFTWhAI4vMQFh6WeZu0fM4lFd2NcRwr3XPksINHaQ-G_xBniIqbw0Ls1jF44-csFCur-kEgU8awapJzKnqDKgw")
            .unwrap();
        let key = public_key(&n, &[1, 0, 1]);
        assert_eq!(key.kid, "NzbLsXh8uDCcd-6MNwXF4W_7noWXFZAfHkxZsRGC9Xs");
        assert!(key.is_held_elsewhere());
    }

    #[test]
    fn a_damaged_key_is_refused() {
        let mut key = generate_key().unwrap();
        key.private_der.truncate(10);
        assert!(RsaSigner::new(&key).is_err());
    }
}
