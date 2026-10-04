//! A fake Vault on a thread, for tests: JWT auth roles bound to a subject
//! and an audience, secrets readable by the roles whose policy covers
//! their path, and Transit RSA keys that really sign. It doesn't check
//! tokens' signatures (the real-Vault tests do); everything else answers as
//! Vault does.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};

use aws_lc_rs::encoding::AsDer;
use aws_lc_rs::signature::KeyPair as _;
use base64::Engine;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use serde_json::{Value, json};

/// The token that may do anything.
pub const ROOT_TOKEN: &str = "root";

struct Role {
    subject: String,
    audience: String,
    /// Path prefixes its tokens may read.
    paths: Vec<String>,
}

#[derive(Default)]
struct State {
    roles: BTreeMap<(String, String), Role>,
    /// Secrets by path, as `read` answers them (`data`).
    secrets: BTreeMap<String, Value>,
    /// Issued tokens, with the paths they may read.
    tokens: BTreeMap<String, Vec<String>>,
    /// Transit keys by (mount, name): each version's key.
    transit: BTreeMap<(String, String), Vec<aws_lc_rs::rsa::KeyPair>>,
    logins: Vec<(String, Value)>,
    reads: Vec<String>,
    signs: usize,
}

/// A fake Vault, serving until dropped.
pub struct FakeVault {
    address: String,
    state: Arc<Mutex<State>>,
}

impl Default for FakeVault {
    fn default() -> Self {
        Self::start()
    }
}

impl FakeVault {
    pub fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("a port");
        let address = format!("http://{}", listener.local_addr().unwrap());
        let state = Arc::new(Mutex::new(State::default()));
        let served = Arc::downgrade(&state);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Some(state) = served.upgrade() else {
                    return;
                };
                if let Ok(stream) = stream {
                    let _ = serve(stream, &state);
                }
            }
        });
        Self { address, state }
    }

    pub fn address(&self) -> &str {
        &self.address
    }

    /// A JWT auth role at `mount`: tokens with subject `subject` and
    /// audience `audience` log in, and may read under `paths`.
    pub fn role(&self, mount: &str, name: &str, subject: &str, audience: &str, paths: &[&str]) {
        self.state.lock().unwrap().roles.insert(
            (mount.to_owned(), name.to_owned()),
            Role {
                subject: subject.to_owned(),
                audience: audience.to_owned(),
                paths: paths.iter().map(|p| (*p).to_owned()).collect(),
            },
        );
    }

    /// A version-2 key-value secret: `kv2("secret", "db", …)` is read at
    /// `secret/data/db`.
    pub fn kv2(&self, mount: &str, path: &str, fields: Value) {
        self.state.lock().unwrap().secrets.insert(
            format!("{mount}/data/{path}"),
            json!({ "data": fields, "metadata": { "version": 1 } }),
        );
    }

    /// A secret answered as is (`data`), like dynamic credentials.
    pub fn secret(&self, path: &str, data: Value) {
        self.state
            .lock()
            .unwrap()
            .secrets
            .insert(path.to_owned(), data);
    }

    /// A Transit RSA key with one version.
    pub fn transit_key(&self, mount: &str, name: &str) {
        self.state
            .lock()
            .unwrap()
            .transit
            .insert((mount.to_owned(), name.to_owned()), vec![new_key()]);
    }

    /// Who logged in: (role, the claims of the token they logged in with).
    pub fn logins(&self) -> Vec<(String, Value)> {
        self.state.lock().unwrap().logins.clone()
    }

    /// The paths read, in order.
    pub fn reads(&self) -> Vec<String> {
        self.state.lock().unwrap().reads.clone()
    }

    /// How many signatures Transit made.
    pub fn signs(&self) -> usize {
        self.state.lock().unwrap().signs
    }
}

fn new_key() -> aws_lc_rs::rsa::KeyPair {
    aws_lc_rs::rsa::KeyPair::generate(aws_lc_rs::rsa::KeySize::Rsa2048).expect("an RSA key")
}

fn pem(key: &aws_lc_rs::rsa::KeyPair) -> String {
    let der = AsDer::<aws_lc_rs::encoding::PublicKeyX509Der>::as_der(key.public_key())
        .expect("a public key");
    let body = STANDARD.encode(der.as_ref());
    let lines: Vec<&str> = body
        .as_bytes()
        .chunks(64)
        .map(|c| std::str::from_utf8(c).unwrap())
        .collect();
    format!(
        "-----BEGIN PUBLIC KEY-----\n{}\n-----END PUBLIC KEY-----\n",
        lines.join("\n")
    )
}

struct Request {
    method: String,
    path: String,
    token: Option<String>,
    body: Value,
}

fn read_request(stream: &TcpStream) -> std::io::Result<Request> {
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line)?;
    let mut parts = line.split_whitespace();
    let method = parts.next().unwrap_or_default().to_owned();
    let path = parts.next().unwrap_or_default().to_owned();
    let (mut length, mut token) = (0, None);
    loop {
        let mut header = String::new();
        reader.read_line(&mut header)?;
        let header = header.trim_end();
        if header.is_empty() {
            break;
        }
        if let Some((name, value)) = header.split_once(':') {
            match name.to_ascii_lowercase().as_str() {
                "content-length" => length = value.trim().parse().unwrap_or(0),
                "x-vault-token" => token = Some(value.trim().to_owned()),
                _ => {}
            }
        }
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body)?;
    Ok(Request {
        method,
        path,
        token,
        body: serde_json::from_slice(&body).unwrap_or(Value::Null),
    })
}

fn serve(mut stream: TcpStream, state: &Mutex<State>) -> std::io::Result<()> {
    let request = read_request(&stream)?;
    let (status, body) = answer(&request, &mut state.lock().unwrap());
    let body = body.to_string();
    write!(
        stream,
        "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )?;
    stream.flush()
}

fn error(status: u16, message: &str) -> (u16, Value) {
    (status, json!({ "errors": [message] }))
}

fn answer(r: &Request, s: &mut State) -> (u16, Value) {
    let Some(path) = r.path.strip_prefix("/v1/") else {
        return error(404, "no handler");
    };
    let segments: Vec<&str> = path.split('/').collect();
    // JWT login: POST auth/<mount>/login.
    if r.method == "POST"
        && segments.len() >= 3
        && segments[0] == "auth"
        && path.ends_with("/login")
    {
        let mount = segments[1..segments.len() - 1].join("/");
        let role_name = r.body["role"].as_str().unwrap_or_default().to_owned();
        let jwt = r.body["jwt"].as_str().unwrap_or_default();
        let Some(role) = s.roles.get(&(mount, role_name.clone())) else {
            return error(400, &format!("role \"{role_name}\" could not be found"));
        };
        let Some(claims) = jwt
            .split('.')
            .nth(1)
            .and_then(|p| URL_SAFE_NO_PAD.decode(p).ok())
            .and_then(|p| serde_json::from_slice::<Value>(&p).ok())
        else {
            return error(400, "error validating token: malformed");
        };
        if claims["aud"] != role.audience {
            return error(400, "error validating claims: invalid audience (aud) claim");
        }
        if claims["sub"] != role.subject {
            return error(400, "error validating claims: claim \"sub\" does not match");
        }
        let token = format!("t-{}", s.tokens.len() + 1);
        s.tokens.insert(token.clone(), role.paths.clone());
        s.logins.push((role_name, claims));
        return (
            200,
            json!({ "auth": { "client_token": token, "lease_duration": 900 } }),
        );
    }
    let allowed = |s: &State, path: &str| match r.token.as_deref() {
        Some(ROOT_TOKEN) => true,
        Some(t) => s
            .tokens
            .get(t)
            .is_some_and(|paths| paths.iter().any(|p| path.starts_with(p.as_str()))),
        None => false,
    };
    // Transit.
    if segments.len() >= 3 && (segments[1] == "keys" || segments[1] == "sign") {
        if !allowed(s, path) {
            return error(403, "permission denied");
        }
        let id = (segments[0].to_owned(), segments[2].to_owned());
        let Some(versions) = s.transit.get_mut(&id) else {
            return error(404, "no such key");
        };
        return match (r.method.as_str(), segments[1], segments.get(3)) {
            ("GET", "keys", None) => {
                let keys: serde_json::Map<String, Value> = versions
                    .iter()
                    .enumerate()
                    .map(|(i, k)| {
                        (
                            (i + 1).to_string(),
                            json!({ "public_key": pem(k), "name": "rsa-2048" }),
                        )
                    })
                    .collect();
                (
                    200,
                    json!({ "data": { "latest_version": versions.len(), "keys": keys, "type": "rsa-2048" } }),
                )
            }
            ("POST", "keys", Some(&"rotate")) => {
                versions.push(new_key());
                (200, json!({ "data": { "latest_version": versions.len() } }))
            }
            ("POST", "sign", None) => {
                if r.body["signature_algorithm"] != "pkcs1v15"
                    || r.body["hash_algorithm"] != "sha2-256"
                {
                    return error(400, "unsupported signature or hash algorithm");
                }
                let version = r.body["key_version"]
                    .as_u64()
                    .unwrap_or(versions.len() as u64) as usize;
                let Some(key) = version.checked_sub(1).and_then(|i| versions.get(i)) else {
                    return error(400, "invalid key version");
                };
                let Some(input) = r.body["input"]
                    .as_str()
                    .and_then(|i| STANDARD.decode(i).ok())
                else {
                    return error(400, "invalid input");
                };
                let mut signature = vec![0; key.public_modulus_len()];
                key.sign(
                    &aws_lc_rs::signature::RSA_PKCS1_SHA256,
                    &aws_lc_rs::rand::SystemRandom::new(),
                    &input,
                    &mut signature,
                )
                .expect("signs");
                s.signs += 1;
                let signature = format!("vault:v{version}:{}", STANDARD.encode(signature));
                (
                    200,
                    json!({ "data": { "signature": signature, "key_version": version } }),
                )
            }
            _ => error(405, "unsupported operation"),
        };
    }
    // Reading a secret.
    if r.method == "GET" {
        if !allowed(s, path) {
            return error(403, "permission denied");
        }
        s.reads.push(path.to_owned());
        return match s.secrets.get(path) {
            Some(data) => (200, json!({ "data": data, "lease_duration": 0 })),
            None => (404, json!({ "errors": [] })),
        };
    }
    error(405, "unsupported operation")
}
