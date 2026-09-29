//! The REST API served by the `sewers` binary: embedded in `serve`, and
//! standalone with `sewers api`.
#![cfg(all(unix, feature = "api"))]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

const TOKEN: &str = "cli-test-token";

fn sewers(dir: &std::path::Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_sewers"));
    cmd.current_dir(dir)
        .env("SEWERS_DB", dir.join("meta.redb"))
        .env("SEWERS_LOGS", dir.join("logs"))
        .env("NO_COLOR", "1")
        .env_remove("SEWERS_API_TOKEN");
    cmd
}

fn interrupt(child: &Child) {
    // SAFETY: plain syscall on our own child.
    unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGINT) };
}

/// A running `sewers` whose log lines (stdout) are watched.
struct Server {
    child: Child,
    lines: mpsc::Receiver<String>,
    seen: Vec<String>,
}

impl Server {
    fn start(mut cmd: Command) -> Self {
        let mut child = cmd
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let stdout = child.stdout.take().unwrap();
        let (tx, lines) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                if tx.send(line.unwrap()).is_err() {
                    break;
                }
            }
        });
        Self {
            child,
            lines,
            seen: Vec::new(),
        }
    }

    /// Waits for a log line containing `needle` and returns it.
    fn wait_for(&mut self, needle: &str) -> String {
        if let Some(line) = self.seen.iter().find(|l| l.contains(needle)) {
            return line.clone();
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        loop {
            let left = deadline.saturating_duration_since(std::time::Instant::now());
            let line = self
                .lines
                .recv_timeout(left)
                .unwrap_or_else(|_| panic!("no `{needle}` in the log: {:#?}", self.seen));
            self.seen.push(line.clone());
            if line.contains(needle) {
                return line;
            }
        }
    }

    /// The API's address, from its "listening" log line.
    fn addr(&mut self) -> String {
        let line = self.wait_for("API listening on http://");
        let start = line.find("http://").unwrap() + "http://".len();
        line[start..].split_whitespace().next().unwrap().to_owned()
    }

    fn stop(mut self) {
        interrupt(&self.child);
        let status = self.child.wait().unwrap();
        let mut stderr = String::new();
        self.child
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut stderr)
            .unwrap();
        assert_eq!(status.code(), Some(0), "{stderr}");
    }
}

/// A plain HTTP/1.1 GET; returns the status code and body.
fn get(addr: &str, path: &str, token: Option<&str>) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).unwrap();
    let auth = token
        .map(|t| format!("Authorization: Bearer {t}\r\n"))
        .unwrap_or_default();
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: {addr}\r\n{auth}Connection: close\r\n\r\n"
    )
    .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    let status = response[9..12].parse().unwrap();
    let body = response
        .split_once("\r\n\r\n")
        .map(|(_, b)| b.to_owned())
        .unwrap_or_default();
    (status, body)
}

fn write_dag(dir: &std::path::Path) {
    std::fs::write(
        dir.join("tick.yaml"),
        "name: tick\nschedule: \"* * * * * *\"\ntasks:\n  - { id: t, run: { type: empty } }\n",
    )
    .unwrap();
}

#[test]
fn serve_can_serve_the_api_too() {
    let dir = tempfile::tempdir().unwrap();
    write_dag(dir.path());
    let mut cmd = sewers(dir.path());
    cmd.env("SEWERS_API_TOKEN", TOKEN)
        .args(["serve", "tick.yaml", "--listen", "127.0.0.1:0"]);
    let mut server = Server::start(cmd);
    let addr = server.addr();
    server.wait_for("run started");

    let (status, body) = get(&addr, "/api/v1/dags", Some(TOKEN));
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("\"name\":\"tick\""), "{body}");
    let (status, body) = get(&addr, "/api/v1/runs", Some(TOKEN));
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("tick__"), "{body}");
    assert_eq!(get(&addr, "/api/v1/dags", None).0, 401);
    assert_eq!(get(&addr, "/api/v1/health", None).0, 200);
    server.stop();
}

#[test]
fn the_api_needs_a_token_unless_it_only_listens_locally() {
    let dir = tempfile::tempdir().unwrap();
    write_dag(dir.path());
    let refused = |args: &[&str], expect: &str| {
        let out = sewers(dir.path()).args(args).output().unwrap();
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success(), "{args:?} was accepted");
        assert!(stderr.contains(expect), "{args:?}: {stderr}");
    };
    refused(
        &["serve", "tick.yaml", "--listen", "127.0.0.1:0"],
        "SEWERS_API_TOKEN",
    );
    refused(
        &["serve", "tick.yaml", "--listen", "0.0.0.0:0", "--no-auth"],
        "loopback",
    );

    // --no-auth on loopback is fine.
    let mut cmd = sewers(dir.path());
    cmd.args(["serve", "tick.yaml", "--listen", "127.0.0.1:0", "--no-auth"]);
    let mut server = Server::start(cmd);
    let addr = server.addr();
    assert_eq!(get(&addr, "/api/v1/dags", None).0, 200);
    server.stop();
}

#[test]
fn the_standalone_api_needs_postgres() {
    let dir = tempfile::tempdir().unwrap();
    let out = sewers(dir.path())
        .env("SEWERS_API_TOKEN", TOKEN)
        .args(["api", "--listen", "127.0.0.1:0"])
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success());
    assert!(
        stderr.contains("PostgreSQL") && stderr.contains("serve --listen"),
        "{stderr}"
    );
}

#[cfg(feature = "postgres")]
#[tokio::test]
async fn the_standalone_api_reads_what_schedulers_wrote() {
    let Ok(base) = std::env::var("SEWERS_TEST_POSTGRES_URL") else {
        eprintln!("skipping: SEWERS_TEST_POSTGRES_URL is not set");
        return;
    };
    let schema = format!("sewers_cli_api_{}", std::process::id());
    let admin = sqlx::PgPool::connect(&base).await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&admin)
        .await
        .unwrap();
    let sep = if base.contains('?') { '&' } else { '?' };
    let url = format!("{base}{sep}options=-c%20search_path%3D{schema}");

    let dir = tempfile::tempdir().unwrap();
    write_dag(dir.path());
    // A scheduler process writes a run...
    let out = sewers(dir.path())
        .args(["--db", &url, "run", "tick.yaml"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );

    // ...and a separate API process serves it.
    let mut cmd = sewers(dir.path());
    cmd.env("SEWERS_API_TOKEN", TOKEN)
        .args(["--db", &url, "api", "--listen", "127.0.0.1:0"]);
    let mut server = Server::start(cmd);
    let addr = server.addr();
    let (status, body) = get(&addr, "/api/v1/runs", Some(TOKEN));
    assert_eq!(status, 200, "{body}");
    assert!(
        body.contains("tick__") && body.contains("\"success\""),
        "{body}"
    );
    assert_eq!(get(&addr, "/api/v1/health", None).0, 200);
    server.stop();

    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&admin)
        .await
        .unwrap();
}

/// The first run id in a `/runs` listing.
fn first_run_id(listing: &str) -> String {
    let v: serde_json::Value = serde_json::from_str(listing).unwrap();
    v["runs"][0]["run_id"].as_str().unwrap().to_owned()
}

fn write_echo_dag(dir: &std::path::Path, text: &str) {
    std::fs::write(
        dir.join("echo.yaml"),
        format!(
            "name: echo\ntasks:\n  - {{ id: t, run: {{ type: process, command: [sh, -c, \"echo {text}\"] }} }}\n"
        ),
    )
    .unwrap();
}

#[cfg(feature = "process")]
#[test]
fn serve_serves_task_logs_from_its_own_host() {
    let dir = tempfile::tempdir().unwrap();
    write_echo_dag(dir.path(), "hello-from-the-task");
    // A finished run for `serve` to show.
    let out = sewers(dir.path())
        .args(["run", "echo.yaml"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );

    let mut cmd = sewers(dir.path());
    cmd.env("SEWERS_API_TOKEN", TOKEN)
        .args(["serve", "echo.yaml", "--listen", "127.0.0.1:0"]);
    let mut server = Server::start(cmd);
    let addr = server.addr();
    let run = first_run_id(&get(&addr, "/api/v1/runs", Some(TOKEN)).1);
    let (status, body) = get(
        &addr,
        &format!("/api/v1/runs/{run}/tasks/t/attempts/1/log"),
        Some(TOKEN),
    );
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("hello-from-the-task"), "{body}");
    server.stop();
}

#[cfg(all(feature = "process", feature = "postgres"))]
#[tokio::test]
async fn a_standalone_api_serves_logs_shipped_to_a_shared_store() {
    let Ok(base) = std::env::var("SEWERS_TEST_POSTGRES_URL") else {
        eprintln!("skipping: SEWERS_TEST_POSTGRES_URL is not set");
        return;
    };
    let schema = format!("sewers_cli_logs_{}", std::process::id());
    let admin = sqlx::PgPool::connect(&base).await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&admin)
        .await
        .unwrap();
    let sep = if base.contains('?') { '&' } else { '?' };
    let url = format!("{base}{sep}options=-c%20search_path%3D{schema}");

    let dir = tempfile::tempdir().unwrap();
    write_echo_dag(dir.path(), "shipped-line");
    let shared = tempfile::tempdir().unwrap();
    let log_store = format!("file://{}", shared.path().display());

    // The scheduler ships to the shared store...
    let out = sewers(dir.path())
        .args(["--db", &url, "--log-store", &log_store, "run", "echo.yaml"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    // ...and its local files are gone, as on another host.
    std::fs::remove_dir_all(dir.path().join("logs")).unwrap();

    let mut cmd = sewers(dir.path());
    cmd.env("SEWERS_API_TOKEN", TOKEN).args([
        "--db",
        &url,
        "--log-store",
        &log_store,
        "api",
        "--listen",
        "127.0.0.1:0",
    ]);
    let mut server = Server::start(cmd);
    let addr = server.addr();
    let run = first_run_id(&get(&addr, "/api/v1/runs", Some(TOKEN)).1);
    let (status, body) = get(
        &addr,
        &format!("/api/v1/runs/{run}/tasks/t/attempts/1/log"),
        Some(TOKEN),
    );
    assert_eq!(status, 200, "{body}");
    assert_eq!(body, "shipped-line\n");
    server.stop();

    // Without a log store, a standalone API can't serve logs.
    let mut cmd = sewers(dir.path());
    cmd.env("SEWERS_API_TOKEN", TOKEN)
        .args(["--db", &url, "api", "--listen", "127.0.0.1:0"]);
    let mut server = Server::start(cmd);
    let addr = server.addr();
    let (status, _) = get(
        &addr,
        &format!("/api/v1/runs/{run}/tasks/t/attempts/1/log"),
        Some(TOKEN),
    );
    assert_eq!(status, 501);
    server.stop();

    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&admin)
        .await
        .unwrap();
}

fn run_ok(dir: &std::path::Path, args: &[&str]) -> String {
    let out = sewers(dir).args(args).output().unwrap();
    assert!(
        out.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

#[test]
fn users_and_policies_are_managed_from_the_cli() {
    let dir = tempfile::tempdir().unwrap();
    write_dag(dir.path());
    let out = run_ok(dir.path(), &["user", "add", "alice", "--role", "viewer"]);
    // The token is printed once, on a line of its own.
    let token = out
        .lines()
        .find_map(|l| l.strip_prefix("token: "))
        .unwrap_or_else(|| panic!("no token in:\n{out}"))
        .trim()
        .to_owned();
    assert!(token.len() >= 32, "{out}");
    run_ok(dir.path(), &["user", "add", "bob"]);
    let bad = sewers(dir.path())
        .args(["user", "add", "alice"])
        .output()
        .unwrap();
    assert!(!bad.status.success());
    assert!(String::from_utf8_lossy(&bad.stderr).contains("alice"));

    run_ok(
        dir.path(),
        &["policy", "add", "p", "team-a", "dag/tick*", "trigger"],
    );
    run_ok(dir.path(), &["policy", "add", "g", "bob", "team-a"]);
    let rules = run_ok(dir.path(), &["policy", "list"]);
    for rule in [
        "p team-a dag/tick* trigger",
        "g bob team-a",
        "g alice viewer",
    ] {
        assert!(rules.contains(rule), "no `{rule}` in:\n{rules}");
    }
    let users = run_ok(dir.path(), &["user", "list"]);
    assert!(
        users.contains("alice") && users.contains("viewer"),
        "{users}"
    );
    assert!(!users.contains(&token), "{users}");
    run_ok(dir.path(), &["policy", "remove", "g", "bob", "team-a"]);
    assert!(!run_ok(dir.path(), &["policy", "list"]).contains("g bob team-a"));

    let mut cmd = sewers(dir.path());
    cmd.env("SEWERS_API_TOKEN", TOKEN)
        .args(["serve", "tick.yaml", "--listen", "127.0.0.1:0"]);
    let mut server = Server::start(cmd);
    let addr = server.addr();
    let (status, body) = get(&addr, "/api/v1/me", Some(&token));
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("\"user\":\"alice\""), "{body}");
    assert_eq!(get(&addr, "/api/v1/users", Some(&token)).0, 403);
    server.stop();

    run_ok(dir.path(), &["user", "remove", "alice"]);
    assert!(!run_ok(dir.path(), &["user", "list"]).contains("alice"));
}

/// A plain HTTP/1.1 GET of JSON.
fn get_json(addr: &str, path: &str) -> serde_json::Value {
    let (status, body) = get(addr, path, Some(TOKEN));
    assert_eq!(status, 200, "{path}: {body}");
    serde_json::from_str(&body).unwrap()
}

#[test]
fn pushing_to_the_api_deploys_a_dag() {
    let dir = tempfile::tempdir().unwrap();
    // Where the schedulers' copies of the files DAGs name are.
    let root = dir.path().join("root");
    std::fs::create_dir_all(root.join("work")).unwrap();
    let mut server = Server::start({
        let mut cmd = sewers(dir.path());
        cmd.args(["serve", "--listen", "127.0.0.1:0", "--dag-root"])
            .arg(&root)
            .env("SEWERS_API_TOKEN", TOKEN)
            .env("RUST_LOG", "info");
        cmd
    });
    let addr = server.addr();
    // Once the daemon serves (nothing yet), a push is a new version to it.
    server.wait_for("serving dags=0");

    // Pushed from elsewhere (a CI job's checkout, say).
    let src = dir.path().join("src");
    std::fs::create_dir_all(src.join("work")).unwrap();
    std::fs::write(
        src.join("tick.yaml"),
        "name: tick\nschedule: \"* * * * * *\"\ntasks:\n  - { id: t, run: { type: process, command: [\"true\"], cwd: work } }\n",
    )
    .unwrap();
    let push = |token: &str| {
        let mut cmd = sewers(&src);
        cmd.args(["push", "tick.yaml", "--api"])
            .arg(format!("http://{addr}"))
            .args(["--token", token])
            .env_remove("SEWERS_DB")
            .output()
            .unwrap()
    };
    let out = push("wrong");
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("401"), "{err}");

    let out = push(TOKEN);
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success(),
        "{text}{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(text.contains("tick: pushed version "), "{text}");
    server.wait_for("serving a new version");
    server.wait_for("run finished");

    // Relative paths resolved on the server, against its DAG root.
    let versions = get_json(&addr, "/api/v1/dags/tick/versions");
    let hash = versions["versions"][0]["dag_hash"]
        .as_str()
        .unwrap()
        .to_owned();
    let version = get_json(&addr, &format!("/api/v1/dags/tick/versions/{hash}"));
    assert_eq!(
        version["definition"]["tasks"][0]["run"]["cwd"],
        root.join("work").to_str().unwrap()
    );

    let out = push(TOKEN);
    assert!(String::from_utf8_lossy(&out.stdout).contains("tick: unchanged"));
    server.stop();
}

#[test]
fn single_sign_on_is_set_up_from_a_file() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("sso.yaml"),
        "public_url: http://sewers.test\nproviders:\n  - { id: kc, name: Keycloak, type: oidc, issuer: 'http://127.0.0.1:9/realms/x', client_id: sewers, client_secret_env: SEWERS_TEST_KC_SECRET }\n",
    )
    .unwrap();
    // Its problems stop sewers before it starts: here, the missing secret.
    let out = sewers(dir.path())
        .args(["serve", "--listen", "127.0.0.1:0", "--sso", "sso.yaml"])
        .env("SEWERS_API_TOKEN", TOKEN)
        .output()
        .unwrap();
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("SEWERS_TEST_KC_SECRET"), "{err}");
    // People signing in need sessions, which need a token.
    let out = sewers(dir.path())
        .args([
            "serve",
            "--listen",
            "127.0.0.1:0",
            "--no-auth",
            "--sso",
            "sso.yaml",
        ])
        .env("SEWERS_TEST_KC_SECRET", "x")
        .output()
        .unwrap();
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("--no-auth"), "{err}");

    let mut server = Server::start({
        let mut cmd = sewers(dir.path());
        cmd.args(["serve", "--listen", "127.0.0.1:0"])
            .env("SEWERS_SSO", dir.path().join("sso.yaml"))
            .env("SEWERS_TEST_KC_SECRET", "x")
            .env("SEWERS_API_TOKEN", TOKEN)
            .env("RUST_LOG", "info");
        cmd
    });
    let addr = server.addr();
    // Listed without credentials, for the sign-in page.
    let (status, body) = get(&addr, "/api/v1/auth/sso", None);
    assert_eq!(status, 200, "{body}");
    let body: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(body["providers"][0]["name"], "Keycloak");
    server.stop();
}

#[test]
fn serve_stops_if_the_api_cannot_listen() {
    let dir = tempfile::tempdir().unwrap();
    write_dag(dir.path());
    // The port is taken.
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = taken.local_addr().unwrap().port();
    let mut child = sewers(dir.path())
        .env("SEWERS_API_TOKEN", TOKEN)
        .args([
            "serve",
            "tick.yaml",
            "--listen",
            &format!("127.0.0.1:{port}"),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // It says so and exits, rather than scheduling on without its API.
    let started = std::time::Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if started.elapsed() > Duration::from_secs(10) {
            interrupt(&child);
            let _ = child.wait();
            panic!("still serving without its API");
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    assert!(!status.success());
    let mut stderr = String::new();
    child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    assert!(stderr.contains("cannot listen"), "{stderr}");
}
