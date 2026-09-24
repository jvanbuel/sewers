//! Drives the real `sewers` binary.

use std::process::{Command, Stdio};
use std::time::Duration;

fn sewers(dir: &std::path::Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_sewers"));
    cmd.current_dir(dir)
        .env("SEWERS_DB", dir.join("meta.redb"))
        .env("SEWERS_LOGS", dir.join("logs"))
        .env("NO_COLOR", "1");
    cmd
}

#[cfg(unix)]
#[test]
fn serve_fires_scheduled_runs_until_interrupted() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("tick.yaml"),
        "name: tick\nschedule: \"* * * * * *\"\ntasks:\n  - { id: t, run: { type: empty } }\n",
    )
    .unwrap();

    let child = sewers(dir.path())
        .args(["serve", "tick.yaml"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_millis(2500));
    // SAFETY: plain syscall on our own child.
    unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGINT) };
    let status = child.wait_with_output().unwrap().status;
    assert_eq!(
        status.code(),
        Some(0),
        "serve should exit cleanly on Ctrl-C"
    );

    let out = sewers(dir.path()).arg("status").output().unwrap();
    let listing = String::from_utf8(out.stdout).unwrap();
    let runs = listing.lines().filter(|l| l.contains("tick__")).count();
    assert!(runs >= 2, "expected at least 2 runs, got:\n{listing}");
    assert!(listing.contains("success"), "{listing}");
}

#[test]
fn validate_reports_schedule() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("d.yaml"),
        "name: d\nschedule: \"0 3 * * *\"\ntasks:\n  - { id: t, run: { type: empty } }\n",
    )
    .unwrap();
    let out = sewers(dir.path())
        .args(["validate", "d.yaml"])
        .output()
        .unwrap();
    assert!(out.status.success());
    let text = String::from_utf8(out.stdout).unwrap();
    assert!(text.contains("schedule: 0 3 * * *"), "{text}");
    assert!(text.contains("next run:"), "{text}");
}

#[cfg(feature = "wasm")]
#[test]
fn wasm_compile_cache_is_opt_in() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("m.wat"),
        r#"(module (memory (export "memory") 1) (func (export "_start")))"#,
    )
    .unwrap();
    std::fs::write(
        dir.path().join("w.yaml"),
        "name: w\ntasks:\n  - { id: t, run: { type: wasm, module: m.wat } }\n",
    )
    .unwrap();

    let out = sewers(dir.path()).args(["run", "w.yaml"]).output().unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(!dir.path().join("wasm-cache").exists());

    let out = sewers(dir.path())
        .args(["run", "w.yaml"])
        .env("SEWERS_WASM_CACHE", dir.path().join("wasm-cache"))
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let cached = walk(&dir.path().join("wasm-cache"));
    assert!(cached > 0, "compile cache is empty");
}

#[cfg(feature = "wasm")]
fn walk(dir: &std::path::Path) -> usize {
    std::fs::read_dir(dir)
        .map(|entries| {
            entries
                .map(|e| e.unwrap().path())
                .map(|p| if p.is_dir() { walk(&p) } else { 1 })
                .sum()
        })
        .unwrap_or(0)
}

/// `run` + `status` against Postgres, in a throwaway schema selected through
/// the URL's `options` parameter. Needs SEWERS_TEST_POSTGRES_URL.
#[cfg(feature = "postgres")]
#[tokio::test]
async fn postgres_url_selects_the_postgres_store() {
    let Ok(base) = std::env::var("SEWERS_TEST_POSTGRES_URL") else {
        eprintln!("skipping: SEWERS_TEST_POSTGRES_URL is not set");
        return;
    };
    let schema = format!("sewers_cli_{}", std::process::id());
    let admin = sqlx::PgPool::connect(&base).await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&admin)
        .await
        .unwrap();
    let sep = if base.contains('?') { '&' } else { '?' };
    let url = format!("{base}{sep}options=-c%20search_path%3D{schema}");

    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("pg.yaml"),
        "name: pg\ntasks:\n  - { id: a, run: { type: empty } }\n  - { id: b, depends_on: [a], run: { type: empty } }\n",
    )
    .unwrap();
    for _ in 0..2 {
        let out = sewers(dir.path())
            .args(["--db", &url, "run", "pg.yaml"])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    let out = sewers(dir.path())
        .args(["--db", &url, "status"])
        .output()
        .unwrap();
    let listing = String::from_utf8(out.stdout).unwrap();
    assert_eq!(
        listing
            .lines()
            .filter(|l| l.starts_with("success") && l.contains("pg__"))
            .count(),
        2,
        "{listing}"
    );
    assert!(
        !dir.path().join("meta.redb").exists(),
        "redb must not be used"
    );

    let tables: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_tables WHERE schemaname = $1")
        .bind(&schema)
        .fetch_one(&admin)
        .await
        .unwrap();
    assert!(tables >= 3, "migrations did not run in {schema}");
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&admin)
        .await
        .unwrap();
}

#[cfg(not(feature = "postgres"))]
#[test]
fn postgres_urls_need_the_postgres_feature() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("d.yaml"),
        "name: d\ntasks:\n  - { id: t, run: { type: empty } }\n",
    )
    .unwrap();
    let out = sewers(dir.path())
        .args(["--db", "postgresql://nobody@127.0.0.1:1/x", "run", "d.yaml"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("`postgres` feature"), "{stderr}");
    assert!(
        !dir.path().join("postgresql:").exists(),
        "URL was treated as a file path"
    );
}
