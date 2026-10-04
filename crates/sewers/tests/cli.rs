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

#[cfg(all(unix, feature = "process"))]
#[test]
fn serve_fires_scheduled_runs_until_interrupted() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("tick.yaml"),
        "name: tick\nschedule: \"* * * * * *\"\ntasks:\n  - { id: t, run: { type: process, cwd: ., command: [sh, -c, \"touch done.$SEWERS_RUN_ID\"] } }\n",
    )
    .unwrap();

    let child = sewers(dir.path())
        .args(["serve", "tick.yaml"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    // Wait for two runs' tasks rather than a fixed time: under load the
    // binary can take a while to start, leaving room for only one tick.
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    let done = || {
        std::fs::read_dir(dir.path())
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with("done.")
            })
            .count()
    };
    while done() < 2 {
        assert!(
            std::time::Instant::now() < deadline,
            "no second scheduled run within 15s"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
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
    assert!(!text.contains("catching up"), "{text}");

    std::fs::write(
        dir.path().join("c.yaml"),
        "name: c\nschedule: \"0 3 * * *\"\ncatchup: true\ntasks:\n  - { id: t, run: { type: empty } }\n",
    )
    .unwrap();
    let out = sewers(dir.path())
        .args(["validate", "c.yaml"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = String::from_utf8(out.stdout).unwrap();
    assert!(
        text.contains("schedule: 0 3 * * * (UTC), catching up on missed ticks"),
        "{text}"
    );

    std::fs::write(
        dir.path().join("z.yaml"),
        "name: z\nschedule: \"0 9 * * *\"\ntimezone: Europe/Brussels\ntasks:\n  - { id: t, run: { type: empty } }\n",
    )
    .unwrap();
    let out = sewers(dir.path())
        .args(["validate", "z.yaml"])
        .output()
        .unwrap();
    let text = String::from_utf8(out.stdout).unwrap();
    assert!(
        text.contains("schedule: 0 9 * * * (Europe/Brussels)"),
        "{text}"
    );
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

/// Waits for `path` to exist (a task's side effect), up to `secs`.
#[cfg(all(unix, feature = "process"))]
fn wait_for(path: &std::path::Path, secs: u64) {
    for _ in 0..secs * 20 {
        if path.exists() {
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("{} never appeared", path.display());
}

#[cfg(all(unix, any(feature = "process", feature = "postgres")))]
fn interrupt(child: &std::process::Child) {
    // SAFETY: plain syscall on our own child.
    unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGINT) };
}

#[cfg(all(unix, feature = "process"))]
#[test]
fn serve_adopts_the_run_of_a_killed_scheduler() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("slow.yaml"),
        "name: slow\ndefaults: { retries: 1 }\ntasks:\n  - { id: t, run: { type: process, cwd: ., command: [sh, -c, \"touch started.$SEWERS_TRY_NUMBER; sleep 2\"] } }\n",
    )
    .unwrap();

    // A scheduler that dies (SIGKILL: no cleanup, lease left behind).
    let mut first = sewers(dir.path())
        .args(["--lease-ttl", "1", "run", "slow.yaml"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    wait_for(&dir.path().join("started.1"), 10);
    first.kill().unwrap();
    first.wait().unwrap();

    // `serve` with no DAGs of its own adopts the orphan once the lease
    // expires and retries the interrupted attempt.
    let serve = sewers(dir.path())
        .args(["--lease-ttl", "1", "serve"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    wait_for(&dir.path().join("started.2"), 10);
    std::thread::sleep(Duration::from_millis(3000));
    interrupt(&serve);
    assert_eq!(serve.wait_with_output().unwrap().status.code(), Some(0));

    let out = sewers(dir.path()).arg("status").output().unwrap();
    let listing = String::from_utf8(out.stdout).unwrap();
    let run_id = listing
        .lines()
        .last()
        .unwrap()
        .split_whitespace()
        .last()
        .unwrap()
        .to_owned();
    assert!(listing.starts_with("success"), "{listing}");
    let out = sewers(dir.path())
        .args(["status", &run_id])
        .output()
        .unwrap();
    let detail = String::from_utf8(out.stdout).unwrap();
    assert!(
        detail.contains("success") && detail.contains("try 2"),
        "{detail}"
    );
}

/// Two `serve` processes on one Postgres database fire each tick once.
#[cfg(all(unix, feature = "postgres"))]
#[tokio::test]
async fn two_serve_processes_share_a_schedule() {
    let Ok(base) = std::env::var("SEWERS_TEST_POSTGRES_URL") else {
        eprintln!("skipping: SEWERS_TEST_POSTGRES_URL is not set");
        return;
    };
    let schema = format!("sewers_cli_serve_{}", std::process::id());
    let admin = sqlx::PgPool::connect(&base).await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&admin)
        .await
        .unwrap();
    let sep = if base.contains('?') { '&' } else { '?' };
    let url = format!("{base}{sep}options=-c%20search_path%3D{schema}");

    let dir = tempfile::tempdir().unwrap();
    // A cron tick is skipped while `max_active_runs` runs are unfinished
    // (by design). With 1, a run that outlives a second on a loaded
    // machine makes the next tick be skipped; with 3, a gap in the ticks
    // below can only mean a daemon failed to fire.
    std::fs::write(
        dir.path().join("tick.yaml"),
        "name: tick\nschedule: \"* * * * * *\"\nmax_active_runs: 3\ntasks:\n  - { id: t, run: { type: empty } }\n",
    )
    .unwrap();
    // Create the schema before the two processes race to migrate it.
    let out = sewers(dir.path())
        .args(["--db", &url, "status"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );

    let spawn = || {
        sewers(dir.path())
            .args(["--db", &url, "serve", "tick.yaml"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap()
    };
    let (a, b) = (spawn(), spawn());
    // Wait for three ticks' runs to succeed rather than a fixed time: under load the
    // processes can take a while to start.
    let count = || async {
        sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
            "SELECT count(*) FROM {schema}.runs WHERE state = 'success'"
        )))
        .fetch_one(&admin)
        .await
        .unwrap_or(0)
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while count().await < 3 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "no third tick within 20s"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    interrupt(&a);
    interrupt(&b);
    assert_eq!(a.wait_with_output().unwrap().status.code(), Some(0));
    assert_eq!(b.wait_with_output().unwrap().status.code(), Some(0));

    let runs: Vec<(String, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT run_id, state FROM {schema}.runs"
    )))
    .fetch_all(&admin)
    .await
    .unwrap();
    // One run per tick: ids name their tick, so a tick fired by both
    // processes would be refused as a duplicate rather than run twice, and
    // consecutive ticks mean neither process skipped any.
    let mut ticks: Vec<chrono::NaiveDateTime> = runs
        .iter()
        .map(|(id, _)| {
            let tick = id.strip_prefix("tick__").unwrap();
            chrono::NaiveDateTime::parse_from_str(tick, "%Y%m%dT%H%M%SZ").unwrap()
        })
        .collect();
    ticks.sort();
    assert!(runs.len() >= 3, "{runs:?}");
    for pair in ticks.windows(2) {
        assert_eq!(
            (pair[1] - pair[0]).num_seconds(),
            1,
            "a tick was skipped: {runs:?}"
        );
    }
    assert!(
        runs.iter().filter(|(_, s)| s == "success").count() >= 3,
        "{runs:?}"
    );

    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&admin)
        .await
        .unwrap();
}

/// systemd (and `docker stop`) send SIGTERM: `serve` must shut down as it
/// does on Ctrl-C, handing its leases back.
#[cfg(unix)]
#[test]
fn serve_shuts_down_gracefully_on_sigterm() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("long.yaml"),
        "name: long\nschedule: \"* * * * * *\"\ntasks:\n  - { id: t, run: { type: empty } }\n  - { id: u, depends_on: [t], run: { type: empty } }\n",
    )
    .unwrap();
    let mut child = sewers(dir.path())
        .args(["serve", "long.yaml"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // Signal once a run has started, i.e. the daemon is in its main loop
    // (and listening for signals), however long the binary took to start.
    // Logs go to stdout.
    let (tx, rx) = std::sync::mpsc::channel();
    let stdout = child.stdout.take().unwrap();
    let logs = std::thread::spawn(move || {
        use std::io::BufRead;
        for line in std::io::BufReader::new(stdout).lines() {
            if line.unwrap().contains("run started") {
                let _ = tx.send(());
            }
        }
    });
    rx.recv_timeout(Duration::from_secs(20))
        .expect("serve never started a run");
    // SAFETY: plain syscall on our own child.
    unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGTERM) };
    let out = child.wait_with_output().unwrap();
    logs.join().unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(
        out.status.code(),
        Some(0),
        "killed by the signal instead of shutting down: {stderr}"
    );
    assert!(stderr.contains("shutting down"), "{stderr}");
}

/// A daily-partitioned DAG whose task writes its partition's window to
/// `out.<partition>` and declares `lake/orders` as its output.
#[cfg(all(unix, feature = "process"))]
fn write_partitioned_dag(dir: &std::path::Path) {
    std::fs::write(
        dir.join("orders.yaml"),
        "name: orders\npartitions: { daily: { start: 2026-01-01 } }\nmax_active_runs: 2\ntasks:\n  - { id: load, outputs: [lake/orders], run: { type: process, cwd: ., command: [sh, -c, 'echo \"$SEWERS_PARTITION $SEWERS_PARTITION_START $SEWERS_PARTITION_END\" > out.$SEWERS_PARTITION'] } }\n",
    )
    .unwrap();
}

#[cfg(all(unix, feature = "process"))]
#[test]
fn runs_a_partition_with_its_window_in_the_environment() {
    let dir = tempfile::tempdir().unwrap();
    write_partitioned_dag(dir.path());
    let out = sewers(dir.path())
        .args(["run", "orders.yaml", "--partition", "2026-09-23"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        std::fs::read_to_string(dir.path().join("out.2026-09-23")).unwrap(),
        "2026-09-23 2026-09-23T00:00:00Z 2026-09-24T00:00:00Z\n"
    );

    // A partitioned DAG's runs need a partition, and it must exist.
    for args in [
        &["run", "orders.yaml"][..],
        &["run", "orders.yaml", "--partition", "2025-01-01"],
    ] {
        let out = sewers(dir.path()).args(args).output().unwrap();
        assert!(!out.status.success(), "{args:?} succeeded");
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(err.contains("partition"), "{err}");
    }
}

#[cfg(all(unix, feature = "process"))]
#[test]
fn runs_are_given_params() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("report.yaml"),
        "name: report\nparams:\n  days: { default: 7 }\n  mode: { default: incremental, allowed: [incremental, full] }\ntasks:\n  - { id: t, run: { type: process, cwd: ., command: [sh, -c, 'echo \"$SEWERS_PARAM_DAYS $SEWERS_PARAM_MODE\" > out'] } }\n",
    )
    .unwrap();
    ok(dir.path(), &["run", "report.yaml", "--param", "mode=full"]);
    assert_eq!(
        std::fs::read_to_string(dir.path().join("out")).unwrap(),
        "7 full\n"
    );
    // `validate` lists them.
    let text = ok(dir.path(), &["validate", "report.yaml"]);
    assert!(
        text.contains("params: days (default 7), mode (default incremental; incremental, full)"),
        "{text}"
    );

    for (args, says) in [
        (
            &["run", "report.yaml", "--param", "mode=partial"][..],
            "partial",
        ),
        (&["run", "report.yaml", "--param", "dayz=1"], "dayz"),
        (&["run", "report.yaml", "--param", "days"], "name=value"),
    ] {
        let out = sewers(dir.path()).args(args).output().unwrap();
        assert!(!out.status.success(), "{args:?} succeeded");
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(err.contains(says), "{args:?}: {err}");
    }
}

#[cfg(all(unix, feature = "process"))]
#[test]
fn backfills_queue_runs_for_serve_to_start() {
    let dir = tempfile::tempdir().unwrap();
    write_partitioned_dag(dir.path());
    let out = sewers(dir.path())
        .args([
            "backfill",
            "orders.yaml",
            "--from",
            "2026-09-01",
            "--to",
            "2026-09-03",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = String::from_utf8(out.stdout).unwrap();
    assert!(text.contains("queued 3 runs"), "{text}");

    // `serve` starts them (two at a time), without a schedule.
    let log = std::fs::File::create(dir.path().join("serve.log")).unwrap();
    let child = sewers(dir.path())
        .args(["serve", "orders.yaml"])
        .env("RUST_LOG", "info")
        .stdout(log)
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    // Finished means committed (a task's file appears before its outcome is).
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    let finished = |day: &str| {
        std::fs::read_to_string(dir.path().join("serve.log"))
            .unwrap_or_default()
            .lines()
            .any(|l| l.contains("run finished") && l.contains(&format!("orders__2026-09-{day}__")))
    };
    while !["01", "02", "03"].iter().all(|d| finished(d)) {
        assert!(
            std::time::Instant::now() < deadline,
            "backfilled runs didn't finish within 15s:\n{}",
            std::fs::read_to_string(dir.path().join("serve.log")).unwrap_or_default()
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    interrupt(&child);
    assert!(child.wait_with_output().unwrap().status.success());
    for day in ["01", "02", "03"] {
        assert!(dir.path().join(format!("out.2026-09-{day}")).exists());
    }

    // `backfills` lists it, with how far it got.
    let id = text
        .split_whitespace()
        .nth(1)
        .unwrap()
        .trim_end_matches(':')
        .to_owned();
    let listed = ok(dir.path(), &["backfills"]);
    let line = listed
        .lines()
        .find(|l| l.contains(&id))
        .unwrap_or_else(|| panic!("{id} not in:\n{listed}"));
    assert!(line.contains("orders"), "{line}");
    assert!(line.contains("2026-09-01..2026-09-03"), "{line}");
    assert!(line.contains("3/3 succeeded"), "{line}");
    assert!(line.contains("by cli"), "{line}");

    // Only the day that wasn't materialised is missing.
    let out = sewers(dir.path())
        .args([
            "backfill",
            "orders.yaml",
            "--from",
            "2026-09-01",
            "--to",
            "2026-09-04",
            "--missing-only",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = String::from_utf8(out.stdout).unwrap();
    assert!(text.contains("queued 1 run"), "{text}");
    assert!(text.contains("2026-09-01: already materialized"), "{text}");
}

#[test]
fn validate_reports_partitions_and_outputs() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("d.yaml"),
        "name: d\npartitions: { daily: { start: 2026-01-01 } }\nschedule: partitions\ntasks:\n  - { id: t, outputs: [lake/x], run: { type: empty } }\n",
    )
    .unwrap();
    let out = sewers(dir.path())
        .args(["validate", "d.yaml"])
        .output()
        .unwrap();
    assert!(out.status.success());
    let text = String::from_utf8(out.stdout).unwrap();
    assert!(text.contains("schedule: a run per partition"), "{text}");
    assert!(text.contains("next run:"), "{text}");
    assert!(text.contains("partitions: daily from 2026-01-01"), "{text}");
    assert!(text.contains("t  -> lake/x"), "{text}");
}

// The examples use both runners.
#[cfg(all(feature = "process", feature = "wasm"))]
#[test]
fn example_dags_are_valid() {
    let examples = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples");
    let mut checked = 0;
    for dir in std::fs::read_dir(&examples).unwrap() {
        let dir = dir.unwrap().path();
        // Environment files, not DAGs (see the_example_environment_files_load).
        if dir.ends_with("env") {
            continue;
        }
        for file in std::fs::read_dir(dir).unwrap() {
            let path = file.unwrap().path();
            // YAML, and DAG programs using the SDKs (run with python3 and
            // node, which the SDKs' own tests need too).
            if path
                .extension()
                .is_some_and(|e| e == "yaml" || e == "py" || e == "ts")
            {
                let out = sewers(examples.as_path())
                    .env("PYTHONPATH", examples.join("../sdk/python/src"))
                    .arg("validate")
                    .arg(&path)
                    .output()
                    .unwrap();
                assert!(
                    out.status.success(),
                    "{}: {}",
                    path.display(),
                    String::from_utf8_lossy(&out.stderr)
                );
                checked += 1;
            }
        }
    }
    assert!(checked >= 5, "only {checked} examples found");
}

/// Runs `sewers serve <files>` until `done` holds for its log (stdout),
/// then interrupts it.
#[cfg(all(unix, feature = "process"))]
fn serve_until(dir: &std::path::Path, files: &[&str], done: impl Fn(&str) -> bool) {
    let log_path = dir.join("serve.log");
    let log = std::fs::File::create(&log_path).unwrap();
    let child = sewers(dir)
        .arg("serve")
        .args(files)
        .env("RUST_LOG", "info")
        .stdout(log)
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    loop {
        let text = std::fs::read_to_string(&log_path).unwrap_or_default();
        if done(&text) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "serve didn't get there within 15s:\n{text}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    interrupt(&child);
    assert!(child.wait_with_output().unwrap().status.success());
}

#[cfg(all(unix, feature = "process"))]
fn ok(dir: &std::path::Path, args: &[&str]) -> String {
    let out = sewers(dir).args(args).output().unwrap();
    assert!(
        out.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

#[cfg(all(unix, feature = "process"))]
#[test]
fn asset_scheduled_dags_run_when_their_inputs_materialize() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    std::fs::write(
        d.join("orders.yaml"),
        "name: orders\npartitions: { daily: { start: 2026-01-01 } }\ntasks:\n  - { id: load, outputs: [lake/orders], run: { type: process, command: ['true'] } }\n",
    )
    .unwrap();
    std::fs::write(
        d.join("fx.yaml"),
        "assets:\n  - key: lake/fx\n    partitions: { daily: { start: 2026-01-01 } }\n    description: Treasury rates\n",
    )
    .unwrap();
    std::fs::write(
        d.join("revenue.yaml"),
        "name: revenue\npartitions: { daily: { start: 2026-01-01 } }\nschedule: { assets: [lake/orders, lake/fx] }\ntasks:\n  - { id: compute, outputs: [marts/revenue], run: { type: process, cwd: ., command: [sh, -c, 'touch revenue.$SEWERS_PARTITION'] } }\n",
    )
    .unwrap();
    let files = ["orders.yaml", "fx.yaml", "revenue.yaml"];
    let text = ok(d, &["validate", "revenue.yaml"]);
    assert!(
        text.contains("schedule: when lake/orders, lake/fx are materialized"),
        "{text}"
    );
    assert!(ok(d, &["validate", "fx.yaml"]).contains("lake/fx (daily from 2026-01-01)"));

    // A first `serve` registers everything.
    serve_until(d, &files, |log| log.contains("serving"));
    let text = ok(d, &["assets"]);
    for line in [
        "lake/fx  external  daily from 2026-01-01",
        "lake/orders  orders  daily from 2026-01-01",
        "marts/revenue  revenue  daily from 2026-01-01",
    ] {
        assert!(text.contains(line), "{line:?} in\n{text}");
    }

    // Inputs arrive while nothing serves (redb allows one process).
    let text = ok(
        d,
        &[
            "materialize",
            "lake/fx",
            "--partition",
            "2026-09-23",
            "--by",
            "treasury",
        ],
    );
    assert!(text.contains("recorded"), "{text}");
    ok(d, &["run", "orders.yaml", "--partition", "2026-09-23"]);
    let status = || {
        ok(
            d,
            &[
                "asset",
                "marts/revenue",
                "--from",
                "2026-09-23",
                "--to",
                "2026-09-23",
            ],
        )
    };
    assert!(status().contains("2026-09-23  missing"), "{}", status());

    // The next `serve` catches up: revenue runs for that day.
    serve_until(d, &files, |log| {
        log.lines()
            .any(|l| l.contains("run finished") && l.contains("revenue__2026-09-23__"))
    });
    assert!(d.join("revenue.2026-09-23").exists());
    assert!(
        status().contains("2026-09-23  materialized"),
        "{}",
        status()
    );

    // New orders for that day make revenue stale.
    ok(d, &["run", "orders.yaml", "--partition", "2026-09-23"]);
    assert!(
        status().contains("2026-09-23  stale (lake/orders changed)"),
        "{}",
        status()
    );

    // Only external assets take reports.
    let out = sewers(d)
        .args(["materialize", "lake/orders", "--partition", "2026-09-23"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("written by DAG `orders`"));
}

#[cfg(all(unix, feature = "process"))]
#[test]
fn pools_are_managed_from_the_cli_and_limit_runs() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("load.yaml"),
        "name: load\ntasks:\n  - { id: t, pool: warehouse, run: { type: process, command: [sh, -c, \"true\"] } }\n",
    )
    .unwrap();
    let validated = ok(dir.path(), &["validate", "load.yaml"]);
    assert!(validated.contains("t  [pool warehouse]"), "{validated}");

    // A task whose pool doesn't exist fails, saying so.
    let out = sewers(dir.path())
        .args(["run", "load.yaml"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let status = ok(dir.path(), &["status"]);
    let run_id = status
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .last()
        .unwrap()
        .to_owned();
    let tasks = ok(dir.path(), &["status", &run_id]);
    assert!(tasks.contains("pool `warehouse` doesn't exist"), "{tasks}");
    // The kind of failure is shown: a missing pool is the DAG's fault.
    assert!(tasks.contains("[user error]"), "{tasks}");

    ok(
        dir.path(),
        &["pool", "set", "warehouse", "2", "--description", "the DW"],
    );
    ok(dir.path(), &["pool", "set", "api", "1"]);
    let list = ok(dir.path(), &["pool", "list"]);
    assert!(
        list.contains("warehouse  2 slots  0 running  0 waiting  the DW"),
        "{list}"
    );
    assert!(list.contains("api  1 slots"), "{list}");
    ok(dir.path(), &["run", "load.yaml"]);

    ok(dir.path(), &["pool", "delete", "api"]);
    let again = sewers(dir.path())
        .args(["pool", "delete", "api"])
        .output()
        .unwrap();
    assert!(!again.status.success());
    assert!(String::from_utf8_lossy(&again.stderr).contains("no pool `api`"));
    let bad = sewers(dir.path())
        .args(["pool", "set", "no spaces", "1"])
        .output()
        .unwrap();
    assert!(!bad.status.success());
}

#[cfg(all(unix, feature = "process"))]
#[test]
fn pool_breakers_are_set_and_shown_from_the_cli() {
    let dir = tempfile::tempdir().unwrap();
    let set = ok(
        dir.path(),
        &[
            "pool",
            "set",
            "warehouse",
            "4",
            "--breaker",
            "5/10m",
            "--cooldown",
            "30s",
            "--probe-timeout",
            "1h",
        ],
    );
    assert!(set.contains("breaker: 5 failures in 10m"), "{set}");
    let list = ok(dir.path(), &["pool", "list"]);
    assert!(
        list.contains("breaker 5/10m, cooldown 30s, probe timeout 1h: closed"),
        "{list}"
    );
    // Setting the pool again without one removes it.
    ok(dir.path(), &["pool", "set", "warehouse", "4"]);
    assert!(!ok(dir.path(), &["pool", "list"]).contains("breaker"));

    for bad in [
        &["--breaker", "5"][..],
        &["--breaker", "0/1m"],
        &["--breaker", "5/soon"],
        &["--cooldown", "30s"],
    ] {
        let out = sewers(dir.path())
            .args(["pool", "set", "warehouse", "4"])
            .args(bad)
            .output()
            .unwrap();
        assert!(!out.status.success(), "{bad:?} was accepted");
    }
}

#[cfg(unix)]
#[test]
fn plugins_add_task_types_without_rebuilding() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let plugins = dir.path().join("plugins");
    std::fs::create_dir(&plugins).unwrap();
    // A plugin in shell: `type: greet`, which says hello to `who`.
    let plugin = plugins.join("sewers-runner-greet");
    std::fs::write(
        &plugin,
        r#"#!/bin/sh
case "$1" in
  describe) echo '{"protocol":1}' ;;
  prepare) req=$(cat); case "$req" in *'"who"'*) echo "$req" | sed 's/,"base_dir":"[^"]*"//' ;; *) echo '{"error":"`who` is required"}' ;; esac ;;
  run) req=$(cat); echo "hello, $(echo "$req" | sed 's/.*"who":"\([^"]*\)".*/\1/')" >&2; echo '{"outcome":"success"}' ;;
esac
"#,
    )
    .unwrap();
    std::fs::set_permissions(&plugin, std::fs::Permissions::from_mode(0o755)).unwrap();
    std::fs::write(
        dir.path().join("hi.yaml"),
        "name: hi\ntasks:\n  - { id: t, run: { type: greet, who: sewers } }\n",
    )
    .unwrap();
    std::fs::write(
        dir.path().join("bad.yaml"),
        "name: bad\ntasks:\n  - { id: t, run: { type: greet } }\n",
    )
    .unwrap();

    // Without the plugin directory the type is unknown.
    let out = sewers(dir.path())
        .args(["validate", "hi.yaml"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("greet"));

    let with_plugins = |args: &[&str]| {
        sewers(dir.path())
            .env("SEWERS_PLUGIN_DIR", &plugins)
            .args(args)
            .output()
            .unwrap()
    };
    let out = with_plugins(&["validate", "bad.yaml"]);
    assert!(!out.status.success());
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("`who` is required"),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let out = with_plugins(&["run", "hi.yaml"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let logs = files_under(&dir.path().join("logs"));
    let log = std::fs::read_to_string(logs.iter().find(|p| p.ends_with("attempt-1.log")).unwrap())
        .unwrap();
    assert_eq!(log.trim(), "hello, sewers");
}

#[cfg(unix)]
fn files_under(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            out.extend(files_under(&path));
        } else {
            out.push(path);
        }
    }
    out
}

#[cfg(unix)]
#[test]
fn an_environment_file_fills_in_runner_settings() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let plugins = dir.path().join("plugins");
    std::fs::create_dir(&plugins).unwrap();
    // A runner that needs a `zone`, and says where it ran.
    let plugin = plugins.join("sewers-runner-fakepod");
    std::fs::write(
        &plugin,
        r#"#!/usr/bin/env python3
import json, sys
call = sys.argv[1]
if call == "describe":
    print(json.dumps({"protocol": 1}))
elif call == "prepare":
    config = json.load(sys.stdin)["config"]
    if "zone" in config:
        print(json.dumps({"config": config}))
    else:
        print(json.dumps({"error": "`zone` is required"}))
elif call == "run":
    c = json.load(sys.stdin)["config"]
    sys.stderr.write("ran %s in %s\n" % (c["image"], c["zone"]))
    print(json.dumps({"outcome": "success"}))
"#,
    )
    .unwrap();
    std::fs::set_permissions(&plugin, std::fs::Permissions::from_mode(0o755)).unwrap();
    std::fs::write(
        dir.path().join("etl.yaml"),
        "name: etl\ntasks:\n\
         - { id: here, run: { type: fakepod, image: etl:1.4 } }\n\
         - { id: there, run: { type: fakepod, image: etl:1.4, zone: us-east } }\n",
    )
    .unwrap();
    std::fs::write(
        dir.path().join("prod.yaml"),
        "runners:\n  fakepod: { zone: eu-west }\n",
    )
    .unwrap();

    // Without the environment, the task is incomplete.
    let out = sewers(dir.path())
        .env("SEWERS_PLUGIN_DIR", &plugins)
        .args(["validate", "etl.yaml"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("`zone` is required"), "{err}");

    let out = sewers(dir.path())
        .env("SEWERS_PLUGIN_DIR", &plugins)
        .env("SEWERS_ENVIRONMENT", dir.path().join("prod.yaml"))
        .args(["run", "etl.yaml"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let logs = files_under(&dir.path().join("logs"));
    let log_of = |task: &str| {
        let path = logs
            .iter()
            .find(|p| p.ends_with("attempt-1.log") && p.parent().unwrap().ends_with(task))
            .unwrap();
        std::fs::read_to_string(path).unwrap()
    };
    assert_eq!(log_of("here").trim(), "ran etl:1.4 in eu-west");
    assert_eq!(
        log_of("there").trim(),
        "ran etl:1.4 in us-east",
        "the task wins"
    );

    // Settings for a runner that doesn't exist stop sewers at once.
    std::fs::write(dir.path().join("bad.yaml"), "runners:\n  nomad: {}\n").unwrap();
    let out = sewers(dir.path())
        .env("SEWERS_PLUGIN_DIR", &plugins)
        .args(["--environment", "bad.yaml", "validate", "etl.yaml"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("nomad"));
}

#[cfg(all(unix, feature = "process"))]
#[test]
fn schema_describes_dags_for_the_runners_at_hand() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let plugins = dir.path().join("plugins");
    std::fs::create_dir(&plugins).unwrap();
    let plugin = plugins.join("sewers-runner-greet");
    std::fs::write(
        &plugin,
        r#"#!/bin/sh
echo '{"protocol":1,"schema":{"type":"object","properties":{"who":{"type":"string"}},"required":["who"]}}'
"#,
    )
    .unwrap();
    std::fs::set_permissions(&plugin, std::fs::Permissions::from_mode(0o755)).unwrap();
    let out = sewers(dir.path())
        .env("SEWERS_PLUGIN_DIR", &plugins)
        .arg("schema")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let schema: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(schema["title"], "Dag");
    let runs = schema["$defs"]["Run"]["oneOf"].as_array().unwrap();
    let kinds: Vec<&str> = runs
        .iter()
        .map(|r| r["properties"]["type"]["const"].as_str().unwrap())
        .collect();
    assert!(kinds.contains(&"process"), "{kinds:?}");
    let greet = runs
        .iter()
        .find(|r| r["properties"]["type"]["const"] == "greet")
        .unwrap();
    assert_eq!(greet["required"], serde_json::json!(["type", "who"]));
}

/// The examples in `examples/python` and `examples/typescript` are
/// `examples/etl/etl.yaml`, written with the SDKs.
#[cfg(all(unix, feature = "process", feature = "wasm"))]
#[test]
fn dag_programs_are_the_dags_they_print() {
    let examples = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples");
    let dir = tempfile::tempdir().unwrap();
    let validate = |file: &str| {
        let out = sewers(dir.path())
            .env("PYTHONPATH", examples.join("../sdk/python/src"))
            .arg("validate")
            .arg(examples.join(file))
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{file}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    };
    let tasks = |text: &str| -> Vec<String> {
        text.lines()
            .filter(|l| l.contains(". "))
            .map(|l| l.split_once(". ").unwrap().1.to_owned())
            .collect()
    };
    let yaml = tasks(&validate("etl/etl.yaml"));
    let py = validate("python/etl.py");
    assert!(py.contains("DAG `etl_py` is valid (4 tasks)"), "{py}");
    assert_eq!(tasks(&py), yaml);
    let ts = validate("typescript/etl.ts");
    assert!(ts.contains("DAG `etl_ts` is valid (4 tasks)"), "{ts}");
    assert_eq!(tasks(&ts), yaml);

    // And they run.
    let out = sewers(dir.path())
        .env("PYTHONPATH", examples.join("../sdk/python/src"))
        .arg("run")
        .arg(examples.join("python/etl.py"))
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[cfg(unix)]
#[test]
fn a_broken_dag_program_says_what_it_printed() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("bad.py"),
        "import sys\nprint('building the DAG', file=sys.stderr)\nraise SystemExit('no warehouse configured')\n",
    )
    .unwrap();
    let out = sewers(dir.path())
        .args(["validate", "bad.py"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("DAG program"), "{err}");
    assert!(err.contains("no warehouse configured"), "{err}");
}

#[cfg(all(unix, feature = "process"))]
#[test]
fn pushed_dags_are_served() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("tick.yaml"),
        "name: tick\nschedule: \"* * * * * *\"\ntasks:\n  - { id: t, run: { type: process, command: [\"true\"] } }\n",
    )
    .unwrap();
    let out = ok(dir.path(), &["push", "tick.yaml"]);
    assert!(out.contains("tick: pushed version "), "{out}");
    let out = ok(dir.path(), &["push", "tick.yaml"]);
    assert!(out.contains("tick: unchanged"), "{out}");

    // Checked before anything is pushed.
    std::fs::write(
        dir.path().join("bad.yaml"),
        "name: bad\ntasks:\n  - { id: t, run: { type: process, comand: [\"true\"] } }\n",
    )
    .unwrap();
    let out = sewers(dir.path())
        .args(["push", "tick.yaml", "bad.yaml"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("bad.yaml") && err.contains("comand"), "{err}");

    // `serve` without files serves what was pushed.
    serve_until(dir.path(), &[], |log| {
        log.matches("run finished").count() >= 2
    });
    let status = ok(dir.path(), &["status"]);
    assert!(status.contains("tick"), "{status}");
    assert!(!status.contains("bad"), "{status}");
}

#[cfg(all(unix, feature = "process"))]
#[test]
fn push_checks_names_and_registers_producers_first() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("report.yaml"),
        "name: report\nschedule: { assets: [lake/orders] }\ntasks:\n  - { id: t, run: { type: empty } }\n",
    )
    .unwrap();
    std::fs::write(
        dir.path().join("orders.yaml"),
        "name: orders\ntasks:\n  - { id: t, outputs: [lake/orders], run: { type: empty } }\n",
    )
    .unwrap();
    // Alone, the consumer names an asset nobody writes.
    let out = sewers(dir.path())
        .args(["push", "report.yaml"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        err.contains("lake/orders") && err.contains("producer"),
        "{err}"
    );
    // With its producer, in any order.
    let out = ok(dir.path(), &["push", "report.yaml", "orders.yaml"]);
    assert!(
        out.contains("orders: pushed") && out.contains("report: pushed"),
        "{out}"
    );

    // A pool that doesn't exist yet.
    std::fs::write(
        dir.path().join("pooled.yaml"),
        "name: pooled\ntasks:\n  - { id: t, pool: warehouse, run: { type: empty } }\n",
    )
    .unwrap();
    let out = sewers(dir.path())
        .args(["push", "pooled.yaml"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        err.contains("warehouse") && err.contains("sewers pool set"),
        "{err}"
    );
    ok(dir.path(), &["pool", "set", "warehouse", "2"]);
    ok(dir.path(), &["push", "pooled.yaml"]);
}

/// Accepts HTTP requests on a local port and keeps their bodies.
#[cfg(all(unix, feature = "process", feature = "remote"))]
fn webhook_receiver() -> (String, std::sync::mpsc::Receiver<String>) {
    use std::io::{BufRead, BufReader, Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut length = 0;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line.trim().is_empty() {
                    break;
                }
                if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = v.trim().parse().unwrap();
                }
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .unwrap();
            if tx.send(String::from_utf8(body).unwrap()).is_err() {
                break;
            }
        }
    });
    (format!("http://{addr}"), rx)
}

#[cfg(all(unix, feature = "process", feature = "remote"))]
#[test]
fn serve_posts_failed_runs_to_webhooks() {
    let dir = tempfile::tempdir().unwrap();
    let (url, bodies) = webhook_receiver();
    std::fs::write(
        dir.path().join("env.yaml"),
        "ui_url: https://sewers.example.com\nnotifications:\n  - { name: ops, url: \"${HOOK}/ops\" }\n",
    )
    .unwrap();
    std::fs::write(
        dir.path().join("broken.yaml"),
        "name: broken\nschedule: \"* * * * * *\"\ntasks:\n  - { id: load, run: { type: process, command: [sh, -c, \"echo no warehouse >&2; exit 69\"] } }\n",
    )
    .unwrap();
    let log = std::fs::File::create(dir.path().join("serve.log")).unwrap();
    let child = sewers(dir.path())
        .args(["--environment", "env.yaml", "serve", "broken.yaml"])
        .env("HOOK", &url)
        .stdout(log)
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let body = bodies.recv_timeout(Duration::from_secs(15));
    interrupt(&child);
    child.wait_with_output().unwrap();
    let body: serde_json::Value = serde_json::from_str(&body.expect("a notification")).unwrap();
    assert_eq!(body["event"], "run_failed");
    assert_eq!(body["dag"], "broken");
    let task = &body["failed_tasks"][0];
    assert_eq!(task["task_id"], "load");
    assert_eq!(task["failure"], "external");
    let run_id = body["run_id"].as_str().unwrap();
    assert_eq!(
        body["url"],
        format!("https://sewers.example.com/runs/{run_id}")
    );
}

#[cfg(all(unix, feature = "process"))]
#[test]
fn archive_takes_a_dag_out_of_service() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("etl.yaml"),
        "name: etl\ntasks:\n  - { id: t, run: { type: process, command: [\"true\"] } }\n",
    )
    .unwrap();
    ok(dir.path(), &["push", "etl.yaml"]);
    let out = ok(dir.path(), &["archive", "etl"]);
    assert!(out.contains("etl: archived"), "{out}");
    let out = ok(dir.path(), &["archive", "--restore", "etl"]);
    assert!(out.contains("etl: restored"), "{out}");
    let out = sewers(dir.path())
        .args(["archive", "nope"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("nope"), "{err}");

    // Purging deletes its history for good: only with --yes, and only once
    // it is archived.
    ok(dir.path(), &["run", "etl.yaml"]);
    for (args, says) in [
        (&["purge", "etl"][..], "--yes"),
        (&["purge", "etl", "--yes"], "archive"),
    ] {
        let out = sewers(dir.path()).args(args).output().unwrap();
        assert!(!out.status.success(), "{args:?} succeeded");
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(err.contains(says), "{args:?}: {err}");
    }
    ok(dir.path(), &["archive", "etl"]);
    let out = ok(dir.path(), &["purge", "etl", "--yes"]);
    assert!(out.contains("etl: purged 1 run, 1 version"), "{out}");
    let status = ok(dir.path(), &["status"]);
    assert!(!status.contains("etl__"), "{status}");
}

#[cfg(all(unix, feature = "process"))]
#[test]
fn tasks_get_tokens_the_published_keys_verify() {
    use jsonwebtoken::{Algorithm, DecodingKey, Validation, jwk::JwkSet};
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    std::fs::create_dir(&out).unwrap();
    std::fs::write(
        dir.path().join("etl.yaml"),
        format!(
            "name: etl\ntasks:\n  - id: load\n    run:\n      type: process\n      command: [sh, -c, 'cp \"$AWS_WEB_IDENTITY_TOKEN_FILE\" {0}/aws.jwt; echo \"$AWS_ROLE_ARN\" > {0}/role']\n",
            out.display()
        ),
    )
    .unwrap();
    std::fs::write(
        dir.path().join("prod.yaml"),
        "identity:\n  issuer: http://127.0.0.1:9/sewers\n  aws: { role: \"arn:aws:iam::1:role/sewers-{dag}\" }\n",
    )
    .unwrap();
    let with_env = |args: &[&str]| {
        let out = sewers(dir.path())
            .env("SEWERS_ENVIRONMENT", dir.path().join("prod.yaml"))
            .args(args)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    };
    // The token's key and claims, checked against the published keys.
    let verified = || -> (String, serde_json::Value) {
        with_env(&["identity", "publish", "site"]);
        let well_known = dir.path().join("site/.well-known");
        let discovery: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(well_known.join("openid-configuration")).unwrap(),
        )
        .unwrap();
        assert_eq!(discovery["issuer"], "http://127.0.0.1:9/sewers");
        assert_eq!(
            discovery["jwks_uri"],
            "http://127.0.0.1:9/sewers/.well-known/jwks.json"
        );
        let keys: JwkSet =
            serde_json::from_str(&std::fs::read_to_string(well_known.join("jwks.json")).unwrap())
                .unwrap();
        let token = std::fs::read_to_string(out.join("aws.jwt")).unwrap();
        let kid = jsonwebtoken::decode_header(&token).unwrap().kid.unwrap();
        let jwk = keys.find(&kid).expect("the signing key is published");
        let mut validation = Validation::new(Algorithm::RS256);
        validation.set_audience(&["sts.amazonaws.com"]);
        validation.set_issuer(&["http://127.0.0.1:9/sewers"]);
        let claims = jsonwebtoken::decode::<serde_json::Value>(
            &token,
            &DecodingKey::from_jwk(jwk).unwrap(),
            &validation,
        )
        .unwrap()
        .claims;
        (kid, claims)
    };

    let ran = with_env(&["run", "etl.yaml"]);
    assert_eq!(
        std::fs::read_to_string(out.join("role")).unwrap().trim(),
        "arn:aws:iam::1:role/sewers-etl"
    );
    let (first_kid, claims) = verified();
    assert_eq!(claims["sub"], "dag:etl:task:load");
    // Every token the run's attempts got is in the log.
    let run_id = ran
        .split_whitespace()
        .skip_while(|w| *w != "run")
        .nth(1)
        .unwrap()
        .to_owned();
    let logged = with_env(&["identity", "tokens", &run_id]);
    let line = logged
        .lines()
        .find(|l| l.contains(claims["jti"].as_str().unwrap()))
        .unwrap_or_else(|| panic!("{} not in:\n{logged}", claims["jti"]));
    assert!(line.contains("load"), "{line}");
    assert!(line.contains("sts.amazonaws.com"), "{line}");
    assert!(line.contains(&first_kid), "{line}");
    assert!(
        logged.contains("http://127.0.0.1:9/sewers"),
        "the general token: {logged}"
    );
    let only = with_env(&["identity", "tokens", &run_id, "--task", "nope"]);
    assert!(!only.contains("sts.amazonaws.com"), "{only}");

    // Rotated: the next attempts sign with the new key, and both are
    // published.
    let rotated = with_env(&["identity", "rotate"]);
    assert!(rotated.contains("signing with"), "{rotated}");
    with_env(&["run", "etl.yaml"]);
    let (kid, _) = verified();
    assert_ne!(kid, first_kid);
    assert!(rotated.contains(&kid), "{rotated}");
    let keys: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(dir.path().join("site/.well-known/jwks.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(keys["keys"].as_array().unwrap().len(), 2);

    // Without an identity in the environment there is nothing to publish.
    let out = sewers(dir.path())
        .args(["identity", "publish", "site"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("identity"), "{err}");
}

/// `examples/lake`: tasks write where their assets live, read from
/// `$SEWERS_CONTEXT`, and the revenue of a day runs when its orders are in.
#[cfg(all(unix, feature = "process"))]
#[test]
fn the_lake_example_writes_where_its_assets_live() {
    let examples = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples");
    let dir = tempfile::tempdir().unwrap();
    let lake = dir.path().join("lake");
    // The example, with its lake in this test's directory.
    let copy = dir.path().join("example");
    std::fs::create_dir(&copy).unwrap();
    std::fs::create_dir(copy.join("tasks")).unwrap();
    for sub in ["", "tasks"] {
        for entry in std::fs::read_dir(examples.join("lake").join(sub)).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                continue;
            }
            let text = std::fs::read_to_string(&path).unwrap();
            let target = copy.join(sub).join(path.file_name().unwrap());
            std::fs::write(
                &target,
                text.replace("/tmp/sewers-lake", &lake.to_string_lossy()),
            )
            .unwrap();
            let mode = std::fs::metadata(&path).unwrap().permissions();
            std::fs::set_permissions(&target, mode).unwrap();
        }
    }
    let env = examples.join("env/laptop.yaml");
    ok(
        dir.path(),
        &[
            "backfill",
            "example/orders.yaml",
            "--from",
            "2026-09-21",
            "--to",
            "2026-09-22",
        ],
    );
    let log = std::fs::File::create(dir.path().join("serve.log")).unwrap();
    let child = sewers(dir.path())
        .env("SEWERS_ENVIRONMENT", &env)
        .args(["serve", "example/orders.yaml", "example/revenue.yaml"])
        .env("RUST_LOG", "info")
        .stdout(log)
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let revenue = |day: &str| lake.join(format!("revenue/2026-09-{day}/revenue.txt"));
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !(revenue("21").exists() && revenue("22").exists()) {
        assert!(
            std::time::Instant::now() < deadline,
            "no revenue within 30s:\n{}",
            std::fs::read_to_string(dir.path().join("serve.log")).unwrap_or_default()
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    interrupt(&child);
    assert!(child.wait_with_output().unwrap().status.success());
    for day in ["21", "22"] {
        let orders =
            std::fs::read_to_string(lake.join(format!("orders/2026-09-{day}/orders.csv"))).unwrap();
        let total: f64 = orders
            .lines()
            .skip(1)
            .map(|l| l.split(',').nth(1).unwrap().parse::<f64>().unwrap())
            .sum();
        let written: f64 = std::fs::read_to_string(revenue(day))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert!(
            (written - total).abs() < 0.01,
            "{day}: {written} != {total}"
        );
    }
}

/// The example environment files load (prod.yaml's webhook from the
/// scheduler's environment). They set `process` defaults.
#[cfg(all(unix, feature = "process"))]
#[test]
fn the_example_environment_files_load() {
    let examples = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples");
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("d.yaml"),
        "name: d\ntasks:\n  - { id: t, run: { type: empty } }\n",
    )
    .unwrap();
    for (file, vars) in [
        ("laptop.yaml", vec![]),
        (
            "prod.yaml",
            vec![("SLACK_WEBHOOK", "https://hooks.slack.com/x")],
        ),
    ] {
        // The plugins it names aren't here: a fake for each.
        let plugins = dir.path().join("plugins");
        std::fs::create_dir_all(&plugins).unwrap();
        for kind in ["k8s", "docker"] {
            let path = plugins.join(format!("sewers-runner-{kind}"));
            std::fs::write(&path, "#!/bin/sh\necho '{\"protocol\":2}'\n").unwrap();
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let out = sewers(dir.path())
            .env("SEWERS_ENVIRONMENT", examples.join("env").join(file))
            .env("SEWERS_PLUGIN_DIR", &plugins)
            .envs(vars)
            .args(["validate", "d.yaml"])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{file}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

/// identity.signing: the key stays with a signer program; the published
/// keys verify tasks' tokens, and rotating is the KMS's business.
#[cfg(all(unix, feature = "process"))]
#[test]
fn a_held_signing_key_never_reaches_the_store() {
    let dir = tempfile::tempdir().unwrap();
    let key = dir.path().join("key.pem");
    assert!(
        Command::new("openssl")
            .args(["genpkey", "-algorithm", "RSA", "-out"])
            .arg(&key)
            .status()
            .unwrap()
            .success()
    );
    let signer =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/signers/openssl");
    std::fs::write(
        dir.path().join("env.yaml"),
        format!(
            "identity:\n  issuer: http://127.0.0.1:9\n  signing: {{ command: ['{}', '{}'] }}\n",
            signer.display(),
            key.display()
        ),
    )
    .unwrap();
    std::fs::write(
        dir.path().join("d.yaml"),
        "name: d\ntasks:\n  - { id: t, run: { type: process, command: [sh, -c, 'cat \"$SEWERS_IDENTITY_TOKEN_FILE\" > token'], cwd: . } }\n",
    )
    .unwrap();
    let with_env = |args: &[&str]| {
        sewers(dir.path())
            .env("SEWERS_ENVIRONMENT", dir.path().join("env.yaml"))
            .args(args)
            .output()
            .unwrap()
    };
    let out = with_env(&["run", "d.yaml"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let out = with_env(&["identity", "publish", "site"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let jwks: jsonwebtoken::jwk::JwkSet = serde_json::from_str(
        &std::fs::read_to_string(dir.path().join("site/.well-known/jwks.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(jwks.keys.len(), 1);
    let token = std::fs::read_to_string(dir.path().join("token")).unwrap();
    let kid = jsonwebtoken::decode_header(&token).unwrap().kid.unwrap();
    let jwk = jwks.find(&kid).expect("the held key is published");
    let mut validation = jsonwebtoken::Validation::new(jsonwebtoken::Algorithm::RS256);
    validation.set_audience(&["http://127.0.0.1:9"]);
    jsonwebtoken::decode::<serde_json::Value>(
        &token,
        &jsonwebtoken::DecodingKey::from_jwk(jwk).unwrap(),
        &validation,
    )
    .unwrap();
    // The private key isn't in the database.
    let db = std::fs::read(dir.path().join("meta.redb")).unwrap();
    let pem = std::fs::read_to_string(&key).unwrap();
    let body: String = pem.lines().filter(|l| !l.starts_with("-----")).collect();
    assert!(
        !db.windows(32)
            .any(|w| body.as_bytes().windows(32).any(|b| b == w))
    );

    let out = with_env(&["identity", "rotate"]);
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("rotate it there"), "{err}");
}

/// Secret references: a process task gets its Vault secret, read as the
/// attempt itself; the value is nowhere in the database. And plaintext
/// secrets in `env` get a nudge.
#[cfg(all(unix, feature = "process"))]
#[test]
fn a_task_reads_its_vault_secret_and_sewers_keeps_none() {
    let fake = sewers_vault::testing::FakeVault::start();
    fake.role(
        "jwt",
        "sewers-etl",
        "dag:etl:task:load",
        "vault",
        &["secret/data/etl/"],
    );
    fake.kv2(
        "secret",
        "etl/db",
        serde_json::json!({ "password": "s3cret-value" }),
    );
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("env.yaml"),
        format!(
            "identity:\n  issuer: http://127.0.0.1:9\n  vault: {{ address: '{}', role: 'sewers-{{dag}}' }}\n",
            fake.address()
        ),
    )
    .unwrap();
    std::fs::write(
        dir.path().join("etl.yaml"),
        format!(
            "name: etl\ntasks:\n  - id: load\n    secrets: {{ DB_PASSWORD: {{ vault: 'secret/data/etl/db#password' }} }}\n    run:\n      type: process\n      command: [sh, -c, 'printf %s \"$DB_PASSWORD\" > {}/seen']\n      env: {{ API_TOKEN: plain-text }}\n",
            dir.path().display()
        ),
    )
    .unwrap();
    let with_env = |args: &[&str]| {
        sewers(dir.path())
            .env("SEWERS_ENVIRONMENT", dir.path().join("env.yaml"))
            .args(args)
            .output()
            .unwrap()
    };
    let validated = with_env(&["validate", "etl.yaml"]);
    assert!(validated.status.success());
    let warning = String::from_utf8_lossy(&validated.stderr);
    assert!(
        warning.contains("API_TOKEN") && warning.contains("secrets:"),
        "{warning}"
    );
    assert!(!warning.contains("DB_PASSWORD"), "{warning}");

    let out = with_env(&["run", "etl.yaml"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        std::fs::read_to_string(dir.path().join("seen")).unwrap(),
        "s3cret-value"
    );
    let db = std::fs::read(dir.path().join("meta.redb")).unwrap();
    let db = String::from_utf8_lossy(&db);
    assert!(!db.contains("s3cret-value"));
    // What the attempt was dispatched with names the reference.
    assert!(db.contains("vault secret/data/etl/db#password"));
    assert_eq!(fake.logins()[0].1["sub"], "dag:etl:task:load");
}
