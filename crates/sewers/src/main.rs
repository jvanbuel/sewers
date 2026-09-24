use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context as _;
use clap::{Parser, Subcommand};
use sewers::{
    Daemon, Dag, DefaultRunnerOptions, MetadataStore, RedbStore, RunState, RunnerRegistry,
    Scheduler, default_runners,
};
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(version, about = "An event-driven, Airflow-inspired DAG scheduler")]
struct Cli {
    /// Metadata database (created if missing).
    #[arg(long, global = true, env = "SEWERS_DB", default_value = "sewers.redb")]
    db: PathBuf,
    /// Directory for per-attempt task logs.
    #[arg(long, global = true, env = "SEWERS_LOGS", default_value = "logs")]
    logs: PathBuf,
    /// Seconds a run lease lasts without renewal. With several schedulers on
    /// one database, a crashed scheduler's runs are taken over after this.
    #[arg(
        long,
        global = true,
        env = "SEWERS_LEASE_TTL",
        default_value_t = 30,
        value_name = "SECS"
    )]
    lease_ttl: u64,
    /// Directory for caching compiled Wasm modules across runs (off if unset).
    #[arg(long, global = true, env = "SEWERS_WASM_CACHE")]
    wasm_cache: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Check a DAG file and print its tasks in execution order.
    Validate { dag: PathBuf },
    /// Print a DAG as Graphviz DOT.
    Graph { dag: PathBuf },
    /// Create a new run of a DAG and execute it to completion.
    Run { dag: PathBuf },
    /// Fire runs of the given DAGs on their `schedule` until Ctrl-C, and
    /// resume any unfinished runs in the database.
    Serve { dags: Vec<PathBuf> },
    /// Continue a run that was interrupted (e.g. by a crash or Ctrl-C).
    Resume { run_id: String },
    /// List runs, or show the task instances of one run.
    Status { run_id: Option<String> },
}

fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_target(false)
        .init();

    let cli = Cli::parse();
    let rt = match tokio::runtime::Runtime::new() {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("error: cannot start runtime: {e}");
            return ExitCode::FAILURE;
        }
    };
    let code = match rt.block_on(run(cli)) {
        Ok(code) => code,
        Err(e) => {
            eprintln!("error: {e:#}");
            ExitCode::FAILURE
        }
    };
    // Don't block exit on Wasm guests still executing after Ctrl-C.
    rt.shutdown_timeout(Duration::from_secs(1));
    code
}

async fn run(cli: Cli) -> anyhow::Result<ExitCode> {
    let runners = default_runners(DefaultRunnerOptions {
        wasm_cache_dir: cli.wasm_cache.clone(),
    })?;
    match &cli.command {
        Command::Validate { dag } => {
            let dag = Dag::from_yaml_file(dag, &runners)?;
            println!("DAG `{}` is valid ({} tasks)", dag.name(), dag.len());
            if let Some(schedule) = &dag.spec().schedule {
                println!("schedule: {schedule} (UTC)");
                if let Some(next) = dag.next_fire_after(chrono::Utc::now()) {
                    println!("next run: {next}");
                }
            }
            for (i, task) in dag.topological_order().enumerate() {
                let deps: Vec<_> = dag.upstream(task).collect();
                if deps.is_empty() {
                    println!("{:>3}. {task}", i + 1);
                } else {
                    println!("{:>3}. {task}  <- {}", i + 1, deps.join(", "));
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Graph { dag } => {
            print!("{}", Dag::from_yaml_file(dag, &runners)?.to_dot());
            Ok(ExitCode::SUCCESS)
        }
        _ => {
            let db = cli.db.to_string_lossy().into_owned();
            if is_postgres_url(&db) {
                #[cfg(feature = "postgres")]
                {
                    let store = sewers::PgStore::connect(&db)
                        .await
                        .with_context(|| format!("cannot open metadata db {}", redact(&db)))?;
                    return with_store(&cli, store, runners).await;
                }
                #[cfg(not(feature = "postgres"))]
                anyhow::bail!(
                    "--db {} is a PostgreSQL URL, but this sewers was built without the `postgres` feature",
                    redact(&db)
                );
            }
            with_store(&cli, open_redb(&cli.db)?, runners).await
        }
    }
}

/// The commands that need run metadata, for whichever store `--db` selects.
async fn with_store<S: MetadataStore>(
    cli: &Cli,
    store: S,
    runners: RunnerRegistry,
) -> anyhow::Result<ExitCode> {
    let sched = Scheduler::new(store, Arc::new(runners), &cli.logs)
        .with_lease_ttl(Duration::from_secs(cli.lease_ttl));
    match &cli.command {
        Command::Validate { .. } | Command::Graph { .. } => unreachable!("handled without a store"),
        Command::Run { dag } => {
            let dag = Dag::from_yaml_file(dag, sched.runners())?;
            let run_id = sched.create_run(&dag).await?;
            println!("run {run_id}");
            drive(&sched, &run_id).await
        }
        Command::Serve { dags } => {
            let dags = dags
                .iter()
                .map(|p| {
                    Dag::from_yaml_file(p, sched.runners())
                        .with_context(|| format!("{}", p.display()))
                })
                .collect::<anyhow::Result<Vec<_>>>()?;
            for dag in dags.iter().filter(|d| d.spec().schedule.is_none()) {
                tracing::warn!(dag = %dag.name(), "no schedule; it will never fire");
            }
            let daemon = Daemon::new(sched, dags)?;
            daemon
                .run(async {
                    shutdown_signal().await;
                    eprintln!("shutting down; unfinished runs resume on next start");
                })
                .await?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Resume { run_id } => drive(&sched, run_id).await,
        Command::Status { run_id } => {
            let store = sched.store();
            match run_id {
                None => {
                    for run in store.list_runs().await? {
                        println!(
                            "{:<8} {}  {}",
                            run.state.to_string(),
                            run.created_at.format("%Y-%m-%d %H:%M:%S"),
                            run.run_id
                        );
                    }
                }
                Some(run_id) => {
                    let run = store
                        .get_run(run_id)
                        .await?
                        .with_context(|| format!("run `{run_id}` not found"))?;
                    let spec = store
                        .dag_snapshot(&run.dag_hash)
                        .await?
                        .with_context(|| format!("DAG snapshot {} is missing", run.dag_hash))?;
                    let dag = Dag::from_spec(spec)?;
                    let tis = store.task_instances(run_id).await?;
                    println!("run {run_id}: {}", run.state);
                    for task in dag.topological_order() {
                        let ti = &tis[task];
                        print!(
                            "  {:<16} {:<16} try {}",
                            task,
                            ti.state.to_string(),
                            ti.try_number
                        );
                        if let Some(err) = &ti.last_error {
                            print!("  ({err})");
                        }
                        println!();
                    }
                }
            }
            Ok(ExitCode::SUCCESS)
        }
    }
}

fn open_redb(path: &Path) -> anyhow::Result<RedbStore> {
    RedbStore::open(path).with_context(|| format!("cannot open metadata db {}", path.display()))
}

async fn drive<S: MetadataStore>(sched: &Scheduler<S>, run_id: &str) -> anyhow::Result<ExitCode> {
    tokio::select! {
        state = sched.drive(run_id) => {
            let state = state?;
            println!("run {run_id} finished: {state}");
            Ok(if state == RunState::Success { ExitCode::SUCCESS } else { ExitCode::FAILURE })
        }
        () = shutdown_signal() => {
            // Every transition is already committed; just stop. In-flight
            // child processes are killed when their handles drop.
            eprintln!("interrupted; continue with `sewers resume {run_id}`");
            Ok(ExitCode::from(130))
        }
    }
}

/// Ctrl-C, or SIGTERM (what systemd, `docker stop` and Kubernetes send):
/// either way, stop cleanly and hand leases back.
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = term.recv() => {}
                }
            }
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

fn is_postgres_url(db: &str) -> bool {
    db.starts_with("postgres://") || db.starts_with("postgresql://")
}

/// `postgres://user:secret@host/db` -> `postgres://user:***@host/db`, for
/// error messages and logs.
fn redact(db: &str) -> String {
    let Some((scheme, rest)) = db.split_once("://") else {
        return db.to_owned();
    };
    // Credentials end at the first `@` of the authority, which itself ends
    // at the first `/`, `?` or `#`.
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    match authority.rsplit_once('@') {
        Some((userinfo, host)) if userinfo.contains(':') => {
            let user = userinfo.split_once(':').map_or(userinfo, |(u, _)| u);
            format!("{scheme}://{user}:***@{host}{}", &rest[authority_end..])
        }
        _ => db.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_passwords_only() {
        assert_eq!(
            redact("postgresql://app:s3cr%40t@db:5432/sewers?sslmode=require"),
            "postgresql://app:***@db:5432/sewers?sslmode=require"
        );
        assert_eq!(
            redact("postgres://app@db/sewers"),
            "postgres://app@db/sewers"
        );
        assert_eq!(redact("postgres://db/sewers"), "postgres://db/sewers");
        assert_eq!(redact("sewers.redb"), "sewers.redb");
        // An `@` in the query string is not a credential separator.
        assert_eq!(
            redact("postgres://db/sewers?application_name=a@b"),
            "postgres://db/sewers?application_name=a@b"
        );
    }

    #[test]
    fn recognises_postgres_urls() {
        assert!(is_postgres_url("postgres://db/x"));
        assert!(is_postgres_url("postgresql://db/x"));
        assert!(!is_postgres_url("sewers.redb"));
        assert!(!is_postgres_url("./postgres/sewers.redb"));
    }
}
