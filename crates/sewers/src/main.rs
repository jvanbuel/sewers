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
        Command::Run { dag } => {
            let dag = Dag::from_yaml_file(dag, &runners)?;
            let sched = scheduler(&cli, runners)?;
            let run_id = sched.create_run(&dag).await?;
            println!("run {run_id}");
            drive(&sched, &run_id).await
        }
        Command::Serve { dags } => {
            let dags = dags
                .iter()
                .map(|p| {
                    Dag::from_yaml_file(p, &runners).with_context(|| format!("{}", p.display()))
                })
                .collect::<anyhow::Result<Vec<_>>>()?;
            for dag in dags.iter().filter(|d| d.spec().schedule.is_none()) {
                tracing::warn!(dag = %dag.name(), "no schedule; it will never fire");
            }
            let daemon = Daemon::new(scheduler(&cli, runners)?, dags)?;
            daemon
                .run(async {
                    let _ = tokio::signal::ctrl_c().await;
                    eprintln!("shutting down; unfinished runs resume on next start");
                })
                .await?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Resume { run_id } => {
            let sched = scheduler(&cli, runners)?;
            drive(&sched, run_id).await
        }
        Command::Status { run_id } => {
            let store = open_store(&cli.db)?;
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

fn open_store(path: &Path) -> anyhow::Result<RedbStore> {
    RedbStore::open(path).with_context(|| format!("cannot open metadata db {}", path.display()))
}

fn scheduler(cli: &Cli, runners: RunnerRegistry) -> anyhow::Result<Scheduler<RedbStore>> {
    Ok(Scheduler::new(
        open_store(&cli.db)?,
        Arc::new(runners),
        &cli.logs,
    ))
}

async fn drive(sched: &Scheduler<RedbStore>, run_id: &str) -> anyhow::Result<ExitCode> {
    tokio::select! {
        state = sched.drive(run_id) => {
            let state = state?;
            println!("run {run_id} finished: {state}");
            Ok(if state == RunState::Success { ExitCode::SUCCESS } else { ExitCode::FAILURE })
        }
        _ = tokio::signal::ctrl_c() => {
            // Every transition is already committed; just stop. In-flight
            // child processes are killed when their handles drop.
            eprintln!("interrupted; continue with `sewers resume {run_id}`");
            Ok(ExitCode::from(130))
        }
    }
}
