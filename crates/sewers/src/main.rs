use std::future::Future;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context as _;
use clap::{Parser, Subcommand};
use sewers::{
    Daemon, Dag, DefaultRunnerOptions, LogStore, MetadataStore, RedbStore, RunState,
    RunnerRegistry, Scheduler, default_runners,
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
    /// Where task logs are kept for reading from anywhere: an object store
    /// URL (`s3://bucket/prefix`, `gs://…`, `az://…`) or `file:///shared/dir`.
    /// Schedulers copy attempts' logs there as they are written. Without
    /// it, logs stay in `--logs` on the scheduler's host.
    #[arg(long, global = true, env = "SEWERS_LOG_STORE", value_name = "URL")]
    log_store: Option<String>,
    /// Directory for caching compiled Wasm modules across runs (off if unset).
    #[arg(long, global = true, env = "SEWERS_WASM_CACHE")]
    wasm_cache: Option<PathBuf>,
    /// Directories of plugins, executables named `sewers-runner-<type>`
    /// that add task types (repeatable; `:`-separated in the variable).
    #[arg(
        long = "plugin-dir",
        global = true,
        env = "SEWERS_PLUGIN_DIR",
        value_delimiter = ':'
    )]
    plugin_dirs: Vec<PathBuf>,
    /// An environment file: default settings per runner type for this
    /// environment, e.g. `runners: { k8s: { context: prod, namespace: data } }`.
    /// A task's own settings win.
    #[arg(long, global = true, env = "SEWERS_ENVIRONMENT")]
    environment: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Check a DAG file and print its tasks in execution order.
    Validate { dag: PathBuf },
    /// Print a DAG as Graphviz DOT.
    Graph { dag: PathBuf },
    /// Print the JSON Schema of a DAG file for the runners available here
    /// (built in, and plugins found in `--plugin-dir`): the spec the SDKs
    /// are generated from, and what editors can check DAG files against.
    Schema,
    /// Create a new run of a DAG and execute it to completion.
    Run {
        dag: PathBuf,
        /// The partition to run, for partitioned DAGs (e.g. `2026-09-23`).
        #[arg(long)]
        partition: Option<String>,
        /// A value of one of the DAG's params (repeatable); the others get
        /// their defaults.
        #[arg(long = "param", value_name = "NAME=VALUE", value_parser = parse_param)]
        params: Vec<(String, String)>,
    },
    /// Queue a run for each partition of a DAG in a range, for `sewers
    /// serve` to start (`max_active_runs` at a time).
    Backfill {
        dag: PathBuf,
        /// First partition (e.g. `2026-09-01`). Static partitions default
        /// to all of them.
        #[arg(long)]
        from: Option<String>,
        /// Last partition, included.
        #[arg(long)]
        to: Option<String>,
        /// Skip partitions that every output of the DAG has already been
        /// materialized for.
        #[arg(long)]
        missing_only: bool,
        /// A param of every run (repeatable), as for `run`.
        #[arg(long = "param", value_name = "NAME=VALUE", value_parser = parse_param)]
        params: Vec<(String, String)>,
    },
    /// Serve every DAG registered in the database until Ctrl-C: fire runs
    /// on their `schedule`, switch to new versions as they are pushed, and
    /// resume unfinished runs. With `--listen`, also serve the REST API.
    Serve {
        /// DAG files to push first (see `push`), and files with only
        /// `assets:` (assets written outside sewers).
        dags: Vec<PathBuf>,
        #[command(flatten)]
        api: ApiArgs,
    },
    /// Make DAG files (or programs) their DAGs' current definitions, which
    /// every `sewers serve` serves from then on. Each file is checked
    /// first; if one is invalid, none is pushed.
    Push {
        #[arg(required = true)]
        dags: Vec<PathBuf>,
        /// Push through the REST API at this URL (e.g. from CI), instead of
        /// writing to `--db`. Relative paths in the DAGs are then resolved
        /// on the server, against its `--dag-root`.
        #[arg(long, env = "SEWERS_API_URL")]
        api: Option<String>,
        /// The API token to push with (a user's, with the `push` permission).
        #[arg(long, env = "SEWERS_API_TOKEN", hide_env_values = true)]
        token: Option<String>,
        /// Without `--api`: resolve relative paths in the DAGs against this
        /// directory, where the schedulers find the files they name
        /// (default: each file's own directory).
        #[arg(long)]
        dag_root: Option<PathBuf>,
    },
    /// Take a DAG out of service: schedulers stop serving it and lists
    /// leave it out; its runs and versions are kept. Pushing it again
    /// restores it, as does `--restore`.
    Archive {
        dag: String,
        #[arg(long)]
        restore: bool,
    },
    /// Delete an archived DAG and its whole history for good: versions,
    /// runs, backfills, and the materializations its tasks wrote; the
    /// assets it wrote are released. Attempt logs stay in `--logs`.
    Purge {
        dag: String,
        /// Yes, delete it: there is no undo.
        #[arg(long)]
        yes: bool,
    },
    /// Serve only the REST API, for schedulers running elsewhere. Needs a
    /// PostgreSQL `--db` (a redb file can't be shared between processes;
    /// use `serve --listen` instead).
    Api {
        #[command(flatten)]
        api: ApiArgs,
    },
    /// List assets: DAG outputs and assets written outside sewers.
    Assets,
    /// Show whether partitions of an asset are missing, materialized or
    /// stale (an input changed since they were built).
    Asset {
        key: String,
        /// First partition (static partitions default to all of them).
        #[arg(long)]
        from: Option<String>,
        /// Last partition, included.
        #[arg(long)]
        to: Option<String>,
    },
    /// Record that a system outside sewers wrote (a partition of) an
    /// external asset, triggering the DAGs that read it.
    Materialize {
        key: String,
        #[arg(long)]
        partition: Option<String>,
        /// Which system wrote it.
        #[arg(long, default_value = "cli")]
        by: String,
    },
    /// Continue a run that was interrupted (e.g. by a crash or Ctrl-C).
    Resume { run_id: String },
    /// List runs, or show the task instances of one run.
    Status { run_id: Option<String> },
    /// List backfills, newest first, with how far their runs got.
    Backfills {
        /// Only this DAG's.
        #[arg(long)]
        dag: Option<String>,
        /// How many.
        #[arg(long, default_value_t = 20)]
        limit: usize,
    },
    /// Manage the users who may call the API with their own token.
    User {
        #[command(subcommand)]
        command: UserCommand,
    },
    /// Manage access policy rules: who may do what to which DAGs and
    /// assets. Built-in roles: viewer, operator, admin.
    Policy {
        #[command(subcommand)]
        command: PolicyCommand,
    },
    /// Manage pools: shared limits on how many tasks run at once, across
    /// every run and scheduler. Tasks join one with `pool:`.
    Pool {
        #[command(subcommand)]
        command: PoolCommand,
    },
    /// Tasks' tokens (the environment file's `identity`): publish the
    /// issuer's documents, or rotate the signing key.
    Identity {
        #[command(subcommand)]
        command: IdentityCommand,
    },
}

#[derive(Subcommand)]
enum IdentityCommand {
    /// Write the issuer's discovery document and public keys under `dir`
    /// (`.well-known/openid-configuration`, `.well-known/jwks.json`), to
    /// serve as static files at the issuer URL. Makes the first signing
    /// key if there is none yet.
    Publish { dir: PathBuf },
    /// Sign with a new key from now on. The one before stays published
    /// for the tokens it signed; publish again afterwards.
    Rotate,
    /// List the tokens a run's attempts were issued (refreshes included),
    /// oldest first.
    Tokens {
        run_id: String,
        /// Only this task's.
        #[arg(long)]
        task: Option<String>,
    },
}

#[derive(Subcommand)]
enum PoolCommand {
    /// Create a pool, or change its size (0 holds its tasks back).
    Set {
        name: String,
        slots: u32,
        #[arg(long)]
        description: Option<String>,
        /// A circuit breaker: stop handing out slots after this many
        /// failures pointing at what the pool guards (external errors,
        /// timeouts of different DAGs) within a window, e.g. `5/10m`.
        /// Setting a pool without it removes its breaker.
        #[arg(long, value_name = "FAILURES/WINDOW", value_parser = parse_breaker)]
        breaker: Option<(u32, u64)>,
        /// How long a tripped breaker waits before letting a probe through
        /// (doubling each time a probe fails, up to an hour).
        #[arg(long, requires = "breaker", default_value = "1m", value_parser = parse_secs)]
        cooldown: u64,
        /// How long the probe (the waiting task that usually finishes
        /// soonest) has to succeed.
        #[arg(long, requires = "breaker", default_value = "10m", value_parser = parse_secs)]
        probe_timeout: u64,
    },
    /// List pools with their slots in use and tasks waiting.
    List,
    /// Delete a pool. Its running tasks finish; waiting ones fail.
    Delete { name: String },
}

#[derive(Subcommand)]
enum UserCommand {
    /// Create a user and print their API token (shown only this once).
    Add {
        name: String,
        /// A role to grant (repeatable), e.g. `viewer`, `operator`,
        /// `admin`, or one defined with `sewers policy add p …`.
        #[arg(long = "role")]
        roles: Vec<String>,
    },
    /// List users and their roles.
    List,
    /// Delete a user, their rules and their sessions.
    Remove { name: String },
}

#[derive(Subcommand)]
enum PolicyCommand {
    /// Add a rule: `p <subject> <object> <action>` lets a user or role do
    /// an action (`read`, `trigger`, `pause`, `backfill`, `cancel`, `clear`,
    /// `mark`, `materialize`, `push`, `admin` or `*`) to `dag/<name>`,
    /// `asset/<key>` or `all`, where a trailing `*` matches a prefix;
    /// `g <user or role> <role>` grants a role.
    Add {
        ptype: String,
        #[arg(required = true)]
        values: Vec<String>,
    },
    /// Remove a rule (same arguments as `add`).
    Remove {
        ptype: String,
        #[arg(required = true)]
        values: Vec<String>,
    },
    /// List rules (the built-in roles' rules are not listed).
    List,
}

/// A new random API token (256 bits, hex encoded).
fn new_token() -> anyhow::Result<String> {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).map_err(|e| anyhow::anyhow!("no random source: {e}"))?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

#[derive(clap::Args, Clone, Default)]
struct ApiArgs {
    /// Serve the REST API on this address, e.g. `127.0.0.1:8080`.
    #[arg(long, env = "SEWERS_LISTEN")]
    listen: Option<std::net::SocketAddr>,
    /// Token API callers must present (as `Authorization: Bearer`, or to
    /// log in from a browser).
    #[arg(long, env = "SEWERS_API_TOKEN", hide_env_values = true)]
    api_token: Option<String>,
    /// Don't require a token. Only allowed when listening on loopback.
    #[arg(long)]
    no_auth: bool,
    /// Don't mark session cookies `Secure`, for plain HTTP other than
    /// localhost (e.g. behind a proxy that terminates TLS elsewhere).
    #[arg(long)]
    insecure_cookies: bool,
    /// Where relative paths in DAGs pushed to the API are resolved: the
    /// directory holding the files they name on the schedulers' hosts
    /// (default: the current directory).
    #[arg(long, env = "SEWERS_DAG_ROOT")]
    dag_root: Option<PathBuf>,
    /// Let people sign in to the UI through the identity providers in this
    /// file (OpenID Connect: Keycloak, Okta, Entra ID, Google; GitHub).
    /// See docs/sso.md.
    #[arg(long, env = "SEWERS_SSO")]
    sso: Option<PathBuf>,
}

/// Where to listen and how to authenticate, checked before anything starts.
#[cfg_attr(not(feature = "api"), allow(dead_code))]
struct ApiPlan {
    listen: std::net::SocketAddr,
    token: Option<String>,
    secure_cookies: bool,
    dag_root: PathBuf,
    #[cfg(feature = "api")]
    sso: Option<sewers_api::sso::SsoConfig>,
}

impl ApiArgs {
    fn plan(&self, default_listen: Option<&str>) -> anyhow::Result<Option<ApiPlan>> {
        let listen = match (self.listen, default_listen) {
            (Some(addr), _) => addr,
            (None, Some(addr)) => addr.parse()?,
            (None, None) => return Ok(None),
        };
        if !cfg!(feature = "api") {
            anyhow::bail!("this sewers was built without the `api` feature");
        }
        let token = match (&self.api_token, self.no_auth) {
            (Some(token), false) if !token.is_empty() => Some(token.clone()),
            (_, true) if listen.ip().is_loopback() => None,
            (_, true) => {
                anyhow::bail!("--no-auth is only allowed when listening on loopback, not {listen}")
            }
            _ => anyhow::bail!(
                "the API needs a token: set SEWERS_API_TOKEN (or --api-token), \
                 or pass --no-auth when listening on loopback"
            ),
        };
        #[cfg(feature = "api")]
        let sso = match &self.sso {
            None => None,
            Some(_) if token.is_none() => anyhow::bail!(
                "single sign-on needs sessions, which need a token: drop --no-auth and set SEWERS_API_TOKEN"
            ),
            Some(path) => {
                let text = std::fs::read_to_string(path)
                    .with_context(|| format!("cannot read {}", path.display()))?;
                Some(
                    sewers_api::sso::SsoConfig::from_yaml(&text)
                        .map_err(|e| anyhow::anyhow!("{}: {e}", path.display()))?,
                )
            }
        };
        Ok(Some(ApiPlan {
            #[cfg(feature = "api")]
            sso,
            listen,
            token,
            secure_cookies: !self.insecure_cookies,
            dag_root: match &self.dag_root {
                Some(dir) => std::path::absolute(dir)?,
                None => std::env::current_dir()?,
            },
        }))
    }
}

/// `name=value`, for `--param`.
fn parse_param(arg: &str) -> Result<(String, String), String> {
    arg.split_once('=')
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .ok_or_else(|| format!("`{arg}`: expected name=value"))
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
    let environment = cli
        .environment
        .as_deref()
        .map(sewers::Environment::from_yaml_file)
        .transpose()
        .map_err(anyhow::Error::msg)?;
    let runners = default_runners(DefaultRunnerOptions {
        wasm_cache_dir: cli.wasm_cache.clone(),
        plugin_dirs: cli.plugin_dirs.clone(),
        environment: environment.clone(),
    })?;
    let environment = environment.unwrap_or_default();
    match &cli.command {
        Command::Validate { dag } => {
            let dag = match sewers::Definition::from_yaml_file(dag, &runners)? {
                sewers::Definition::Dag(dag) => dag,
                sewers::Definition::Assets(assets) => {
                    println!("asset file is valid ({} external assets)", assets.len());
                    for a in &assets {
                        let partitions = a
                            .partitions
                            .as_ref()
                            .map_or("unpartitioned".to_owned(), ToString::to_string);
                        match &a.description {
                            Some(d) => println!("  {} ({partitions}): {d}", a.key),
                            None => println!("  {} ({partitions})", a.key),
                        }
                    }
                    return Ok(ExitCode::SUCCESS);
                }
            };
            warn_plaintext_secrets(dag.spec());
            println!("DAG `{}` is valid ({} tasks)", dag.name(), dag.len());
            if let Some(schedule) = &dag.spec().schedule {
                if let Some(assets) = dag.asset_schedule() {
                    let window = if assets.mapping == sewers::Mapping::Window {
                        " (each partition takes the input partitions in its window)"
                    } else {
                        ""
                    };
                    println!(
                        "schedule: when {} are materialized{window}",
                        assets.assets.join(", ")
                    );
                } else if dag.schedules_partitions() {
                    let catchup = if dag.spec().catchup {
                        ", catching up on missed ones"
                    } else {
                        ""
                    };
                    println!("schedule: a run per partition as its window closes{catchup}");
                } else if dag.spec().catchup {
                    let tz = dag.timezone().unwrap_or("UTC");
                    println!("schedule: {schedule} ({tz}), catching up on missed ticks");
                } else {
                    let tz = dag.timezone().unwrap_or("UTC");
                    println!("schedule: {schedule} ({tz})");
                }
                if let Some(next) = dag.next_fire_after(chrono::Utc::now()) {
                    println!("next run: {next}");
                }
            }
            if let Some(partitions) = &dag.spec().partitions {
                println!("partitions: {partitions}");
            }
            if !dag.spec().params.is_empty() {
                let params: Vec<String> = dag
                    .spec()
                    .params
                    .iter()
                    .map(|(name, p)| {
                        let mut about = vec![match &p.default {
                            Some(d) => format!("default {d}"),
                            None => "required".to_owned(),
                        }];
                        if !p.allowed.is_empty() {
                            about.push(p.allowed.join(", "));
                        }
                        format!("{name} ({})", about.join("; "))
                    })
                    .collect();
                println!("params: {}", params.join(", "));
            }
            for (i, task) in dag.topological_order().enumerate() {
                let mut line = format!("{:>3}. {task}", i + 1);
                let spec = dag.task(task).expect("listed task");
                if let Some(pool) = spec.effective_pool(&dag.spec().defaults) {
                    line += &format!("  [pool {pool}");
                    let priority = spec.effective_priority(dag.spec());
                    if priority != 0 {
                        line += &format!(", priority {priority}");
                    }
                    line += "]";
                }
                let deps: Vec<_> = dag.upstream(task).collect();
                if !deps.is_empty() {
                    line += &format!("  <- {}", deps.join(", "));
                }
                let outputs = &dag.task(task).expect("listed task").outputs;
                if !outputs.is_empty() {
                    let keys: Vec<&str> = outputs.iter().map(|o| o.key.as_str()).collect();
                    line += &format!("  -> {}", keys.join(", "));
                }
                println!("{line}");
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Graph { dag } => {
            print!("{}", Dag::from_yaml_file(dag, &runners)?.to_dot());
            Ok(ExitCode::SUCCESS)
        }
        Command::Schema => {
            let schema = sewers::schema::dag_schema(&runners);
            println!("{}", serde_json::to_string_pretty(&schema)?);
            Ok(ExitCode::SUCCESS)
        }
        Command::Push {
            dags,
            api: Some(url),
            token,
            ..
        } => {
            let files = load_for_push(dags, &runners)?;
            push_to_api(url, token.as_deref(), files).await?;
            Ok(ExitCode::SUCCESS)
        }
        _ => {
            let db = cli.db.to_string_lossy().into_owned();
            if matches!(cli.command, Command::Api { .. }) && !is_postgres_url(&db) {
                anyhow::bail!(
                    "`sewers api` needs a PostgreSQL --db (postgres://…): a redb file \
                     can only be opened by one process. With redb, run \
                     `sewers serve --listen <addr>` to serve the API from the scheduler."
                );
            }
            if is_postgres_url(&db) {
                #[cfg(feature = "postgres")]
                {
                    let store = sewers::PgStore::connect(&db)
                        .await
                        .with_context(|| format!("cannot open metadata db {}", redact(&db)))?;
                    return with_store(&cli, store, runners, environment).await;
                }
                #[cfg(not(feature = "postgres"))]
                anyhow::bail!(
                    "--db {} is a PostgreSQL URL, but this sewers was built without the `postgres` feature",
                    redact(&db)
                );
            }
            with_store(&cli, open_redb(&cli.db)?, runners, environment).await
        }
    }
}

/// The commands that need run metadata, for whichever store `--db` selects.
async fn with_store<S: MetadataStore>(
    cli: &Cli,
    store: S,
    runners: RunnerRegistry,
    environment: sewers::Environment,
) -> anyhow::Result<ExitCode> {
    let log_store = cli
        .log_store
        .as_deref()
        .map(sewers_logs::from_url)
        .transpose()?;
    let mut sched = Scheduler::new(store, Arc::new(runners), &cli.logs)
        .with_lease_ttl(Duration::from_secs(cli.lease_ttl));
    if let Some(logs) = &log_store {
        sched = sched.with_log_store(logs.clone());
    }
    if let Some(identity) = &environment.identity {
        sched = sched.with_identity(identity.clone());
    }
    match &cli.command {
        Command::Validate { .. }
        | Command::Graph { .. }
        | Command::Schema
        | Command::Push { api: Some(_), .. } => {
            unreachable!("handled without a store")
        }
        Command::Archive { dag, restore } => {
            sched.store().set_dag_archived(dag, !restore).await?;
            println!("{dag}: {}", if *restore { "restored" } else { "archived" });
            Ok(ExitCode::SUCCESS)
        }
        Command::Purge { dag, yes } => {
            if !*yes {
                anyhow::bail!(
                    "this deletes `{dag}` and its whole history for good; pass --yes to do it"
                );
            }
            let r = sched.store().purge_dag(dag).await?;
            let n = |count: usize, what: &str| {
                format!("{count} {what}{}", if count == 1 { "" } else { "s" })
            };
            println!(
                "{dag}: purged {}, {}, {}, {}",
                n(r.runs, "run"),
                n(r.versions, "version"),
                n(r.backfills, "backfill"),
                n(r.materializations, "materialization")
            );
            if !r.assets.is_empty() {
                println!("released assets: {}", r.assets.join(", "));
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Push { dags, dag_root, .. } => {
            let mut loaded = load_for_push(dags, sched.runners())?;
            for (path, spec) in &mut loaded {
                let base = match dag_root {
                    Some(dir) => std::path::absolute(dir)?,
                    None => file_dir(path),
                };
                sched.runners().prepare(spec, &base)?;
            }
            // Producers before the DAGs scheduled on what they write: the
            // store checks that a DAG's inputs are known.
            let specs: Vec<&sewers::DagSpec> = loaded.iter().map(|(_, s)| s).collect();
            let order = sewers::registration_order(&specs);
            for i in order {
                let (path, spec) = &loaded[i];
                let before = sched.store().get_dag(&spec.name).await?;
                let after = sched
                    .store()
                    .register_dag(spec, "sewers push")
                    .await
                    .with_context(|| format!("{}", path.display()))?;
                report_push(
                    &spec.name,
                    before.map(|b| b.dag_hash).as_deref(),
                    &after.dag_hash,
                );
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Run {
            dag,
            partition,
            params,
        } => {
            let dag = Dag::from_yaml_file(dag, sched.runners())?;
            if partition.is_none() && dag.partitions().is_some() {
                anyhow::bail!(
                    "DAG `{}` is partitioned: choose one with --partition",
                    dag.name()
                );
            }
            let params = params.iter().cloned().collect();
            let run_id = sched
                .create_run_with_params(&dag, partition.as_deref(), &params)
                .await?;
            println!("run {run_id}");
            drive(&sched, &run_id).await
        }
        Command::Backfill {
            dag,
            from,
            to,
            missing_only,
            params,
        } => {
            let dag = Dag::from_yaml_file(dag, sched.runners())?;
            // Queued runs only start for registered DAGs.
            sched
                .store()
                .register_dag(dag.spec(), "sewers backfill")
                .await?;
            let backfill = sched
                .backfill(
                    &dag,
                    &sewers::BackfillRequest {
                        from: from.clone(),
                        to: to.clone(),
                        missing_only: *missing_only,
                        params: params.iter().cloned().collect(),
                        by: "cli".into(),
                    },
                )
                .await?;
            let n = backfill.queued.len();
            println!(
                "backfill {}: queued {n} run{}",
                backfill.id,
                if n == 1 { "" } else { "s" }
            );
            for (key, why) in &backfill.skipped {
                match why {
                    sewers::BackfillSkip::Active(run_id) => {
                        println!("  skipped {key}: run {run_id} is already queued or running")
                    }
                    sewers::BackfillSkip::Materialized => {
                        println!("  skipped {key}: already materialized")
                    }
                }
            }
            if n > 0 {
                println!(
                    "`sewers serve` with this DAG starts them, {} at a time (max_active_runs)",
                    dag.spec().max_active_runs
                );
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Api { api } => {
            let plan = api.plan(Some("127.0.0.1:8080"))?.expect("has a default");
            let stop = Stop::on_signal();
            // Only a shared log store is readable from here.
            serve_api(
                sched.store().clone(),
                log_store,
                sched.runners().clone(),
                plan,
                environment.identity.clone(),
                stop.wait(),
            )
            .await?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Serve { dags: files, api } => {
            let plan = api.plan(None)?;
            let mut dags = Vec::new();
            let mut assets = Vec::new();
            for path in files {
                match sewers::Definition::from_yaml_file(path, sched.runners())
                    .with_context(|| format!("{}", path.display()))?
                {
                    sewers::Definition::Dag(dag) => dags.push(*dag),
                    sewers::Definition::Assets(defs) => assets.extend(defs),
                }
            }
            if !assets.is_empty() {
                sched.store().register_external_assets(&assets).await?;
            }
            for dag in dags.iter().filter(|d| d.spec().schedule.is_none()) {
                tracing::warn!(dag = %dag.name(), "no schedule; it will never fire");
            }
            let stop = Stop::on_signal();
            let api = match plan {
                Some(plan) => {
                    // Without a shared log store, this host's attempt files.
                    let logs = log_store.clone().unwrap_or_else(|| {
                        Arc::new(sewers_logs::LocalLogs::new(&cli.logs)) as Arc<dyn LogStore>
                    });
                    let server = serve_api(
                        sched.store().clone(),
                        Some(logs),
                        sched.runners().clone(),
                        plan,
                        environment.identity.clone(),
                        stop.wait(),
                    );
                    // An API that can't listen (or fails) stops the rest,
                    // rather than going unnoticed until shutdown.
                    let stop_all = stop.trigger();
                    Some(tokio::spawn(async move {
                        let served = server.await;
                        if served.is_err() {
                            stop_all();
                        }
                        served
                    }))
                }
                None => None,
            };
            let notifier = notify(sched.store().clone(), &environment, stop.wait())?;
            let daemon = Daemon::new(sched, dags)?;
            daemon
                .run(async {
                    stop.wait().await;
                    eprintln!("shutting down; unfinished runs resume on next start");
                })
                .await?;
            if let Some(api) = api {
                api.await??;
            }
            if let Some(notifier) = notifier {
                notifier.await??;
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::User { command } => {
            let store = sched.store();
            match command {
                UserCommand::Add { name, roles } => {
                    sewers::check_user_name(name)?;
                    let grants: Vec<sewers::PolicyRule> = roles
                        .iter()
                        .map(|role| sewers::PolicyRule {
                            ptype: "g".into(),
                            values: vec![name.clone(), role.clone()],
                        })
                        .collect();
                    for rule in &grants {
                        rule.check()?;
                    }
                    let token = new_token()?;
                    store
                        .create_user(&sewers::User {
                            name: name.clone(),
                            token_hash: sewers::token_hash(&token),
                            created_at: chrono::Utc::now(),
                        })
                        .await?;
                    for rule in &grants {
                        store.add_policy_rule(rule).await?;
                    }
                    println!("user {name} created; their API token (not shown again):");
                    println!("token: {token}");
                    if roles.is_empty() {
                        println!(
                            "they have no roles yet: `sewers policy add g {name} viewer`, for example"
                        );
                    }
                }
                UserCommand::List => {
                    let rules = store.policy_rules().await?;
                    for user in store.list_users().await? {
                        let roles: Vec<&str> = rules
                            .iter()
                            .filter(|r| r.ptype == "g" && r.values[0] == user.name)
                            .map(|r| r.values[1].as_str())
                            .collect();
                        let roles = if roles.is_empty() {
                            "(no roles)".to_owned()
                        } else {
                            roles.join(", ")
                        };
                        println!(
                            "{}  {roles}  created {}",
                            user.name,
                            user.created_at.format("%Y-%m-%d %H:%M UTC")
                        );
                    }
                }
                UserCommand::Remove { name } => {
                    if !store.delete_user(name).await? {
                        anyhow::bail!("no user `{name}`");
                    }
                    println!("user {name} removed");
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Policy { command } => {
            let store = sched.store();
            match command {
                PolicyCommand::Add { ptype, values } | PolicyCommand::Remove { ptype, values } => {
                    let rule = sewers::PolicyRule {
                        ptype: ptype.clone(),
                        values: values.clone(),
                    };
                    rule.check()?;
                    let line = format!("{ptype} {}", values.join(" "));
                    if matches!(command, PolicyCommand::Add { .. }) {
                        if store.add_policy_rule(&rule).await? {
                            println!("added: {line}");
                        } else {
                            println!("already there: {line}");
                        }
                    } else if store.remove_policy_rule(&rule).await? {
                        println!("removed: {line}");
                    } else {
                        anyhow::bail!("no rule `{line}`");
                    }
                }
                PolicyCommand::List => {
                    for rule in store.policy_rules().await? {
                        println!("{} {}", rule.ptype, rule.values.join(" "));
                    }
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Identity {
            command: IdentityCommand::Tokens { run_id, task },
        } => {
            // The log is the store's: no identity needed to read it.
            if sched.store().get_run(run_id).await?.is_none() {
                anyhow::bail!("no run `{run_id}`");
            }
            let tokens = sched.store().issued_tokens(run_id).await?;
            for t in tokens
                .iter()
                .filter(|t| task.as_ref().is_none_or(|task| &t.task_id == task))
            {
                println!(
                    "{}  {} try {}  {}  for {}  until {}  key {}  {}",
                    t.issued_at.format("%Y-%m-%dT%H:%M:%SZ"),
                    t.task_id,
                    t.try_number,
                    t.subject,
                    t.audience,
                    t.expires_at.format("%H:%M:%SZ"),
                    t.kid,
                    t.jti
                );
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Identity { command } => {
            let Some(identity) = &environment.identity else {
                anyhow::bail!(
                    "the environment file has no `identity` section (pass it with --environment)"
                );
            };
            let store = sched.store();
            match command {
                IdentityCommand::Publish { dir } => {
                    let keys = sewers_scheduler::published_identity_keys(store, identity).await?;
                    let well_known = dir.join(".well-known");
                    std::fs::create_dir_all(&well_known)
                        .with_context(|| format!("cannot create {}", well_known.display()))?;
                    let write = |name: &str, doc: serde_json::Value| {
                        let path = well_known.join(name);
                        std::fs::write(&path, serde_json::to_string_pretty(&doc)? + "\n")
                            .with_context(|| format!("cannot write {}", path.display()))
                    };
                    write("openid-configuration", identity.discovery_document())?;
                    write("jwks.json", sewers::identity::jwks(&keys))?;
                    println!(
                        "wrote {} with {} key(s); serve it at {}",
                        well_known.display(),
                        keys.len(),
                        identity.issuer
                    );
                }
                IdentityCommand::Tokens { .. } => unreachable!("handled above"),
                IdentityCommand::Rotate => {
                    let keys = sewers_scheduler::rotate_identity_key(store, identity).await?;
                    let published: Vec<&str> = keys.iter().map(|k| k.kid.as_str()).collect();
                    println!(
                        "signing with {}; published: {} (publish them again if the issuer's documents are static files)",
                        published[0],
                        published.join(", ")
                    );
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Pool { command } => {
            let store = sched.store();
            match command {
                PoolCommand::Set {
                    name,
                    slots,
                    description,
                    breaker,
                    cooldown,
                    probe_timeout,
                } => {
                    let breaker = breaker.map(|(failures, window_secs)| sewers::BreakerSettings {
                        failures,
                        window_secs,
                        cooldown_secs: *cooldown,
                        probe_timeout_secs: *probe_timeout,
                    });
                    store
                        .set_pool(&sewers::Pool {
                            name: name.clone(),
                            slots: *slots,
                            description: description.clone(),
                            breaker,
                        })
                        .await?;
                    let mut line = format!("pool {name}: {slots} slots");
                    if let Some(b) = breaker {
                        line += &format!(
                            ", breaker: {} failures in {}",
                            b.failures,
                            show_secs(b.window_secs)
                        );
                    }
                    println!("{line}");
                }
                PoolCommand::List => {
                    for p in store.pools().await? {
                        let mut line = format!(
                            "{}  {} slots  {} running  {} waiting",
                            p.pool.name, p.pool.slots, p.running, p.waiting
                        );
                        if let Some(b) = &p.pool.breaker {
                            line += &format!(
                                "  breaker {}/{}, cooldown {}, probe timeout {}: {}",
                                b.failures,
                                show_secs(b.window_secs),
                                show_secs(b.cooldown_secs),
                                show_secs(b.probe_timeout_secs),
                                show_breaker(&p.breaker),
                            );
                        }
                        if let Some(d) = &p.pool.description {
                            line += &format!("  {d}");
                        }
                        println!("{line}");
                    }
                }
                PoolCommand::Delete { name } => {
                    if !store.delete_pool(name).await? {
                        anyhow::bail!("no pool `{name}`");
                    }
                    println!("pool {name} deleted");
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Assets => {
            for a in sched.store().list_assets().await? {
                let producer = a.producer.as_deref().unwrap_or("external");
                let partitions = a
                    .partitions
                    .as_ref()
                    .map_or("unpartitioned".to_owned(), ToString::to_string);
                println!("{}  {producer}  {partitions}", a.key);
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Asset { key, from, to } => {
            let asset = known_asset(sched.store(), key).await?;
            let keys: Vec<Option<String>> = match &asset.partitions {
                None => vec![None],
                Some(def) => {
                    let partitions = sewers::Partitions::new(def)?;
                    let range = match (from, to) {
                        (Some(from), Some(to)) => partitions.range(from, to)?,
                        (None, None) => partitions.all().with_context(|| {
                            format!("`{key}` has time partitions: give --from and --to")
                        })?,
                        _ => anyhow::bail!("give both --from and --to"),
                    };
                    range.into_iter().map(|p| Some(p.key)).collect()
                }
            };
            for p in keys {
                let status = match sched.partition_status(key, p.as_deref()).await? {
                    sewers::PartitionStatus::Missing => "missing".to_owned(),
                    sewers::PartitionStatus::Materialized { .. } => "materialized".to_owned(),
                    sewers::PartitionStatus::Stale { changed, .. } => {
                        format!("stale ({} changed)", changed.join(", "))
                    }
                };
                println!("{}  {status}", p.as_deref().unwrap_or("(unpartitioned)"));
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Materialize { key, partition, by } => {
            let asset = known_asset(sched.store(), key).await?;
            if let Some(dag) = &asset.producer {
                anyhow::bail!(
                    "asset `{key}` is written by DAG `{dag}`, which records its materializations"
                );
            }
            match (&asset.partitions, partition) {
                (Some(def), Some(p)) => {
                    sewers::Partitions::new(def)?.partition(p)?;
                }
                (Some(_), None) => {
                    anyhow::bail!("asset `{key}` is partitioned: give --partition")
                }
                (None, Some(_)) => anyhow::bail!("asset `{key}` is not partitioned"),
                (None, None) => {}
            }
            let m = sched
                .store()
                .record_external_materialization(key, partition.as_deref(), by)
                .await?;
            match &m.partition {
                Some(p) => println!("recorded materialization {} of {key}, partition {p}", m.id),
                None => println!("recorded materialization {} of {key}", m.id),
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Resume { run_id } => drive(&sched, run_id).await,
        Command::Backfills { dag, limit } => {
            let store = sched.store();
            for b in store.list_backfills(dag.as_deref(), *limit).await? {
                let runs = store
                    .query_runs(sewers::RunQuery {
                        dag: Some(b.dag.clone()),
                        backfill: Some(b.id.clone()),
                        limit: b.queued.len(),
                        ..sewers::RunQuery::default()
                    })
                    .await?
                    .runs;
                let count = |s: RunState| runs.iter().filter(|r| r.state == s).count();
                let mut progress = format!("{}/{} succeeded", count(RunState::Success), runs.len());
                for (n, what) in [
                    (count(RunState::Failed), "failed"),
                    (count(RunState::Running), "running"),
                    (count(RunState::Queued), "queued"),
                ] {
                    if n > 0 {
                        progress.push_str(&format!(", {n} {what}"));
                    }
                }
                let range = match (&b.from, &b.to) {
                    (Some(from), Some(to)) => format!("{from}..{to}"),
                    _ => "every partition".to_owned(),
                };
                println!(
                    "{}  {}  {range}  {progress}  by {}  {}",
                    b.id,
                    b.dag,
                    b.by,
                    b.created_at.format("%Y-%m-%d %H:%M:%S")
                );
            }
            Ok(ExitCode::SUCCESS)
        }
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
                        if let Some(kind) =
                            ti.failure.filter(|k| *k != sewers::FailureKind::Unknown)
                        {
                            print!("  [{kind}]");
                        }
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

async fn known_asset<S: MetadataStore>(
    store: &S,
    key: &str,
) -> anyhow::Result<sewers::AssetRecord> {
    store
        .assets(&[key.to_owned()])
        .await?
        .pop()
        .with_context(|| format!("asset `{key}` is not known (a `serve` registers assets)"))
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

/// A shutdown signal (Ctrl-C or SIGTERM) several tasks can wait for.
#[derive(Clone)]
struct Stop {
    rx: tokio::sync::watch::Receiver<bool>,
    tx: Arc<tokio::sync::watch::Sender<bool>>,
}

impl Stop {
    fn on_signal() -> Self {
        let (tx, rx) = tokio::sync::watch::channel(false);
        let tx = Arc::new(tx);
        let on_signal = tx.clone();
        tokio::spawn(async move {
            shutdown_signal().await;
            let _ = on_signal.send(true);
        });
        Self { rx, tx }
    }

    /// Something that stops everything when called (a part that failed).
    fn trigger(&self) -> impl Fn() + Send + 'static {
        let tx = self.tx.clone();
        move || {
            let _ = tx.send(true);
        }
    }

    /// Completes once the signal has arrived.
    fn wait(&self) -> impl Future<Output = ()> + Send + 'static {
        let mut rx = self.rx.clone();
        async move {
            let _ = rx.wait_for(|stop| *stop).await;
        }
    }
}

/// Serves the REST API until `stop` completes.
#[cfg(feature = "api")]
async fn serve_api<S: MetadataStore>(
    store: S,
    logs: Option<Arc<dyn LogStore>>,
    runners: RunnerRegistry,
    plan: ApiPlan,
    identity: Option<sewers::IdentityConfig>,
    stop: impl Future<Output = ()> + Send + 'static,
) -> anyhow::Result<()> {
    let auth = match plan.token {
        Some(token) => sewers_api::Auth::Token(token),
        None => sewers_api::Auth::Disabled,
    };
    let mut config =
        sewers_api::ApiConfig::new(auth).with_dags(Arc::new(runners), plan.dag_root.clone());
    config.secure_cookies = plan.secure_cookies;
    config.logs = logs;
    config.identity = identity;
    if let Some(sso) = plan.sso {
        let providers: Vec<String> = sso.providers.iter().map(|p| p.id().to_owned()).collect();
        config = config
            .with_sso(sso)
            .map_err(|e| anyhow::anyhow!("single sign-on: {e}"))?;
        tracing::info!(providers = %providers.join(", "), "people can sign in through single sign-on");
    }
    let listener = tokio::net::TcpListener::bind(plan.listen)
        .await
        .with_context(|| format!("cannot listen on {}", plan.listen))?;
    let addr = listener.local_addr()?;
    tracing::info!("API listening on http://{addr} (docs at http://{addr}/api/v1/docs)");
    axum::serve(listener, sewers_api::router(store, config))
        .with_graceful_shutdown(stop)
        .await
        .context("API server failed")
}

#[cfg(not(feature = "api"))]
async fn serve_api<S: MetadataStore>(
    _: S,
    _: Option<Arc<dyn LogStore>>,
    _: RunnerRegistry,
    _: ApiPlan,
    _: Option<sewers::IdentityConfig>,
    _: impl Future<Output = ()> + Send + 'static,
) -> anyhow::Result<()> {
    anyhow::bail!("this sewers was built without the `api` feature")
}

/// Starts sending the environment's notifications, if it has any.
#[cfg(feature = "remote")]
fn notify<S: MetadataStore>(
    store: S,
    environment: &sewers::Environment,
    stop: impl Future<Output = ()> + Send + 'static,
) -> anyhow::Result<Option<tokio::task::JoinHandle<Result<(), sewers::StoreError>>>> {
    let notifier = sewers_notify::Notifier::new(store, environment);
    if notifier.is_empty() {
        return Ok(None);
    }
    tracing::info!(
        targets = environment.notifications.len(),
        "sending notifications"
    );
    Ok(Some(tokio::spawn(notifier.run(stop))))
}

#[cfg(not(feature = "remote"))]
fn notify<S: MetadataStore>(
    _: S,
    environment: &sewers::Environment,
    _: impl Future<Output = ()> + Send + 'static,
) -> anyhow::Result<Option<tokio::task::JoinHandle<Result<(), sewers::StoreError>>>> {
    if !environment.notifications.is_empty() {
        anyhow::bail!(
            "this sewers was built without the `remote` feature, needed for notifications"
        );
    }
    Ok(None)
}

/// The directory a DAG file's relative paths are relative to.
fn file_dir(path: &std::path::Path) -> PathBuf {
    let dir = path
        .parent()
        .filter(|d| !d.as_os_str().is_empty())
        .map_or_else(|| PathBuf::from("."), ToOwned::to_owned);
    std::path::absolute(&dir).unwrap_or(dir)
}

/// Reads each DAG file (running DAG programs) and checks it as `validate`
/// would; returns them as written, relative paths unresolved, for whoever
/// stores them to resolve.
fn load_for_push(
    files: &[PathBuf],
    runners: &RunnerRegistry,
) -> anyhow::Result<Vec<(PathBuf, sewers::DagSpec)>> {
    let mut loaded = Vec::new();
    for path in files {
        let check = || -> anyhow::Result<sewers::DagSpec> {
            let text = sewers::source::read(path)?;
            let spec = sewers::DagSpec::parse(&text)?;
            Dag::from_yaml_str(&text, &file_dir(path), runners)?;
            Ok(spec)
        };
        let spec = check().with_context(|| format!("{}", path.display()))?;
        warn_plaintext_secrets(&spec);
        loaded.push((path.clone(), spec));
    }
    Ok(loaded)
}

/// Points out variables in `env` that look like secrets: they work, but
/// are stored with the DAG and seen by whoever reads it.
fn warn_plaintext_secrets(spec: &sewers::DagSpec) {
    for (task, name) in sewers::secrets::plaintext_secrets(spec) {
        eprintln!(
            "warning: DAG `{}`, task `{task}`: `{name}` in env looks like a secret, in plain text; \
             name where it is with `secrets:` instead (vault or k8s)",
            spec.name
        );
    }
}

fn report_push(name: &str, before: Option<&str>, after: &str) {
    let short = |h: &str| h.chars().take(12).collect::<String>();
    match before {
        Some(b) if b == after => println!("{name}: unchanged"),
        Some(b) => println!("{name}: pushed version {} (was {})", short(after), short(b)),
        None => println!("{name}: pushed version {} (new DAG)", short(after)),
    }
}

#[cfg(feature = "remote")]
async fn push_to_api(
    url: &str,
    token: Option<&str>,
    files: Vec<(PathBuf, sewers::DagSpec)>,
) -> anyhow::Result<()> {
    #[derive(serde::Deserialize)]
    struct Pushed {
        changed: bool,
        dag: PushedDag,
    }
    #[derive(serde::Deserialize)]
    struct PushedDag {
        dag_hash: String,
    }
    #[derive(serde::Deserialize)]
    struct Problem {
        detail: String,
    }
    let client = reqwest::Client::new();
    let base = url.trim_end_matches('/');
    // Producers before the DAGs scheduled on what they write.
    let order = {
        let specs: Vec<&sewers::DagSpec> = files.iter().map(|(_, s)| s).collect();
        sewers::registration_order(&specs)
    };
    let mut files: Vec<Option<(PathBuf, sewers::DagSpec)>> = files.into_iter().map(Some).collect();
    for (path, spec) in order.into_iter().filter_map(|i| files[i].take()) {
        let mut req = client
            .put(format!("{base}/api/v1/dags/{}", spec.name))
            .json(&spec);
        if let Some(token) = token {
            req = req.bearer_auth(token);
        }
        let res = req
            .send()
            .await
            .with_context(|| format!("cannot reach the API at {base}"))?;
        let status = res.status();
        if !status.is_success() {
            let detail = res
                .json::<Problem>()
                .await
                .map(|p| p.detail)
                .unwrap_or_default();
            anyhow::bail!("{}: the API answered {status}: {detail}", path.display());
        }
        let pushed: Pushed = res.json().await.context("unexpected answer from the API")?;
        let hash: String = pushed.dag.dag_hash.chars().take(12).collect();
        if !pushed.changed {
            println!("{}: unchanged", spec.name);
        } else if status == reqwest::StatusCode::CREATED {
            println!("{}: pushed version {hash} (new DAG)", spec.name);
        } else {
            println!("{}: pushed version {hash}", spec.name);
        }
    }
    Ok(())
}

#[cfg(not(feature = "remote"))]
async fn push_to_api(
    _: &str,
    _: Option<&str>,
    _: Vec<(PathBuf, sewers::DagSpec)>,
) -> anyhow::Result<()> {
    anyhow::bail!("this sewers was built without the `remote` feature (needed for --api)")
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

/// Parses a duration like `90`, `30s`, `10m`, `2h` or `1d` into seconds.
fn parse_secs(s: &str) -> Result<u64, String> {
    let (digits, unit) = s.split_at(s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len()));
    let n: u64 = digits
        .parse()
        .map_err(|_| format!("`{s}` is not a duration like 30s, 10m or 2h"))?;
    let scale = match unit {
        "" | "s" => 1,
        "m" => 60,
        "h" => 3600,
        "d" => 86400,
        _ => return Err(format!("`{s}` is not a duration like 30s, 10m or 2h")),
    };
    n.checked_mul(scale)
        .ok_or_else(|| format!("`{s}` is too long"))
}

/// Parses `FAILURES/WINDOW`, e.g. `5/10m`.
fn parse_breaker(s: &str) -> Result<(u32, u64), String> {
    let (failures, window) = s
        .split_once('/')
        .ok_or_else(|| format!("`{s}` is not FAILURES/WINDOW, like 5/10m"))?;
    let failures: u32 = failures
        .parse()
        .map_err(|_| format!("`{failures}` is not a number of failures"))?;
    if failures == 0 {
        return Err("a breaker needs at least 1 failure to trip".into());
    }
    let window = parse_secs(window)?;
    if window == 0 {
        return Err("a breaker's window can't be empty".into());
    }
    Ok((failures, window))
}

/// Seconds in the largest unit that divides them: `600` is `10m`.
fn show_secs(secs: u64) -> String {
    match secs {
        0 => "0s".into(),
        s if s % 86400 == 0 => format!("{}d", s / 86400),
        s if s % 3600 == 0 => format!("{}h", s / 3600),
        s if s % 60 == 0 => format!("{}m", s / 60),
        s => format!("{s}s"),
    }
}

fn show_breaker(state: &sewers::BreakerState) -> String {
    match state {
        sewers::BreakerState::Closed => "closed".into(),
        sewers::BreakerState::Open { until, .. } => {
            format!("open until {}", until.format("%Y-%m-%d %H:%M:%S UTC"))
        }
        sewers::BreakerState::HalfOpen {
            probe_run,
            probe_task,
            deadline,
            ..
        } => format!(
            "probing with {probe_task} of {probe_run} (until {})",
            deadline.format("%Y-%m-%d %H:%M:%S UTC")
        ),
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
