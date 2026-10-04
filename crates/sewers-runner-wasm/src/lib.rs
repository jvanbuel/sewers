//! `type: wasm`: sandboxed WebAssembly tasks on wasmtime.
//!
//! ```yaml
//! run:
//!   type: wasm
//!   module: transform.wasm     # .wasm or .wat, relative to the DAG file
//!   args: [--verbose]
//!   env: { STAGE: transform }
//!   fuel: 10000000             # optional instruction budget
//!   max_memory_mb: 64          # optional linear-memory cap
//!   preopens: [{ host: data, guest: /data, read_only: true }]
//! ```
//!
//! * Modules are compiled and linked (`InstancePre`) once per file contents
//!   and cached; each attempt only pays for instantiation (a fresh `Store`),
//!   which takes microseconds. Changing the file invalidates the cache entry.
//!   Compiled code can also be cached on disk across restarts.
//! * WASI capabilities are opt-in per task: only the declared args, env vars
//!   and preopened directories are visible. No network, no inherited env.
//! * CPU is bounded by fuel (deterministic instruction budget, on a separate
//!   metered engine so other tasks don't pay for the instrumentation) and
//!   wall-clock time by epoch interruption, so a runaway guest traps instead
//!   of pinning a thread forever. Memory is bounded through a `StoreLimits` resource limiter.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Context as _;
use serde::{Deserialize, Serialize};
use sewers_core::runner::{parse_config, resolve_path, to_config};
use sewers_core::{
    ConfigError, FailureKind, RunConfig, RunFuture, Scratch, TaskContext, TaskOutcome, TaskRunner,
};
use sha2::{Digest, Sha256};
use wasmtime::{
    Cache, CacheConfig, Config, Engine, InstancePre, Linker, Module, Store, StoreLimits,
    StoreLimitsBuilder, Trap, UpdateDeadline,
};
use wasmtime_wasi::cli::OutputFile;
use wasmtime_wasi::p1::{self, WasiP1Ctx};
use wasmtime_wasi::{DirPerms, FilePerms, I32Exit, WasiCtxBuilder};

/// Runs a WASI module in a sandbox, with bounded fuel and memory.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WasmConfig {
    /// Path to a `.wasm` binary or `.wat` text module.
    pub module: PathBuf,
    /// Command-line arguments for the guest.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub args: Vec<String>,
    /// Environment variables for the guest, next to the `SEWERS_*` ones.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    /// Instruction budget; the task traps once it is exhausted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fuel: Option<u64>,
    /// Maximum size of any linear memory, in MiB.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_memory_mb: Option<u64>,
    /// Host directories exposed to the guest. Nothing else is reachable.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub preopens: Vec<Preopen>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Preopen {
    /// A host directory, relative to the DAG file.
    pub host: PathBuf,
    /// Where the guest sees it.
    pub guest: String,
    #[serde(default)]
    pub read_only: bool,
}

#[derive(Debug, Clone, Default)]
pub struct WasmOptions {
    /// Persist compiled code here so restarts skip recompiling unchanged
    /// modules. Off when `None`.
    pub cache_dir: Option<PathBuf>,
}

/// The engine could not be set up (bad cache directory, thread spawn, ...).
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct WasmError(String);

impl From<anyhow::Error> for WasmError {
    fn from(e: anyhow::Error) -> Self {
        Self(format!("{e:#}"))
    }
}

/// Granularity of wall-clock timeouts for Wasm tasks.
const EPOCH_TICK: Duration = Duration::from_millis(10);

struct GuestState {
    wasi: WasiP1Ctx,
    limits: StoreLimits,
}

/// Counters describing the runner's caches; used by tests and diagnostics.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WasmStats {
    /// Modules compiled for the engine without fuel metering.
    pub compiled_plain: u64,
    /// Modules compiled for the fuel-metered engine.
    pub compiled_metered: u64,
    /// Modules linked against WASI (`InstancePre` created).
    pub links: u64,
    /// Guests executing right now.
    pub running: u64,
}

/// A module compiled and linked for one engine, tagged with the content hash
/// of the file it came from.
struct Prepared {
    hash: [u8; 32],
    pre: InstancePre<GuestState>,
}

/// One engine plus its linker and per-path module cache.
struct Slot {
    engine: Engine,
    linker: Linker<GuestState>,
    prepared: Mutex<HashMap<PathBuf, Prepared>>,
    compiled: AtomicU64,
}

impl Slot {
    fn new(fuel: bool, cache_dir: Option<&Path>) -> anyhow::Result<Self> {
        let mut config = Config::new();
        // Fuel instruments every loop and call, so only tasks that ask for
        // an instruction budget pay for it; epochs are cheap and always on.
        config.consume_fuel(fuel).epoch_interruption(true);
        if let Some(dir) = cache_dir {
            let dir = std::path::absolute(dir)?;
            std::fs::create_dir_all(&dir)?;
            let mut cache = CacheConfig::new();
            cache.with_directory(dir);
            config.cache(Some(Cache::new(cache)?));
        }
        let engine = Engine::new(&config)?;
        let mut linker = Linker::new(&engine);
        p1::add_to_linker_sync(&mut linker, |s: &mut GuestState| &mut s.wasi)?;
        Ok(Self {
            engine,
            linker,
            prepared: Mutex::new(HashMap::new()),
            compiled: AtomicU64::new(0),
        })
    }

    /// Returns the linked module for `path`, recompiling only when the
    /// file's contents changed since it was last prepared.
    fn prepare(&self, path: &Path) -> anyhow::Result<InstancePre<GuestState>> {
        let bytes =
            std::fs::read(path).with_context(|| format!("cannot read {}", path.display()))?;
        let hash: [u8; 32] = Sha256::digest(&bytes).into();
        if let Some(p) = self.prepared.lock().unwrap().get(path)
            && p.hash == hash
        {
            return Ok(p.pre.clone());
        }
        // Compile outside the lock; a racing duplicate compile is harmless.
        let module = Module::new(&self.engine, &bytes)
            .map_err(anyhow::Error::from)
            .with_context(|| format!("failed to compile {}", path.display()))?;
        let pre = self
            .linker
            .instantiate_pre(&module)
            .map_err(anyhow::Error::from)
            .with_context(|| format!("failed to link {}", path.display()))?;
        self.compiled.fetch_add(1, Ordering::Relaxed);
        self.prepared.lock().unwrap().insert(
            path.to_owned(),
            Prepared {
                hash,
                pre: pre.clone(),
            },
        );
        Ok(pre)
    }
}

struct Shared {
    plain: Slot,
    metered: Slot,
    running: AtomicU64,
}

/// Tells the guest of a run to stop when the run's future is dropped
/// (cancelled, cleared, lost lease, shutdown): the blocking thread it runs
/// on isn't stopped by that.
struct StopOnDrop(Arc<AtomicBool>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

pub struct WasmRunner {
    shared: Arc<Shared>,
    ticker_stop: Arc<AtomicBool>,
}

impl WasmRunner {
    pub fn new() -> Result<Self, WasmError> {
        Self::with_options(WasmOptions::default())
    }

    pub fn with_options(options: WasmOptions) -> Result<Self, WasmError> {
        Self::build(options.cache_dir.as_deref()).map_err(WasmError::from)
    }

    fn build(dir: Option<&Path>) -> anyhow::Result<Self> {
        let shared = Arc::new(Shared {
            plain: Slot::new(false, dir)?,
            metered: Slot::new(true, dir)?,
            running: AtomicU64::new(0),
        });

        // One background thread drives the epoch clock for every store.
        let ticker_stop = Arc::new(AtomicBool::new(false));
        {
            let engines = [shared.plain.engine.clone(), shared.metered.engine.clone()];
            let stop = ticker_stop.clone();
            std::thread::Builder::new()
                .name("sewers-wasm-epoch".into())
                .spawn(move || {
                    while !stop.load(Ordering::Relaxed) {
                        std::thread::sleep(EPOCH_TICK);
                        for engine in &engines {
                            engine.increment_epoch();
                        }
                    }
                })?;
        }
        Ok(Self {
            shared,
            ticker_stop,
        })
    }

    pub fn stats(&self) -> WasmStats {
        let plain = self.shared.plain.compiled.load(Ordering::Relaxed);
        let metered = self.shared.metered.compiled.load(Ordering::Relaxed);
        WasmStats {
            compiled_plain: plain,
            compiled_metered: metered,
            // Every compile is linked exactly once.
            links: plain + metered,
            running: self.shared.running.load(Ordering::Relaxed),
        }
    }

    async fn run_config(&self, spec: &WasmConfig, ctx: &TaskContext) -> TaskOutcome {
        let shared = self.shared.clone();
        let spec = spec.clone();
        let ctx = ctx.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let _stop_on_drop = StopOnDrop(stop.clone());
        // Compilation and guest execution are CPU-bound and synchronous; keep
        // them off the async worker threads.
        let result = tokio::task::spawn_blocking(move || {
            let slot = if spec.fuel.is_some() {
                &shared.metered
            } else {
                &shared.plain
            };
            let pre = slot.prepare(&spec.module)?;
            shared.running.fetch_add(1, Ordering::Relaxed);
            let outcome = execute(&slot.engine, &pre, &spec, &ctx, stop);
            shared.running.fetch_sub(1, Ordering::Relaxed);
            outcome
        })
        .await;
        match result {
            Ok(Ok(outcome)) => outcome,
            Ok(Err(e)) => TaskOutcome::failed(format!("{e:#}")),
            Err(join) => TaskOutcome::failed(format!("wasm task panicked: {join}")),
        }
    }
}

impl TaskRunner for WasmRunner {
    fn secret_kinds(&self) -> &[sewers_core::SecretKind] {
        &[sewers_core::SecretKind::Vault]
    }

    fn kind(&self) -> &str {
        "wasm"
    }

    fn config_schema(&self) -> Option<serde_json::Value> {
        Some(sewers_core::schema::config_schema_of::<WasmConfig>())
    }

    fn prepare(&self, config: &mut RunConfig, base_dir: &Path) -> Result<(), ConfigError> {
        let mut spec: WasmConfig = parse_config(config)?;
        resolve_path(&mut spec.module, base_dir);
        for pre in &mut spec.preopens {
            resolve_path(&mut pre.host, base_dir);
        }
        *config = to_config(&spec);
        Ok(())
    }

    fn run<'a>(&'a self, config: &'a RunConfig, ctx: &'a TaskContext) -> RunFuture<'a> {
        Box::pin(async move {
            match parse_config::<WasmConfig>(config) {
                Ok(spec) => self.run_config(&spec, ctx).await,
                Err(e) => TaskOutcome::failed(format!("invalid wasm config: {e}")),
            }
        })
    }
}

impl Drop for WasmRunner {
    fn drop(&mut self) {
        self.ticker_stop.store(true, Ordering::Relaxed);
    }
}

/// Where a guest sees its scratch directory (its first preopen, so file
/// descriptor 3).
const GUEST_SCRATCH: &str = "/sewers";

fn execute(
    engine: &Engine,
    pre: &InstancePre<GuestState>,
    spec: &WasmConfig,
    ctx: &TaskContext,
    stop: Arc<AtomicBool>,
) -> anyhow::Result<TaskOutcome> {
    let log = OutputFile::new(ctx.create_log_file().context("cannot open log file")?);
    // Read as the attempt itself, before the guest exists.
    let secrets = match sewers_vault::tasks::attempt_values(ctx) {
        Ok(values) => values,
        Err((kind, reason)) => return Ok(TaskOutcome::failed_as(kind, reason)),
    };
    // The attempt's own directory, the guest's first preopen; removed when
    // this returns, however the guest ended.
    let scratch = Scratch::create(ctx, Path::new(GUEST_SCRATCH)).with_context(|| {
        format!(
            "cannot create scratch directory {}",
            ctx.scratch_dir().display()
        )
    })?;

    let program = spec
        .module
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| ctx.task_id.clone());
    let mut wasi = WasiCtxBuilder::new();
    wasi.arg(program)
        .args(&spec.args)
        .envs(&ctx.identity_env(Path::new(GUEST_SCRATCH)))
        .envs(&spec.env.iter().collect::<Vec<_>>())
        .envs(&secrets.iter().collect::<Vec<_>>())
        .envs(&ctx.env())
        .env("TMPDIR", GUEST_SCRATCH)
        .env("SEWERS_CONTEXT", format!("{GUEST_SCRATCH}/context.json"))
        .stdout(log.clone())
        .stderr(log);
    wasi.preopened_dir(
        scratch.path(),
        GUEST_SCRATCH,
        DirPerms::all(),
        FilePerms::all(),
    )
    .map_err(anyhow::Error::from)
    .context("cannot preopen the scratch directory")?;
    for pre in &spec.preopens {
        let (dir_perms, file_perms) = if pre.read_only {
            (DirPerms::READ, FilePerms::READ)
        } else {
            (DirPerms::all(), FilePerms::all())
        };
        wasi.preopened_dir(&pre.host, &pre.guest, dir_perms, file_perms)
            .map_err(anyhow::Error::from)
            .with_context(|| format!("cannot preopen {}", pre.host.display()))?;
    }

    let mut limits = StoreLimitsBuilder::new().instances(1);
    if let Some(mb) = spec.max_memory_mb {
        limits = limits.memory_size(usize::try_from(mb.saturating_mul(1024 * 1024))?);
    }

    let mut store = Store::new(
        engine,
        GuestState {
            wasi: wasi.build_p1(),
            limits: limits.build(),
        },
    );
    store.limiter(|s| &mut s.limits);
    if let Some(fuel) = spec.fuel {
        store.set_fuel(fuel)?;
    }
    // Every epoch tick, the guest stops if its time is up or its run was
    // let go of.
    let deadline = ctx.timeout.map(|t| std::time::Instant::now() + t);
    store.set_epoch_deadline(1);
    store.epoch_deadline_callback(move |_| {
        let late = deadline.is_some_and(|d| std::time::Instant::now() >= d);
        if late || stop.load(Ordering::Relaxed) {
            return Err(Trap::Interrupt.into());
        }
        Ok(UpdateDeadline::Continue(1))
    });

    let instance = pre.instantiate(&mut store)?;
    let start = instance
        .get_typed_func::<(), ()>(&mut store, "_start")
        .map_err(anyhow::Error::from)
        .context("module does not export a WASI `_start` function")?;

    let Err(err): Result<(), wasmtime::Error> = start.call(&mut store, ()) else {
        return Ok(TaskOutcome::Success);
    };
    if let Some(exit) = err.downcast_ref::<I32Exit>() {
        return Ok(match exit.0 {
            0 => TaskOutcome::Success,
            code => TaskOutcome::failed_as(
                FailureKind::from_exit_code(code),
                format!("wasm module exited with code {code}"),
            ),
        });
    }
    let (kind, reason) = match err.downcast_ref::<Trap>() {
        Some(Trap::OutOfFuel) => (
            FailureKind::Task,
            format!("fuel exhausted (budget {})", spec.fuel.unwrap_or(0)),
        ),
        Some(Trap::Interrupt) => (
            FailureKind::Timeout,
            format!(
                "timed out after {}s",
                ctx.timeout.unwrap_or_default().as_secs_f64()
            ),
        ),
        _ => (
            FailureKind::Task,
            format!("wasm trap: {:#}", anyhow::Error::from(err)),
        ),
    };
    Ok(TaskOutcome::failed_as(kind, reason))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(yaml: &str) -> RunConfig {
        serde_yaml_ng::from_str(yaml).unwrap()
    }

    #[test]
    fn describes_its_settings() {
        let s = WasmRunner::new().unwrap().config_schema().unwrap();
        assert_eq!(s["required"], serde_json::json!(["module"]));
        assert_eq!(s["additionalProperties"], false);
        let preopen = &s["properties"]["preopens"]["items"];
        assert_eq!(preopen["required"], serde_json::json!(["host", "guest"]));
        assert!(!s.to_string().contains("$ref"), "{s}");
    }

    #[test]
    fn prepare_resolves_module_and_preopen_paths() {
        let runner = WasmRunner::new().unwrap();
        let mut c = cfg(
            "module: mods/m.wasm\npreopens: [{ host: data, guest: /data }, { host: /abs, guest: /x }]\n",
        );
        runner.prepare(&mut c, Path::new("/dags")).unwrap();
        let spec: WasmConfig = parse_config(&c).unwrap();
        assert_eq!(spec.module, Path::new("/dags/mods/m.wasm"));
        assert_eq!(spec.preopens[0].host, Path::new("/dags/data"));
        assert_eq!(spec.preopens[1].host, Path::new("/abs"));
    }

    #[test]
    fn prepare_rejects_bad_configs() {
        let runner = WasmRunner::new().unwrap();
        for (yaml, needle) in [
            ("fuel: 10\n", "module"),
            ("module: m.wasm\nfule: 10\n", "`fule`"),
            ("module: m.wasm\npreopens: [{ host: d }]\n", "guest"),
        ] {
            let err = runner.prepare(&mut cfg(yaml), Path::new("/")).unwrap_err();
            assert!(err.0.contains(needle), "{yaml:?}: {err}");
        }
    }

    const HELLO: &str = r#"(module
  (import "wasi_snapshot_preview1" "fd_write"
    (func $fd_write (param i32 i32 i32 i32) (result i32)))
  (memory (export "memory") 1)
  (data (i32.const 8) "hello from wasm\n")
  (func (export "_start")
    (i32.store (i32.const 0) (i32.const 8))
    (i32.store (i32.const 4) (i32.const 16))
    (drop (call $fd_write (i32.const 1) (i32.const 0) (i32.const 1) (i32.const 100)))))"#;

    const EXIT_3: &str = r#"(module
  (import "wasi_snapshot_preview1" "proc_exit" (func $exit (param i32)))
  (memory (export "memory") 1)
  (func (export "_start") (call $exit (i32.const 3))))"#;

    const SPIN: &str = r#"(module
  (memory (export "memory") 1)
  (func (export "_start") (loop $l (br $l))))"#;

    /// Tries to grow memory by 64 MiB; exits 7 if the host refuses.
    const GROW: &str = r#"(module
  (import "wasi_snapshot_preview1" "proc_exit" (func $exit (param i32)))
  (memory (export "memory") 1)
  (func (export "_start")
    (if (i32.eq (memory.grow (i32.const 1024)) (i32.const -1))
      (then (call $exit (i32.const 7))))))"#;

    struct Fixture {
        dir: tempfile::TempDir,
        runner: WasmRunner,
    }

    impl Fixture {
        fn new() -> Self {
            Self {
                dir: tempfile::tempdir().unwrap(),
                runner: WasmRunner::new().unwrap(),
            }
        }

        fn spec(&self, name: &str, wat: &str) -> WasmConfig {
            let module = self.dir.path().join(format!("{name}.wat"));
            std::fs::write(&module, wat).unwrap();
            WasmConfig {
                module,
                args: vec![],
                env: Default::default(),
                fuel: None,
                max_memory_mb: None,
                preopens: vec![],
            }
        }

        fn ctx(&self, timeout: Option<Duration>) -> TaskContext {
            TaskContext {
                // Unique per test, as attempts are: each gets its own
                // scratch directory, and tests run side by side.
                run_id: self
                    .dir
                    .path()
                    .file_name()
                    .unwrap()
                    .to_string_lossy()
                    .into_owned(),
                task_id: "t".into(),
                try_number: 1,
                started_at: chrono::Utc::now(),
                logical_time: chrono::Utc::now(),
                timeout,
                log_path: self.dir.path().join("logs/t.log"),
                partition: None,
                params: Default::default(),
                assets: Default::default(),
                identity: None,
                secrets: Default::default(),
            }
        }
    }

    #[tokio::test]
    async fn runs_wasi_module_and_captures_stdout() {
        let f = Fixture::new();
        let ctx = f.ctx(None);
        assert_eq!(
            f.runner.run_config(&f.spec("hello", HELLO), &ctx).await,
            TaskOutcome::Success
        );
        let log = std::fs::read_to_string(&ctx.log_path).unwrap();
        assert_eq!(log, "hello from wasm\n");
        // Second run reuses the compiled module.
        assert_eq!(
            f.runner.run_config(&f.spec("hello", HELLO), &ctx).await,
            TaskOutcome::Success
        );
        assert_eq!(f.runner.stats().compiled_plain, 1);
    }

    /// A module that prints its environment, NUL-separated.
    const ENV: &str = r#"(module
  (import "wasi_snapshot_preview1" "environ_sizes_get"
    (func $sizes (param i32 i32) (result i32)))
  (import "wasi_snapshot_preview1" "environ_get"
    (func $get (param i32 i32) (result i32)))
  (import "wasi_snapshot_preview1" "fd_write"
    (func $fd_write (param i32 i32 i32 i32) (result i32)))
  (memory (export "memory") 1)
  (func (export "_start")
    (drop (call $sizes (i32.const 0) (i32.const 4)))
    (drop (call $get (i32.const 1024) (i32.const 4096)))
    (i32.store (i32.const 8) (i32.const 4096))
    (i32.store (i32.const 12) (i32.load (i32.const 4)))
    (drop (call $fd_write (i32.const 1) (i32.const 8) (i32.const 1) (i32.const 16)))))"#;

    /// A module that creates `left` in its first preopened directory
    /// (exit 8 if it can't), then prints that directory's `context.json`
    /// (exit 9 if it can't open it).
    const CAT_CONTEXT: &str = r#"(module
  (import "wasi_snapshot_preview1" "path_open"
    (func $open (param i32 i32 i32 i32 i32 i64 i64 i32 i32) (result i32)))
  (import "wasi_snapshot_preview1" "fd_read"
    (func $read (param i32 i32 i32 i32) (result i32)))
  (import "wasi_snapshot_preview1" "fd_write"
    (func $fd_write (param i32 i32 i32 i32) (result i32)))
  (import "wasi_snapshot_preview1" "proc_exit" (func $exit (param i32)))
  (memory (export "memory") 1)
  (data (i32.const 100) "context.json")
  (data (i32.const 120) "left")
  (func (export "_start")
    (if (call $open (i32.const 3) (i32.const 0) (i32.const 120) (i32.const 4)
          (i32.const 1) (i64.const 64) (i64.const 0) (i32.const 0) (i32.const 204))
      (then (call $exit (i32.const 8))))
    (if (call $open (i32.const 3) (i32.const 0) (i32.const 100) (i32.const 12)
          (i32.const 0) (i64.const 2) (i64.const 0) (i32.const 0) (i32.const 200))
      (then (call $exit (i32.const 9))))
    (i32.store (i32.const 8) (i32.const 4096))
    (i32.store (i32.const 12) (i32.const 60000))
    (drop (call $read (i32.load (i32.const 200)) (i32.const 8) (i32.const 1) (i32.const 16)))
    (i32.store (i32.const 12) (i32.load (i32.const 16)))
    (drop (call $fd_write (i32.const 1) (i32.const 8) (i32.const 1) (i32.const 20)))))"#;

    #[tokio::test]
    async fn a_guest_gets_its_scratch_directory_and_context() {
        let f = Fixture::new();
        let ctx = f.ctx(None);
        let out = f.runner.run_config(&f.spec("env", ENV), &ctx).await;
        assert_eq!(out, TaskOutcome::Success);
        let log = std::fs::read_to_string(&ctx.log_path).unwrap();
        let env: BTreeMap<&str, &str> = log
            .split('\0')
            .filter_map(|kv| kv.split_once('='))
            .collect();
        assert_eq!(env.get("TMPDIR"), Some(&"/sewers"), "{env:?}");
        assert_eq!(env.get("SEWERS_CONTEXT"), Some(&"/sewers/context.json"));
        assert_eq!(env.get("SEWERS_TASK_ID"), Some(&"t"));
        assert_eq!(
            env.get("SEWERS_IDENTITY_TOKEN_FILE"),
            None,
            "no identity, no token"
        );

        // With an identity, its files are in the scratch directory.
        let mut with_identity = f.ctx(None);
        with_identity.identity = Some(sewers_core::identity::testing::credentials(
            "https://sewers.example.com",
        ));
        let out = f
            .runner
            .run_config(&f.spec("env", ENV), &with_identity)
            .await;
        assert_eq!(out, TaskOutcome::Success);
        let log = std::fs::read_to_string(&with_identity.log_path).unwrap();
        let env: BTreeMap<&str, &str> = log
            .split('\0')
            .filter_map(|kv| kv.split_once('='))
            .collect();
        assert_eq!(
            env.get("SEWERS_IDENTITY_TOKEN_FILE"),
            Some(&"/sewers/identity/token.jwt")
        );
        assert_eq!(
            env.get("AWS_WEB_IDENTITY_TOKEN_FILE"),
            Some(&"/sewers/identity/aws.jwt")
        );

        let out = f.runner.run_config(&f.spec("cat", CAT_CONTEXT), &ctx).await;
        assert_eq!(
            out,
            TaskOutcome::Success,
            "{}",
            std::fs::read_to_string(&ctx.log_path).unwrap()
        );
        let log = std::fs::read_to_string(&ctx.log_path).unwrap();
        let context: serde_json::Value = serde_json::from_str(&log).unwrap();
        let mut expected = ctx.context();
        expected["scratch_dir"] = "/sewers".into();
        assert_eq!(context, expected);
        assert!(!ctx.scratch_dir().exists(), "removed when the attempt ends");
    }

    #[tokio::test]
    async fn a_guest_gets_its_vault_secrets() {
        let fake = sewers_vault::testing::FakeVault::start();
        fake.role(
            "jwt",
            "sewers-orders",
            "dag:orders:task:load",
            "vault",
            &["secret/data/orders/"],
        );
        fake.kv2(
            "secret",
            "orders/db",
            serde_json::json!({ "password": "s3cret" }),
        );
        let f = Fixture::new();
        let mut ctx = f.ctx(None);
        ctx.identity = Some(sewers_core::identity::testing::credentials_with_vault(
            fake.address(),
        ));
        ctx.secrets = [(
            "DB_PASSWORD".to_owned(),
            sewers_core::SecretRef::vault("secret/data/orders/db#password"),
        )]
        .into();
        let out = f.runner.run_config(&f.spec("env", ENV), &ctx).await;
        assert_eq!(out, TaskOutcome::Success);
        let log = std::fs::read_to_string(&ctx.log_path).unwrap();
        let env: BTreeMap<&str, &str> = log
            .split('\0')
            .filter_map(|kv| kv.split_once('='))
            .collect();
        assert_eq!(env.get("DB_PASSWORD"), Some(&"s3cret"));

        // One it may not read fails the attempt before the guest starts.
        ctx.secrets = [(
            "X".to_owned(),
            sewers_core::SecretRef::vault("secret/data/billing/db#password"),
        )]
        .into();
        match f.runner.run_config(&f.spec("env", ENV), &ctx).await {
            TaskOutcome::Failed(failure) => {
                assert_eq!(failure.kind, sewers_core::FailureKind::User, "{failure:?}");
            }
            other => panic!("{other:?}"),
        }
    }

    #[tokio::test]
    async fn the_scratch_directory_comes_before_the_tasks_own_preopens() {
        let f = Fixture::new();
        let ctx = f.ctx(None);
        let mut spec = f.spec("cat", CAT_CONTEXT);
        let data = f.dir.path().join("data");
        std::fs::create_dir(&data).unwrap();
        spec.preopens.push(Preopen {
            host: data.clone(),
            guest: "/data".into(),
            read_only: true,
        });
        let out = f.runner.run_config(&spec, &ctx).await;
        assert_eq!(out, TaskOutcome::Success);
        assert!(
            !data.join("left").exists(),
            "wrote to the scratch directory"
        );
    }

    #[tokio::test]
    async fn maps_exit_codes() {
        let f = Fixture::new();
        let out = f
            .runner
            .run_config(&f.spec("exit", EXIT_3), &f.ctx(None))
            .await;
        assert!(
            matches!(out, TaskOutcome::Failed(ref f) if f.reason.contains("code 3") && f.kind == FailureKind::Unknown),
            "{out:?}"
        );
        // sysexits codes classify the failure.
        let unavailable = EXIT_3.replace("i32.const 3", "i32.const 69");
        let out = f
            .runner
            .run_config(&f.spec("exit69", &unavailable), &f.ctx(None))
            .await;
        assert!(
            matches!(out, TaskOutcome::Failed(ref f) if f.kind == FailureKind::External),
            "{out:?}"
        );
    }

    #[tokio::test]
    async fn fuel_stops_infinite_loop() {
        let f = Fixture::new();
        let mut spec = f.spec("spin", SPIN);
        spec.fuel = Some(100_000);
        let out = f.runner.run_config(&spec, &f.ctx(None)).await;
        assert!(
            matches!(out, TaskOutcome::Failed(ref f) if f.reason.contains("fuel")),
            "{out:?}"
        );
    }

    #[tokio::test]
    async fn epoch_deadline_stops_infinite_loop() {
        let f = Fixture::new();
        let start = std::time::Instant::now();
        let out = f
            .runner
            .run_config(
                &f.spec("spin", SPIN),
                &f.ctx(Some(Duration::from_millis(200))),
            )
            .await;
        assert!(
            matches!(out, TaskOutcome::Failed(ref f) if f.reason.contains("timed out") && f.kind == FailureKind::Timeout),
            "{out:?}"
        );
        assert!(start.elapsed() < Duration::from_secs(5));
    }

    #[tokio::test]
    async fn a_dropped_run_stops_its_guest() {
        let f = Fixture::new();
        // No timeout: only the scheduler letting go (cancel, clear, lost
        // lease, shutdown) can stop it.
        let spec = f.spec("spin", SPIN);
        let ctx = f.ctx(None);
        let run = f.runner.run_config(&spec, &ctx);
        assert!(
            tokio::time::timeout(Duration::from_millis(300), run)
                .await
                .is_err()
        );
        let started = std::time::Instant::now();
        while f.runner.stats().running > 0 {
            assert!(
                started.elapsed() < Duration::from_secs(3),
                "the guest kept running"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    #[tokio::test]
    async fn memory_limit_is_enforced() {
        let f = Fixture::new();
        let mut spec = f.spec("grow", GROW);
        assert_eq!(
            f.runner.run_config(&spec, &f.ctx(None)).await,
            TaskOutcome::Success
        );
        spec.max_memory_mb = Some(1);
        let out = f.runner.run_config(&spec, &f.ctx(None)).await;
        assert!(
            matches!(out, TaskOutcome::Failed(ref f) if f.reason.contains("code 7")),
            "{out:?}"
        );
    }

    #[tokio::test]
    async fn reports_missing_module() {
        let f = Fixture::new();
        let mut spec = f.spec("x", HELLO);
        spec.module = f.dir.path().join("missing.wasm");
        let out = f.runner.run_config(&spec, &f.ctx(None)).await;
        assert!(
            matches!(out, TaskOutcome::Failed(ref f) if f.reason.contains("missing.wasm")),
            "{out:?}"
        );
    }

    /// A module that prints `text` followed by a newline.
    fn echo(text: &str) -> String {
        format!(
            r#"(module
  (import "wasi_snapshot_preview1" "fd_write"
    (func $fd_write (param i32 i32 i32 i32) (result i32)))
  (memory (export "memory") 1)
  (data (i32.const 16) "{text}\0a")
  (func (export "_start")
    (i32.store (i32.const 0) (i32.const 16))
    (i32.store (i32.const 4) (i32.const {len}))
    (drop (call $fd_write (i32.const 1) (i32.const 0) (i32.const 1) (i32.const 8)))))"#,
            len = text.len() + 1
        )
    }

    #[tokio::test]
    async fn picks_up_changed_module_files() {
        let f = Fixture::new();
        let ctx = f.ctx(None);
        assert_eq!(
            f.runner.run_config(&f.spec("m", &echo("one")), &ctx).await,
            TaskOutcome::Success
        );
        assert_eq!(std::fs::read_to_string(&ctx.log_path).unwrap(), "one\n");
        // Same path, new contents (e.g. redeployed while `serve` runs).
        assert_eq!(
            f.runner.run_config(&f.spec("m", &echo("two")), &ctx).await,
            TaskOutcome::Success
        );
        assert_eq!(std::fs::read_to_string(&ctx.log_path).unwrap(), "two\n");
    }

    #[tokio::test]
    async fn compiles_and_links_each_module_once() {
        let f = Fixture::new();
        let spec = f.spec("hello", HELLO);
        for _ in 0..3 {
            assert_eq!(
                f.runner.run_config(&spec, &f.ctx(None)).await,
                TaskOutcome::Success
            );
        }
        assert_eq!(
            f.runner.stats(),
            WasmStats {
                compiled_plain: 1,
                compiled_metered: 0,
                links: 1,
                running: 0,
            }
        );
    }

    #[tokio::test]
    async fn only_fuel_limited_tasks_use_the_metered_engine() {
        let f = Fixture::new();
        let mut spec = f.spec("hello", HELLO);
        assert_eq!(
            f.runner.run_config(&spec, &f.ctx(None)).await,
            TaskOutcome::Success
        );
        spec.fuel = Some(1_000_000);
        assert_eq!(
            f.runner.run_config(&spec, &f.ctx(None)).await,
            TaskOutcome::Success
        );
        let stats = f.runner.stats();
        assert_eq!((stats.compiled_plain, stats.compiled_metered), (1, 1));
    }

    #[tokio::test]
    async fn caches_compiled_code_on_disk() {
        let f = Fixture::new();
        let cache = tempfile::tempdir().unwrap();
        let runner = WasmRunner::with_options(WasmOptions {
            cache_dir: Some(cache.path().to_owned()),
        })
        .unwrap();
        assert_eq!(
            runner
                .run_config(&f.spec("hello", HELLO), &f.ctx(None))
                .await,
            TaskOutcome::Success
        );
        fn files(dir: &Path) -> usize {
            std::fs::read_dir(dir)
                .unwrap()
                .map(|e| e.unwrap().path())
                .map(|p| if p.is_dir() { files(&p) } else { 1 })
                .sum()
        }
        assert!(
            files(cache.path()) > 0,
            "nothing written to the compile cache"
        );
    }
}
