//! Sandboxed WebAssembly tasks on wasmtime.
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

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Context as _;
use sha2::{Digest, Sha256};
use wasmtime::{
    Cache, CacheConfig, Config, Engine, InstancePre, Linker, Module, Store, StoreLimits,
    StoreLimitsBuilder, Trap,
};
use wasmtime_wasi::cli::OutputFile;
use wasmtime_wasi::p1::{self, WasiP1Ctx};
use wasmtime_wasi::{DirPerms, FilePerms, I32Exit, WasiCtxBuilder};

use super::{TaskContext, TaskOutcome};
use crate::dag::WasmSpec;

/// Granularity of wall-clock timeouts for Wasm tasks.
const EPOCH_TICK: Duration = Duration::from_millis(10);
/// Effectively "no deadline" without risking overflow inside wasmtime.
const NO_DEADLINE: u64 = u64::MAX / 2;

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
}

pub struct WasmRunner {
    shared: Arc<Shared>,
    ticker_stop: Arc<AtomicBool>,
}

impl WasmRunner {
    pub fn new() -> anyhow::Result<Self> {
        Self::with_cache_dir(None)
    }

    /// Like [`WasmRunner::new`], persisting compiled code under `dir` so a
    /// restarted scheduler doesn't recompile unchanged modules.
    pub fn with_cache_dir(dir: Option<&Path>) -> anyhow::Result<Self> {
        let shared = Arc::new(Shared {
            plain: Slot::new(false, dir)?,
            metered: Slot::new(true, dir)?,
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
        }
    }

    pub async fn run(&self, spec: &WasmSpec, ctx: &TaskContext) -> TaskOutcome {
        let shared = self.shared.clone();
        let spec = spec.clone();
        let ctx = ctx.clone();
        // Compilation and guest execution are CPU-bound and synchronous; keep
        // them off the async worker threads.
        let result = tokio::task::spawn_blocking(move || {
            let slot = if spec.fuel.is_some() {
                &shared.metered
            } else {
                &shared.plain
            };
            let pre = slot.prepare(&spec.module)?;
            execute(&slot.engine, &pre, &spec, &ctx)
        })
        .await;
        match result {
            Ok(Ok(outcome)) => outcome,
            Ok(Err(e)) => TaskOutcome::Failed(format!("{e:#}")),
            Err(join) => TaskOutcome::Failed(format!("wasm task panicked: {join}")),
        }
    }
}

impl Drop for WasmRunner {
    fn drop(&mut self) {
        self.ticker_stop.store(true, Ordering::Relaxed);
    }
}

fn execute(
    engine: &Engine,
    pre: &InstancePre<GuestState>,
    spec: &WasmSpec,
    ctx: &TaskContext,
) -> anyhow::Result<TaskOutcome> {
    let log = OutputFile::new(ctx.open_log().context("cannot open log file")?);

    let program = spec
        .module
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| ctx.task_id.clone());
    let mut wasi = WasiCtxBuilder::new();
    wasi.arg(program)
        .args(&spec.args)
        .envs(&spec.env.iter().collect::<Vec<_>>())
        .envs(&ctx.env())
        .stdout(log.clone())
        .stderr(log);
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
    store.set_epoch_deadline(match ctx.timeout {
        Some(t) => (t.as_millis() / EPOCH_TICK.as_millis()).max(1) as u64,
        None => NO_DEADLINE,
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
            code => TaskOutcome::Failed(format!("wasm module exited with code {code}")),
        });
    }
    let reason = match err.downcast_ref::<Trap>() {
        Some(Trap::OutOfFuel) => format!("fuel exhausted (budget {})", spec.fuel.unwrap_or(0)),
        Some(Trap::Interrupt) => format!(
            "timed out after {}s",
            ctx.timeout.unwrap_or_default().as_secs_f64()
        ),
        _ => format!("wasm trap: {:#}", anyhow::Error::from(err)),
    };
    Ok(TaskOutcome::Failed(reason))
}

#[cfg(test)]
mod tests {
    use super::*;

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

        fn spec(&self, name: &str, wat: &str) -> WasmSpec {
            let module = self.dir.path().join(format!("{name}.wat"));
            std::fs::write(&module, wat).unwrap();
            WasmSpec {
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
                run_id: "r".into(),
                task_id: "t".into(),
                try_number: 1,
                timeout,
                log_path: self.dir.path().join("logs/t.log"),
            }
        }
    }

    #[tokio::test]
    async fn runs_wasi_module_and_captures_stdout() {
        let f = Fixture::new();
        let ctx = f.ctx(None);
        assert_eq!(
            f.runner.run(&f.spec("hello", HELLO), &ctx).await,
            TaskOutcome::Success
        );
        let log = std::fs::read_to_string(&ctx.log_path).unwrap();
        assert_eq!(log, "hello from wasm\n");
        // Second run reuses the compiled module.
        assert_eq!(
            f.runner.run(&f.spec("hello", HELLO), &ctx).await,
            TaskOutcome::Success
        );
        assert_eq!(f.runner.stats().compiled_plain, 1);
    }

    #[tokio::test]
    async fn maps_exit_codes() {
        let f = Fixture::new();
        let out = f.runner.run(&f.spec("exit", EXIT_3), &f.ctx(None)).await;
        assert!(
            matches!(out, TaskOutcome::Failed(ref m) if m.contains("code 3")),
            "{out:?}"
        );
    }

    #[tokio::test]
    async fn fuel_stops_infinite_loop() {
        let f = Fixture::new();
        let mut spec = f.spec("spin", SPIN);
        spec.fuel = Some(100_000);
        let out = f.runner.run(&spec, &f.ctx(None)).await;
        assert!(
            matches!(out, TaskOutcome::Failed(ref m) if m.contains("fuel")),
            "{out:?}"
        );
    }

    #[tokio::test]
    async fn epoch_deadline_stops_infinite_loop() {
        let f = Fixture::new();
        let start = std::time::Instant::now();
        let out = f
            .runner
            .run(
                &f.spec("spin", SPIN),
                &f.ctx(Some(Duration::from_millis(200))),
            )
            .await;
        assert!(
            matches!(out, TaskOutcome::Failed(ref m) if m.contains("timed out")),
            "{out:?}"
        );
        assert!(start.elapsed() < Duration::from_secs(5));
    }

    #[tokio::test]
    async fn memory_limit_is_enforced() {
        let f = Fixture::new();
        let mut spec = f.spec("grow", GROW);
        assert_eq!(
            f.runner.run(&spec, &f.ctx(None)).await,
            TaskOutcome::Success
        );
        spec.max_memory_mb = Some(1);
        let out = f.runner.run(&spec, &f.ctx(None)).await;
        assert!(
            matches!(out, TaskOutcome::Failed(ref m) if m.contains("code 7")),
            "{out:?}"
        );
    }

    #[tokio::test]
    async fn reports_missing_module() {
        let f = Fixture::new();
        let mut spec = f.spec("x", HELLO);
        spec.module = f.dir.path().join("missing.wasm");
        let out = f.runner.run(&spec, &f.ctx(None)).await;
        assert!(
            matches!(out, TaskOutcome::Failed(ref m) if m.contains("missing.wasm")),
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
            f.runner.run(&f.spec("m", &echo("one")), &ctx).await,
            TaskOutcome::Success
        );
        assert_eq!(std::fs::read_to_string(&ctx.log_path).unwrap(), "one\n");
        // Same path, new contents (e.g. redeployed while `serve` runs).
        assert_eq!(
            f.runner.run(&f.spec("m", &echo("two")), &ctx).await,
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
                f.runner.run(&spec, &f.ctx(None)).await,
                TaskOutcome::Success
            );
        }
        assert_eq!(
            f.runner.stats(),
            WasmStats {
                compiled_plain: 1,
                compiled_metered: 0,
                links: 1
            }
        );
    }

    #[tokio::test]
    async fn only_fuel_limited_tasks_use_the_metered_engine() {
        let f = Fixture::new();
        let mut spec = f.spec("hello", HELLO);
        assert_eq!(
            f.runner.run(&spec, &f.ctx(None)).await,
            TaskOutcome::Success
        );
        spec.fuel = Some(1_000_000);
        assert_eq!(
            f.runner.run(&spec, &f.ctx(None)).await,
            TaskOutcome::Success
        );
        let stats = f.runner.stats();
        assert_eq!((stats.compiled_plain, stats.compiled_metered), (1, 1));
    }

    #[tokio::test]
    async fn caches_compiled_code_on_disk() {
        let f = Fixture::new();
        let cache = tempfile::tempdir().unwrap();
        let runner = WasmRunner::with_cache_dir(Some(cache.path())).unwrap();
        assert_eq!(
            runner.run(&f.spec("hello", HELLO), &f.ctx(None)).await,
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
