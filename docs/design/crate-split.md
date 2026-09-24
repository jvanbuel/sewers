# Proposal: split `sewers` into a workspace of crates

Status: **implemented**. See [As implemented](#as-implemented) for where the
result differs from the proposal. Numbers and file references in the
"Why split" section are from commit `d651747`, before the split.

## Why split

Today `sewers` is one crate (~4k lines) with a lib and a bin. That was right
while the shape was still moving, but the boundaries are now clear, and
keeping them in one crate has concrete costs:

1. **The model knows every runner.** `dag.rs` defines `RunnerSpec` as a
   closed enum containing `ProcessSpec`, `WasmSpec` and `Preopen`, and
   `resolve_paths` knows which fields of each runner are paths. Adding a
   runner (Docker, HTTP, …) means editing the DAG model.
2. **The scheduler is welded to its backends.** `scheduler.rs` takes the
   concrete redb `Store` and the concrete `Runners` enum. A Postgres store
   (needed for more than one scheduler process) or a new runner means
   editing the run loop.
3. **Feature flags leak.** `runner/mod.rs` switches on `cfg(feature =
   "wasm")`, and so does every crate that builds `Runners`. wasmtime is by
   far the heaviest dependency and every change recompiles against it.
4. **Domain types live in the storage backend.** `RunRecord`,
   `TaskInstance` and `dag_hash` sit in `store.rs` next to redb tables, and
   `Store::transition` exists only for tests.
5. **Library APIs return `anyhow`.** `Scheduler::create_run`,
   `Runners::new` and `Daemon::run` return `anyhow::Result`, which is fine
   for a binary but not for a library others build on.

## Proposed crates

```
                      ┌──────────────┐
                      │ sewers-core  │  model, rules, traits. No tokio, no IO.
                      └──────┬───────┘
      ┌──────────────┬───────┼─────────────┬───────────────────┐
      ▼              ▼       ▼             ▼                   ▼
┌───────────┐ ┌────────────┐ ┌──────────┐ ┌───────────────┐ ┌────────────────┐
│ store-redb│ │runner-     │ │runner-   │ │ sewers-       │ │ (future)       │
│           │ │process     │ │wasm      │ │ scheduler     │ │ store-postgres │
└─────┬─────┘ └─────┬──────┘ └────┬─────┘ └──────┬────────┘ └────────────────┘
      └─────────────┴─────────────┴──────────────┤
                                                 ▼
                                   ┌──────────────────────────┐
                                   │ sewers (facade + CLI bin) │
                                   └──────────────────────────┘
```

The rule that makes this worth doing: **`sewers-scheduler` depends only on
`sewers-core`**. It never sees redb, wasmtime, libc or clap. Backends and
runners depend on `core`, never on each other or on the scheduler.

| Crate | Contents (from today's files) | Key deps |
|---|---|---|
| `sewers-core` | `state.rs`, `trigger.rs`, the model half of `dag.rs` (`DagSpec`, `TaskSpec`, `Dag`, validation, cron), domain types from `store.rs` (`RunRecord`, `TaskInstance`, `dag_hash`), the `MetadataStore` and `TaskRunner` traits, `TaskContext`/`TaskOutcome`, the built-in `empty` runner | serde, petgraph, croner, chrono, sha2, thiserror; `serde_yaml_ng` behind a default `yaml` feature |
| `sewers-store-redb` | redb half of `store.rs` | core, redb, tokio (`spawn_blocking` only) |
| `sewers-runner-process` | `runner/process.rs` + `ProcessSpec` | core, tokio (process), libc |
| `sewers-runner-wasm` | `runner/wasm.rs` + `WasmSpec`, `Preopen` | core, tokio (`spawn_blocking`), wasmtime, wasmtime-wasi |
| `sewers-scheduler` | `scheduler.rs`, `daemon.rs` | core, tokio |
| `sewers` | facade re-exports (features `redb`, `process`, `wasm`, all default) + the `sewers` CLI (`main.rs`) | everything above, clap, tracing-subscriber, anyhow |

Keeping the name `sewers` for the facade means `cargo install sewers` and
`use sewers::…` keep working.

Not split out: YAML parsing (small, and a feature on core is enough), and
the daemon (it is the scheduler's other entry point and shares its
internals).

## API sketch

### `sewers-core`

```rust
// Unchanged, just moved: TaskState, RunState, TriggerRule, Readiness,
// UpstreamCounts, DagSpec, TaskDefaults, Dag, DagError, RunRecord,
// TaskInstance, dag_hash.

/// A task's `run:` block. The core no longer knows runner-specific fields:
/// `kind` selects a runner, `config` is that runner's own schema.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RunSpec {
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(flatten)]
    pub config: RunConfig,
}
/// A runner's own settings, deserialised by that runner into its typed config.
pub type RunConfig = serde_json::Map<String, serde_json::Value>;

pub struct TaskContext { pub run_id: String, pub task_id: String,
                         pub try_number: u32, pub timeout: Option<Duration>,
                         pub log_path: PathBuf }
pub enum TaskOutcome { Success, Failed(String) }

/// Implemented by each runner crate.
pub trait TaskRunner: Send + Sync + 'static {
    /// The `type:` value this runner handles, e.g. "process", "wasm".
    fn kind(&self) -> &'static str;
    /// Validates and normalises a task's config when a DAG is loaded
    /// (e.g. resolving relative paths against the DAG file's directory).
    /// Errors surface as `DagError::InvalidRunConfig { task, reason }`.
    fn prepare(&self, config: &mut RunConfig, base_dir: &Path) -> Result<(), ConfigError>;
    fn run<'a>(&'a self, config: &'a RunConfig, ctx: &'a TaskContext)
        -> Pin<Box<dyn Future<Output = TaskOutcome> + Send + 'a>>;
}

/// `type:` → runner. `empty` is always registered.
pub struct RunnerRegistry { /* HashMap<&'static str, Arc<dyn TaskRunner>> */ }
impl RunnerRegistry {
    pub fn new() -> Self;
    pub fn register(&mut self, runner: impl TaskRunner) -> &mut Self;
    pub fn get(&self, kind: &str) -> Option<&Arc<dyn TaskRunner>>;
}

impl Dag {
    /// Parses and validates, asking the registry to check every task's
    /// runner config. Unknown `type:` values are rejected here, not at run time.
    pub fn from_yaml_str(text: &str, base_dir: &Path, runners: &RunnerRegistry)
        -> Result<Self, DagError>;
    pub fn from_spec(spec: DagSpec, runners: &RunnerRegistry) -> Result<Self, DagError>;
    // ...plus today's accessors.
}

/// What the scheduler needs from durable storage. Async because a Postgres
/// backend is naturally async; the redb backend wraps `spawn_blocking`.
pub trait MetadataStore: Clone + Send + Sync + 'static {
    fn create_run(&self, run_id: &str, dag: &DagSpec)
        -> impl Future<Output = Result<RunRecord, StoreError>> + Send;
    fn get_run(&self, run_id: &str)
        -> impl Future<Output = Result<Option<RunRecord>, StoreError>> + Send;
    fn list_runs(&self) -> impl Future<Output = Result<Vec<RunRecord>, StoreError>> + Send;
    fn active_runs(&self) -> impl Future<Output = Result<Vec<RunRecord>, StoreError>> + Send;
    fn dag_snapshot(&self, hash: &str)
        -> impl Future<Output = Result<Option<DagSpec>, StoreError>> + Send;
    fn task_instances(&self, run_id: &str)
        -> impl Future<Output = Result<BTreeMap<String, TaskInstance>, StoreError>> + Send;
    /// All-or-nothing; each write names the state it expects to replace.
    fn commit_batch(&self, run_id: &str, writes: Vec<(TaskState, TaskInstance)>)
        -> impl Future<Output = Result<(), StoreError>> + Send;
    fn set_run_state(&self, run_id: &str, state: RunState)
        -> impl Future<Output = Result<RunRecord, StoreError>> + Send;
}

#[non_exhaustive]
pub enum StoreError {
    UnknownRun(String), DuplicateRun(String),
    UnknownTask { run: String, task: String },
    Conflict { run: String, task: String, expected: TaskState, actual: TaskState },
    Corrupt(String),
    /// Backend-specific failure (I/O, connection, …).
    Backend(Box<dyn std::error::Error + Send + Sync>),
}

/// In-memory store for tests and embedding; behind a `testing` feature.
#[cfg(feature = "testing")] pub struct MemoryStore;
/// Shared conformance tests every `MetadataStore` impl runs.
#[cfg(feature = "testing")] pub mod store_conformance;
```

### Backends and runners

```rust
// sewers-store-redb
pub struct RedbStore;                          // impl MetadataStore
impl RedbStore { pub fn open(path: impl AsRef<Path>) -> Result<Self, StoreError>; }

// sewers-runner-process
pub struct ProcessRunner;                      // impl TaskRunner, kind() == "process"
pub struct ProcessConfig { pub command: Vec<String>, pub env: BTreeMap<String, String>,
                           pub cwd: Option<PathBuf> }

// sewers-runner-wasm
pub struct WasmRunner;                         // impl TaskRunner, kind() == "wasm"
impl WasmRunner { pub fn new(opts: WasmOptions) -> Result<Self, WasmError>; pub fn stats(&self) -> WasmStats; }
pub struct WasmOptions { pub cache_dir: Option<PathBuf> }
pub struct WasmConfig { /* module, args, env, fuel, max_memory_mb, preopens */ }
```

### `sewers-scheduler`

```rust
pub struct Scheduler<S: MetadataStore> { /* store, Arc<RunnerRegistry>, logs_dir */ }
impl<S: MetadataStore> Scheduler<S> {
    pub fn new(store: S, runners: Arc<RunnerRegistry>, logs_dir: impl Into<PathBuf>) -> Self;
    pub fn store(&self) -> &S;
    pub async fn create_run(&self, dag: &Dag) -> Result<String, SchedulerError>;
    pub async fn drive(&self, run_id: &str) -> Result<RunState, SchedulerError>;
    pub async fn drive_with_stats(&self, run_id: &str) -> Result<RunReport, SchedulerError>;
    pub async fn trigger(&self, dag: &Dag) -> Result<(String, RunState), SchedulerError>;
}
pub struct RunReport { pub state: RunState, pub stats: RunStats }
pub struct RunStats  { pub tasks_examined: u64, pub commits: u64 }

pub struct Daemon<S: MetadataStore>;
impl<S: MetadataStore> Daemon<S> {
    pub fn new(sched: Scheduler<S>, dags: Vec<Dag>) -> Result<Self, SchedulerError>;
    pub async fn run(self, shutdown: impl Future<Output = ()>) -> Result<(), SchedulerError>;
}

#[non_exhaustive]
pub enum SchedulerError {
    Store(StoreError), Dag(DagError), UnknownRun(String),
    UnknownRunner { task: String, kind: String },
    IllegalTransition { .. }, Stalled(String),
}
```

### Facade and CLI (`sewers`)

```rust
pub use sewers_core::*;
pub use sewers_scheduler::{Daemon, RunReport, RunStats, Scheduler};
#[cfg(feature = "redb")]    pub use sewers_store_redb::RedbStore;
#[cfg(feature = "process")] pub use sewers_runner_process::ProcessRunner;
#[cfg(feature = "wasm")]    pub use sewers_runner_wasm::{WasmOptions, WasmRunner};

/// Registry with every runner compiled in: the one place feature flags are read.
pub fn default_runners(opts: DefaultRunnerOptions) -> Result<RunnerRegistry, …>;
```

## Design choices

| Question | Recommendation | Why | Cost |
|---|---|---|---|
| Closed `RunnerSpec` enum vs open `RunSpec { kind, config }` | **Open** | Runners become plugins; the model no longer changes per runner | Exhaustiveness moves from compile time to DAG load time (`Dag::from_*` rejects unknown kinds). Config is re-deserialised per attempt (microseconds). |
| Store: generic `S: MetadataStore` vs `Arc<dyn …>` | **Generic** | Native `async fn` in traits isn't object-safe; generics avoid boxing on the hot path | `Scheduler<S>` in signatures. A `DynStore` adapter can be added if runtime selection is ever needed. |
| Runners: generic vs `dyn` | **`dyn TaskRunner`** in a registry | Picked per task at run time; one boxed future per attempt is negligible | Manual `Pin<Box<dyn Future>>` in the trait. |
| Where `TaskRunner` lives | **`sewers-core`** | Core is light (no tokio), so runner authors depend on just one small crate | A separate `sewers-runner-api` crate only pays off if core grows heavy. |
| Errors | `thiserror` enums in libraries, `anyhow` only in the CLI | Callers can match on failures | Some mapping boilerplate. |
| Versioning | All crates in lockstep with `version.workspace = true` | One project, one changelog | Crates get version bumps with no code changes. |

## Tests after the split

- Unit tests move with their code.
- `sewers-core` (feature `testing`) exports `MemoryStore` and a
  `store_conformance` suite. `sewers-store-redb` (and later Postgres) runs
  the suite, so every backend is checked against the same contract:
  all-or-nothing batches, conflict detection, the active-run index,
  snapshot dedup.
- `sewers-scheduler` tests use `MemoryStore` and a scripted in-test
  `FakeRunner` (fixed outcomes, controllable timing) instead of real
  processes. That makes the run-loop tests fast and deterministic. The
  linear-scaling tests stay here.
- Real-process, Wasm and CLI end-to-end tests (today's `tests/cli.rs`,
  the process/Wasm parts of `tests/scheduler.rs`, `tests/daemon.rs`) move
  to the `sewers` crate.
- A CI check asserts the layering holds: `cargo tree -p sewers-scheduler`
  must not contain `redb`, `wasmtime` or `libc`; `cargo tree -p sewers-core`
  must not contain `tokio`.

## Migration plan

Each step keeps `main` green and follows `CLAUDE.md`: tests first, then
code. The first two steps are refactors inside the single crate, so the
risky API changes are separate from moving files.

1. **Introduce the traits in place.** Add `MetadataStore`, `TaskRunner`,
   `RunnerRegistry`, `MemoryStore` and the conformance suite, written
   first and passing for both the redb store and `MemoryStore`. Make
   `Scheduler` generic over `S` and switch it to the registry. Move
   process/Wasm specs out of `RunnerSpec` into their runners behind
   `RunSpec { kind, config }`. The external YAML format stays exactly the
   same; existing DAG-parsing tests prove it.
2. **Replace `anyhow` in library APIs** with `SchedulerError`,
   `StoreError::Backend` and the other typed errors. Tests assert on
   variants rather than strings.
3. **Convert to a workspace** (`crates/*`, `[workspace.dependencies]`,
   `[workspace.lints]`, `version.workspace`). Move files with `git mv` so
   history follows; public paths are kept by the facade's re-exports.
   Extract in dependency order: core → store-redb → runners → scheduler →
   facade/CLI. Run the full suite after each crate.
4. **Add the layering check to CI**, and update `CLAUDE.md` checks to
   `cargo clippy --workspace --all-targets` / `cargo test --workspace`
   plus `cargo test -p sewers --no-default-features`.
5. **Clean up**: move scheduler tests onto `MemoryStore` + `FakeRunner`,
   drop `Store::transition` (tests seed state through `commit_batch`), and
   check each crate's docs with `cargo doc --workspace --no-deps`.

Steps 1–2 carry the design risk and are worth a review before step 3. After
that the split is mechanical.

## What this enables

- A `sewers-store-postgres` crate without touching the scheduler (done:
  it passes the same conformance suite). Several schedulers on one
  database additionally need run leases; see the README.
- New runners (Docker, HTTP, Kubernetes job) as independent crates.
- Embedding the scheduler in another service with `MemoryStore` or its own
  store, without pulling in wasmtime.
- Faster incremental builds: editing the scheduler no longer recompiles
  against wasmtime.

## Decisions

1. Open `RunSpec { kind, config }`: **yes**.
2. `sewers` stays the facade + CLI crate name: **yes**.
3. Crates stay internal for now: **yes**, `publish = false` workspace-wide.

## As implemented

Where the result differs from the proposal above:

- **Migration order.** Instead of refactoring inside the single crate first,
  the repo became a one-member workspace, then each new crate was built next
  to the old code (depending only on `sewers-core`), and finally `sewers`
  switched to facade + CLI and its copies were deleted. That kept every
  commit green and let the compiler enforce each boundary as it appeared.
- **`Dag::from_spec` takes no registry.** It only validates structure, so
  stored snapshots and `status` don't need runners. Runner configs are
  validated by `Dag::from_yaml_*(…, &RunnerRegistry)` at load time, and
  `Scheduler::drive` calls `RunnerRegistry::check` before touching a run.
  A run whose runner type isn't compiled in fails with
  `SchedulerError::Dag(DagError::UnknownRunner { .. })` and is left untouched.
- **YAML is not a feature flag** on `sewers-core`; the dependency is small.
- **redb is not optional** in the `sewers` facade: the CLI always needs a
  store. The `process` and `wasm` runner features are, and
  `default_runners()` is the only code that reads them.
- **Errors.** `SchedulerError` has `SnapshotMissing` and folds unknown runner
  types into `Dag(DagError::UnknownRunner)`; it has no `DriverPanicked`,
  because the daemon now attributes a panicked driver to its run, frees the
  DAG for later ticks and keeps serving.
- **Layering check** is `scripts/check-layering.sh`, run in CI and listed in
  `CLAUDE.md`.

Found and fixed along the way, each test-first:

- A panicking runner killed its task without reporting, so the run waited
  forever. Each attempt now runs in its own task; a panic becomes a failed
  attempt (`sewers-scheduler`,
  `a_panicking_runner_fails_the_task_instead_of_hanging_the_run`).
- `commit_batch` on an unknown run reported `UnknownTask` with an empty task
  name; the conformance suite now requires `UnknownRun`.
