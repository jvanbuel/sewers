# Proposal: REST API, partitioned assets and a web UI

Status: **phases 1–7 implemented** (see the "as implemented" sections at
the end); phase 8 proposed. Written against `main` at `3c94a0a`.

Decisions already taken:

| Question | Decision |
|---|---|
| Where does the API run? | **Standalone from day one**: `sewers api` can run on any host, next to or apart from the schedulers. `sewers serve --listen` also embeds it. |
| Partitioned assets? | **Yes, from the start**: runs, materializations and triggers are partition-aware in the first version. |
| UI authentication | **One static token**, from `SEWERS_API_TOKEN`. API clients send it as a Bearer header. The UI exchanges it once for an HttpOnly session cookie. |
| Process | This document first; then implementation phase by phase, test-first, on `main`. |

## 1. What a standalone API forces

The API process only talks to the store. It never drives runs, never sees
runners, and may run on a host without the DAG files or the task logs.
Today several things only exist inside the `serve` process:

| Today | Problem for a standalone API | Proposal |
|---|---|---|
| DAGs are YAML files passed to `serve` | The API can't list DAGs, or trigger one it has never seen | DAG registry in the store (§3.1) |
| `list_runs()` returns every run | Unusable as an API over years of history | Filtered, keyset-paginated queries (§3.2) |
| Daemons look for new runs once per lease TTL (30 s) | A run triggered via the API waits up to 30 s | Change feed with wake-up (§3.4) |
| Attempt logs are files under `--logs` on the scheduler host | The API host can't read them | Log shipping to object storage (§5) |
| Only the scheduler holding a run's lease writes it | API writes would bring back the A-B-A race the fences fixed | API mutations are store operations with their own preconditions, or commands applied by the lease holder (§3.6) |

**redb and standalone don't mix.** redb takes an exclusive file lock, so
only one process can open a `.redb` file. With redb, the API runs inside
`serve --listen`. `sewers api` requires Postgres, and refuses a redb path
with an error that explains this.

## 2. Crates

```
sewers-core ──────────────┬──────────────┬───────────────┬──────────────┐
  + assets, partitions    │              │               │              │
  + store v2, change feed │              │               │              │
  + LogStore trait        ▼              ▼               ▼              ▼
                    sewers-scheduler  store-redb    store-postgres   sewers-logs
                                                                   (local, object_store)
                                  sewers-api  (axum + utoipa; core only)
                                        │  └── web/ (SvelteKit, embedded with feature `ui`)
                                        ▼
                              sewers (facade + CLI: `api`, `serve --listen`, `backfill`, `asset`)
```

Layering rules added to `scripts/check-layering.sh`:

- `sewers-api` depends on `sewers-core` (and `sewers-logs` for reading
  logs) only: no scheduler, runners or store backends. The CLI picks the
  store, as it does for the scheduler.
- `sewers-core` still has no tokio, axum or utoipa.
- Nothing but `sewers-api` depends on axum or utoipa.

API response types (DTOs) live in `sewers-api` and derive `ToSchema`.
Core records don't, so the storage format can change without changing the
public API.

## 3. Store v2

Every addition below goes into `sewers_core::conformance`, so memory, redb
and Postgres get the same executable contract. `MetadataStore` gets large,
so it becomes an aggregate of supertraits, each with its own conformance
module: `RunStore`, `DagRegistry`, `AssetStore` and `ChangeFeed`. A blanket
impl keeps `S: MetadataStore` bounds working unchanged.

### 3.1 DAG registry

```rust
pub struct DagRecord {
    pub name: String,
    pub dag_hash: String,              // current snapshot
    pub paused: bool,
    pub max_active_runs: u32,
    pub registered_by: String,         // scheduler owner id
    pub registered_at: DateTime<Utc>,
    pub last_seen_at: DateTime<Utc>,   // refreshed by serving daemons
}

fn register_dag(&self, spec: &DagSpec, owner: &str) -> Result<DagRecord>; // upsert; keeps `paused`
fn get_dag(&self, name: &str) -> Result<Option<DagRecord>>;
fn list_dags(&self) -> Result<Vec<DagRecord>>;
fn set_dag_paused(&self, name: &str, paused: bool) -> Result<DagRecord>;
```

- `serve` registers every DAG it loads at startup, and refreshes
  `last_seen_at` every lease TTL. The UI flags DAGs no live daemon has seen
  for 2×TTL.
- If two daemons register different versions of a DAG, the last writer
  wins, with a warning in the logs. Runs always execute their own snapshot,
  so this only affects which version *new* runs get.
- **Pause**: no new scheduled, asset-triggered or backfill runs are created
  and queued runs are not started. Running runs continue. Pausing is state
  in the store, so it applies to every daemon at once.

### 3.2 Runs: queued state, partitions, triggers, queries

```rust
pub enum RunState { Queued, Running, Success, Failed }   // + Queued

pub struct RunRecord {
    // existing fields ...
    pub partition: Option<PartitionKey>,
    pub trigger: RunTrigger,          // Schedule | Manual { by } | Asset | Backfill { id }
    pub started_at: Option<DateTime<Utc>>,
}

pub struct NewRun<'a> {
    pub run_id: &'a str,
    pub dag: &'a DagSpec,
    pub logical_time: Option<DateTime<Utc>>,
    pub partition: Option<PartitionKey>,
    pub trigger: RunTrigger,
    pub inputs: Vec<ConsumedMaterialization>,   // §4.4
    pub state: RunState,                          // Queued, or Running for `sewers run`
}
fn create_run(&self, run: NewRun<'_>) -> Result<RunRecord>;

/// Atomically moves up to `max_active_runs - running` of `dag`'s oldest
/// queued runs to `running`, unless the DAG is paused. Returns them.
fn start_queued_runs(&self, dag: &str) -> Result<Vec<RunRecord>>;

fn query_runs(&self, q: RunQuery) -> Result<Page<RunRecord>>;
// RunQuery { dag, states, partition, since, until, cursor, limit }, newest first
fn task_instances_for(&self, run_ids: &[String]) -> Result<HashMap<String, BTreeMap<String, TaskInstance>>>;
```

- **Why a queued state.** The daemon enforces "one active run per DAG" by
  reading `active_runs()` and then creating a run. That's only race-free
  today because concurrent daemons compute the *same* run id for a tick.
  Backfills, asset triggers and API triggers create *different* ids, so two
  daemons could each start one. Instead, every run is created `queued` and
  `start_queued_runs` promotes runs under a lock on the DAG's registry row
  (Postgres `SELECT … FOR UPDATE`; redb and memory are single-writer). The
  one-active-run rule becomes `max_active_runs` (default 1), enforced by
  the store.
- `sewers run` keeps creating `running` runs directly: it's an explicit
  "run this now" and is exempt from `max_active_runs`, as today.
- `task_instances_for` lets the grid view read N runs in one query, instead
  of making one request per run.
- Postgres needs indexes on `(dag_name, created_at DESC, run_id)` and a
  partial index on `(dag_name) WHERE state IN ('queued', 'running')`.

### 3.3 Clearing, cancelling, marking

These are the operations the API and UI need beyond triggering. The state
machine gains explicit "operator" transitions, separate from
`can_transition_to`, which stays the driver's rules:

| Operation | Precondition (checked atomically) | Effect |
|---|---|---|
| `clear_tasks(run, tasks, downstream)` on a **terminal** run | run state terminal | tasks (and optionally their downstream) → `pending`, run → `queued`. **`try_number` is kept**, so the next attempt gets a higher number and `SEWERS_TRY_NUMBER` still only grows. |
| `mark_tasks(run, tasks, state)` on a terminal run | run terminal, target terminal | sets state, recomputes the run state |
| anything on a **running** run | — | queued as a command (§3.6) |

### 3.4 Change feed

One mechanism serves daemon wake-ups, SSE for the UI and asset triggers:
an append-only log of changes, written **in the same transaction** as the
change itself.

```rust
pub struct Change { pub seq: u64, pub at: DateTime<Utc>, pub kind: ChangeKind }
pub enum ChangeKind {
    RunCreated { run_id, dag }, RunState { run_id, dag, state },
    TaskState { run_id, task_id, state, try_number },
    Materialized { asset, partition, seq }, DagRegistered { name }, DagPaused { name, paused },
    Command { run_id },
}
fn changes_since(&self, after: u64, limit: usize) -> Result<Vec<Change>>;
/// Resolves when a change after `after` may exist, or at `timeout`.
fn wait_for_changes(&self, after: u64, timeout: Duration) -> impl Future<Output = ()>;
```

- **Consumers never miss a change.** A wake-up is only a hint; the feed
  itself is the truth. A consumer remembers the last `seq` it saw and asks
  for what came after it.
- **Postgres needs care.** Sequence values are allocated in the order
  transactions start, not the order they commit, so a reader can see 6
  before 5 commits and skip 5 forever. Each row records `pg_current_xact_id()`,
  and readers only return rows below the oldest transaction still running
  (`pg_snapshot_xmin(pg_current_snapshot())`). This is the standard
  transactional outbox technique; the conformance suite gets a test with
  interleaved transactions.
  `wait_for_changes` uses `LISTEN sewers_changes`, with the insert trigger
  calling `NOTIFY`.
- **redb and memory are single-writer**, so their order is trivially
  correct; `wait_for_changes` uses an in-process `Notify`. The core crate
  stays tokio-free: the trait returns a future, and the implementations
  bring their own primitives.
- **Retention**: `prune_changes(older_than)`, called by daemons. An SSE
  client that falls further behind than that gets a "reset" event and
  reloads.
- **The daemon** replaces its lease-TTL adoption poll with this feed: it
  wakes on `RunCreated` and `Command`, promotes queued runs, and re-scans
  for orphans on a slower timer (a dead scheduler writes no changes).

### 3.5 Assets

See §4 for semantics. Store surface:

```rust
fn register_assets(&self, defs: &[AssetDef], source: &AssetSource) -> Result<()>;
fn list_assets(&self) -> Result<Vec<AssetRecord>>;
fn asset(&self, key: &AssetKey) -> Result<Option<AssetRecord>>;
fn partition_status(&self, key: &AssetKey, range: PartitionRange) -> Result<Vec<PartitionStatus>>;
fn materializations(&self, q: MaterializationQuery) -> Result<Page<Materialization>>;
fn record_external_materialization(&self, key: &AssetKey, partition: Option<&PartitionKey>, meta: Json) -> Result<Materialization>;
```

A task's materializations are written by `commit_batch_fenced` itself: a
`TaskWrite` that moves a task to `success` carries the materializations it
produced. So a scheduler whose lease was taken (a stale fence) can't record
materializations, and a crash between commit and recording is impossible.

### 3.6 Commands for running runs

The API can't write to a run another scheduler is driving without
breaking fencing. Instead it appends a command:

```rust
pub enum Command { CancelRun, CancelTasks(Vec<String>), ClearTasks { tasks, downstream }, MarkTasks { tasks, state } }
fn push_command(&self, run_id: &str, cmd: Command, by: &str) -> Result<CommandId>;
fn take_commands(&self, run_id: &str, fence: &Fence) -> Result<Vec<(CommandId, Command)>>; // fenced
```

The driver holding the lease wakes on the `Command` change and applies
commands between passes, with fenced writes. For example, it cancels an
attempt through the `AbortHandle` it already holds. If a run has no live
driver, the command waits until whoever adopts the run applies it.
Commands against terminal runs are rejected; those use §3.3 instead.

## 4. Partitioned assets

### 4.1 Model

- An **asset** is a named piece of data, such as `lake/orders`. Keys match
  `[a-z0-9_.-]+(/[a-z0-9_.-]+)*`.
- A **partitions definition** splits an asset into independently
  materialized pieces:
  ```yaml
  partitions: { daily:  { start: 2026-01-01 } }                     # keys "2026-09-23"
  partitions: { hourly: { start: 2026-01-01T00 } }                  # keys "2026-09-23T14"
  partitions: { cron: "0 */6 * * *", start: 2026-01-01, format: "%Y-%m-%dT%H" }
  partitions: { static: [eu, us, apac] }
  ```
  Time partitions are windows `[start, end)` in UTC. Multi-dimensional
  partitions (time × region) are out of scope, but `PartitionKey` is an
  opaque string, so they can be added later without a migration.
- A **materialization** records that `(asset, partition)` was written by
  `(run, task, try)`, or by an external system, at `seq`.

### 4.2 YAML

Partitioning belongs to the DAG, and all of a DAG's outputs share it. One
run materializes one partition of each of its outputs. That's Dagster's
"one partitions definition per job" constraint, and it maps onto the
existing `logical_time`.

```yaml
name: orders_daily
partitions: { daily: { start: 2026-01-01 } }
schedule: partitions             # a run for each window, created when it closes
max_active_runs: 4               # backfills run 4 days in parallel
tasks:
  - id: extract
    run: { type: process, command: [./extract.sh] }
  - id: load
    depends_on: [extract]
    outputs: [lake/orders]       # materializes lake/orders[<partition>] on success
    run: { type: process, command: [./load.sh] }
```

```yaml
name: revenue_daily
partitions: { daily: { start: 2026-01-01 } }
schedule:
  assets: [lake/orders, lake/fx_rates]     # all inputs, same partition (identity)
tasks:
  - id: compute
    outputs: [marts/revenue]
    run: { type: process, command: [./revenue.sh] }
```

```yaml
# Assets written by systems outside sewers. A file with only `assets:` is
# loaded by `serve` like a DAG file.
assets:
  - key: lake/fx_rates
    partitions: { daily: { start: 2026-01-01 } }
    description: Pushed by the treasury export.
```

`schedule` becomes one of: a cron string (as today), `partitions`, or
`{ assets: [...], mapping?: identity | window }`. A DAG can't be both
cron-scheduled and asset-triggered.

### 4.3 What tasks see

For partitioned runs, `SEWERS_LOGICAL_TIME` is the window start, and three
variables are added:

| Variable | Example |
|---|---|
| `SEWERS_PARTITION` | `2026-09-23` or `eu` |
| `SEWERS_PARTITION_START` / `_END` | `2026-09-23T00:00:00Z` / `2026-09-24T00:00:00Z` (time partitions only) |

Tasks still run at least once, so being idempotent on the partition is
exactly the rule the README already gives for `SEWERS_LOGICAL_TIME`.

### 4.4 Asset-triggered runs

Triggering compares **state**, not an event queue:

- The run a consumer DAG created for partition `p` records which
  materialization `seq` of each input it consumed (`NewRun::inputs`).
- A consumer is **due** for `p` when every input has a materialization for
  `p` (identity mapping) or for every upstream partition inside `p`'s
  window (window mapping: hourly → daily). At least one of those must also
  be newer than what the consumer's latest run for `p` consumed.
- The run id is `<dag>__<p>__<short hash of the consumed seqs>`. Two
  daemons evaluating the same state compute the same id, and one gets
  `DuplicateRun`, the same mechanism scheduled ticks use today. No cursor
  table is needed.
- The daemon evaluates only consumers of assets named in `Materialized`
  changes, so a materialization costs work proportional to its consumers,
  not to the number of DAGs.
- Consequences: an upstream backfill of 30 days produces up to 30
  downstream runs, throttled by the consumer's `max_active_runs`. Five
  re-materializations of one partition while the consumer is paused
  produce **one** run after unpausing.
- Unpartitioned consumers (Airflow Datasets semantics) use the same rule
  with a single implicit partition: run when every input has something
  newer than last time.

### 4.5 Staleness and backfills

- A partition is **missing** (never materialized), **materialized**, or
  **stale**: an input partition it was built from has since been
  materialized again. That's computable from the `inputs` recorded on the
  run that produced it. The UI shows this per partition.
- `sewers backfill <dag> --from 2026-01-01 --to 2026-03-31 [--missing-only]`
  and `POST /dags/{dag}/backfills` create queued runs, one per partition,
  with `RunTrigger::Backfill { id }`. `max_active_runs` throttles them.
  A backfill record tracks its progress.
- This also closes the "no catch-up" item in the README's "Not yet
  implemented" list: `catchup: true` on a `schedule: partitions` DAG
  queues the windows missed while no daemon was running. (Cron catch-up
  came later; see "Cron catch-up" at the end.)

### 4.6 Registration checks

Assets are shared across DAG files, possibly loaded by different daemons,
so cross-DAG checks happen when a DAG is registered in the store:

- an asset has at most one producing DAG, and external assets have none;
- an identity-mapped consumer must use the same partitions definition as
  every input;
- a window-mapped consumer needs time partitions that divide evenly (hourly
  into daily; not 6-hourly into weekly unless aligned).

A DAG that fails these is logged and not served; the others continue. A
single `sewers validate dags/*.yaml` performs the same checks offline.

## 5. Logs

Runners keep writing a local file per attempt, so nothing changes for
them. The scheduler ships each file to a `LogStore`:

```rust
trait LogStore {                                  // in core; impls in sewers-logs
    fn append(&self, attempt: &AttemptRef, chunk: Bytes) -> Future<Result<()>>;
    fn read(&self, attempt: &AttemptRef, offset: u64) -> Future<Result<(Bytes, u64 /*next*/, bool /*complete*/)>>;
}
```

- `LocalLogs` is today's behaviour. It only works when the API runs on the
  scheduler host, as with `serve --listen`.
- `ObjectStoreLogs` uses the `object_store` crate (S3, GCS, Azure or a
  shared filesystem). Object stores can't append, so attempts are stored
  as numbered chunks `logs/<run>/<task>/<try>/<nnnnnnnn>`. The scheduler
  flushes a chunk every 5 s or 1 MiB, and a `complete` marker at the end.
  Readers list the chunks and concatenate them; `follow` polls for new
  chunks. Chunk timing makes live tailing lag by up to 5 s, which is
  acceptable.
- Configured with `--log-store s3://bucket/prefix` (env
  `SEWERS_LOG_STORE`). `TaskInstance::log_path` becomes a log location
  that is valid for either backend.

## 6. REST API (`sewers-api`)

axum 0.8, utoipa 5 and `utoipa-axum`'s `OpenApiRouter`. Every route is
defined once, and the spec is derived from the same code. The docs page
uses `utoipa-scalar`, not swagger-ui, whose crate downloads assets at build
time.

Everything lives under `/api/v1`. Errors are RFC 9457
`application/problem+json`. Lists use keyset pagination with an opaque
`cursor` and `limit` (default 50, max 500).

| Method & path | Purpose |
|---|---|
| `GET /health` | liveness; reports store connectivity |
| `GET /openapi.json`, `GET /docs` | spec and interactive docs (no auth) |
| `POST /auth/session`, `DELETE /auth/session` | exchange token for cookie; log out |
| `GET /dags` | registry, with last run per DAG, next fire and serving status |
| `GET /dags/{dag}` | spec summary, schedule, partitions, assets |
| `GET /dags/{dag}/graph` | nodes and edges, with input and output assets per task |
| `PATCH /dags/{dag}` | `{ paused }` |
| `GET /dags/{dag}/grid?limit=` | recent runs × tasks in one response |
| `GET /dags/{dag}/runs` | filtered by state, partition and time |
| `POST /dags/{dag}/runs` | trigger: `{ partition?, logical_time? }` → `202` with a queued run |
| `POST /dags/{dag}/backfills`, `GET /backfills/{id}` | create and track backfills |
| `GET /runs`, `GET /runs/{run}` | across DAGs; one run with its inputs |
| `POST /runs/{run}/cancel` | command (§3.6) |
| `GET /runs/{run}/tasks`, `GET /runs/{run}/tasks/{task}` | instances, attempts |
| `POST /runs/{run}/tasks/{task}/clear` | `{ downstream }`: §3.3 when the run is terminal, a command otherwise |
| `POST /runs/{run}/tasks/{task}/mark` | `{ state }` |
| `GET /runs/{run}/tasks/{task}/attempts/{try}/log` | `?offset=`; `text/plain`, or SSE with `Accept: text/event-stream` to follow |
| `GET /assets` | assets with producer, consumers and latest materialization |
| `GET /assets/{key}` | definition and lineage (`key` percent-encoded) |
| `GET /assets/{key}/partitions?from=&to=` | missing, materialized or stale per partition |
| `GET /assets/{key}/materializations` | history |
| `POST /assets/{key}/materializations` | external systems report `{ partition?, metadata? }` |
| `GET /events` | SSE of the change feed; resume with `Last-Event-ID` (= `seq`) |

### Authentication

- `SEWERS_API_TOKEN` is required. `--no-auth` is allowed only when
  listening on loopback. Tokens are compared in constant time.
- API clients send `Authorization: Bearer <token>`.
- The UI posts the token once to `/auth/session` and receives a session
  cookie: HMAC-signed with a key derived from a random secret the store
  keeps (`session_secret`, made by the first process) and the token, carrying an
  expiry, `HttpOnly`, `SameSite=Strict`, and `Secure` unless `--insecure-cookies`.
  Rotating the token invalidates every session. A cookie is also what makes
  SSE work, because the browser's `EventSource` can't send headers.
- CSRF: cookie-authenticated mutations must carry an `Origin` header
  matching the served origin. `SameSite=Strict` already blocks the common
  cases.
- Roles (RBAC) come last, as phase 8, with [casbin-rs](https://github.com/casbin/casbin-rs)
  (see "Phase 8 as implemented" for what was built).
  Until then every authenticated caller may do everything. To keep that
  change small, every handler already names the action and resource it
  needs (e.g. `runs:cancel` on `dag/<name>`), checked by one authorisation
  layer that allows everything for now; phase 8 swaps that layer for a
  Casbin enforcer. OIDC is out of scope.

### Running it

- `sewers serve dags/*.yaml --listen 0.0.0.0:8080`: embedded; any store.
- `sewers api --db postgres://… --listen 0.0.0.0:8080 [--log-store s3://…]`:
  standalone, stateless, and can be scaled horizontally.

## 7. Web UI (`web/`)

- **Stack**: SvelteKit 2 with Svelte 5 runes, TypeScript, `adapter-static`
  in single-page mode. `@xyflow/svelte` with `elkjs` lays out DAG and
  lineage graphs. Plain CSS with design tokens and a dark mode: no
  component framework, until one proves necessary.
- **Typed client**: `openapi-typescript` generates types from the committed
  `web/src/lib/api/openapi.json`, and `openapi-fetch` uses them. The spec
  comes from `cargo run -p sewers-api --example openapi`. CI regenerates
  both and fails on a diff, so the API and UI can't drift apart silently.
- **Live data**: one `EventSource` on `/api/v1/events` feeds a small store
  that invalidates the queries each change affects. Pages don't poll.
- **Pages**: DAG list; DAG detail with grid, graph and partitions tabs; run
  detail with task list, attempts, errors and log viewer (follow mode); asset
  catalogue; asset detail with lineage, partition status strip and
  materialization history. Actions: trigger, pause, backfill, clear, mark
  and cancel, with confirmation dialogs.
- **Shipping**: the `ui` feature of `sewers-api` embeds `web/build` with
  `rust-embed`, serving `index.html` for unknown non-API paths. A
  `build.rs` fails with a clear message if the feature is on and
  `web/build` is missing. Cargo never runs npm. Development: `npm run dev`,
  with Vite proxying `/api` to a running `sewers serve --listen`.
- **Tests**: `svelte-check` and Vitest for logic and components.
  Playwright end-to-end tests against a real `sewers serve --listen` with a
  temporary redb, using the preinstalled Chromium.
- **CI**: a `web` job (npm ci, check, test, build, spec drift) whose output
  the Rust job uses for `--features ui`.

## 8. Phases

Each phase is test-first per `CLAUDE.md`, ends with every check green, and
lands on `main`.

| # | Phase | Main tests |
|---|---|---|
| 1 | **Store v2**: registry, pause, `max_active_runs`, queued runs and atomic promotion, run queries, partition and trigger fields (unused so far), change feed with wake-up, clear and mark on terminal runs, commands. Postgres migrations 0005+. Daemon moves to the change feed. | conformance for every operation, including interleaved-transaction feed ordering on Postgres and concurrent promotion never exceeding `max_active_runs`; daemon tests for pause, promotion and wake-up latency |
| 2 | **Read-only API**: `sewers-api`, auth, SSE, `sewers api`, `serve --listen`, OpenAPI example | handler tests with `tower::ServiceExt::oneshot` on `MemoryStore`; auth and CSRF cases; committed spec snapshot; CLI test for standalone `api` on Postgres |
| 3 | **Logs**: `LogStore`, `sewers-logs` (local, object_store), shipping, log endpoints | chunking and follow semantics against `object_store`'s in-memory and local backends; end-to-end test reading a live attempt's log through the API |
| 4 | **Read-only UI**: DAGs, grid, graph, runs, logs, live updates | Vitest; Playwright against `serve --listen` |
| 5 | **Partitioned assets**: YAML, registration checks, materializations in `commit_batch_fenced`, partitioned runs and environment variables, `schedule: partitions`, catch-up, backfills | conformance (materializations atomic with commits, fenced); scheduler tests for partition windows, backfill throttling; end-to-end test with real processes reading `SEWERS_PARTITION` |
| 6 | **Asset triggers**: identity and window mappings, staleness, external materializations | scheduler tests: fan-in, hourly→daily, two daemons create each asset run once, pause coalescing |
| 7 | **Write API and UI actions**, asset pages | handler tests per endpoint; Playwright flows: trigger, clear, cancel, backfill |
| 8 | **RBAC with casbin-rs**: users and roles in place of the single token, an RBAC model with per-DAG resources (`dag/<name>`, `asset/<key>`), policies stored in the metadata store (Casbin adapter over `MetadataStore`) so every API process enforces the same rules | enforcer unit tests on the model; handler tests per role (viewer, operator, admin); UI hides actions a role can't perform |

Phases 2–4 give a usable UI over today's features before assets land.
Phase 1 already adds the partition fields, so API types don't change shape
later.

## 9. Open questions

1. **Run parameters** (Airflow `conf`): should manual triggers accept a
   JSON object passed to tasks? Easy to add in phase 1, but it weakens
   "a run is determined by its DAG snapshot and partition".
2. **Change feed and log retention defaults**: proposed 7 days for changes;
   logs follow the object store's lifecycle rules.
3. **Asset keys vs URIs**: keys are plain paths here. Airflow uses URIs
   (`s3://…`). A URI could be optional metadata on the asset definition.
4. **Asset checks** (data quality results attached to materializations):
   natural follow-up, not in scope.

## Phase 1 as implemented

Commits `8c65165` (registry), `361cc74` (queued runs), `075a0e7` (run
queries), `1681534` (change feed), and the operator-actions commit after
them. Differences from the proposal above:

- **One trait, not supertraits.** `MetadataStore` grew by about 15
  methods, grouped by section comments. Splitting it would have changed
  every `S: MetadataStore` bound for no behavioural gain. It can still be
  split when a second implementation needs only part of it.
- **Change-feed ordering on Postgres.** The proposal read only below the
  oldest running transaction id. That horizon is cluster-wide, so any long
  transaction (a `pg_dump`, an analytics query) stalls every reader, and
  the tests showed it with nothing more than concurrent tests. Instead a
  `BEFORE INSERT` statement trigger on `changes` takes a transaction-scoped
  advisory lock, so writers record their changes and commit one at a time
  (recording is always the last statement). `seq` order is then commit
  order, and a `ChangeCursor` is just `seq`. The cost is serialising the
  tail of writing transactions, which bounds cluster-wide write throughput
  at roughly one commit per fsync.
- **Commands.** `Cancel` fails started tasks and skips the rest, as
  Airflow's "mark run failed" does; `CancelTasks` fails the named tasks
  without retries. `Clear` and `Mark` (added later) put tasks of an active
  run back to `pending` or in a finished state, stopping a running
  attempt first; the driver sets the state directly (not a transition of
  the state machine) and takes back what the old state told downstream
  tasks. The driver applies, commits, then acknowledges (at least once):
  cancelling and marking twice change nothing, clearing twice may run a
  task once more, which at-least-once tasks allow. Before finishing a run
  the driver looks for commands once more, and one pushed between that
  look and the run's end is applied to the finished run (`clear_tasks`,
  `mark_tasks`) afterwards; later pushes are refused and the API applies
  them itself.
- **Run queries** filter by DAG, states and partition. There are no time
  filters yet; keyset pagination covers browsing.
- **`max_active_runs`** also bounds scheduled ticks: a tick is skipped
  while the DAG already has that many unfinished runs, so slow runs don't
  build a backlog.
- The daemon checks commands on every lease renewal and when the change
  feed shows a command for a run it drives, and prunes changes older than
  seven days.

## Phase 2 as implemented

Commits `ecd527a` (crate, endpoints, SSE) and the CLI commit after it.
Differences from the proposal:

- **utoipa 6** (released the day before) with utoipa-axum 0.3 and
  utoipa-scalar 0.4; the spec is OpenAPI 3.1.
- Run-state filters are comma-separated (`?state=running,queued`), as
  axum's query extractor has no repeated keys.
- The CSRF rule checks `Origin` only when a browser sends one (browsers
  always do on non-GET requests); non-browser clients using a cookie
  without `Origin` pass, and `SameSite=Strict` covers the rest.
- `/events` starts with a `hello` event carrying the current cursor when
  no cursor is given, so a client can subscribe, then load, without a gap.
  It doesn't yet signal a client whose cursor fell behind the pruning
  horizon (seven days).
- The CLI's `--listen` has no default for `serve` (the API is opt-in);
  `sewers api` defaults to `127.0.0.1:8080`. Tokens come from
  `SEWERS_API_TOKEN`; `--no-auth` is refused unless listening on loopback.
- Log locations are returned as paths on the scheduler's host until phase 3.

## Phase 3 as implemented

Commits `565d35b` (LogStore, backends), `90a7c46` (shipping) and the API
and CLI commit after them. Differences from the proposal:

- The trait is `LogStore { write(attempt, offset, bytes), read(attempt,
  offset, max) }`, object-safe, in core; chunks are named by the byte
  offset they end at (`e<end>`; not a sequence number), which makes a
  repeated write after a crash overwrite the same object with the same
  bytes, and lets a read from an offset list only the chunks after it:
  the first one listed holds the offset, and a follower at the end lists
  nothing. (Logs written before were named by their start, and are
  listed whole.)
- **No `complete` marker.** The scheduler ships an attempt's log in full
  before committing its outcome, so "the task instance says the attempt
  ended" implies "its log is complete". The API reads the task state
  before the log bytes to keep that implication.
- `LocalLogs` reads the scheduler's attempt files in place (nothing is
  copied); `serve --listen` uses it unless `--log-store` is set. A
  standalone `sewers api` without `--log-store` answers 501 for logs.
- The log endpoint takes `offset`, `max` (default 1 MiB, at most 4 MiB) and
  `follow`; following polls every 500 ms and never splits a UTF-8
  character across events.
- `TaskInstance::log_path` still records the local path (the API doesn't
  need it).

## Phase 4 as implemented

Commits `e328f7e` (scaffold, typed client, live updates) and the pages,
embedding and end-to-end commit after it. Differences from the proposal:

- **The graph** was first a small hand-written layered layout drawn as
  SVG. It is now Svelte Flow (`@xyflow/svelte`) laid out by dagre, so
  there is no graph code of our own to maintain beyond mapping tasks to
  nodes and edges (`web/src/lib/flow.ts`).
- **No login page per se**: any 401 shows the token form in place.
- **Logs are followed by polling** the offset endpoint (every second) rather
  than the SSE follow mode, which keeps one code path for finished and
  running attempts.
- The grid applies change events in place and reloads only when a run of
  the DAG appears; the DAG list reloads (at most twice a second) on any
  change.
- `Dag::topological_order` now keeps definition order among tasks that
  dependencies don't order (found by the end-to-end tests: grid rows came
  out in DFS order).
- The Docker image builds the UI in a Node stage; `cargo build` without it
  embeds a placeholder page rather than failing.

## Phase 5 as implemented

Commits `7487d1e` (model), `dabcb60` (stores) and `2783f94` (scheduling,
CLI). Differences from the proposal:

- **Partition YAML**: `cron` is `{ cron: { schedule, start } }` (a map per
  kind, like the others), and keys have one fixed spelling per kind
  (`2026-09-23`, `2026-09-23T14`, `2026-09-23T06:00:00`) instead of a
  `format:` option, so a key always names one window. Daily partitions
  start at midnight and hourly ones on the hour.
- **Schedules**: time-partitioned DAGs can't have a cron `schedule` (a tick
  wouldn't say which window it is for). A statically partitioned DAG can,
  and each tick queues a run per key (`<dag>__<tick>__<key>`).
  `schedule: partitions` runs are `<dag>__<key>` and are never skipped for
  being busy; they queue.
- **Catch-up** walks back from the newest closed window until it finds a
  window whose scheduled run exists (or the first window), at start and on
  every tick, so windows missed while paused are filled in too. A first
  start with an old `start:` creates every window since, like Airflow.
- **Materializations** go through `commit_tasks(run, fence, writes,
  materialized)`, with `commit_batch_fenced` as a default method over it.
  The scheduler, not the store, knows a task's outputs; the store checks
  that each materialization's task succeeds in the same batch. Records
  carry the DAG name. There is no `AssetRecord` or `partition_status` yet:
  `materializations(query)` and `latest_materializations(asset, keys)`
  cover backfills; asset pages (phase 7) and staleness (phase 6) will add
  what they need.
- **Registration checks**: only "one producing DAG per asset", in
  `register_dag` (`AssetProducedElsewhere`). The partition-compatibility
  checks belong to asset triggers (phase 6). A DAG that is deleted keeps
  its registration, and so its assets, until the registry can forget DAGs.
- **Backfills** have no record of their own: `RunTrigger::Backfill { id }`
  tags their runs, and progress is those runs. The CLI queues them
  (registering the DAG first); a `serve` starts them. `--missing-only`
  compares against materializations of every output.
- `sewers validate` is still per file; external assets (`assets:` files)
  and `POST /assets/{key}/materializations` come with asset triggers.
- The API streams `materialized` change events; runs show `trigger:
  backfill`. No new endpoints yet.

## Phase 6 as implemented

Commits `7a48964` (model), `2352cc9` (stores), `986dfb5` (scheduler and
daemon) and the CLI/API commit after them. Differences from the proposal:

- **Due rule as proposed, cursor-free as proposed**: the run id is
  `<dag>__<partition>__<hash of the consumed materialization ids>`, so
  "due" is simply "the run for the current inputs doesn't exist yet".
  Because each evaluation takes the latest materialization of every input
  partition, a new id always means something newer.
- **Pause coalescing and downtime** are one mechanism: paused DAGs aren't
  evaluated; when one is unpaused, and when a daemon starts, it
  *reconciles*: it evaluates every partition touched by input
  materializations newer than what its recent runs consumed (or, if it
  never ran, made since its definition was registered).
- **Mapping checks happen at evaluation**, not registration: inputs may be
  registered later, by other daemons. An incompatible input (identity with
  a different partitions definition, window partitions that don't fill a
  window, a partitioned DAG over an unpartitioned input) is logged as an
  error for that partition and never triggers. A partitioned consumer can't
  read an unpartitioned input yet.
- **The asset registry** replaced `asset_producers`: every asset with its
  producing DAG (or none, for external assets), partitions and
  description. `Materialization::producer` is a task attempt or an
  external system (`by`).
- **Staleness** is computed on demand (`Scheduler::partition_status`, the
  `sewers asset` command) from the inputs the producing run recorded; the
  UI's partition strip comes with asset pages (phase 7).
- **API**: `GET /api/v1/assets` and `POST
  /api/v1/assets/{key}/materializations` (validated against the asset's
  partitions; 409 for DAG outputs). `Action::Materialize` is the first
  write action the authorizer sees.
- **CLI**: `serve` loads `assets:` files; `assets`, `asset <key>`,
  `materialize <key>`; `validate` handles asset files and asset schedules.

## Phase 7 as implemented

Commits `07b2cae` (shared operations moved to core), `7f58bdf` (write API)
and the UI commit after them. Differences from the proposal:

- **Shared operations live in `sewers_core::ops`** (backfill, partition
  status, queuing manual runs), so the API can use them and still depend
  on core only. The API reaches them through `DynStore`.
- **Clear and mark** apply at once to a finished run (200) and through a
  command to an active one (202).
- **Backfill records** (added later): what a backfill was asked for,
  queued and skipped is stored once its runs are queued (a crash in
  between leaves runs tagged with its id but no record); progress is
  counted from its runs' states, found by their trigger
  (`RunQuery::backfill`). Cancelling a backfill pushes `Cancel` to each of
  its unfinished runs.
- **Triggered runs are queued**, never started by the API: a scheduler
  picks them up from the change feed, subject to `max_active_runs` and
  pausing.
- **Asset partitions default to the 30 partitions up to the current one**
  (every static partition), at most 1000 per request.
- **UI**: a `Confirm` component (asks inline, shows the server's refusal)
  backs every action; the DAG page has pause, trigger (asking for a
  partition when needed) and backfill; the run page cancel, and clear or
  mark for the selected task; `/assets` and `/assets/{key}` show producers,
  consumers, a partition status strip and the materialization history,
  refreshed from `materialized` events. Lineage graphs are left for later.
- **Tests**: this time the Playwright flows (trigger then clear, cancel,
  pause, backfill feeding an asset-triggered DAG) were written before the
  pages and failed against them first; the components have Vitest tests.


## Phase 8 as implemented

Commits `8ad5219` (users and policy rules in every store), `8f42be0` (the
Casbin enforcer and access endpoints) and the CLI and UI commit after
them. Differences from the proposal:

- **No Casbin adapter over `MetadataStore`.** The store has plain
  operations (`create_user`, `delete_user`, `list_users`,
  `user_by_token_hash`, `policy_rules`, `add_policy_rule`,
  `remove_policy_rule`, in the conformance suite), and `sewers_api::authz`
  builds a fresh in-memory enforcer from them, so core and the stores
  don't depend on Casbin. The API reloads when its copy is more than a
  second old, and at once after changes made through it, so a rule added
  with the CLI applies to other processes within about a second. Rules
  are also recorded as an `AccessChanged` change for anyone following the
  feed.
- **Principals**: the root token (`SEWERS_API_TOKEN`) is an admin and not
  a user; users have their own tokens, of which only a SHA-256 hash is
  stored (tokens are 256 random bits, so a slow password hash buys
  nothing). `--no-auth` is anonymous and may do anything, as before.
- **Model**: RBAC with `keyMatch` objects (`dag/<name>`, `asset/<key>`,
  `all`; a trailing `*` matches a prefix) and `*` actions. `viewer`,
  `operator` and `admin` are built in, always present and not listed with
  the stored rules; user names can't take their names. Roles can contain
  roles.
- **Sessions** name their subject (`admin` or `user:<name>`) and are
  signed as before; a user's session ends when the user is deleted (the
  check runs against the loaded user list), otherwise when it expires.
  Changing a user's roles applies to existing sessions at once.
- **Lists are filtered rather than refused**: `GET /dags`, `/runs`
  (without `dag`), `/assets` and `/events` show only what the caller may
  read. Filtering runs reads up to ten store pages per request, so a page
  can come back short, with `next` to continue. Single resources answer
  403 when not readable (not 404: DAG names aren't secret enough to be
  worth the confusion).
- **`DagDetail.allowed`** lists the caller's actions on the DAG; the UI
  hides the rest (the run page fetches the DAG for it) and the header
  shows who is logged in (`GET /me`).
- **Management**: `sewers user add|list|remove` and `sewers policy
  add|remove|list` write the store directly; admins can do the same
  through `/api/v1/users` and `/api/v1/policies` (a new user's token is
  returned once).
- **Tests**: enforcer unit tests (`authz.rs`), handler tests per role and
  for users, policies, sessions and propagation (`tests/access.rs`),
  filtered events (`tests/events.rs`), the CLI flow (`api_cli.rs`),
  component tests for hidden actions and a Playwright flow with a viewer.
  The list and event filters and the viewer flow were checked to fail
  without their implementation.

## Cron catch-up

`catchup: true` also works on cron schedules of unpartitioned DAGs
(static partitions on a cron schedule, which get a run per key per tick,
still reject it). Every tick then gets a run, `<dag>__<tick>` as before:

- **Anchor**: the latest scheduled run of the DAG, found at daemon start
  from the newest page of its runs (scheduled runs are created in tick
  order, so the newest tick is among the most recently created) and then
  tracked in memory. Ticks after it up to now are queued at start, oldest
  first; with no scheduled run yet, nothing is (a new DAG starts at its
  next tick, instead of from an arbitrary past date: sewers has no
  `start_date`).
- **Busy DAGs**: with catch-up a tick is queued even when the DAG has
  `max_active_runs` unfinished runs; `start_queued_runs` still enforces the
  limit. Without it, the tick is skipped as before.
- **Paused DAGs** don't catch up while paused; the first tick after
  unpausing queues every tick since the anchor, like partition windows.
- **Bound**: at most `MAX_CATCHUP_TICKS` (1000), the newest; older ones are
  dropped with a warning. Unlike partition windows, cron ticks have no
  start, so an unbounded catch-up after long downtime of a frequent
  schedule would flood the queue.
- Several daemons: the run ids dedupe, so ticks both queue are created
  once.

Tests: `crates/sewers-scheduler/tests/cron_catchup.rs` (downtime, first
start, no catch-up without the flag, busy DAGs queue, pausing, the cap),
`Dag::fires_up_to` and the validation rules in `dag.rs`, and `sewers
validate` in `cli.rs`.
