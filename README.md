# sewers

An Airflow-inspired DAG scheduler in Rust, built as an **async, event-driven
state machine** over a **petgraph** DAG with **durable redb metadata** and
sandboxed **WebAssembly** (wasmtime) as well as native process task runners.

```
             ┌────────────────────────┐
             │  DAG definition (YAML) │
             └───────────┬────────────┘
                         ▼
             ┌────────────────────────┐
             │  petgraph DAG engine   │
             │ (validate, toposort)   │
             └───────────┬────────────┘
                         ▼
             ┌────────────────────────┐
             │  tokio scheduler loop  │◄──► redb metadata store
             │  (mpsc events, no tick)│     (one ACID txn per transition)
             └───────────┬────────────┘
             ┌───────────┴────────────┐
             ▼                        ▼
   ┌───────────────────┐    ┌───────────────────┐
   │ Wasm task runner  │    │ Process runner    │
   │ wasmtime + WASI   │    │ tokio::process    │
   │ fuel/epoch/memory │    │ timeout + kill    │
   └───────────────────┘    └───────────────────┘
```

## Quickstart

Nothing but Docker: one container schedules an example DAG every 15 seconds
and serves the API, keeping its metadata (redb) and task logs on a local
volume.

```sh
SEWERS_API_TOKEN=pick-a-secret docker compose up --build
curl -H "Authorization: Bearer pick-a-secret" localhost:8080/api/v1/runs
```

Open <http://localhost:8080> and log in with the token: a list of DAGs, a
grid of recent runs by task that fills in live, the task graph, and each
attempt's log. From there you can pause a DAG, trigger or backfill runs,
cancel a run, and clear, mark or skip its tasks, running or finished; asset pages show
each partition as missing, materialized or stale. Runs can be filtered by
DAG, state, partition and kind of failure (the filters are in the URL, to
share); tasks waiting to retry say when they will; the pools page shows
each pool's slots in use and tasks waiting, and lets admins change them.
Times are in UTC unless you switch to local time in the header. Interactive API docs are at
<http://localhost:8080/api/v1/docs>. To try
several schedulers on PostgreSQL with a separate API process (still no
cloud storage: logs go to a shared volume), use
`docker compose -f deploy/compose/postgres.yml up --build`. Without Docker:
`cargo run -p sewers -- serve examples/quickstart/hello.yaml --listen
127.0.0.1:8080 --no-auth`.

Remote log storage (`--log-store s3://…`) is optional: it is only needed
when the API runs on a different host than the schedulers and there is no
shared filesystem.

New to orchestrators? [`docs/learn/schedulers.md`](docs/learn/schedulers.md)
explains the vocabulary, paradigms and trade-offs, with pointers into this
code. Coming from Airflow or Dagster? [`docs/coming-from.md`](docs/coming-from.md)
maps their concepts to sewers', says what is missing, and how to move
over one DAG at a time. [`examples/lake`](examples/lake) is a small
pipeline whose tasks write where their assets live, with tokens of their
own: the ideas that set sewers apart, in two DAGs.

### The container image

`docker build -t sewers .` builds the default image: `sewers` with the web
UI, the Kubernetes and Docker plugins (found without `--plugin-dir`), and
the `kubectl` and `docker` CLIs they drive, on Debian slim. For `type: k8s`
tasks, run it in the cluster with a service account allowed to manage Jobs
(`kubectl` uses it), or mount a kubeconfig; for `type: docker` tasks,
mount the Docker socket and add its group:

```sh
docker run -v /var/run/docker.sock:/var/run/docker.sock \
  --group-add "$(stat -c %g /var/run/docker.sock)" sewers serve …
```

`docker build --target full -t sewers:full .` adds Python 3.12, Node 22 and
both SDKs, for loading DAG programs (`serve etl.py`, `push etl.ts`) inside
the container. `scripts/image-test.sh` checks both images.

## Why not an ECS?

An ECS (specs, bevy_ecs, hecs) optimises cache-friendly iteration over many
uniform entities on a fixed frame tick. A workflow scheduler needs the
opposite:

| Scheduler need | ECS tendency | What sewers uses |
| --- | --- | --- |
| Graph relationships (upstream/downstream, cycle detection) | Flat archetype queries | `petgraph` `DiGraph` + `toposort` |
| Mostly idle, woken by timers and completions | Continuous tick loop | `tokio::sync::mpsc`; the loop sleeps until an event arrives |
| Crash-safe state | In-memory component arrays | `redb` write transaction per state transition |

(`specs` is also unmaintained since Amethyst wound down.)

## State machine

```
pending ──► queued ──► running ──► success
   │                      ├──────► failed
   │                      └──────► up_for_retry ──(retry delay)──► queued
   ├──► upstream_failed
   └──► skipped

recovery only: queued ──► pending
```

Illegal transitions are rejected by the store, so a scheduler bug fails
loudly instead of corrupting history. A task is persisted as `running`
**before** its runner is invoked.

**Cost.** The loop does O(V + E) work over a whole run. A pending task is
only re-evaluated when one of its upstreams finishes, trigger rules read
running per-task counts instead of scanning upstreams, and queued tasks wait
in a FIFO. All state changes from one loop pass (including every event that
arrived meanwhile) are committed in **one** redb transaction, and tasks
marked `running` are dispatched only after that commit. Tests in
`tests/scheduler.rs` count this work (`Scheduler::drive_with_stats`) to keep
it linear. On a 4-core machine a 10,000-task fan-out of `empty` tasks takes
about 0.6 s end to end; with real `true` processes, about 3.9 s.

**Recovery** (`sewers resume <run_id>`): `queued` tasks go back to `pending`;
tasks left `running` are counted as a failed attempt (their outcome was never
observed) and retried if they have retries left; `up_for_retry` tasks are
re-queued immediately. Each run stores a snapshot of its DAG, so resuming
does not depend on the YAML file on disk.

## Wasm sandboxing

- **Compile and link once**: modules are compiled and linked (`InstancePre`)
  on first use and cached per file contents (editing the file invalidates the
  entry); each attempt only instantiates a fresh `Store`. With `--wasm-cache
  <dir>` (env `SEWERS_WASM_CACHE`) compiled code also survives restarts.
- **WASI capabilities are opt-in**: only the declared `args`, `env` and
  `preopens` (optionally read-only) are visible; nothing is inherited, and
  there is no network access.
- **CPU**: `fuel` gives a deterministic instruction budget; `timeout` is
  enforced with epoch interruption (10 ms granularity). Fuel metering is
  costly (a tight loop ran ~3x slower), so only tasks that set `fuel` run on
  the metered engine. Either traps the
  guest without killing any OS thread.
- **Memory**: `max_memory_mb` caps linear memory through a `StoreLimits`
  resource limiter; `memory.grow` past the cap fails in the guest.

`.wasm` binaries (e.g. built with `--target wasm32-wasip1`) and `.wat` text
modules are both accepted. The `sewers` crate's `process` and `wasm`
features (both default) choose which runners are compiled in; a DAG using a
runner that isn't compiled in is rejected when it is loaded.

## DAG format

```yaml
name: etl                    # letters, digits, `_ - .` (not first); so are task ids
schedule: "0 3 * * *"        # cron; 6 fields to include seconds (optional)
timezone: Europe/Brussels    # the cron's time zone (IANA; default UTC), so 3:00 stays
                             #   local across daylight saving changes
catchup: true                # give every tick a run, even missed ones (default false)
max_active_tasks: 4          # per-run concurrency limit (default 16)
max_active_runs: 1           # runs of this DAG executing at once (default 1)
priority: 0                  # who gets a pool slot first (higher first; default 0)
defaults:                    # inherited unless a task overrides them
  retries: 1
  retry_delay: 1s              # durations: seconds (60) or with units (30s, 5m, 1h30m, 2d),
                               #   at most a century
  retry_exponential_backoff: true   # 1 s, 2 s, 4 s… each waited for half to all of
  max_retry_delay: 5m          #   it, so tasks failing together retry spread out
  timeout: 1m

tasks:
  - id: extract
    run:
      type: process
      command: [sh, -c, "echo extracting"]   # argv, no implicit shell; a path (./x.sh) is relative to the YAML file
      env: { REGION: eu }
      inherit_env: [PATH]                     # the scheduler's variables it may see (default: none; see below)
      cwd: work                               # relative to the YAML file (default: the attempt's scratch directory)
      kill_grace: 30s                         # on timeout/cancel: SIGTERM, then SIGKILL after this (default 10s)

  - id: transform
    depends_on: [extract]
    trigger_rule: all_success                 # the default; see below
    run:
      type: wasm
      module: transform.wasm                  # relative to the YAML file
      args: [--verbose]
      env: { STAGE: transform }
      fuel: 10000000
      max_memory_mb: 64
      preopens:
        - { host: data, guest: /data, read_only: true }

  - id: done
    depends_on: [transform]
    run: { type: empty }                      # no-op; handy as a join point
```

### DAGs in Python or TypeScript

The same DAG can be written in Python or TypeScript, with an SDK
([`sdk/python`](sdk/python), [`sdk/typescript`](sdk/typescript)):

```python
from datetime import timedelta
from sewers import dag, daily, k8s, process

etl = dag("etl", schedule="partitions", partitions=daily("2026-01-01"))
extract = etl.task("extract", process(["python", "extract.py"]))
load = etl.task("load", k8s("ghcr.io/acme/etl:1.4"), outputs=["lake/orders"], timeout=timedelta(hours=2))
extract >> load
```

`sewers validate etl.py` (and `push`, `serve`) runs `.py` files with
`python3` and takes the DAG they define; `.ts`/`.js` modules are imported
with `node` and give the DAG they export (`export default etl`). Any
other executable file that prints a DAG as JSON works too. Loops, functions and your own modules work; the
tasks still run with their runners, not in the program. Both SDKs' types
are generated from one spec, the DAG's JSON Schema (`sewers schema`,
[`sdk/schema.json`](sdk/schema.json)), itself derived from the Rust types
that load DAGs, so type checkers (mypy, pyright, tsc) and editors check
every setting of every runner. See [docs/sdk.md](docs/sdk.md).

### More task types: plugins

Beyond `empty`, `process` and `wasm`, a task type can come from a
**plugin**: an executable named `sewers-runner-<type>` in a plugin
directory (`--plugin-dir`, or `SEWERS_PLUGIN_DIR=/a:/b`). It speaks a
small JSON protocol over stdin and stdout, so it can be written in
anything, even shell; see [`docs/plugins.md`](docs/plugins.md).

sewers ships two, **`sewers-runner-docker`** (each attempt a container)
and **`sewers-runner-k8s`** (each attempt a Kubernetes Job, through
`kubectl`, so it uses your kubeconfig context, or the pod's service
account when sewers runs in the cluster). Both *submit* work and let
sewers do the waiting: one poll loop asks about every running attempt at
once, so a thousand running Jobs cost two plugin calls per poll, not a
process each.

```yaml
tasks:
  - id: load
    timeout: 1h
    retries: 2
    run:
      type: k8s
      image: ghcr.io/acme/etl:1.4
      command: [python, load.py]
      namespace: data
      resources: { requests: { cpu: 500m }, limits: { memory: 2Gi } }
```

```sh
cargo build --release -p sewers-runner-k8s -p sewers-runner-docker
sewers --plugin-dir target/release serve dags/
```

The Job (or container) is named after the attempt, and the plugin creates
it or, if it already exists, attaches to it. So when a scheduler dies
mid-task, the Job keeps running, and the scheduler that takes the run over *reattaches*
to it (same attempt, same log) instead of counting it as failed and
starting a second one. Cancelling the task or running past `timeout`
deletes the Job. Kubernetes doesn't retry; sewers does, by the kind of
failure: the container's exit code (read by `sysexits.h`), running out of
memory and unusable images are the task's fault and aren't retried, an
image that keeps failing to pull is external. See
`docs/design/plugins.md` for the design.

### Environment files: where, per environment

A task names the runner it uses (`type: k8s`), and says what to run. What
differs between environments, the same for every task of a runner (the
Kubernetes context and namespace, the service account, the Docker
network), goes in an **environment file**:

```yaml
# env/prod.yaml                          # env/laptop.yaml
runners:                                 runners:
  k8s:                                     k8s:
    context: prod-eu                         context: kind-dev
    namespace: data                          namespace: default
    service_account: etl
```

```sh
sewers --plugin-dir plugins --environment env/prod.yaml serve dags/
```

Settings in the DAG are task-specific and are frozen with each run; the
environment's are environment-wide and are filled in **each time a task
is dispatched**, from the environment file sewers runs with then. **A
task's own settings win**, and maps such as `env` or `labels` are merged
key by key (the task's keys winning). So rotating a service account in
the environment file also applies to re-runs of last week's runs, and
editing the environment file doesn't change any DAG's version. Loading a
DAG still checks each task with the environment filled in (a task missing
a setting the environment should give fails at once), and settings for a
runner type that doesn't exist stop sewers at startup.

Each attempt records what it was dispatched with, with the commit that
starts it: its runner and settings, the environment's filled in as they
were then, so where it ran doesn't depend on what the environment file
says today (`dispatched_with` on a run's tasks in the API, and *Where
attempt N ran* on the run page). `env` values aren't recorded, only the
variables' names: an environment file may hold some that not everyone
who can read a run should see.

The environment file is also where a deployment lets process tasks see
some of the scheduler's own variables, which they otherwise don't (see
[What a task sees](#what-a-task-sees)):

```yaml
runners:
  process:
    inherit_env: [PATH, LANG, TZ]
```

### Trigger rules

`trigger_rule` decides when a task may run from its direct upstreams' states.
When a rule can no longer be met the task becomes `upstream_failed` (if an
upstream failed) or `skipped`.

| Rule | Runs when | Otherwise |
| --- | --- | --- |
| `all_success` (default) | all upstreams succeeded | `upstream_failed` on any failure, `skipped` on any skip |
| `all_done` | all upstreams finished, any outcome (cleanup) | — |
| `one_success` | any upstream succeeded (doesn't wait for the rest) | once all done: `upstream_failed` if any failed, else `skipped` |
| `one_failed` | any upstream failed (alerting) | `skipped` once all done |
| `none_failed` | all finished and none failed (skips OK) | `upstream_failed` |
| `all_failed` | all upstreams failed | `skipped` |

A run fails if any task is `failed` or `upstream_failed`; `skipped` tasks
don't fail it.

### Run parameters

`params` declares values a run can be given, each with an optional
`default`, a `description` and the values `allowed`:

```yaml
params:
  days: { default: 7, description: How far back }
  mode: { default: incremental, allowed: [incremental, full] }
  table: { description: Which table }     # no default: runs must give one
```

Give them with `sewers run dag.yaml --param table=orders --param mode=full`
(also `backfill`), in the API's `params` when triggering or backfilling, or
in the UI's trigger form. A run records every param, the defaults filled in
when it was created, and its tasks see each as `SEWERS_PARAM_<NAME>`
(`SEWERS_PARAM_TABLE=orders`). Unknown names, values not `allowed` and
missing values are refused before a run is created. Scheduled runs (cron,
partitions, assets) get the defaults, so a scheduled DAG needs one for
every param. Names are lowercase letters, digits and `_`; values are text
(`7` and `true` in the file are `"7"` and `"true"`).

Every task also sees `SEWERS_RUN_ID`, `SEWERS_TASK_ID`, `SEWERS_TRY_NUMBER`
and `SEWERS_LOGICAL_TIME` (see [Deployment and task
semantics](#deployment-and-task-semantics)). Combined stdout/stderr of each attempt goes to
`<logs>/<run_id>/<task_id>/attempt-<n>.log`.

## Partitions and assets

A task can declare the **assets** it writes (`outputs: [lake/orders]`), and
a DAG can be **partitioned**: split into slices that are built and tracked
one at a time, one run per slice. When a task succeeds, sewers records a
*materialization*: "partition `2026-09-23` of `lake/orders` was written by
this run, task and attempt", in the same transaction as the task's success.
See [`examples/partitions/orders.yaml`](examples/partitions/orders.yaml).

```yaml
name: orders_daily
partitions: { daily: { start: 2026-09-01 } }   # keys like 2026-09-23
schedule: partitions         # a run per day, queued when the day is over
catchup: true                # also queue days missed while no scheduler ran
max_active_runs: 3
tasks:
  - id: load
    outputs: [lake/orders]   # materialized for the run's partition on success
    run: { type: process, command: [./load.sh] }
```

| `partitions:` | Keys | Window |
| --- | --- | --- |
| `{ daily: { start: 2026-01-01 } }` | `2026-09-23` | that UTC day |
| `{ hourly: { start: 2026-01-01T00 } }` | `2026-09-23T14` | that hour |
| `{ cron: { schedule: "0 */6 * * *", start: 2026-01-01 } }` | `2026-09-23T06:00:00` | until the next cron time |
| `{ static: [eu, us, apac] }` | `eu` | none |

- **Tasks see their partition**: `SEWERS_PARTITION`, and for time
  partitions `SEWERS_PARTITION_START` and `SEWERS_PARTITION_END` (the window
  `[start, end)`; `SEWERS_LOGICAL_TIME` is its start). Overwrite that slice
  rather than appending to it, so reruns are harmless.
- **Scheduling**: `schedule: partitions` queues a run (`<dag>__<key>`) for
  each window as it closes. Unlike cron ticks, a window is never dropped
  because the DAG is busy: its run waits for a slot. With `catchup: true`,
  windows that closed while no scheduler ran, or while the DAG was paused,
  are queued too (back to the newest one that has its run, or the first).
  A DAG with static partitions can have a cron `schedule`: each tick queues
  a run per key.
- **Backfills**: `sewers backfill dag.yaml --from 2026-09-01 --to
  2026-09-30` queues a run per partition (all keys for static partitions),
  skipping partitions that already have a queued or running run, and with
  `--missing-only` those every output has been materialized for. `serve`
  starts them, `max_active_runs` at a time. Each backfill is recorded
  (range, params, who asked, what it queued and skipped): `sewers
  backfills` lists them with how far their runs got, and the UI has a page
  per backfill (from the DAG's Backfills tab) that follows its runs and
  can cancel the ones that haven't finished.
- **One producer per asset**: two DAGs can't write the same asset. A DAG
  whose output another registered DAG writes is refused when it's
  registered; `serve` logs it and serves the rest.

### Asset-triggered runs

A DAG can run when its inputs are written instead of on a clock:

```yaml
name: revenue_daily
partitions: { daily: { start: 2026-09-01 } }
schedule:
  assets: [lake/orders, lake/fx_rates]
  mapping: identity          # the default: the same partition of each input
tasks:
  - id: compute
    outputs: [marts/revenue]
    run: { type: process, command: [./revenue.sh] }
```

- **When it runs**: a partition runs once every input has it. With
  `mapping: window` a partition takes every input partition inside its
  window instead (a daily DAG over hourly inputs waits for all 24 hours).
  An unpartitioned DAG runs when each input has something new. Writing an
  input again (a rerun, a backfill) runs the affected partitions again.
- **Where an asset lives**: an output may say where its data goes, and
  an asset file where an external asset is, as a URI or absolute path
  whose only variable is `{partition}`:

  ```yaml
  outputs:
    - lake/plain                     # a key alone, as before
    - { key: lake/orders, location: "s3://lake/orders/dt={partition}/" }
  ```

  A location is a claim: pushing a DAG (or loading an asset file) whose
  location overlaps another asset's (one contains the other, path segment
  by path segment) is refused, so two assets can't quietly write the same
  data. Each task gets its outputs, and the inputs its run consumed, with
  their locations resolved for the partition, in `$SEWERS_CONTEXT`
  (`context().output("lake/orders").location` in the SDKs), so it writes
  where the asset says rather than where its code happens to say. The
  asset page shows it. Knowing where doesn't grant access: that is the
  task's credentials' job.
- **Inputs must be known**: pushing a DAG scheduled on an asset that no
  registered DAG writes and no asset file declares is refused (a typo
  would otherwise wait forever). `push` and `serve` register a batch's
  producers before the DAGs scheduled on what they write.
- **Exactly the inputs it used**: a run records which materializations it
  consumed, and is named after them (`revenue_daily__2026-09-23__<hash>`),
  so evaluating the same state twice, or from two schedulers, creates it
  once. Materializations made while the DAG is paused, or while no
  scheduler runs, are caught up on afterwards, one run per partition
  however many times an input was written.
- **Staleness**: a partition is *stale* when an input it was built from has
  been written again since. `sewers asset marts/revenue --from 2026-09-01
  --to 2026-09-07` shows each partition as missing, materialized or stale.
- **Assets written outside sewers**: a file with only `assets:` declares
  them (see [`examples/partitions/fx.yaml`](examples/partitions/fx.yaml));
  `serve` loads it with the DAGs. Their writers report each partition with
  `POST /api/v1/assets/{key}/materializations` (`{"partition": "…",
  "by": "…"}`), or `sewers materialize <key> --partition …` when no
  scheduler holds a redb file. `sewers assets` lists every asset and who
  writes it.

## Usage

```sh
cargo run -p sewers -- validate examples/etl/etl.yaml   # check + print execution order
cargo run -p sewers -- graph examples/etl/etl.yaml | dot -Tsvg > etl.svg
cargo run -p sewers -- run examples/etl/etl.yaml        # create a run and execute it
cargo run -p sewers -- run examples/partitions/orders.yaml --partition 2026-09-23
cargo run -p sewers -- run report.yaml --param days=30  # see "Run parameters"
cargo run -p sewers -- backfill examples/partitions/orders.yaml --from 2026-09-01 --to 2026-09-07
cargo run -p sewers -- backfills                        # backfills, with how far their runs got
cargo run -p sewers -- serve examples/partitions/*.yaml   # revenue runs as orders and rates arrive
cargo run -p sewers -- asset marts/revenue --from 2026-09-01 --to 2026-09-07
cargo run -p sewers -- status                           # list runs
cargo run -p sewers -- status <run_id>                  # task instances of one run
cargo run -p sewers -- resume <run_id>                  # continue after a crash / Ctrl-C
cargo run -p sewers -- serve dags/*.yaml                # push these, then serve every DAG
cargo run -p sewers -- push dags/etl.py                 # deploy a new version (see below)
cargo run -p sewers -- push dags/*.yaml --api https://sewers.example.com --token …
```

### Deploying DAGs: `push`

The database holds every DAG's current definition, and every `serve` on it
serves exactly those: it fires their schedules, and switches to a DAG's
new version as soon as one is registered. `sewers push FILE…` registers
new versions: it checks every file first (running DAG programs, as
`validate` does) and pushes none if one is invalid; a file identical to
the current version changes nothing.

- **Where to.** Without `--api`, straight into `--db`. With `--api URL
  --token T` (a user's token with the `push` permission, and
  `materialize` on the assets the DAG writes), through the
  REST API, e.g. from CI, which needs neither database access nor, for DAG
  programs, Python or Node on the schedulers' hosts.
- **Paths.** Relative paths in a DAG (`module:`, `cwd:`, a program given
  as a path in `command:`) are resolved by
  whoever stores it: the API against its `--dag-root` (env
  `SEWERS_DAG_ROOT`, default its working directory), which is where the
  schedulers find the files DAGs name; `push` to `--db` against each file's
  directory, or `--dag-root`.
- **Versions.** Every push that changes a DAG is a new version, kept with
  who pushed it and when (`GET /api/v1/dags/{dag}/versions`, and the DAG
  page's *Versions* tab), and what it changed: the DAG's settings, and
  tasks added, removed or changed down to the setting
  (`GET …/versions/{hash}/diff`, against the version before or
  `?against=` another). Any earlier version can be made current again,
  which is a new version too. Runs keep the definition they were created
  with.
- **`serve FILE…`** pushes its files once, at start, then serves everything
  in the database, like `serve` without files. The last registration wins,
  so restarting a `serve` with old files puts their versions back; with
  `push`, start `serve` without files. A version that a scheduler's runners
  can't run (a plugin that host lacks) isn't served there; the version
  before it is.
- **Removing a DAG from the files no longer stops it**: archive it
  (`sewers archive etl`, `DELETE /api/v1/dags/{dag}`, or the UI; needs
  `push`). Schedulers stop serving it, its queued runs don't start, and
  lists leave it out (`?archived=true` shows it); its runs and versions
  are kept, and pushing it again (or `sewers archive --restore`) restores
  it.
- **Deleting a DAG for good** (purging): once archived, and with no run
  queued or running, `sewers purge etl --yes`, `POST
  /api/v1/dags/{dag}/purge` or the UI (admins only) deletes its versions,
  runs, backfill records and the materializations its tasks wrote, and
  releases the assets it wrote, so another DAG can write them. External
  materializations stay, and so do attempt logs (the log store's retention
  applies). There is no undo.

See `docs/design/push.md` for why push (and not reloading or re-reading
files on a timer), and what it costs.

### Several schedulers on one database

With PostgreSQL (`--db postgres://…`) any number of `sewers serve` / `run` /
`resume` processes can share one database:

- **Run leases.** A scheduler drives a run only while it holds the run's
  lease, renews it every third of `--lease-ttl` (default 30s, env
  `SEWERS_LEASE_TTL`), and releases it when the run ends or `serve` shuts
  down. Expiry is judged by the database's clock.
- **Takeover.** Every lease TTL, each `serve` adopts unfinished runs whose
  lease has expired (their scheduler died), and retries attempts that were
  in flight.
- **Schedules.** Scheduled runs are named after their tick
  (`<dag>__<YYYYMMDDTHHMMSSZ>`), so a tick creates one run whichever daemon
  fires first. Runs are created `queued` and started by the database,
  which enforces each DAG's `max_active_runs` across every scheduler.
- **Fencing.** Each lease has a token that increases whenever the run
  changes hands; every write a scheduler makes carries it and is refused
  once the lease has moved on. A scheduler that was cut off or paused
  therefore cannot overwrite the new owner's work, even if a task happens
  to be back in the state it expects.
- **Losing a lease** (detected on renewal or on a refused write) makes a
  scheduler stop driving the run and cancel its in-flight attempts.

### `serve`

`serve` is event-driven like the run loop: it sleeps until the earliest cron
fire time, a run finishing, a new DAG version, or Ctrl-C. It serves every
DAG registered in the database (see [`push`](#deploying-dags-push)), and
starts queued runs while a DAG has fewer than `max_active_runs`
running; a paused DAG neither fires nor starts queued runs. A cron tick
that lands while the DAG already has `max_active_runs` unfinished runs is
skipped and logged, and cron ticks missed while no daemon was up, or while
the DAG was paused, are dropped. With `catchup: true`, every tick gets a
run instead: a busy DAG's runs queue and start as slots free up, and ticks
missed while down are queued at start (while paused, at the first tick
after unpausing), oldest first, back to the latest tick that has its run.
A DAG that never had a scheduled run starts at its next tick rather than
replaying history, and one catch-up queues at most the newest 1000 ticks
(older ones are logged and dropped). Cron times are read in the DAG's
`timezone`: `0 9 * * *` in `Europe/Brussels` fires at 9:00 local time in
winter and summer; a local time skipped by the spring change doesn't fire
that day, and one that happens twice in autumn fires once. Partition windows work the same way;
see [Partitions and assets](#partitions-and-assets). On start it resumes every unfinished run in the database. On Ctrl-C, in-flight runs stop
where they are (process tasks' process groups are killed) and are resumed by
the next `serve` or `resume`.

`--db` (default `sewers.redb`, env `SEWERS_DB`) and `--logs` (default `logs`,
env `SEWERS_LOGS`) select where metadata and task logs live. A
`postgres://` or `postgresql://` URL for `--db` uses PostgreSQL instead of a
local redb file; the schema is created on first use (put
`options=-c%20search_path%3D<schema>` in the URL to use a schema other than
the default). Passwords are masked in error messages. `RUST_LOG`
controls log verbosity.

### REST API

The API (OpenAPI 3.1, interactive docs at `/api/v1/docs`, spec at
`/api/v1/openapi.json` and committed as `crates/sewers-api/openapi.json`)
reads DAGs, runs, task instances and assets, streams changes as
Server-Sent Events at `/api/v1/events`, and takes actions:

| Action | Endpoint |
| --- | --- |
| Pause / unpause | `PATCH /api/v1/dags/{dag}` `{"paused": true}` |
| Trigger a run | `POST /api/v1/dags/{dag}/runs` `{"partition": "2026-09-23"}` (queued; a scheduler starts it) |
| Backfill | `POST /api/v1/dags/{dag}/backfills` `{"from": …, "to": …, "missing_only": true}` |
| A DAG's backfills, with progress | `GET /api/v1/dags/{dag}/backfills` |
| A backfill and its runs | `GET /api/v1/backfills/{id}` (runs also: `GET /api/v1/runs?backfill={id}`) |
| Cancel a backfill's unfinished runs | `POST /api/v1/backfills/{id}/cancel` |
| Cancel | `POST /api/v1/runs/{run}/cancel` |
| Clear a task (and downstream) | `POST /api/v1/runs/{run}/tasks/{task}/clear` `{"downstream": true}` |
| Mark a task | `POST /api/v1/runs/{run}/tasks/{task}/mark` `{"state": "success"}` (or `failed`, `skipped`) |

Clearing starts tasks over (back to `pending`, attempt numbers still
growing); marking sets a finished state, and downstream tasks go on from
there. On a finished run it applies at once (200; a clear queues the run
again). On a queued or running run the scheduler driving it applies it
(202): a running attempt is stopped first, the rest of the run carries on,
and a command that arrives just as the run ends applies to the finished
run. Like cancelling, commands apply at least once, so a scheduler dying
at the wrong moment may run a cleared task once more.
| Report an external materialization | `POST /api/v1/assets/{key}/materializations` |
| Push a DAG (a new version) | `PUT /api/v1/dags/{dag}` with the DAG as JSON (checked like a file) |
| Archive / restore a DAG | `DELETE /api/v1/dags/{dag}` / `PATCH /api/v1/dags/{dag}` `{"archived": false}` |
| Delete an archived DAG and its history (admins) | `POST /api/v1/dags/{dag}/purge` |
| Make an earlier version current | `POST /api/v1/dags/{dag}/versions/{hash}/activate` |

Serve it next to the scheduler, or on its own:

```sh
SEWERS_API_TOKEN=… sewers serve dags/*.yaml --listen 127.0.0.1:8080
SEWERS_API_TOKEN=… sewers --db postgres://… api --listen 0.0.0.0:8080
```

A standalone `sewers api` needs PostgreSQL: a redb file can only be
opened by one process. Callers send `Authorization: Bearer <token>`;
browsers exchange the token once at `POST /api/v1/auth/session` for an
HttpOnly session cookie (12 hours; signed with a key from a random
secret kept in the metadata store and the root token, so every API
process accepts it, rotating the root token ends every session, and a
cookie says nothing about the token; a service account's session ends
when its token changes). `--no-auth` is only accepted on loopback addresses. Behind a
proxy that serves plain HTTP to users, pass `--insecure-cookies`.

### Users and access

`SEWERS_API_TOKEN` is the *root* token: whoever holds it may do anything,
including managing users. People sign in through single sign-on
(Keycloak, Okta, Entra ID, Google or GitHub; see [docs/sso.md](docs/sso.md)),
their groups there granting them roles:

```sh
sewers serve --listen 0.0.0.0:8080 --sso sso.yaml
sewers policy add g group:keycloak/data-eng operator
```

Programs (CI jobs, scripts, other services) use service accounts, each
with its own token and roles (also how people sign in without single
sign-on):

```sh
sewers user add alice --role viewer        # prints alice's token, once
sewers user add bob --role operator
sewers user list
sewers user remove alice                   # her token and sessions stop working
```

Three roles are built in: `viewer` reads everything; `operator` also
triggers, pauses, backfills, cancels, clears, marks and reports
materializations; `admin` may do anything, including pushing DAGs. Grant
`push` to let others deploy DAGs (`sewers policy add p ci 'dag/*' push`);
a DAG that writes assets (`outputs`) also needs `materialize` on each of
them, as its runs trigger whatever waits on them (operators have it on
everything; `sewers policy add p ci 'asset/lake/*' materialize`). Define your own with policy
rules ([Casbin](https://casbin.org) RBAC): `p` rules say a user or role
may do an action to an object, `g` rules grant roles.

```sh
# team-a may read and trigger its own DAGs and read its assets
sewers policy add p team-a 'dag/team_a_*' read
sewers policy add p team-a 'dag/team_a_*' trigger
sewers policy add p team-a 'asset/lake/team_a/*' read
sewers policy add g carol team-a
sewers policy list
```

Objects are `dag/<name>`, `asset/<key>` and `all` (users and policies);
a trailing `*` matches a prefix. Actions are `read`, `trigger`, `pause`,
`backfill`, `cancel`, `clear`, `mark`, `materialize`, `push`, `admin`, or
`*`.
Lists and the event stream only show what the caller may read, and the UI
hides the actions they may not take (`DagDetail.allowed`). The same is
available over the API to admins (`/api/v1/users`, `/api/v1/policies`);
`/api/v1/me` says who you are. Users and rules live in the metadata store,
so every API process enforces the same ones; changes made elsewhere apply
within about a second. With a redb `--db`, run the `user` and `policy`
commands while `serve` is stopped (or use the API): the file is locked
by the running process.

### Pools and priorities

`max_active_tasks` and `max_active_runs` limit one DAG. To limit what
many DAGs share (a warehouse, an API's rate limit, a machine's cores),
create a **pool** and put tasks in it:

```sh
sewers pool set warehouse 10 --description "the shared warehouse"
sewers pool list      # warehouse  10 slots  3 running  12 waiting  the shared warehouse
```

```yaml
name: finance_report
priority: 10                 # ahead of the backfill below in the line
defaults: { pool: warehouse }
tasks:
  - { id: load, run: { type: process, command: [./load.sh] } }
  - { id: publish, depends_on: [load], pool: api, priority: 20, run: { type: process, command: [./publish.sh] } }
```

Before a pooled task starts, its scheduler asks the store for a slot. A
task gets one when the pool has a free slot that no task ahead of it in
line is owed: the line is ordered by `priority` (the DAG's, or the
task's own), then by when each task started waiting. Every scheduler on
the database shares the pools, and a slot freed by any of them wakes the
tasks waiting for it at once (through the change feed). Tasks of a
scheduler that died don't hold anyone up while they wait; tasks that were
*running* keep their slots until their run is taken over, since their
processes may still be running. A pool of 0 slots holds its tasks back;
a DAG naming a pool that doesn't exist is refused when it is pushed
(`pool set` it first), and a task whose pool was deleted since fails,
saying so. Tasks without `pool:`
aren't limited. Admins can also manage pools through the API
(`/api/v1/pools`), which anyone who may read everything can list.

Priority is strict: while higher-priority work keeps a pool busy, lower
priority work waits, however long it has waited (see
`docs/design/pools.md` for why, and what else could be done).

A pool can also have a **circuit breaker**, for when what it guards is
down: rather than every task hammering a failing warehouse and burning
its retries, the pool stops handing out slots and its tasks wait.

```sh
sewers pool set warehouse 10 --breaker 5/10m --cooldown 1m --probe-timeout 10m
sewers pool list   # warehouse  10 slots  0 running  14 waiting  breaker 5/10m, cooldown 1m, probe timeout 10m: open until …
```

It trips after 5 failures within 10 minutes of tasks holding the pool's
slots that point at what the pool guards: each `external` error counts,
and `timeout`s once per DAG (one slow DAG shouldn't shut the pool for
everyone; several timing out together point at what they share). User
errors and bugs never count. When it trips, running tasks finish and no
new ones start. After the cooldown one task goes first as a **probe**:
the waiting task that usually finishes soonest (by the median of its
recent successful attempts; unknown durations go last), so the answer
comes quickly. If the probe succeeds within its timeout the breaker
closes and the line moves on; if it fails, or doesn't finish in time, the
breaker opens again for twice as long (up to an hour). The pools page
shows each breaker as flowing, shut, or testing.

### Alerts and metrics

**Notifications.** The environment file (`--environment`) says where
alerts go; every `serve` follows the database's change feed and POSTs
them, each one once however many schedulers there are:

```yaml
ui_url: https://sewers.example.com        # for links in alerts
notifications:
  - name: oncall
    url: ${SLACK_WEBHOOK}                  # ${VAR}s come from the environment
    format: slack                          # a message; default `json`, the event
    events: [run_failed, breaker_opened]   # the default
  - name: billing-team
    url: https://alerts.example.com/sewers
    headers: { Authorization: "Bearer ${ALERTS_TOKEN}" }
    events: [task_failed, run_succeeded]
    dags: ["billing_*"]                    # default: every DAG
```

Events are `run_failed` (with its failed tasks, their errors and failure
kinds), `run_succeeded`, `task_failed` (no retries left) and
`breaker_opened`. A webhook that fails is retried after 1, 5 and 30 s,
then the alert is logged and dropped; alerts about what happened while no
scheduler ran aren't sent.

**Metrics.** `GET /api/v1/metrics` serves Prometheus gauges read from the
database, so any API process reports the whole system: per DAG
`sewers_dag_paused`, `sewers_runs_active{state="queued|running"}`,
`sewers_dag_last_run_failed` and
`sewers_dag_last_success_timestamp_seconds`; per pool `sewers_pool_slots`,
`sewers_pool_slots_used`, `sewers_pool_waiting` and
`sewers_pool_breaker_open`. It needs `read` on everything, e.g. a viewer's
token:

```yaml
scrape_configs:
  - job_name: sewers
    metrics_path: /api/v1/metrics
    authorization: { credentials_file: /etc/prometheus/sewers-token }
    static_configs: [{ targets: ["sewers.example.com:8080"] }]
```

```yaml
# e.g. alert rules
- alert: SewersDagStale        # no success in a day
  expr: time() - sewers_dag_last_success_timestamp_seconds > 86400 and on(dag) sewers_dag_paused == 0
- alert: SewersBacklog
  expr: sewers_runs_active{state="queued"} > 10
```

See `docs/design/alerts.md` for the design.

### Task logs

Runners write each attempt's output to
`<logs>/<run>/<task>/attempt-<n>.log` on the scheduler's host.
`serve --listen` serves those directly. For an API elsewhere, give every
scheduler and the API a shared `--log-store` (env `SEWERS_LOG_STORE`):
`s3://bucket/prefix`, `gs://…`, `az://…` (credentials from the usual
environment variables) or `file:///mounted/dir`. Schedulers then copy each
attempt's log there every 5 seconds while it runs, and completely before its
outcome is recorded, so a finished task's log is always complete.
`GET /api/v1/runs/{run}/tasks/{task}/attempts/{try}/log?offset=` returns
it as text (`X-Log-Next-Offset`, `X-Log-Complete`); `&follow=true` streams
it as Server-Sent Events until the attempt ends.

## Formal verification

The environment merge and the pools' circuit breaker have Lean 4 models
with machine-checked proofs (`verify/`): for example, that a task's own
settings always win, that filling the environment in at dispatch gives
exactly what loading under that environment would, that an open breaker
admits nothing and a half-open one only its probe, and that one DAG
timing out can't trip a breaker on its own. Differential tests run
thousands of random cases through the Rust and the models and fail on any
difference. `./scripts/check-proofs.sh` runs both; see
`docs/design/verification.md` for what is and isn't covered.

## Deployment and task semantics

### Why a task failed

A failed attempt is classified, and the class decides whether it is
retried. Tasks report it with their exit code, following `sysexits.h`
(process and Wasm tasks alike):

| Exit code | Class | Retried? |
| --- | --- | --- |
| 64, 65, 66, 78 (usage, data, no input, configuration) | `user`: the task's own fault | no: it would fail the same way again |
| 69, 75 (unavailable, temporary failure) | `external`: something it depends on | yes |
| 70 (software) | `task`: a bug in it | yes |
| killed at `timeout` | `timeout`: too slow, or what it waits for is | yes |
| anything else (e.g. 1) | `unknown` | yes |

A command that doesn't exist, or a pool deleted after its DAG was
pushed, is a `user` error too. The class is recorded with the error (`sewers status <run>`,
`failure` in the API, and the run page). A wrapper that knows its tool's
errors can pass them on, e.g. `trino … || case $? in …) exit 69;; esac`.

### Tasks run at least once

A task can run more than once: after a retry, or when a scheduler dies and
another one takes its run over while the first attempt is still going.
sewers guarantees that its *own* records are never corrupted by this (writes
are fenced, see above), but side effects in other systems are the task's
business. Two variables make that easy:

| Variable | Meaning |
| --- | --- |
| `SEWERS_LOGICAL_TIME` | The point in time the run is for (RFC 3339, UTC): its schedule tick, or its creation time for manual runs. Identical for every attempt, so a rerun processes the same data slice. |
| `SEWERS_TRY_NUMBER` | Increases with every attempt of a task, whichever scheduler starts it. A scheduler that lost the run can no longer start attempts. |
| `SEWERS_RUN_ID`, `SEWERS_TASK_ID` | Which run and task this attempt belongs to. |
| `SEWERS_ATTEMPT_ID` | Names this attempt (`sewers-` and 16 hex digits); the same one a plugin names its Job or container after. |
| `SEWERS_PARTITION`, `SEWERS_PARTITION_START`, `SEWERS_PARTITION_END` | For partitioned runs: the partition key, and for time partitions its window. |
| `SEWERS_PARAM_<NAME>` | Each of the run's [params](#run-parameters), defaults filled in. |
| `SEWERS_CONTEXT` | A JSON file with the same facts, typed (`run_id`, `task_id`, `try_number`, `attempt_id`, `logical_time`, `partition` with `key`, `start`, `end`, `params`), the attempt's `scratch_dir`, and its `inputs` and `outputs` (each `key`, `partition` and `location`, resolved); the SDKs read it with `context()`. |

So:

- **Make tasks idempotent** with respect to `SEWERS_LOGICAL_TIME`: overwrite
  the partition for that time (`INSERT OVERWRITE`, `MERGE`, upsert keyed on
  it) instead of appending.
- **Fence external writes** where overlapping attempts could interfere: have
  the destination accept a write for `(run, task)` only if its
  `SEWERS_TRY_NUMBER` is at least the highest one seen, so a stale attempt
  can't overwrite a newer one.

### What a task sees

A process task starts with **none of the scheduler's environment**: not
its `PATH` or `HOME`, not the database URL, API token or cloud
credentials the scheduler itself runs with. It sees its DAG's `env:`, the
`SEWERS_*` variables above, `TMPDIR`, and only those of the scheduler's
variables its `inherit_env` names (set it in the [environment
file](#environment-files-where-per-environment), for every task, or on a
task). Programs named without a path are still found on the scheduler's
`PATH`, and `sh` has its own default one; a task that runs tools from
elsewhere, or needs `HOME`, says so with `inherit_env`.

Each attempt gets its own **scratch directory**, readable only by the
scheduler's user: its `TMPDIR`, its working directory unless `cwd` says
otherwise, and where `$SEWERS_CONTEXT` is. It is created empty for the
attempt and removed when the attempt ends, however it ends, so nothing an
attempt leaves there reaches the next one: state that should outlive an
attempt belongs somewhere the task owns (and whether this is a retry is
`SEWERS_TRY_NUMBER`'s to say).

Every runner gives its tasks a scratch directory (`TMPDIR`) and
`$SEWERS_CONTEXT`, each in its own way:

| Runner | Scratch directory | `$SEWERS_CONTEXT` |
| --- | --- | --- |
| `process` | a fresh directory on the scheduler's host, also the working directory | `context.json` in it |
| `wasm` | the same, preopened as `/sewers` (the guest's first preopen, before its own `preopens:`) | `/sewers/context.json` |
| `docker` | `/sewers/scratch`, copied into the container before it starts (so a remote daemon works), writable by any user | `/sewers/context/context.json` |
| `k8s` | `/sewers/scratch`, an `emptyDir` | `/sewers/context/context.json`, projected from the pod's `sewers.dev/context` annotation |

Wasm, Docker and Kubernetes tasks don't see the scheduler's environment
either: only `env:` and what sewers gives them. The SDKs read the file
with `context()` (`from sewers import context`; `import { context } from
"@sewers/sdk"`). See `docs/design/no-ghosts.md` for why, and what comes
next.

### Tokens instead of credentials

A task that reads a bucket or a database shouldn't hold a long-lived key
to it, nor see the scheduler's. With an `identity` section in the
environment file, sewers gives each attempt **short-lived tokens of its
own**, signed by sewers (OpenID Connect ID tokens, RS256), which the
cloud providers and Vault accept through federation: the resource's owner
decides, in their own IAM, what a DAG's tasks may do.

```yaml
# env/prod.yaml
identity:
  issuer: https://sewers.example.com   # where the keys are published
  ttl: 15m                             # default; rewritten at half of it
  aws:   { role: "arn:aws:iam::123456789012:role/sewers-{dag}" }
  gcp:   { provider: projects/42/locations/global/workloadIdentityPools/sewers/providers/prod,
           service_account: "{dag}@data.iam.gserviceaccount.com" }   # optional
  azure: { tenant: 0a1b…, client: "{dag}-client-id" }
  vault: { address: https://vault.internal, role: "sewers-{dag}" }
```

Each token's subject is `dag:<dag>:task:<task>`; its claims (`dag`,
`task`, `run`, `attempt`, `try`, `partition`, `outputs`) come from the
stored run and DAG, never from the task. `{dag}` and `{task}` are filled
into roles and clients. Each target gets its own token, with its own
audience, in a file in the attempt's `identity/` directory, and the
variables its SDKs already read, so a task needs no code:

| Target | What the task gets |
| --- | --- |
| any (your own services) | `SEWERS_IDENTITY_TOKEN_FILE` (audience: the issuer, or `audience:`) |
| AWS | `AWS_WEB_IDENTITY_TOKEN_FILE`, `AWS_ROLE_ARN`, `AWS_ROLE_SESSION_NAME` (the attempt id) |
| GCP | `GOOGLE_APPLICATION_CREDENTIALS`: an external-account file reading the token |
| Azure | `AZURE_FEDERATED_TOKEN_FILE`, `AZURE_CLIENT_ID`, `AZURE_TENANT_ID` |
| Vault | `VAULT_ADDR`, `SEWERS_VAULT_ROLE`, `SEWERS_VAULT_MOUNT`, `SEWERS_VAULT_JWT_FILE` (`vault write auth/$SEWERS_VAULT_MOUNT/login role=$SEWERS_VAULT_ROLE jwt=@$SEWERS_VAULT_JWT_FILE`) |

A task's own `env` wins over these (another role for one task, say). The
files are rewritten before they expire for as long as the attempt runs:
by the scheduler for `process` and `wasm` tasks (in the scratch
directory), copied into the container again by the Docker plugin, and in
a Secret per attempt (owned by its Job) for Kubernetes, which the kubelet
updates. Each attempt's identity (subject, issuer, roles, never a token)
is recorded with what it was dispatched with, and shown on the run page.
**Every token sewers signs is logged** in the store, refreshes included:
its attempt, audience, signing key, `jti` and lifetime, never the token
(`sewers identity tokens <run> [--task t]`, `GET /api/v1/runs/{run}/tokens`,
and *Tokens attempt N was issued* on the run page), so who could act as a
task, and when, is a matter of record; purging a DAG deletes its runs'.

The keys are in the store: the first scheduler that needs one makes it,
and every scheduler sharing the store signs with the newest. The issuer
URL must serve the discovery document and the public keys: the API does
(`serve --listen`, `sewers api`, under the issuer's path:
`<issuer>/.well-known/openid-configuration` and `…/jwks.json`), or
publish them as static files (a bucket, a CDN) where the scheduler needn't
be reachable:

```sh
sewers --environment env/prod.yaml identity publish site/   # site/.well-known/…
sewers --environment env/prod.yaml identity rotate          # sign with a new key
```

`rotate` keeps the previous key published (its tokens are still valid
for a while) and drops older ones; publish again after rotating.

The signing key can also stay out of the store, in a KMS: sewers then
only ever sees its public part (published as above) and signatures.

```yaml
identity:
  issuer: https://sewers.example.com
  signing:
    vault_transit: { address: https://vault.internal:8200, key: sewers-tokens }  # an rsa-2048 key
    # or any KMS, through a program:
    # command: [/opt/sewers/signers/aws-kms, alias/sewers-tokens]
```

With Vault Transit, the scheduler signs as itself (`VAULT_TOKEN`, or
`token_file:` kept fresh by a Vault agent), with the key's latest
version, and `sewers identity rotate` adds a version. A signer program is
run with `public` (it prints the public key, PEM) or `sign` (it signs
stdin with RS256 and prints the signature, base64); see
[`examples/signers`](examples/signers): `openssl` (a key in a file) and
`aws-kms`. Rotate those in the KMS itself. Either way, schedulers check
a key's signatures against its public part before publishing it, look
for a new version every minute, and keep the previous one published. Then
trust the issuer once per target: an IAM OIDC identity provider for the
issuer with audience `sts.amazonaws.com` and a role trust policy on
`sub` (AWS); a workload identity pool provider (GCP, which also takes the
keys uploaded, without a public issuer); a federated credential per
subject (Azure, which matches subjects exactly); a JWT auth role bound to
the audience `vault` and the subject (Vault). Plain process tasks on a
shared host run as one Unix user and can read each other's token files:
there the host is the boundary (see `docs/design/no-ghosts.md`);
Docker, Kubernetes and Wasm keep each task's tokens its own.

### Secrets that can't federate

A database password or an API key that no token can replace stays where
it is, in Vault or a Kubernetes Secret, and a task names where:

```yaml
tasks:
  - id: load
    secrets:
      DB_PASSWORD: { vault: "secret/data/etl/db#password" }   # <path>#<field>
      API_KEY: { k8s: "etl-creds/api-key" }                   # <secret>/<key>
    run: { type: k8s, image: ghcr.io/acme/etl:1.4 }
```

The value is read **where the task runs**, as the task: `vault` with the
attempt's own Vault login (its token, the environment's `identity.vault`
role, so the DAG's Vault policy decides what it may read), `k8s` by the
kubelet from a `secretKeyRef`. sewers stores and logs only where each
secret is (the run page shows `DB_PASSWORD from vault …`), never a
value. Each runner resolves the kinds it can: `process`, `wasm` and
`docker` read Vault (Docker through a private env file, never on a
command line); `k8s` reads both, keeping Vault's values in the attempt's
own Secret beside its tokens, so they're never in the Job. A DAG naming
a kind its runner can't resolve, or a variable that is also in its
`env`, is refused when it's loaded. Reading fails the attempt before the
task starts: as the task's fault (not retried) when Vault refuses or the
field isn't there, as external when Vault is down. Plain text in `env:`
keeps working; `validate` and `push` warn about variables whose names
look like secrets (`*_PASSWORD`, `*TOKEN`, `*_SECRET`, `API_KEY`, …).

### No orphaned task processes

On timeout or cancellation sewers stops the task's whole process group,
and on Linux also every process that left it (`setsid`, a daemon forking
twice) but still carries the attempt's `SEWERS_ATTEMPT_ID` in its
environment: sewers looks for them in `/proc`, and signals each through a
pidfd, so never a process that reused a pid. They get SIGTERM first, to
clean up, and SIGKILL once the task's `kill_grace` (default 10s) has
passed (while `serve` shuts down, a second at most). Only processes that cleared
their environment or run as another user escape that. A task that
succeeds or fails on its own may leave processes running on purpose; they
are left alone. If the scheduler itself is killed (`kill -9`, OOM), it can't; that is the job
of whatever runs it, and every production process manager does it:

- **systemd**: see [`deploy/sewers.service`](deploy/sewers.service). The
  service's control group contains every task process (even ones that
  detached with `setsid`) and is killed when the scheduler stops or dies.
- **Containers / Kubernetes**: when the container's main process exits, the
  kernel kills everything in its PID namespace.

`sewers serve` and `run` treat SIGTERM like Ctrl-C (stop and release leases),
so `systemctl stop`, `docker stop` and pod termination shut down cleanly.

## Layout

A Cargo workspace; the scheduler depends only on `sewers-core`, never on a
storage backend or runner (enforced by `scripts/check-layering.sh`).

| Crate | Responsibility |
| --- | --- |
| `sewers-core` | DAG model and validation, state machine, trigger rules, the `TaskRunner` / `MetadataStore` traits, `MemoryStore` |
| `sewers-scheduler` | Event loop (readiness, concurrency, retries, recovery) and the cron `Daemon` |
| `sewers-store-redb` | Embedded redb `MetadataStore` (default) |
| `sewers-store-postgres` | PostgreSQL `MetadataStore` (sqlx, embedded migrations) |
| `sewers-runner-process` | `type: process` |
| `sewers-runner-wasm` | `type: wasm` (wasmtime) |
| `sewers-api` | REST API (axum, OpenAPI via utoipa) over any `MetadataStore` |
| `sewers-identity` | Signing keys and signatures for tasks' tokens (RS256) |
| `sewers-logs` | Log stores: local attempt files, object stores (S3, GCS, Azure, `file://`) |
| `sewers` | Re-exports, `default_runners()`, and the `sewers` CLI |
| `sewers-runner-plugin` | The plugin protocol, and the runner that finds and runs plugins |
| `sewers-runner-k8s` | A plugin (its own binary) running tasks as Kubernetes Jobs |
| `sewers-runner-docker` | A plugin (its own binary) running tasks as Docker containers |
| `sewers-notify` | Notifications: webhooks from the change feed |
| `sewers-sdkgen` | Generates the SDKs' types from the DAG schema |
| `sdk/` | The Python and TypeScript SDKs, and `schema.json` |
| `web/` | The web UI (SvelteKit, TypeScript), embedded into the binary (feature `ui`) |

### Embedding and extending

```rust
use std::sync::Arc;
use sewers::{default_runners, Dag, DefaultRunnerOptions, MemoryStore, Scheduler};

let mut runners = default_runners(DefaultRunnerOptions::default())?;
runners.register(MyDockerRunner::new()); // any `impl TaskRunner` with its own `type:`
let dag = Dag::from_yaml_file("dags/etl.yaml", &runners)?;
let sched = Scheduler::new(MemoryStore::new(), Arc::new(runners), "logs");
let (run_id, state) = sched.trigger(&dag).await?;
```

A runner owns its config: everything in `run:` besides `type` is handed to
its `prepare()` when the DAG is loaded (to validate and resolve paths) and
to `run()` for each attempt. A store implementation should pass
`sewers_core::conformance::run_all` (feature `testing`).

## Not yet implemented

- Killing task processes that both leave their process group and clear
  their environment (or change user), on a timeout or cancellation, or
  any on macOS; on scheduler death the service's control group or
  container covers them (see "No orphaned task processes").
- Single sign-on: front-channel logout (Entra ID's way of signing people
  out of applications), and nested Google groups; see docs/sso.md.
- Exactly-once task execution. Writes are fenced (see above), so a
  scheduler that lost a run can't change it any more, but an attempt that
  was already running when its scheduler died or stalled may overlap with
  the retry started by the new owner: tasks run at least once.
