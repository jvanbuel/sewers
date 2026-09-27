# Schedulers: a guide for newcomers, told through sewers

This is a map of the field sewers lives in: the words people use, the
designs they choose between, what goes wrong, and where things are
heading. Every concept points at the sewers code that implements it, so
you can read the idea and then see it working.

Sections build on each other; the glossary at the end is for looking
things up.

1. [What "scheduler" means (it means four things)](#1-what-scheduler-means)
2. [The core vocabulary of workflow orchestration](#2-core-vocabulary)
3. [Time: schedules, logical dates, backfills](#3-time)
4. [How a scheduler decides what runs next](#4-deciding-what-runs-next)
5. [Where state lives, and why it's the hard part](#5-state)
6. [Failure: retries, at-least-once, idempotency](#6-failure)
7. [More than one scheduler: leases and fencing](#7-more-than-one-scheduler)
8. [Where tasks actually run: executors and isolation](#8-where-tasks-run)
9. [Paradigms: tasks, assets, durable execution, streams](#9-paradigms)
10. [The landscape and what's new](#10-the-landscape)
11. [Who may do what: access control](#11-who-may-do-what)
12. [Trade-offs cheat sheet](#12-trade-offs-cheat-sheet)
13. [Glossary](#13-glossary)
14. [Further reading](#14-further-reading)

---

## 1. What "scheduler" means

The word covers four different layers. Mixing them up is the most common
source of confusion.

| Layer | Question it answers | Examples |
|---|---|---|
| **CPU / OS scheduler** | Which thread runs on this core for the next few milliseconds? | Linux CFS/EEVDF, the tokio runtime's task scheduler |
| **Cluster / resource scheduler** | Which machine gets this container, given CPU/memory? | Kubernetes, Slurm, YARN, Nomad, Borg |
| **Job scheduler (time-based)** | Start this command at 03:00 every day. | cron, systemd timers, Kubernetes CronJob |
| **Workflow orchestrator** | Run these steps in dependency order, retry failures, remember what happened, re-run the missing pieces. | Airflow, Dagster, Prefect, Argo Workflows, Flyte, Temporal, **sewers** |

sewers is a **workflow orchestrator**. It *uses* the other layers: tokio
schedules its async tasks onto threads, and a real deployment may put its
task processes into Kubernetes pods. What an orchestrator adds over cron is
*dependencies*, *memory* (a durable record of every run) and *recovery*.

> Rule of thumb: cron knows *when*. An orchestrator knows *when*, *what
> depends on what*, *what already happened*, and *what to do after a crash*.

## 2. Core vocabulary

Most orchestrators share these ideas, under slightly different names.

- **DAG** (directed acyclic graph): the tasks of a workflow and their
  dependencies. *Directed*: "A before B". *Acyclic*: no loops, so there's
  always an order to run things in (a **topological order**). In sewers:
  `crates/sewers-core/src/dag.rs`, which validates the YAML into a
  `petgraph` graph and rejects cycles.
- **Task**: one unit of work in a DAG (Airflow calls its task *types*
  **operators**). In sewers a task has a `run:` block naming a **runner**
  (`process`, `wasm`, `empty`).
- **Run** (Airflow: *DAG run*): one execution of a whole DAG, e.g. "the
  nightly ETL for 2026-09-24". `RunRecord` in `crates/sewers-core/src/store.rs`.
- **Task instance**: one task within one run. It has a **state** and a
  **try number**. `TaskInstance` in the same file.
- **Attempt / try**: one execution of a task instance. A task that fails
  and is retried has several attempts; sewers numbers them 1, 2, … and
  keeps a log per attempt.
- **State machine**: the allowed states and transitions. Being explicit
  about them is what lets a scheduler recover sanely after a crash. Look at
  `TaskState::can_transition_to` in `crates/sewers-core/src/state.rs`:
  `pending → queued → running → success | failed | up_for_retry`, plus
  `upstream_failed` and `skipped`.
- **Trigger rule**: when a task may run given its upstreams' outcomes. The
  default is "all upstreams succeeded", but a cleanup task wants "all
  upstreams are done, however they ended" (`all_done`), and an alert wants
  "any upstream failed" (`one_failed`). `crates/sewers-core/src/trigger.rs`.
- **Metadata store / metadata database**: where the orchestrator records
  everything: runs, task states, attempts. It's the orchestrator's memory.
  `MetadataStore` trait, with redb, Postgres and in-memory implementations.
- **Scheduler vs executor vs worker**: in Airflow's vocabulary the
  *scheduler* decides what should run, the *executor* decides how to
  launch it (local process, Celery queue, Kubernetes pod), and *workers*
  actually run it. In sewers the scheduler loop plus the **runners**
  (`TaskRunner` trait) play these roles.

## 3. Time

Time is subtler than it looks, and it's where newcomers get tripped up most.

- **Schedule**: when runs should be created, usually a **cron expression**
  (`0 3 * * *` = 03:00 daily; sewers also accepts a 6th seconds field).
- **Logical date / logical time** (older Airflow: *execution date*): the
  point in time a run is *about*, not when it happened to start. The run
  for "2026-09-24" might start at 03:00 on the 25th, or be re-run a week
  later; its logical time stays 2026-09-24. Tasks should read it (sewers
  exposes `SEWERS_LOGICAL_TIME`) instead of the clock, so that re-running
  processes the same data.
- **Data interval**: the slice of time a run covers, e.g. a daily run
  covering `[2026-09-24, 2026-09-25)`. Airflow runs a daily job *at the end*
  of its interval, when the data is complete. sewers' time partitions use
  exactly this model: `schedule: partitions` queues the run for a window
  when the window closes, and the task sees it as `SEWERS_PARTITION_START`
  and `SEWERS_PARTITION_END` (`crates/sewers-core/src/partition.rs`).
- **Catchup**: after downtime, should the missed schedule ticks run? For a
  data pipeline, usually yes; for "send the morning email", no. So it's
  opt-in: with `catchup: true`, a partitioned DAG gets a run for every
  window that closed while no scheduler was running
  (`queue_closed_partitions` in `crates/sewers-scheduler/src/daemon.rs`),
  and a cron DAG a run for every tick since the last one that has its run
  (`queue_missed_ticks`). Partitions make this better defined: a missed
  *window* is a concrete slice of data that nobody built, while a missed
  *tick* is just a moment that passed, which is why cron catch-up needs a
  bound. sewers only catches up from the latest scheduled run it can find
  (a brand-new DAG doesn't replay history; Airflow's equivalent is the
  `start_date`), and at most 1000 ticks (a per-second schedule down for a
  day would otherwise queue 86,400 runs). Catch-up also changes what
  happens when a DAG is busy: without it, a tick that finds the previous
  run still going is skipped; with it, the tick's run waits in the queue.
- **Backfill**: deliberately running a DAG for past logical dates, e.g.
  after adding a new pipeline, or to fix bad data. Needs idempotent tasks
  (section 6) and concurrency limits so a year's backfill doesn't flatten
  your warehouse (`max_active_runs`). `sewers backfill --from --to
  [--missing-only]` queues one run per partition; with `--missing-only` it
  skips partitions whose outputs were already *materialized* (built).
- **Clock skew**: machines disagree about the time. sewers judges lease
  expiry by the *database's* clock (Postgres `now()`) for this reason.

## 4. Deciding what runs next

At its core a scheduler repeatedly answers: *which tasks are ready?* A task
is ready when its trigger rule is satisfied and there's capacity.

**Polling vs event-driven.** The classic design is a **tick loop**: every N
seconds, scan the database for runs and tasks, work out what's ready, start
it. It's simple and robust, and every change is picked up eventually. But
latency is bounded by the tick, and each tick costs work proportional to
*everything* in flight. Airflow 1.x spent a lot of time here, and scheduler
latency was its biggest complaint.

An **event-driven** loop sleeps until something happens (a task finished,
a timer fired) and then only looks at what that event could affect. sewers
works this way (`crates/sewers-scheduler/src/scheduler.rs`): when a task
finishes, only its downstream tasks' counters change (`UpstreamCounts`),
so the work is O(V + E) over a whole run instead of O(V) per tick. There's
a test asserting that (`long_chain_is_linear`).

**Concurrency limits** are part of "ready":

- per run: `max_active_tasks` (don't start 5,000 tasks at once);
- per DAG: `max_active_runs` (enforced by the store so every scheduler
  agrees; see `start_queued_runs`);
- per resource: Airflow's *pools* ("at most 4 tasks hitting this API").
  sewers doesn't have these yet.

**Queued runs.** When a run can't start because the DAG is at its limit, it
waits in a `queued` state. The store promotes queued runs atomically, which
is what makes the limit hold across several schedulers.

## 5. State

The metadata store is where orchestrators live or die.

- **Write before you act.** sewers marks a task `running` in the store
  *before* it starts the process. After a crash, the store is a truthful
  (if pessimistic) record: anything `running` may have run.
- **Transactions.** State changes that must happen together (the
  instances of a run, a batch of transitions) commit in one transaction.
  sewers batches everything a loop pass changed into one commit, because
  each commit costs an fsync.
- **Optimistic concurrency.** Each write says what state it expects to
  replace ("pending → queued"); if something else changed it first, the
  write fails with a conflict instead of overwriting (`commit_batch`).
- **Change feeds.** Other processes (the API, other schedulers) want to
  know what changed without re-reading everything. sewers records every
  change in a feed, written in the same transaction as the change
  (`changes_since`, `wait_for_changes`); this is the **transactional
  outbox** pattern. The Postgres implementation has a subtle problem worth
  reading about: sequence numbers are handed out in insert order, not
  commit order (migration `0008_change_feed.sql` explains the fix).
- **Snapshots of definitions.** If you edit a DAG while it's running, which
  version does the run use? sewers snapshots each DAG version by content
  hash and a run always uses its own (`dag_hash`). Airflow 3 added **DAG
  versioning** for the same reason.

## 6. Failure

Things fail: tasks crash, machines die, networks partition. The vocabulary:

- **Retries** with a **delay** (often exponential **backoff**). In sewers:
  `retries` and `retry_delay_secs`, state `up_for_retry`.
- **The thundering herd**: when many tasks fail together (the warehouse
  went down), a fixed retry delay makes them all come back together, and
  knock it over again. *Backoff* lowers the rate over time; *jitter*
  (randomising each wait) breaks up the herd; you want both (Marc
  Brooker, "Exponential Backoff and Jitter"). sewers'
  `retry_exponential_backoff` waits half the backed-off delay for sure
  and a random part of the rest ("equal jitter"), so no retry comes back
  almost at once. The "random" part is derived from the run, task and
  attempt, and the wait is counted from when the attempt ended, which is
  stored: so a scheduler that restarts, or takes a run over, retries each
  task when the first one would have, instead of all at once
  (`TaskSpec::retry_delay`).
- **Timeouts** so a hung task doesn't hold a slot forever.
- **Whose fault was it?** Retrying only helps when the cause is outside
  the task. Systems classify errors for this: HTTP's 4xx (the client's
  fault) and 5xx (the server's), Trino's `USER_ERROR`, `EXTERNAL` and
  `INSUFFICIENT_RESOURCES`, and Unix's `sysexits.h`, which sewers reads
  from exit codes (`FailureKind`): a `user` error isn't retried at all.
  Timeouts are the hard case: from outside, "the warehouse was slow" and
  "the query was too big" look alike. HTTP separates them by *who
  observed* the timeout (408 vs 504); across many tasks, *correlation*
  separates them (many unrelated tasks timing out at once points at
  what they share).
- **Circuit breakers** (Michael Nygard, *Release It!*): retries, however
  well spread, still spend every task's attempts on a dependency that is
  down. A breaker counts failures that point at the dependency and, past
  a threshold, *opens*: callers stop trying and wait (or fail fast). After
  a cooldown it goes *half-open* and lets one **probe** through; success
  *closes* it, failure opens it again, often for longer. The design
  questions: what counts (sewers: `external` errors, and `timeout`s once
  per DAG, so correlation does the classifying), over what window (a
  count in a sliding window, versus a failure *rate*, as in resilience4j
  and Envoy's outlier detection), what waits do while open (sewers keeps
  tasks queued, so nothing needs re-running), and which call probes
  (sewers picks the waiting task that usually finishes soonest, with a
  timeout, so the answer comes fast and a hung probe can't wedge it
  half-open). Kubernetes has no breaker of its own for this; service
  meshes put one in the proxy, per upstream host.
- **Delivery semantics**:
  - *at-most-once*: never run twice, but maybe not at all (fire and forget);
  - *at-least-once*: always runs, maybe more than once (retry on doubt);
  - *exactly-once*: the dream, which in general isn't achievable across a
    crash; you get *effectively-once* by combining at-least-once with
    idempotent effects.
- **Idempotency**: running something twice has the same effect as running
  it once. The workhorse technique of the whole field. Write to
  `table/partition=2026-09-24` with *overwrite*, not *append*; key external
  writes by run id and logical time. sewers runs tasks **at least once**
  and documents how to make them idempotent (README, "Tasks run at least
  once").
- **Orphans / zombies**: a task process whose scheduler died keeps running.
  If a new scheduler retries the task, two attempts overlap. Mitigations
  are process supervision (systemd's control group, container PID
  namespaces), heartbeats, and fencing (next section).

## 7. More than one scheduler

One scheduler is a single point of failure, so production setups run
several. Now they must not both drive the same run.

- **Leader election**: one active scheduler, others on standby (Kubernetes
  controllers, Airflow 1). Simple, but the leader is a bottleneck and
  failover takes a while.
- **Row locking**: all schedulers active, each grabbing different work
  with `SELECT … FOR UPDATE SKIP LOCKED` (Airflow 2's HA scheduler).
- **Leases** (what sewers does): a scheduler holds a time-limited claim on
  a run and keeps renewing it (**heartbeat**). If it dies, the lease
  expires and another takes over (`acquire_lease` in the store;
  `crates/sewers-scheduler/tests/leases.rs`).
- **The zombie problem**: a scheduler that *paused* (GC, network hiccup)
  past its lease expiry doesn't know it lost the run, and may write stale
  state over the new owner's. **Fencing tokens** fix it: every lease
  acquisition gets a bigger number, every write carries it, and the store
  rejects writes with an old number. This is Martin Kleppmann's argument
  in *How to do distributed locking* (see reading list); sewers implements
  it (`Fence`, `StoreError::StaleLease`, and the test
  `a_zombie_scheduler_cannot_overwrite_the_new_owners_attempt`).
- **Deterministic ids** for scheduled runs (`<dag>__<tick>`) make "two
  schedulers fired the same tick" harmless: the second insert is a
  duplicate and fails.

### Sharing capacity

When there isn't room for everything, a scheduler has to decide who
waits. **Pools** are named limits shared across DAGs (Airflow's pools,
sewers' `pool:`); within a pool, **priority** decides the order. Strict
priority is simple but can **starve** low-priority work forever, which
is why cluster schedulers use *aging* or *fair sharing* (each tenant
gets a share, as in YARN's fair scheduler or Kubernetes' API priority
and fairness), and sometimes **preemption** (stopping low-priority work
to make room). Enforcing a limit across several schedulers needs one
place that decides atomically: sewers claims slots in the store, locking
the pool's row (`claim_pool_slots`, `docs/design/pools.md`).

## 8. Where tasks run

- **In-process** (a function call): fastest, no isolation.
- **Subprocess** (sewers `process` runner): isolation by the OS, output to
  a log file, killable (sewers kills the whole process group on timeout).
- **Containers / pods** (Airflow's KubernetesExecutor, Argo, Flyte): each
  task in its own image with its own dependencies and resource limits.
  Slower to start (seconds), much better isolation and reproducibility.
- **WebAssembly** (sewers `wasm` runner): a sandbox with no file or network
  access unless granted, instruction budgets ("fuel") and memory caps,
  millisecond startup. Good for untrusted or small transforms; can't run
  arbitrary Linux programs.
- **Push vs pull**: the scheduler can *push* work to a worker, or workers
  *pull* from a queue (Celery, Prefect work pools, Temporal task queues).
  Pull scales out easily and lets workers live in other networks.
- **Logs**: where does task output go when workers are elsewhere? Ship it
  to shared storage (object stores), as sewers does with `--log-store`.
- **Executor vs operator**: Airflow separates *where* a task runs (the
  executor: local, Celery, Kubernetes) from *what* it does (the operator:
  SQL, Python, a pod). sewers' runner is both at once; a plugin like
  `sewers-runner-k8s` decides the "where" for its tasks.
- **Remote work outlives its scheduler.** A subprocess dies with the
  scheduler; a Kubernetes Job doesn't. A new scheduler must then
  **reattach** rather than resubmit, or two copies run. That needs an
  identity for the attempt that both schedulers agree on *before* the work
  is submitted: storing a handle after submitting leaves a crash window
  (Airflow's `reattach_on_restart` finds pods by labels holding the try
  number; sewers names the Job after a hash of run, task and try, and
  relies on "create fails if it exists"). The same idea underlies
  idempotency keys in payment APIs.
- **What vs where**: a DAG can name where a task runs (Airflow's
  `KubernetesPodOperator`) or leave it to configuration (Airflow's
  executors, Dagster's resources). Leaving it to config makes DAGs
  portable but hides a decision that matters, and raises the question of
  *when* it is made (at load time, so the record says where a run ran, or
  at dispatch, so today's config decides). sewers names the runner in the
  DAG and keeps only the *details* that differ between environments
  (context, namespace, network) in an environment file, relying on
  dev/prod parity (the same runner everywhere) instead of portability.
  Those details are looked up when a task is dispatched, not frozen with
  the run: a re-run should reproduce what a task does, but reach the
  infrastructure as it is today (a rotated credential, a moved cluster).
- **Detach vs cancel**: when a scheduler stops watching, it must let remote
  work run on (someone will reattach); when a user cancels, it must stop
  it. Conflating the two either kills work on every restart or leaks it on
  every cancel.

## 9. Paradigms

The biggest difference between orchestrators is *what they think the
workflow is*.

1. **Task-centric DAGs** (Airflow, Luigi, Argo, sewers today): you declare
   tasks and their order; the orchestrator runs them on a schedule. Easy
   to understand. But the thing you care about, the *data*, is implicit.
   (sewers is now in between: tasks declare `outputs`, and runs can be
   partitioned.)
2. **Asset-centric / data-aware** (Dagster's software-defined assets,
   Airflow's assets (called datasets before Airflow 3), dbt models): you
   declare the data products (tables, files, models) and how each is
   computed from others. The orchestrator knows lineage, can tell which
   assets are **stale**, and can trigger downstream work when upstream data
   changes instead of on a clock. **Partitions** (one piece per day,
   region, …) make backfills and incremental updates first-class.
   sewers' phase 5 (partitions and materializations) and phase 6 (asset
   triggers) go here.
3. **Durable execution** (Temporal, Restate, AWS Step Functions, Azure
   Durable Functions): you write ordinary code (loops, ifs, sleeps of a
   month) and the engine makes it survive crashes, by recording every
   step in an **event history** and **replaying** the code
   deterministically to rebuild its state. Great for business processes
   and long-running sagas. Less natural for "rebuild this table every
   night".
4. **Dataflow / streaming** (Flink, Kafka Streams, Beam): no runs at all;
   data flows continuously through operators. Orchestrators schedule
   *batches*; stream processors never stop.
5. **Declarative reconciliation** (Kubernetes controllers, Argo CD): declare
   the desired state; controllers keep nudging reality towards it. Dagster's
   *declarative automation* brings this idea to data assets: "keep this
   asset fresh", and the orchestrator works out when to run.

**Four levels within data orchestration.** Paradigms 1, 2 and 5 are easy
to confuse, because each builds on the one before:

| | What starts a run | What the scheduler knows |
| --- | --- | --- |
| Time-based (classic Airflow) | the clock | "the job ran for this date" |
| Partitioned assets (sewers phase 5) | the clock, per partition window | "this slice of this data exists, built by this run" |
| Asset-triggered (sewers phase 6, Airflow assets) | an upstream materialization | the above, plus lineage and staleness |
| Declarative (Dagster's automation) | the gap between desired and actual state | the above, plus a freshness goal |

Partitions alone don't change *what starts a run*: a partitioned daily DAG
still runs because a day ended. What they change is what the scheduler
*records*: materializations, so it knows which slices of which data exist
(`Materialization` in `crates/sewers-core/src/store.rs`). That record is
what makes the next two levels precise: without it, "orders changed"
can only mean "rerun everything downstream"; with it, it means "rebuild
2026-09-23".

**How sewers decides an asset-triggered run is due** (`crates/sewers-scheduler/src/assets.rs`)
is a good example of *comparing state instead of queueing events*. An
event queue ("orders changed, fx changed, orders changed…") must be
delivered exactly once, survive restarts, and be deduplicated across
schedulers. Instead, sewers looks at the current state: for partition
2026-09-23, take the latest materialization of each input; if one is
missing, wait; otherwise name the run after exactly those
materializations. Evaluating the same state again yields the same name,
which the database refuses as a duplicate, so it doesn't matter how often,
or by how many schedulers, the question is asked. That's *level-triggered*
logic (react to what *is*), as opposed to *edge-triggered* (react to each
change), and it's why Kubernetes controllers are written the same way.

**Code vs configuration.** Airflow DAGs are Python programs, which is
flexible, but then the scheduler must *execute user code* to find out what
the DAG is ("DAG parsing"), which was a major source of slowness and
fragility. sewers uses YAML, validated at load time, and snapshots it.
It's less expressive and much more predictable. Dagster and Prefect sit in
between (Python, but with clearer boundaries).

## 10. The landscape

A snapshot, by necessity dated; check each project's docs for today's state.

- **Apache Airflow**: the incumbent. Airflow 2 brought the HA scheduler
  (row locking) and the TaskFlow API. **Airflow 3** (2025) reworked the
  architecture: tasks talk to the scheduler through a Task Execution API
  instead of the metadata database directly, with DAG versioning, a new UI,
  assets (renamed from datasets) and event-driven scheduling on external
  events.
- **Dagster**: asset-first. Software-defined assets, partitions, asset
  checks (data quality), and **declarative automation** (conditions under
  which an asset should materialise) instead of hand-written schedules.
- **Prefect**: Python-native flows; version 3 brought events, automations
  and transactional semantics; work pools for pull-based workers.
- **Temporal / Restate**: durable execution; see section 9.
- **Kubernetes-native**: Argo Workflows (workflow steps as pods, defined in
  YAML CRDs), Flyte (typed, versioned, ML-oriented).
- **Newer / lighter**: Kestra (declarative YAML, event-driven), Windmill
  (scripts + flows), Hatchet and others built on Postgres queues.
- **Trends**: event-driven over polling; data-aware (assets, lineage,
  freshness) over pure time schedules; isolation of user code from the
  scheduler (API boundaries, containers, Wasm); Postgres as the one
  dependency (queues, notifications, locks); and observability (OpenLineage
  for cross-tool lineage, OpenTelemetry traces).

## 11. Who may do what

An orchestrator is a remote-code-execution service by design: triggering
a run executes whatever the DAG says. So once more than one person uses
it, "who may press which button" matters as much as scheduling.

- **Authentication vs authorisation.** *Authentication* answers "who are
  you?" (a token, a password, single sign-on). *Authorisation* answers
  "may you do this?". Keep them separate: sewers first turns a request
  into a **principal** (the root admin, a user, or anonymous;
  `Principal` in `crates/sewers-api/src/auth.rs`), then every handler
  asks whether that principal may perform an **action** on a
  **resource** (`AppState::authorize`).
- **ACL, RBAC, ABAC.** An *access control list* attaches "alice may
  trigger" to each object: precise, but unmanageable at scale. *Role-based
  access control* puts permissions on roles (viewer, operator) and people
  in roles: you manage a few roles instead of every pair. *Attribute-based*
  control decides from attributes of the user, the object and the context
  ("owners of a DAG may clear it during working hours"): most expressive,
  hardest to reason about. Airflow and Dagster ship RBAC; many companies
  add a few attributes on top (a DAG's team or owner).
- **Policy engines.** Instead of `if user.role == "admin"` scattered
  through handlers, the rules live in data and one engine evaluates them.
  [Casbin](https://casbin.org), which sewers uses, describes the
  *model* in a small config: what a request looks like (`sub, obj, act`),
  what a rule looks like, how roles chain (`g`), and a *matcher*
  expression; the *policy* is the list of rules. Changing from RBAC to
  "RBAC plus prefix-matched resources" was one line of matcher
  (`keyMatch(r.obj, p.obj)`, in `crates/sewers-api/src/authz.rs`). OPA
  (Rego) and Cedar (AWS) are the other well-known engines.
- **Least privilege** means giving each principal only what it needs:
  here a team role that may trigger `dag/team_a_*` and nothing else,
  rather than making everyone an operator.
- **Where the rules live, and staleness.** With several API processes,
  the rules must be shared, so sewers keeps them in the metadata store and
  each process caches an enforcer, reloading it when it's over a second
  old. That second is the **revocation latency**: how long a removed
  permission keeps working. Every cache of permissions has one; shorter
  costs more reads.
- **Tokens and sessions.** Store only a hash of each token, like
  passwords, so a leaked database doesn't leak access. (A random 256-bit
  token can't be guessed, so a fast hash is enough; human-chosen passwords
  need slow ones like Argon2.) Signed, *stateless* session cookies need no
  server-side session table but can't be revoked one by one; sewers
  checks on each request that the session's user still exists, so
  deleting a user ends their sessions.
- **Filtering vs refusing.** A list endpoint should show only what the
  caller may read, not refuse outright; otherwise a team role couldn't
  even see its own DAGs. The event stream needs the same filtering, which
  is easy to forget because it isn't a list.

## 12. Trade-offs cheat sheet

| Decision | One side | Other side | sewers |
|---|---|---|---|
| Loop | Polling: simple, self-healing, latency ≥ tick | Events: low latency, less work, must not miss events | Events, plus a slow safety scan |
| Store | Embedded (redb, SQLite): zero ops, one process | Server (Postgres): many processes, HA, more ops | Both, same conformance tests |
| Concurrency | One leader: simple, bottleneck | All active: scalable, needs leases/fencing | Leases + fencing tokens |
| Semantics | At-most-once: never duplicates, may skip | At-least-once: never skips, may duplicate | At-least-once + idempotency guidance |
| Definitions | Code: expressive, needs parsing/executing | Config: predictable, less expressive | YAML, snapshotted by hash |
| Isolation | In-process / subprocess: fast | Containers / Wasm / VMs: safer, slower | Subprocess and Wasm |
| Triggering | Time (cron) | Data (assets) / events | Both: cron, partition windows and asset materializations |
| Logs | Local files: simple | Shared object storage: readable anywhere | Local by default, `--log-store` |
| Access | One shared token: simple, all or nothing | Users and roles: least privilege, more to manage | Root token plus users with Casbin RBAC, rules in the store |

## 13. Glossary

- **ABAC / RBAC**: access control decided from attributes, or from roles.
- **Asset**: a data product (table, file, model) the orchestrator tracks.
- **At-least-once**: every task runs, possibly more than once.
- **Backfill**: running a pipeline for past logical dates.
- **Catchup**: running schedule ticks missed while the scheduler was down.
- **Change feed / outbox**: an ordered log of changes, written
  transactionally with them, for others to follow.
- **Circuit breaker**: stops calls to a failing dependency for a while,
  then lets a probe test whether it is back.
- **Cron**: a compact syntax for recurring times, and the Unix daemon.
- **DAG**: a directed acyclic graph of tasks.
- **Data interval**: the time range a run's data covers.
- **Durable execution**: code whose progress survives crashes by recording
  and replaying its steps.
- **Executor**: the component that launches tasks somewhere.
- **Fencing token**: an increasing number attached to writes so a stale
  holder's writes can be rejected.
- **Heartbeat**: a periodic "I'm alive" (lease renewal is one).
- **Idempotent**: safe to repeat.
- **Jitter**: randomness added to a delay so that many waiters don't act
  in lockstep.
- **Lease**: a lock that expires unless renewed.
- **Lineage**: which data was derived from which.
- **Logical date/time**: the moment a run is about.
- **Materialization**: producing (a partition of) an asset.
- **Metadata store**: the orchestrator's database of runs and states.
- **Operator / runner**: the kind of work a task does.
- **Partition**: an independently computed slice of an asset.
- **Policy**: the rules an authorisation engine evaluates.
- **Pool**: a named concurrency limit shared across DAGs.
- **Preemption**: stopping running work to make room for more urgent work.
- **Principal**: who a request acts as (a user, a service, an admin).
- **Priority / fair share**: who goes first when capacity is short; strict
  priority can starve low-priority work, fair sharing gives each tenant a
  share.
- **Reattach**: a new scheduler resuming watch over work a previous one
  started, instead of starting it again.
- **Run / DAG run**: one execution of a DAG.
- **Sensor**: a task that waits for something external (a file, a
  partition). Event-driven triggers are replacing polling sensors.
- **SLA / freshness**: how late or how old data may be.
- **Task instance**: one task in one run.
- **Starvation**: work that never gets to run because other work always
  goes first.
- **Thundering herd**: many clients retrying or waking at the same moment
  and overloading what they wait for; jitter spreads them out.
- **Topological order**: an order in which every task comes after its
  dependencies.
- **Trigger rule**: when a task may run given its upstreams' outcomes.
- **Zombie**: a process or scheduler still acting after it lost ownership.

## 14. Further reading

- Airflow docs, "Core Concepts" (DAGs, runs, tasks, scheduler, executor)
  and "Data-aware scheduling": the reference vocabulary.
- Dagster docs, "Assets", "Partitions" and "Declarative Automation": the
  asset paradigm.
- Temporal docs, "What is a Temporal Workflow?": durable execution and
  deterministic replay.
- Martin Kleppmann, *Designing Data-Intensive Applications*, chapters on
  batch processing, transactions and "the trouble with distributed
  systems"; and his post *How to do distributed locking* (fencing tokens).
- Maxime Beauchemin, *Functional Data Engineering* (idempotent, partitioned
  pipelines; the "why" behind logical dates).
- Verma et al., *Large-scale cluster management at Google with Borg*
  (EuroSys 2015): the cluster-scheduler layer that Kubernetes grew from.
- The sewers design docs: `docs/design/crate-split.md` and
  `docs/design/api-assets-ui.md`, which walk through real decisions and
  what changed while implementing them.
