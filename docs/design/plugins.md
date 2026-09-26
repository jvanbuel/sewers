# Plugins and remote attempts

## The problem

Task types were Rust code compiled into the binary (`process`, `wasm`).
`process` can run anything *on the scheduler's machine*, but a new type
meant a rebuild, and work that should run elsewhere (a Kubernetes Job, a
batch service) had no good home: wrapped in `process`, a `kubectl` call
dies with the scheduler, and the retry starts a second Job next to the
first.

## Decisions

- **Out of process, over stdin/stdout** (`sewers-runner-plugin`). A plugin
  is an executable found by name (`sewers-runner-<type>`), like `git` and
  `kubectl` subcommands. It can be written in anything, crashes on its own,
  and is versioned by a `protocol` number checked at startup. JSON over
  stdio instead of gRPC (Terraform's go-plugin): no code generation, and a
  plugin can be a shell script (the tests' are).
- **A process per call**, not a long-lived plugin server. `run` lives as
  long as its attempt; `describe` and `prepare` are quick. No connection
  to manage, and "the scheduler stopped watching" is simply "the `run`
  process was killed". The cost is a process start per call, negligible
  next to a task.
- **The log is stderr, the answer is stdout's last line.** Plugins print
  logs as they go without framing; the scheduler writes stderr straight to
  the attempt's log file (which is shipped to a log store as usual).
- **Reattach by name, not by a stored handle.** Every attempt has an id
  derived from run, task and try (`TaskContext::attempt_id`). A plugin
  names remote work after it and creates it atomically, so starting the
  same attempt twice finds the first instead of making another. The
  alternative, storing an external handle before or after submitting,
  always has a gap: crash after submitting but before storing, and the
  work is orphaned; store first, and the handle may name nothing. With the
  name fixed in advance there is no gap, and no new store field.
- **The scheduler reattaches, with the same try.** A scheduler taking a
  run over re-dispatches the running tasks of a runner that `reattaches()`
  with the same `try_number` and `started_at`, instead of counting the
  attempt as failed (what happens to `process` tasks, whose processes died
  with their scheduler).
- **Dropping detaches; cancelling cancels.** The scheduler drops an
  attempt's future when it stops watching (shutdown, lost lease) and when
  a task is cancelled; only in the second case does it now also call
  `TaskRunner::cancel`. For `process` both still kill the process group.
- **The scheduler owns timeouts.** The plugin host counts `timeout_secs`
  from the attempt's start (kept across reattaching), kills `run` and
  calls `cancel`. Plugins may also pass the deadline on (the Kubernetes
  plugin sets `activeDeadlineSeconds`), which holds even if no scheduler
  is left.

## The Kubernetes plugin

`sewers-runner-k8s` runs each attempt as a Job named after the attempt.

- **Through `kubectl`**, not a client library: kubeconfig contexts,
  in-cluster service accounts and cloud auth plugins (EKS, GKE, AKS) work
  as they do for the people running it, and every call it makes is one
  they can run themselves. The cost is needing `kubectl` next to it, and
  polling (every 2 s) instead of a watch.
- **Kubernetes doesn't retry** (`backoffLimit: 0`): sewers does, by kind.
  The container's exit code is read by `sysexits.h` like a process task's;
  `OOMKilled`, invalid images and missing config maps or secrets are the
  task's own fault (`user`); an image that keeps failing to pull for
  `pull_timeout_secs` is `external`; a Job past its deadline is a
  `timeout`. Jobs that can't start are deleted, not left pending.
- **Finished Jobs are kept** for `ttl_secs` (1 h), for `kubectl logs` and
  debugging. A scheduler that comes back later than that to a finished
  attempt starts it again (at least once, as always).

## Costs, and what could be done instead

- **Plugins are trusted.** They run with the scheduler's user and
  environment. A Wasm component interface (WIT) would sandbox them, at the
  cost of a much harder plugin to write.
- **One `kubectl` per poll.** Fine for dozens of concurrent Jobs; for
  thousands, a client library with a shared watch (an informer) would
  replace polling.
- **Executor and operator are one thing.** A plugin is both *what* a task
  does and *where* it runs. Airflow separates them (a `PythonOperator` can
  run on Celery or Kubernetes); here, a Python task on Kubernetes is a
  `k8s` task with a Python image.

## Tests

`sewers-scheduler/tests/reattach.rs` (takeover reattaches with the same
try; cancelling cancels the remote attempt), `sewers-runner-plugin/tests/
host.rs` (discovery, prepare, logs, failure kinds, timeouts, detaching, with
shell-script plugins), `sewers/tests/cli.rs`
(`plugins_add_task_types_without_rebuilding`),
`sewers-runner-k8s/tests/fake_cluster.rs` (the plugin against a scripted
`kubectl`), and `sewers-runner-k8s/tests/cluster.rs` (a real cluster;
set `SEWERS_TEST_KUBE`, as CI does with kind).
