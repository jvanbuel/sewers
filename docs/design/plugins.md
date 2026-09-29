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
- **The scheduler owns timeouts.** The plugin host counts `timeout`
  from the attempt's start (kept across reattaching), kills `run` and
  calls `cancel`. Plugins may also pass the deadline on (the Kubernetes
  plugin sets `activeDeadlineSeconds`), which holds even if no scheduler
  is left.

## Protocol 2: the scheduler waits, the plugin answers

In version 1 a plugin's `run` blocks for the whole attempt: a process per
running attempt, each polling its own Job. That is Airflow's operator
model, and Airflow's own fix for it (deferrable operators and a separate
triggerer) shows the shape of the answer: split "start the work" from
"wait for it". In version 2:

- `submit` starts an attempt and returns; `status`, `logs` and `cancel`
  answer questions about attempts.
- **One poll loop per plugin** (`sewers_runner_plugin::remote`) asks
  `status` about all its running attempts in one call, then `logs` for
  those that started, in one call, and hands each attempt its news. A
  waiting attempt costs no process, no thread, and no API calls of its own:
  the Kubernetes plugin answers `status` with one `kubectl get jobs` and one
  `kubectl get pods`, selecting every attempt by label (`sewers.dev/attempt
  in (…)`).
- **Log cursors** are the plugin's (the Kubernetes and Docker plugins use
  the last line's timestamp; the API takes whole seconds, so they re-read
  that second and skip what they had). The scheduler keeps them in memory:
  after a takeover the new scheduler reads the log from the start once,
  instead of storing a cursor per poll.
- **The backend is a trait** (`remote::Backend`: submit, status, logs,
  cancel), and `RemoteRunner` turns any backend into a `TaskRunner`. A
  version-2 plugin is one backend; one written in Rust and linked in would
  be another, with the same waiting, timeouts and reattaching.

Costs: news arrives at the poll interval (2 s by default) instead of at
once; a push (a Kubernetes watch) would be quicker but must be resumed
after every restart, which polling gets for free. One `status` call for
thousands of attempts is a big request; batching by chunks would be the
next step.

## The Docker plugin

`sewers-runner-docker` runs attempts as containers named after them
(`docker run --name` fails if it exists, which is the atomic create).
`status` is one `docker inspect` of every attempt; logs are `docker logs
--timestamps --since`, stdout and stderr merged by time. Finished containers
are kept for `SEWERS_DOCKER_KEEP_SECS` (an hour) and swept on the next
submit. Its tests run against the real daemon (`SEWERS_TEST_DOCKER`),
including a scheduler dying mid-task and another reattaching to the
container.

## Where a task runs: explicit, with environment defaults

Airflow's executors decide where a task's *Python* runs, while its
operators often decide where the *work* runs, so "where" ends up split
between the DAG and the deployment. We tried the opposite of Airflow
first: a portable `type: container` in the DAG, bound to a backend
(Docker or Kubernetes) by a deployment file. It was taken out again:

- **Which runner** a task uses is too important to live in config. When
  a binding changed, runs already queued kept the old backend (their
  snapshot had it), which is right for reproducing a run and wrong when
  the old backend is being switched off, and nothing in the DAG said
  which. Naming the runner in the DAG (`type: k8s`) makes it reviewable,
  and makes switching a code change.
- **Dev/prod parity** makes the portability unnecessary: develop against
  a local cluster (kind, k3s) with the same runner as production.
- What still differs between environments is *details of one runner*,
  the same for all its tasks: the kubeconfig context, the namespace, the
  service account, the Docker network. Those go in an **environment
  file** (`runners: { k8s: { context: prod-eu, namespace: data } }`,
  `sewers_core::environment`), merged into each task's settings when the
  DAG is loaded: the task's own settings win, and maps (`env`, `labels`)
  are merged key by key. A task that needs another namespace says so.
- **Frozen or current?** Task-specific settings (the image, the command,
  a task's own namespace) are frozen in the snapshot, so a re-run does
  what the run did. Environment-wide settings are plumbing to reach the
  infrastructure (a context, a service account, a network) and must be
  current: they were first baked in at load time too, and re-running
  last week's run after rotating a service account used the old,
  deleted one. Now `prepare` checks each task with the environment
  filled in but stores only the task's own part
  (`environment::own_part`), and the scheduler fills the environment in
  when it dispatches an attempt (`RunnerRegistry::resolve`), as
  schedulers that look settings up at schedule time do. Editing the
  environment file no longer changes any DAG's version; the cost is that
  the snapshot alone no longer says everything an attempt got.

## The Kubernetes plugin## The Kubernetes plugin

`sewers-runner-k8s` runs each attempt as a Job named after the attempt.

- **Through `kubectl`**, not a client library: kubeconfig contexts,
  in-cluster service accounts and cloud auth plugins (EKS, GKE, AKS) work
  as they do for the people running it, and every call it makes is one
  they can run themselves. The cost is needing `kubectl` next to it.
- **Stateless answers.** Each call is a new process, so nothing is
  remembered between polls: how long an image has failed to pull is read
  from the pod's age.
- **Kubernetes doesn't retry** (`backoffLimit: 0`): sewers does, by kind.
  The container's exit code is read by `sysexits.h` like a process task's;
  `OOMKilled`, invalid images and missing config maps or secrets are the
  task's own fault (`user`); an image that keeps failing to pull for
  `pull_timeout_secs` is `external`; a Job past its deadline is a
  `timeout`. Jobs that can't start are deleted, not left pending.
- **Finished Jobs are kept** for `ttl_secs` (1 h), for `kubectl logs` and
  debugging. A scheduler that comes back later than that to a finished
  attempt starts it again (at least once, as always).
- **Logs come in bounded pieces.** One `logs` answer brings at most
  16 MiB across its attempts (4 MiB each by default), read with
  `--limit-bytes`; the rest comes with the next polls (`"more": true`
  holds back the attempt's end until it has). A cluster that doesn't
  answer makes its attempts `unknown` for that poll; the others go on.

## Costs, and what could be done instead

- **Plugins are trusted.** They run with the scheduler's user and
  environment. A Wasm component interface (WIT) would sandbox them, at the
  cost of a much harder plugin to write.
- **Two `kubectl` listings per poll**, plus one `kubectl logs` per running
  pod. Fine for hundreds of concurrent Jobs; for thousands, a client
  library with a shared watch (an informer) would replace polling.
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
`sewers-runner-plugin/tests/remote.rs` (protocol 2 against a scripted
plugin: batching, incremental logs, reattaching, timeouts, disappearing
work), `sewers-runner-k8s/tests/fake_cluster.rs` (the plugin against a
scripted `kubectl`), `sewers-runner-k8s/tests/cluster.rs` (a real cluster;
set `SEWERS_TEST_KUBE`, as CI does with kind), and
`sewers-runner-docker/tests/docker.rs` (a real Docker daemon; set
`SEWERS_TEST_DOCKER`).
