# Writing a plugin

A plugin adds a task type to sewers without rebuilding it. It is any
executable named `sewers-runner-<type>` in a plugin directory:

```sh
sewers --plugin-dir /opt/sewers/plugins serve dags/     # or SEWERS_PLUGIN_DIR=/a:/b
```

Tasks then use `type: <type>`, and everything else in their `run:` block
is the plugin's to define. The type name is lower case letters, digits,
`-` and `_`, starting with a letter; a plugin can't replace a built-in type
(`empty`, `process`, `wasm`). The Rust types for the protocol are in
`sewers_runner_plugin::protocol`; `sewers-runner-k8s` is a complete
plugin built on them.

## Two versions

sewers runs the plugin once per call, with the call as the first
argument, a JSON request on stdin, and reads a JSON answer from the **last
line** of stdout. There are two ways to be a plugin:

- **Version 1: the plugin runs the attempt.** `run` does the work and
  exits when it is done; sewers keeps a `run` process per running attempt.
  Simplest, and right for work that happens *in* the plugin.
- **Version 2: the plugin submits, sewers waits.** `submit` starts the work
  somewhere else and returns; sewers then asks `status` and `logs` about
  *all* running attempts in one call each, every poll. No process per
  attempt, reattaching comes for free, and a thousand running Jobs cost two
  plugin calls per poll. Right for anything remote (`sewers-runner-k8s`,
  `sewers-runner-docker`).

`describe` and `prepare` are the same in both.

## Version 1

### `describe`

No request. Answer:

```json
{"protocol": 1, "reattach": false}
```

Called once when sewers starts; a plugin that fails it, or speaks another
protocol, stops sewers from starting (so a broken install shows at once).
`reattach` is explained below.

A plugin may also give `"schema"`: a JSON Schema of a task's settings (the
`run:` block without `type`). `sewers schema` includes it in the DAG schema,
so editors and the SDKs know the settings; without one, any settings are
accepted until `prepare` checks them. The Kubernetes and Docker plugins
derive theirs from their Rust types (`sewers_runner_k8s::config_schema`).

### `prepare`

Validates and normalises one task's settings, when its DAG is loaded
(`sewers validate`, `run`, `serve`). Request:

```json
{"config": {"image": "busybox"}, "base_dir": "/srv/dags"}
```

`config` already includes the environment file's defaults for this
plugin's type (`runners: { <type>: {…} }`), with the task's own settings
winning, so a plugin sees one complete set of settings.

Answer either the normalised settings, which are what `run` will get (and
what is stored with the run), or why they are wrong, which fails the DAG:

```json
{"config": {"image": "busybox", "namespace": "default"}}
{"error": "`image` must not be empty"}
```

Keep it quick and offline: it runs for every task of every DAG loaded.

### `run`

Executes one attempt and exits when it has finished. Request:

```json
{
  "config": {"image": "busybox"},
  "context": {
    "run_id": "etl__2026-09-26T03:00:00+00:00",
    "task_id": "load",
    "try_number": 2,
    "attempt_id": "sewers-9f86d081884c7d65",
    "logical_time": "2026-09-26T03:00:00Z",
    "started_at": "2026-09-26T03:00:04Z",
    "timeout_secs": 600,
    "env": {"SEWERS_RUN_ID": "…", "SEWERS_TASK_ID": "load", "SEWERS_TRY_NUMBER": "2",
            "SEWERS_LOGICAL_TIME": "2026-09-26T03:00:00Z",
            "SEWERS_ATTEMPT_ID": "sewers-9f86d081884c7d65"},
    "sewers_context": {"run_id": "…", "task_id": "load", "try_number": 2,
                       "attempt_id": "sewers-9f86d081884c7d65",
                       "logical_time": "2026-09-26T03:00:00Z",
                       "partition": null, "params": {}}
  }
}
```

Pass `env` on to the task: they are the variables every sewers task gets
(and partitioned runs add `SEWERS_PARTITION…`). Give the task
`sewers_context` as a file, with `scratch_dir` added (where the task sees
a directory of its own, empty for the attempt), and set `SEWERS_CONTEXT`
to the file's path and `TMPDIR` to the scratch directory: the Docker
plugin copies both into the container under `/sewers`, the Kubernetes
plugin mounts them. A host that predates it sends no `sewers_context`. Everything written to
**stderr** is the attempt's log, shown by `sewers logs`, the API and the
UI. Answer:

```json
{"outcome": "success"}
{"outcome": "failed", "kind": "external", "reason": "the warehouse said 503"}
```

`kind` decides whether the task is retried and whether a pool's circuit
breaker counts it: `user` (the task's own fault: not retried), `external`
(something it depends on), `timeout`, `task` (a bug in it) or `unknown`
(the default). A `run` that exits without an answer fails as `unknown`.

sewers enforces a task's `timeout` itself (`timeout_secs` in the request), counted from `started_at`: when it
runs out, sewers kills the `run` process and calls `cancel`.

### `cancel`

Stops an attempt: its task was cancelled, or it timed out. Same request
as `run`; exit 0 once it's stopped (or was already gone). A plugin whose
work dies with its `run` process (say, a local subprocess) can simply
exit 0.

## Version 2

`describe` answers `{"protocol": 2, "poll_ms": 2000}` (`poll_ms`: how
often sewers polls; optional). Version-2 attempts always outlive the
scheduler, so the rules of [reattaching](#work-that-outlives-the-scheduler-reattach)
apply: name the work after `attempt_id`, and make `submit` find what is
already there.

### `submit`

Starts one attempt (same request as version 1's `run`) and returns at
once:

```json
{"outcome": "submitted"}
{"outcome": "submitted", "existed": true}
{"outcome": "failed", "kind": "user", "reason": "no such image"}
```

`existed`: work with this attempt's id was already there (a scheduler that
went away submitted it); nothing new was started, and sewers attaches.

### `status`

Where some attempts are, by attempt id:

```json
{"attempts": [{"config": {…}, "context": {…}}, …]}
```
```json
{"statuses": {
  "sewers-9f86d081884c7d65": {"state": "running"},
  "sewers-2c26b46b68ffc68f": {"state": "failed", "kind": "external", "reason": "exit 75"}
}}
```

States: `pending` (submitted, not started), `running`, `succeeded`,
`failed` (with `kind` and `reason`, as for `run`), and `missing`, which is
also what an attempt left out of the answer is: nothing by that name, so
it was deleted outside sewers. `unknown` (with a `reason`) says the plugin
couldn't find out, e.g. one of several clusters didn't answer: the attempt
is asked about again at the next poll, and the reason is noted in its log
once. A failing call (non-zero exit) is retried at the next poll too, and
noted in the attempts' logs; answering `unknown` for the attempts it
couldn't check lets the others' answers through.

### `logs`

New log text since a cursor, for each attempt that has started:

```json
{"attempts": [{"attempt": {…}, "cursor": "2026-09-26T12:00:03.5Z"}, …]}
```
```json
{"logs": {"sewers-9f86d081884c7d65": {"text": "loaded 30 rows\n", "cursor": "2026-09-26T12:00:04.1Z"}}}
```

The cursor is the plugin's own (a timestamp, an offset): sewers stores it
between polls and hands it back, and asks without one the first time
(after a takeover too, so the log is read again from the start). sewers
asks for logs *after* `status`, in the same poll, so an attempt's whole log
is in before it is reported finished.

Keep each answer bounded: sewers reads at most 64 MiB of any answer (and
64 KiB of stderr), and stops a plugin that prints more. A long log can
come a piece at a time: answer `"more": true` with a piece, and sewers
asks again from its cursor before it reports the attempt finished.

### `cancel`

As in version 1.

### `refresh`

Only for plugins that deliver identities (below): fresh token files for
running attempts, at half the tokens' life, batched like `status`:

```json
{"attempts": [{"config": {…}, "context": {…, "identity": {"files": {…}, "env": {…}}}}, …]}
```

Rewrite each attempt's `/sewers/identity` with `context.identity.files`,
and exit 0. Skip an attempt that has finished or is gone (don't make
anything again for it). A failing call is noted in the attempts' logs and
tried again at the next refresh, while the old files are still valid.

## Identities

If the environment file has an `identity` section, each attempt has a
short-lived token per target (see the README's "Tokens instead of
credentials"). A plugin that hands them to its tasks says so in
`describe` with `"identity": true`; to one that doesn't, sewers sends no
identity, and its tasks get none. It then gets, in `run` (version 1) or
`submit` (version 2):

```json
"identity": {
  "files": {"token.jwt": "eyJ…", "aws.jwt": "eyJ…"},
  "env": {"SEWERS_IDENTITY_TOKEN_FILE": "/sewers/identity/token.jwt",
          "AWS_WEB_IDENTITY_TOKEN_FILE": "/sewers/identity/aws.jwt",
          "AWS_ROLE_ARN": "arn:aws:iam::123456789012:role/sewers-etl",
          "AWS_ROLE_SESSION_NAME": "sewers-9f86d081884c7d65"}
}
```

Put the `files` in `/sewers/identity` where the task sees them, readable
only by that task (its container is enough), before it starts, and give
it the `env` variables, with the task's own `env` winning over them.
Version 2 then gets [`refresh`](#refresh) calls; version 1 has no way to
refresh, so its attempts keep their first tokens, valid for the `ttl`.
The Docker plugin copies the files into the container; the Kubernetes
plugin puts them in a Secret per attempt (`<attempt_id>-identity`), owned
by the Job, mounted at `/sewers/identity`, which `refresh` patches (so
its account needs to create, patch and delete Secrets).

## Secrets

A task may name where its secrets are (`secrets:`, see the README's
"Secrets that can't federate"). A plugin that resolves some kinds says
which in `describe`, `"secrets": ["vault", "k8s"]`; a DAG naming a kind
its plugin doesn't list is refused when it's loaded. The attempt then
carries the references, never values:

```json
"secrets": {"DB_PASSWORD": {"vault": "secret/data/etl/db#password"},
            "API_KEY": {"k8s": "etl-creds/api-key"}}
```

Give the task each as a variable, read where the task runs: `k8s` as a
`secretKeyRef`; `vault` by logging in with the attempt's identity (its
`vault.jwt`, `VAULT_ADDR`, `SEWERS_VAULT_ROLE` and `SEWERS_VAULT_MOUNT`;
`sewers_vault::tasks::vault_values` does it, with
`sewers_core::secrets::VaultLogin::from_identity`). Never put a value on
a command line, in a log or in an answer; if one can't be read, answer
`failed` with kind `user` (refused, not there) or `external` (Vault
down).

## Work that outlives the scheduler: `reattach`

If `run` starts work somewhere else (a Kubernetes Job, a batch service,
a warehouse query), that work doesn't stop when the scheduler does. Say so
with `"reattach": true`, and follow three rules:

1. **Name the work after `attempt_id`.** It is the same for a given run,
   task and try, whichever scheduler computes it, and is a valid DNS label
   (`sewers-` and 16 hex digits).
2. **Make `run` idempotent.** If work with that name exists, attach to it
   (and write its whole log to stderr again) instead of starting another.
   Creating it must be atomic ("create, or fail because it exists"), not
   "check, then create", or two schedulers may both create it.
3. **Don't stop the work when `run` is killed.** sewers kills the `run`
   process (its whole process group) when it stops watching: it is shutting
   down, or another scheduler took the run over. Only `cancel` stops work.

In return, when a scheduler takes over a run whose task was running, it
calls `run` (or `submit`) again with the *same* `try_number` (and
`started_at`), so the plugin attaches to the attempt instead of the
attempt counting as failed and starting over. Version 2 needs only rule
2: there is no `run` process to kill.

## A plugin in a few lines of shell

A `type: greet` that says hello to `who`:

```sh
#!/bin/sh
# sewers-runner-greet
case "$1" in
  describe) echo '{"protocol":1}' ;;
  prepare)
    req=$(cat)
    case "$req" in
      *'"who"'*) echo "$req" | jq -c '{config: .config}' ;;
      *) echo '{"error":"`who` is required"}' ;;
    esac ;;
  run)
    who=$(jq -r .config.who)
    echo "hello, $who" >&2
    echo '{"outcome":"success"}' ;;
  cancel) ;;
esac
```

```yaml
tasks:
  - { id: hi, run: { type: greet, who: sewers } }
```
