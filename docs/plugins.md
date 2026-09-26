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

## The protocol (version 1)

sewers runs the plugin once per call, with the call as the first
argument, a JSON request on stdin, and reads a JSON answer from the **last
line** of stdout.

### `describe`

No request. Answer:

```json
{"protocol": 1, "reattach": false}
```

Called once when sewers starts; a plugin that fails it, or speaks another
protocol, stops sewers from starting (so a broken install shows at once).
`reattach` is explained below.

### `prepare`

Validates and normalises one task's settings, when its DAG is loaded
(`sewers validate`, `run`, `serve`). Request:

```json
{"config": {"image": "busybox"}, "base_dir": "/srv/dags"}
```

`base_dir` is the DAG file's directory, to resolve relative paths against.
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
            "SEWERS_LOGICAL_TIME": "2026-09-26T03:00:00Z"}
  }
}
```

Pass `env` on to the task: they are the variables every sewers task gets
(and partitioned runs add `SEWERS_PARTITION…`). Everything written to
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

sewers enforces `timeout_secs` itself, counted from `started_at`: when it
runs out, sewers kills the `run` process and calls `cancel`.

### `cancel`

Stops an attempt: its task was cancelled, or it timed out. Same request
as `run`; exit 0 once it's stopped (or was already gone). A plugin whose
work dies with its `run` process (say, a local subprocess) can simply
exit 0.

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
calls `run` again with the *same* `try_number` (and `started_at`), so the
plugin attaches to the attempt instead of the attempt counting as failed
and starting over.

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
