# Coming from Airflow or Dagster

sewers borrows most of its vocabulary from Airflow (DAGs, runs, tasks,
trigger rules, pools) and its assets from Dagster. The main difference
is where code and credentials live:

- **Your code runs as tasks, never inside the scheduler.** A task is a
  process, a container, a Kubernetes Job or a Wasm module, in any language.
  There is no PythonOperator running your function in a worker that
  imports your DAG file. A DAG file only says what runs, in what order,
  on which schedule. It is YAML, or a Python or TypeScript program that
  prints it, and it is checked and versioned when you `sewers push`, not
  parsed in a loop.
- **No ghosts.** A task doesn't find its connections, bucket names or
  credentials by name in an ambient namespace (Airflow Connections and
  Variables, a Dagster resource configured somewhere else). It gets:
  - where its data lives, from its assets' locations;
  - who it is, from a short-lived token that cloud IAM trusts;
  - what it is, from `$SEWERS_CONTEXT`.

  See [`design/no-ghosts.md`](design/no-ghosts.md).

The rest maps closely.

## From Airflow

| Airflow | sewers |
| --- | --- |
| DAG file, parsed continuously | DAG YAML or a Python or TypeScript program (`sdk/`), checked and stored as a version on `sewers push`; `serve` follows new versions |
| `BashOperator` | `type: process` (argv, no implicit shell; a closed environment) |
| `PythonOperator` / `@task` | `type: process` running `python script.py`, or a container: the function becomes a program |
| `KubernetesPodOperator` | `type: k8s` (a Job per attempt; reattaches after a scheduler restart) |
| `DockerOperator` | `type: docker` |
| Custom operators | a [plugin](plugins.md): any executable speaking a small JSON protocol |
| Executors (Local, Celery, Kubernetes) | runners; several `serve` processes on one PostgreSQL share the work through leases |
| `schedule="0 3 * * *"`, `timetable` | `schedule: "0 3 * * *"` with `timezone:`; `schedule: partitions` for data intervals |
| `data_interval_start` / `_end`, `logical_date` | `SEWERS_PARTITION_START` / `_END` (time partitions), `SEWERS_LOGICAL_TIME` |
| `catchup=True`, `airflow dags backfill` | `catchup: true`, `sewers backfill dag.yaml --from … --to …` (recorded, cancellable, `--missing-only`) |
| `retries`, `retry_delay`, `retry_exponential_backoff`, `execution_timeout` | the same names (`timeout`), in `defaults:` or on a task. Retries also depend on the kind of failure: a user error isn't retried |
| `trigger_rule` | `trigger_rule`: `all_success`, `all_done`, `one_success`, `one_failed`, `none_failed`, `all_failed` |
| `Param`s and the trigger form | `params:` (`SEWERS_PARAM_<NAME>`), the UI's trigger form |
| Pools, `priority_weight` | pools (`sewers pool set`), `priority:`; pools can also have a circuit breaker |
| Connections, Variables, secrets backends | the environment file (per-runner defaults), `identity:` (tokens for AWS, GCP, Azure, Vault), Vault for the rest |
| XCom | an asset with a `location`: the producer writes there, consumers get it from `$SEWERS_CONTEXT` |
| Datasets / Assets, asset-aware schedules | `outputs:` and `schedule: { assets: [...] }`, with partitions and staleness |
| Sensors, `AssetWatcher` | asset schedules, and external materializations reported by whatever wrote the data (`POST /api/v1/assets/{key}/materializations`, `sewers materialize`) |
| `on_failure_callback`, alerting | `notifications:` webhooks (JSON or Slack) for failed runs and tasks and opened breakers; `/api/v1/metrics` |
| RBAC, the web UI | users, tokens and policy rules; OpenID Connect and GitHub sign-in; the web UI |

Not in sewers (yet): dynamic task mapping (`expand`; a DAG program can
generate tasks when it is pushed, not while it runs), task groups, SLAs
and deadlines, Airflow's other trigger rules (`none_skipped`,
`none_failed_min_one_success`, `always`, …), and deferrable operators (a version-2 plugin is the closest: the
scheduler waits for every running attempt in one poll loop, at no cost
per attempt).

## From Dagster

| Dagster | sewers |
| --- | --- |
| `@asset` | a task with `outputs:` (one DAG writes each asset) |
| Asset dependencies | `schedule: { assets: [...] }` on the consuming DAG; a run records exactly which materializations it consumed |
| `DailyPartitionsDefinition`, `HourlyPartitionsDefinition`, `StaticPartitionsDefinition` | `partitions: { daily: … }`, `hourly`, `cron`, `static` |
| Partition mappings (identity, time window) | `mapping: identity` (default), `mapping: window` |
| Declarative automation, auto-materialize | asset-triggered runs: a partition runs when every input has it, and again when an input is written again |
| "Unsynced", data versions | staleness: `sewers asset key --from … --to …`, the asset pages |
| External assets, observable source assets | asset files (`assets:`) and reported materializations |
| IO managers | none: the asset's `location` says where its data goes, and the task writes it itself (`context().output(key).location` in the SDKs). No two assets may claim overlapping locations |
| Resources, run config | the environment file, `params:`, `identity:` |
| Code locations, run launchers | DAG versions in the store, pushed from CI; runners (process, Docker, Kubernetes, plugins) |
| Ops and jobs | DAGs of tasks |
| Backfills | `sewers backfill` and the UI's backfill pages |
| Concurrency pools | pools, with priorities and circuit breakers |
| Dagster Pipes | `$SEWERS_CONTEXT` and the SDKs' `context()`: what the attempt is, its partition, params, inputs and outputs |

Not in sewers (yet): asset checks, freshness policies, multi-dimensional
partitions, and metadata that tasks report about what they wrote.

## Moving over, one DAG at a time

1. **Run both.** An Airflow DAG or Dagster job that writes data sewers
   should react to can report each partition when it's done:

   ```sh
   curl -X POST -H "Authorization: Bearer $SEWERS_TOKEN" -H 'Content-Type: application/json' \
        -d '{"partition": "2026-09-23", "by": "airflow"}' \
        https://sewers.example.com/api/v1/assets/lake%2Forders/materializations
   ```

   Declare the asset in an asset file
   ([`examples/partitions/fx.yaml`](../examples/partitions/fx.yaml)), and
   DAGs in sewers run on it as if a sewers DAG had written it. Going the
   other way, a sewers task can call Airflow's or Dagster's API.
2. **Make the code a program.** What an operator's callable or an
   `@asset` function did becomes a script or an image that reads its
   partition and locations from `$SEWERS_CONTEXT` (or the `SEWERS_*`
   variables) and writes where its output's `location` says. See
   [`examples/lake`](../examples/lake).
3. **Replace connections with identities.** Put an `identity:` section in
   the environment file, and give each DAG's role (`sewers-{dag}`) the
   access its connections had, in the cloud's own IAM. Databases
   without federation go through Vault (its database secrets engine
   hands out short-lived credentials). See the README's "Tokens instead
   of credentials".
4. **Push from CI.** `sewers push --api https://sewers.example.com
   dags/*.yaml` (with a token allowed to push) checks every file, refuses a DAG
   that names a pool that doesn't exist, an input nobody writes, or a
   location another asset claims, and stores the rest as new versions,
   which every `serve` picks up. `sewers archive` takes a DAG out of
   service.
