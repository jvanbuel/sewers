# Deploying DAGs: push, versions, and the store as source of truth

## The problem

`sewers serve dags/*.yaml` read its files once, at start: changing a DAG
meant restarting every scheduler. Airflow re-parses its DAG folder on a
timer instead (every 30 s by default), which picks up edits but runs every
file's top-level code forever, makes transient failures look like
disappearing DAGs, and makes a non-deterministic file a new version on
every pass. With DAG programs (Python, TypeScript; see [sdk.md](sdk.md))
that cost would be sewers' too.

## Decisions

- **Push, not reload or polling.** Every reason to re-read a DAG is that it
  changed, and whoever changed it can say so: `sewers push` (or
  `PUT /api/v1/dags/{dag}`) registers the new definition. Dynamic DAGs
  (a task per table) are pushed by whatever notices the change, a cron job
  or CI, which also decides how often. A reload endpoint would have been a
  second way in, and a UI "reload" can't re-run a program that lives in a
  repository, not on the server.
- **The store is the source of truth.** Schedulers serve every registered
  DAG's current version, not their files: `serve FILE…` pushes its files
  once at start, then serves the registry like `serve` without files. The
  heartbeat that re-registered a scheduler's DAGs every lease TTL is gone,
  since it would put a scheduler's version back over a newer push. A new
  version reaches the schedulers through the change feed
  (`DagRegistered`), within the feed's latency.
- **Versions are registrations that changed the definition.** The store
  keeps, per DAG, one row per registration that changed its current
  definition (`dag_versions`), with who and when; snapshots were already
  kept by content hash, for runs. Going back to an earlier definition
  registers it again, so it is a new version: the history is a timeline of
  what was current, not a set of definitions.
- **Checked where it is received, with the runners.** A pushed DAG is
  checked as a file is: every task's settings by its runner. The API needs
  runners to do that, so it gets the scheduler's (`ApiConfig::with_dags`;
  the `sewers` binary passes its own, plugins included); an API without
  them answers 501 rather than storing what no one checked. `sewers push`
  also checks locally first, so mistakes show before anything is sent.
- **Relative paths are the receiver's.** A path in a DAG (`module:`,
  `cwd:`) means something on the schedulers' hosts, not on the laptop or CI
  job pushing it, so it is sent unresolved and resolved by whoever stores
  it: the API against its `--dag-root`. (`push` to `--db` resolves against
  the file's directory, the old behaviour, or `--dag-root`.)
- **Its own permission.** A DAG runs code on the workers (`process` tasks
  run anything), so changing one is a separate action, `push`, which only
  admins have unless granted; operators run DAGs but don't change them.
- **A version a scheduler can't run isn't served by it.** Schedulers may
  have different plugins. One whose runners reject a new version logs it
  and keeps serving the version it had; one that never had the DAG doesn't
  serve it.

## Costs, and what could be done instead

- **Last registration wins.** A `serve` restarted with old files puts their
  versions back over newer pushes. Pick one way per deployment: files and
  restarts, or push and `serve` without files. Refusing a file whose
  version is older than the current one would need to know what "older"
  means (history? file mtime?), and would stop deliberate rollbacks by file.
- **Removing a file no longer stops a DAG.** Nothing is served because a
  file is present, so nothing stops because it's absent: archive the DAG.
  Archiving takes it out of service and out of lists but keeps its
  record, runs and versions (a run's page must keep working, and pushing
  it again brings it back). Purging an archived DAG (added later) deletes
  that history in one transaction per store: versions, runs (task
  instances and commands with them), backfill records, the
  materializations its tasks wrote (the latest per partition is rebuilt
  from what remains), and its outputs' asset registrations. DAG snapshots
  stay, since identical definitions share them; attempt logs are the log
  store's.
- **The API needs the schedulers' runners and file layout** to check pushed
  DAGs: a standalone `sewers api` must be given the same `--plugin-dir`
  and a `--dag-root` matching the schedulers'.
- **Diffs are structural, not textual**: settings by path and tasks by
  id (`sewers_core::diff`), so moving a task in a file or reformatting it
  isn't a change, but lists (`depends_on`, `command`) are compared whole.

## Tests

`sewers-core/src/conformance/mod.rs` (`keeps_a_history_of_versions`, all
stores), `sewers-store-redb` (older files gain their current definitions
as versions), `sewers-scheduler/tests/daemon.rs` (serving what was
registered before and while running, following new versions, no heartbeat
over a push, keeping the previous version when the runners can't run a
new one), `sewers-api/tests/push.rs` (pushing, checks, paths, conflicts,
versions, going back, permissions), `sewers/tests/cli.rs`
(`pushed_dags_are_served`), `sewers/tests/api_cli.rs`
(`pushing_to_the_api_deploys_a_dag`), and the UI's `DagVersions` tests and
Playwright flow.
