# Pools and priorities

Phase 9: shared limits on running tasks, and who goes first when there
isn't room for everyone.

## The problem

Limits used to be per DAG (`max_active_tasks`, `max_active_runs`).
Nothing limited what DAGs share: a 1000-run backfill with
`max_active_runs: 4` and an hourly finance job ran side by side on the
same warehouse, and each was only limited by itself. And when something
has to wait, "who waits" was decided by accident (whoever's driver looked
first).

## Decisions

- **Pools live in the store**, like users: every scheduler shares them and
  they can be resized at runtime (`sewers pool set`, `PUT /api/v1/pools/{name}`).
  YAML only names a pool (`pool:` on a task or in `defaults:`).
- **Admission is a store operation** (`claim_pool_slots`), atomic across
  schedulers: Postgres locks the pool rows while claiming (a test races
  eight stores for a 3-slot pool; without the lock 7–8 get a slot).
  Holding a slot is a row per task (`pool_slots`); waiting is a row per
  task in the pool's line (`pool_waiters`).
- **Order: priority, then first come, first served.** A task gets a slot
  only if it is among the first *free* tasks in line, so a slot freed
  while a higher-priority task waits is kept for it, even if a lower one
  asks first. Priority is per DAG, overridable per task.
- **Liveness decides who counts.** The line only counts tasks of runs
  whose scheduler holds a live lease, so a dead scheduler's waiters block
  nobody. Held slots keep counting after a scheduler dies: its tasks'
  processes may still be running, and the run's next owner gives the
  slots back when it recovers the run (or when the run finishes).
- **Release is part of the commit** that moves a task out of `running`
  (or out of `queued` without starting it), so a slot can't outlive its
  task's state. Each release records `PoolChanged` in the change feed.
- **Waiting is event-driven.** A run with tasks waiting follows the change
  feed and claims again on `PoolChanged` for its pools, whichever process
  freed the slot; the lease-renewal tick is the fallback (a test shows
  20 s instead of under 1.5 s without the feed).
- **A run only asks for slots it can use**: at most `max_active_tasks`
  minus what it runs, so it never holds idle slots other runs wait for.
- **Unknown pools fail the task** rather than wait forever for a pool
  nobody may create.

## Costs, and what could be done instead

- **Starvation.** Strict priority means low-priority work waits as long as
  higher-priority work keeps the pool busy. Alternatives: *aging* (a
  waiting task's priority grows with its wait), *weighted fair sharing*
  (each DAG or team gets a share of the slots, as in YARN or Kubernetes
  priority-and-fairness), or *reserved slots* per priority class.
- **No preemption.** A long low-priority task keeps its slot; urgent work
  waits for it to finish. Killing it would waste its work and needs tasks
  that tolerate being stopped (they already must, since they run at least
  once).
- **Slots are uniform.** A heavy query and a light one each take one slot
  (Airflow has `pool_slots` per task for this).
- **A thundering herd.** Every run waiting on a pool reads the feed when
  anything changes; fine for dozens of runs, not for thousands.

## Tests

`conformance/pools.rs` (every store), `racing_claims_never_overfill_a_pool`
(Postgres), `sewers-scheduler/tests/pools.rs` (limits across runs, wake-up
latency, priority ahead of a backlog, first come first served, closed and
unknown pools), `pools_are_read_by_everyone_and_managed_by_admins` (API),
`pools_are_managed_from_the_cli_and_limit_runs` (CLI).
