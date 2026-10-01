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
- **Unknown pools are refused at push**: registering a DAG fails if a
  pool it names doesn't exist (all three stores; the conformance suite's
  `refuses_dags_naming_pools_that_dont_exist`), so a typo shows when it
  is made. A pool deleted afterwards still **fails the task** rather than
  leave it waiting forever for a pool nobody may create.

## Circuit breakers

Retries with backoff and jitter spread a failing dependency's load out,
but every task still spends its attempts on it, and a long outage turns
into a wall of failed runs. A pool's breaker stops asking instead.

- **What counts.** Only failures of tasks *holding a slot* of the pool,
  and only those that point at what the pool guards: `external` errors,
  and `timeout`s counted once per DAG within the window. A user error or
  a bug says nothing about the warehouse; one DAG timing out may just be
  one slow DAG, but two DAGs timing out together point at what they
  share.
- **Open means waiting, not failing.** Tasks stay queued in line, so
  nothing is lost and nobody has to re-run anything when it recovers.
- **Which task probes.** After the cooldown the breaker picks one
  waiting task (of a live scheduler) as the probe: the one expected to
  finish soonest, by the median duration of its recent successful
  attempts (read once per run, from the DAG's last 20 runs). A quick probe
  answers "is it back?" sooner and costs the least if it isn't. Unknown
  durations go last; ties go by priority, then place in line. Only the
  probe gets a slot while half-open.
- **A timeout on the probe.** A probe that neither succeeds nor fails by
  `probe_timeout_secs` counts as failed; its late success is ignored. A
  failed probe reopens the breaker for twice as long, up to an hour (or
  the configured cooldown, if longer). A probe that fails by its own
  fault (a user error), is cancelled, or whose run ends proves nothing:
  another is chosen at once.
- **Where it lives.** The state machine is `sewers_core::breaker`, pure
  and shared; each store keeps a breaker record per pool and updates it
  in the same transaction as the slots (Postgres under the pool row's
  lock; commits that end an attempt lock the pools whose slots they
  release, in name order, after the run row, like claims). Time-based
  transitions (cooldown over, probe too slow) happen lazily, on the next
  claim; a run waiting on an open or half-open breaker sets a timer for
  its `until` or `deadline`, since nothing in the change feed marks
  them.

What it doesn't do: count failures of tasks outside the pool (a
dependency used without a pool can't trip anything), look at success
rates (a trickle of failures among many successes still trips it within
the window), or share one breaker across pools guarding the same thing.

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
unknown pools, breakers waiting out their cooldown and choosing the
quickest probe), `pools_are_read_by_everyone_and_managed_by_admins` and
`pool_breakers_are_set_and_shown` (API),
`pools_are_managed_from_the_cli_and_limit_runs` and
`pool_breakers_are_set_and_shown_from_the_cli` (CLI); the breaker's
state machine has unit tests in `sewers-core/src/breaker.rs`.
