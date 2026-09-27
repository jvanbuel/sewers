# Formal verification

Two pieces of sewers have Lean 4 models with machine-checked proofs, in
`verify/`: the environment defaults (`sewers_core::environment`) and a
pool's circuit breaker (`sewers_core::breaker`). The proofs are about the
models; differential tests hold the Rust to them.

```sh
./scripts/check-proofs.sh    # builds the proofs, then runs the differential tests
```

## How it fits together

1. **A model per piece**, written function by function after the Rust:
   `verify/SewersModel/Environment.lean` (`withDefaults`, `ownPart`) and
   `verify/SewersModel/Breaker.lean` (`tick`, `startProbe`, `admits`,
   `onFailure`, `onSuccess`, `onRelease`).
2. **Theorems about the models**, below each. The build fails if one
   doesn't hold; `scripts/check-proofs.sh` also fails on any `sorry` or
   declared axiom. They use only Lean's standard axioms (`propext`,
   `Quot.sound`, `Classical.choice`).
3. **Differential tests** (`crates/sewers-core/tests/model.rs`): thousands
   of seeded random cases go through the Rust and through the models
   (`verify/Main.lean`, the `sewers-model` executable), and any difference
   fails with the case that shows it. Both directions were checked: a
   wrong model (the cooldown cap changed) and a wrong Rust merge (the
   environment's map entries winning) each fail. Changing the model's
   merge that way doesn't even build: the proofs reject it.

The proofs make the design right; the differential tests make the code
match the design, and keep it matching: change either side alone and the
check fails.

## What is proven

Environment defaults:

- `task_scalar_wins`, `task_entry_wins`: a task's own settings, and its
  own entries of maps like `env`, always win.
- `defaults_fill_in`: what a task doesn't set comes from the environment.
- `own_part_of_with_defaults`: filling in the environment and then taking
  the task's own part gives back exactly the task's settings.
- `dispatch_uses_the_current_environment`: a task stored after loading
  under one environment and dispatched under another gets exactly what it
  would have got loaded under the second. This is what makes "check at
  load, fill in at dispatch" sound.

Circuit breaker:

- `open_admits_nothing`, `half_open_admits_only_the_probe`.
- `CooldownOk` holds after every operation (`tick`, `startProbe`,
  `onFailure`, `onSuccess`, `onRelease`): while not closed, the breaker is
  open for at least the configured cooldown and at most the cap
  (`max 3600 cooldown`), however often probes fail.
- `own_faults_never_trip`: user errors, bugs and unknown failures never
  change a closed breaker.
- `one_dag_timing_out_never_trips`: one DAG timing out over and over can't
  trip a breaker that needs two failures or more (timeouts count once per
  DAG).
- `others_leave_it_alone`: only the probe's events change a breaker that
  isn't closed.
- `a_timely_probe_closes`, `a_late_probe_doesnt_close`.

## Assumptions and limits

- **Time is whole seconds** in the model. The Rust uses `chrono` instants
  and clamps durations to what they can hold; the differential tests use
  whole seconds, far from that limit.
- **`prepare` is the identity** in `own_part_of_with_defaults`. Real
  runners normalise settings (resolving a path); the Rust test
  `a_tasks_own_part_keeps_what_prepare_made_of_it` covers that case.
- **Configs** are keys with string or string-map values in the model;
  JSON can hold more (lists, numbers), which the merge treats like
  strings (the task's replaces the environment's).
- **Only these pieces.** Not modelled: the run loop, trigger rules, pool
  admission and the stores (which call the breaker under their locks),
  leases and fencing between schedulers, plugins. Pool admission and the
  task state machine are the next candidates; leases and fencing are a
  distributed protocol, likely cheaper to check with TLA+.
- **The differential tests sample**, they don't prove the Rust equal to
  the model; they are seeded and reproducible, and cover every operation,
  failure kind and state, including the cooldown cap.

## Setup

Lean comes from elan, at the version in `verify/lean-toolchain`. If elan
can't reach its release server (a proxy), download
`lean-<version>-linux.tar.zst` from the `leanprover/lean4` GitHub releases,
unpack it, and `elan toolchain link leanprover/lean4:v<version> <dir>`.
