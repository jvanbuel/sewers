# sewers — working notes

## Workflow

- **Write tests before implementing.** For every feature or bug fix, first add
  tests that express the desired behaviour (with just enough stub code to
  compile, e.g. `todo!()`), run them and confirm they fail for the expected
  reason, then implement until they pass.

## Checks (all must pass before committing)

```sh
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p sewers --all-targets --no-default-features -- -D warnings
cargo test --workspace
cargo test -p sewers --no-default-features
./scripts/check-layering.sh
```

## Layout

Workspace crates (see `docs/design/crate-split.md`):

| Crate | Role |
|---|---|
| `crates/sewers-core` | DAG model, state machine, trigger rules, `TaskRunner`/`RunnerRegistry`, `MetadataStore` + `MemoryStore`, store conformance suite (feature `testing`). No tokio. |
| `crates/sewers-scheduler` | Run loop and cron daemon, generic over the store. Must not depend on backends or runners. |
| `crates/sewers-store-redb` | `RedbStore`. |
| `crates/sewers-runner-process`, `crates/sewers-runner-wasm` | Runners; each owns its config schema and `prepare()`. |
| `crates/sewers` | Facade re-exports, `default_runners()` (the only place runner features are read) and the CLI. |

Tests:

- Unit tests live next to the code (`#[cfg(test)] mod tests`).
- Every `MetadataStore` impl runs `sewers_core::conformance::run_all`.
- Run-loop and daemon behaviour: `crates/sewers-scheduler/tests/`, on
  `MemoryStore` with the scripted `FakeRunner` in `tests/common`.
- Real processes, Wasm and redb together: `crates/sewers/tests/end_to_end.rs`;
  the CLI binary: `crates/sewers/tests/cli.rs`.
