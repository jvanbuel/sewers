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
```

## Layout

- Unit tests live next to the code (`#[cfg(test)] mod tests`).
- End-to-end tests: `tests/scheduler.rs` (run loop), `tests/daemon.rs`
  (`serve`), `tests/cli.rs` (the real binary).
