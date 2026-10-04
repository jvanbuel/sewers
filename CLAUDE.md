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
./scripts/check-proofs.sh      # Lean proofs + differential tests; needs Lean (see below)
```

In this sandbox the disk allowance is small: build with
`CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0`
(a full `target/` is then about 4 GB instead of over 20).

The Lean models and proofs are in `verify/` (see
`docs/design/verification.md`). When changing `sewers_core::environment`
or `sewers_core::breaker`, change the model the same way, and keep every
theorem proven: `check-proofs.sh` fails on `sorry`, and its differential
tests fail if Rust and model disagree. In this sandbox elan can't reach its
release server: Lean is unpacked from the GitHub release under
`/root/lean` and linked with
`elan toolchain link leanprover/lean4:v4.22.0 /root/lean/lean-4.22.0-linux`
(PATH needs `$HOME/.elan/bin`).

The web UI (`web/`, SvelteKit + TypeScript) has its own checks, run from
`web/`: `npm run check`, `npm test`, `npm run build`, and the Playwright
end-to-end tests `npm run test:e2e` (they run `../target/debug/sewers`, so
build it after `npm run build`; in this sandbox pass
`CHROMIUM_PATH=/opt/pw-browsers/chromium-1194/chrome-linux/chrome`). The
`ui` feature embeds `web/build` into the binary, or a placeholder page when
it hasn't been built. After changing the
API, regenerate `crates/sewers-api/openapi.json` and then the client types
with `npm run api:types` (CI fails if they differ).

When changing the Dockerfile, compose files, example DAGs or CLI flags they
use, also run `scripts/quickstart-test.sh`,
`scripts/quickstart-test.sh deploy/compose/postgres.yml` and
`scripts/image-test.sh` (the plugins, CLIs and SDKs in the images; needs
Docker; CI runs all three). In this sandbox, start `dockerd`, build the image yourself and pass
`QUICKSTART_NO_BUILD=1`: Docker Hub rate-limits, so point the `FROM`s at
`mirror.gcr.io/library/…` in a copy of the Dockerfile, and build it with
`--network host`, `--secret id=ca,src=/root/.ccr/ca-bundle.crt` and the
`HTTPS_PROXY`/`https_proxy` build args (`-t sewers:local`, and
`--target full -t sewers:local-full`); pull `postgres:16-alpine` from the
mirror and tag it too. `deb.debian.org` is blocked here, which is why the
Dockerfile avoids apt.

Postgres-backed tests (`sewers-store-postgres`, and the CLI's Postgres test)
skip unless `SEWERS_TEST_POSTGRES_URL` points at a server, e.g.
`postgresql://postgres@127.0.0.1:5432/sewers_test`. CI provides one; set it
locally whenever you touch a store, the conformance suite or the CLI's store
selection. In this sandbox, PostgreSQL 16 is installed: `useradd postgres`,
`initdb -D /var/lib/pgtest/data -A trust -U postgres` and `pg_ctl … start`
as that user (`/usr/lib/postgresql/16/bin`), then `createdb sewers_test`
(keep the data directory out of the scratchpad, whose permissions change).

## Layout

Workspace crates (see `docs/design/crate-split.md`):

| Crate | Role |
|---|---|
| `crates/sewers-core` | DAG model, state machine, trigger rules, `TaskRunner`/`RunnerRegistry` (with environment defaults, `environment`), `MetadataStore` + `MemoryStore`, store conformance suite (feature `testing`). No tokio. |
| `crates/sewers-scheduler` | Run loop and cron daemon, generic over the store. Must not depend on backends or runners. |
| `crates/sewers-store-redb` | `RedbStore`. |
| `crates/sewers-store-postgres` | `PgStore` (sqlx; migrations in `migrations/`). |
| `crates/sewers-logs` | `LogStore` backends: `LocalLogs` (attempt files) and `ObjectStoreLogs` (object_store; S3/GCS/Azure behind features). Runs `sewers_core::conformance::logs::run_all`. |
| `crates/sewers-identity` | RSA signing keys and RS256 signatures for tasks' tokens (`generate_key`, `RsaSigner`), and keys held elsewhere (`HeldKey`: Vault Transit, signer programs); the scheduler uses it. |
| `crates/sewers-vault` | A small blocking Vault client (JWT login, reads, Transit) for the scheduler, runners and plugins; tasks' Vault secrets (`tasks`, feature `tasks`); `testing::FakeVault` (feature `testing`). No tokio. |
| `crates/sewers-api` | REST API (axum + utoipa) over any `MetadataStore`; depends on core only. `openapi.json` is committed and checked by a test (regenerate with `cargo run -p sewers-api --example openapi > crates/sewers-api/openapi.json`). |
| `crates/sewers-runner-process`, `crates/sewers-runner-wasm` | Runners; each owns its config schema and `prepare()`. |
| `crates/sewers-runner-plugin` | The plugin protocol (`protocol`, no tokio), and (feature `host`) `PluginRunner`/`discover` and `remote` (the `Backend` trait and `RemoteRunner`, one poll loop per plugin). |
| `crates/sewers-runner-k8s`, `crates/sewers-runner-docker` | Plugin binaries (protocol 2) running tasks as Kubernetes Jobs via `kubectl`, and as Docker containers via `docker`. Must not depend on tokio or the scheduler. |
| `crates/sewers-notify` | `Notifier`: follows the change feed and POSTs webhooks (JSON or Slack) for failed runs and tasks and opened breakers, as the environment file's `notifications` say; `claim_notification` in the store sends each once across schedulers. `serve` runs one (feature `remote`). |
| `crates/sewers-sdkgen` | Generates the SDKs' types (`sdk/python/src/sewers/types.py`, `sdk/typescript/src/types.ts`) and `sdk/schema.json` from the DAG schema (`sewers_core::schema`). Regenerate with `cargo run -p sewers-sdkgen` after changing the DAG types or a runner's settings; a test fails if they differ, and type-checks DAGs with the generated types (mypy, tsc; skipped where missing). |
| `verify/` | Lean 4 models of the environment merge and the circuit breaker, with proofs; `sewers-model` runs them for the differential tests in `crates/sewers-core/tests/model.rs`. |
| `crates/sewers` | Facade re-exports, `default_runners()` (the only place runner features are read), and the CLI, which picks `PgStore` for `postgres://` `--db` values (feature `postgres`) and `RedbStore` otherwise. |

Tests:

- Unit tests live next to the code (`#[cfg(test)] mod tests`).
- Every `MetadataStore` impl runs `sewers_core::conformance::run_all`.
- Run-loop and daemon behaviour: `crates/sewers-scheduler/tests/`, on
  `MemoryStore` with the scripted `FakeRunner` in `tests/common`
  (partitioned runs and backfills in `partitions.rs`, partition schedules
  and catch-up in `partition_schedule.rs`, cron catch-up in
  `cron_catchup.rs`, pools, priorities and breakers in `pools.rs`, asset triggers
  and staleness in
  `asset_triggers.rs`, the daemon's side of them in `asset_daemon.rs`).
- Pool conformance cases (slots, the waiting line, releases, breakers;
  the breaker state machine itself is `sewers-core/src/breaker.rs`):
  `crates/sewers-core/src/conformance/pools.rs`; Postgres' concurrent
  claims in `crates/sewers-store-postgres/tests/postgres.rs`.
- Asset conformance cases (materializations, one producer per asset, run
  inputs, the asset registry, external materializations):
  `crates/sewers-core/src/conformance/assets.rs`, run by `run_all`.
- Runners that reattach (remote attempts) in the run loop:
  `crates/sewers-scheduler/tests/reattach.rs`; the plugin host against
  shell-script plugins: `crates/sewers-runner-plugin/tests/host.rs`; the
  Kubernetes plugin against a scripted kubectl
  (`tests/fake-kubectl.py`, needs python3):
  `crates/sewers-runner-k8s/tests/fake_cluster.rs`, and against a real
  cluster, skipped unless `SEWERS_TEST_KUBE` is set (CI uses kind):
  `tests/cluster.rs`; protocol 2 against a scripted plugin:
  `crates/sewers-runner-plugin/tests/remote.rs`; the Docker plugin against
  the real daemon, skipped unless `SEWERS_TEST_DOCKER` is set (run it
  locally when touching plugins; `dockerd` works in this sandbox, and if
  Docker Hub rate-limits, pull `mirror.gcr.io/library/busybox:1.36` and
  tag it `busybox:1.36`): `crates/sewers-runner-docker/tests/docker.rs`.
- Environment files (per-runner defaults, checked at load time, filled in
  at dispatch, the task's settings winning):
  `crates/sewers-core/src/environment.rs`; at dispatch in the run loop:
  `crates/sewers-scheduler/tests/environment.rs`; with real
  plugins in `the_environment_says_where_jobs_go_and_the_task_wins`
  (Kubernetes, fake) and `the_environment_fills_in_docker_settings`
  (Docker); the CLI's `--environment` in
  `an_environment_file_fills_in_runner_settings`.
- The DAG schema: `crates/sewers-core/src/schema.rs`; DAG programs
  (`.py`, `.ts`, executables): `crates/sewers-core/src/source.rs`, and the
  CLI's `dag_programs_are_the_dags_they_print`. The SDKs (`sdk/python`,
  `sdk/typescript`) have their own tests, which `crates/sewers-sdkgen/tests/sdk.rs`
  runs (with mypy and tsc, skipped where missing), next to checks of the
  generated types. See `docs/design/sdk.md`. The packages as published:
  `scripts/check-sdk-packages.sh` (builds the wheel and the npm tarball,
  installs and uses each; run it when changing either package's metadata;
  CI does, and the release workflow `release-sdks.yml` publishes what it
  built, on `sdk-v*` tags).
- Pushing DAGs and versions (the store is the source of truth; see
  `docs/design/push.md`): the conformance suite's
  `keeps_a_history_of_versions`, the daemon's following of new versions in
  `crates/sewers-scheduler/tests/daemon.rs`, the API in
  `crates/sewers-api/tests/push.rs`, the CLI in `pushed_dags_are_served`
  and `pushing_to_the_api_deploys_a_dag`. Archiving: the conformance
  suite's `archives_and_restores_dags`, the daemon's
  `archived_dags_are_not_served_until_restored`, the API's
  `archiving_takes_a_dag_out_of_service_until_restored`, the CLI's
  `archive_takes_a_dag_out_of_service`. Diffs between versions:
  `crates/sewers-core/src/diff.rs`, the API's `a_version_shows_what_it_changed`.
- Notifications: `crates/sewers-notify/tests/notify.rs` (a real scheduler
  and a local webhook server), the conformance suite's
  `claims_each_notification_once`, the environment file's parsing in
  `crates/sewers-core/src/environment.rs`, and the CLI's
  `serve_posts_failed_runs_to_webhooks`. Metrics: `crates/sewers-api/tests/metrics.rs`.
  See `docs/design/alerts.md`.
- Operator commands on active runs (cancel, and clear and mark, which the
  driver applies by setting states directly): `crates/sewers-scheduler/tests/commands.rs`,
  including a command arriving just as the run ends (via
  `tests/common/stealable.rs`, a `MemoryStore` wrapper that misbehaves on
  cue); the conformance suite's `keeps_clear_and_mark_commands`; the API's
  `clears_tasks_of_finished_runs` and `marks_tasks_of_finished_runs` (202
  for active runs); the UI's `TaskActions` (unit and e2e).
- Single sign-on (`sewers_api::sso`; `docs/design/sso.md`): people and
  their groups as policy subjects in `authz.rs` and `auth.rs` tests; the
  OpenID Connect flow against a fake provider
  (`crates/sewers-api/tests/support/fake_idp.rs`) in `tests/sso.rs`
  (with Entra's group overage through a fake Graph, Google groups
  through a fake Cloud Identity, signing out at the provider, and
  back-channel logout; the revocations it records are the conformance
  suite's `keeps_session_revocations_until_they_expire`), GitHub
  against a fake GitHub in `tests/sso_github.rs` (both need feature
  `sso`, on in workspace builds); a real Keycloak in `tests/keycloak.rs`,
  signing out both ways and serving on 127.0.0.1:18095 for Keycloak's
  back-channel logout, skipped unless `SEWERS_TEST_KEYCLOAK` is set
  (`scripts/keycloak-test.sh`
  runs one in Docker; the image is on Docker Hub, `keycloak/keycloak`, as
  quay.io is blocked here; CI runs it); the CLI's `--sso` in
  `single_sign_on_is_set_up_from_a_file`; the UI's `Login` and
  `e2e/sso.spec.ts` with a fake provider in Node (`e2e/fake-idp.mjs`).
- Sessions (signed with the store's `session_secret` and the root token;
  service accounts' bound to their token): `crates/sewers-api/tests/sessions.rs`,
  the conformance suite's `keeps_one_session_secret`. Pushing a DAG needs
  `materialize` on its outputs: the API's
  `pushing_a_dag_that_writes_an_asset_needs_rights_on_the_asset`.
- Purging archived DAGs: the conformance suite's `purges_archived_dags`,
  the API's `purging_deletes_an_archived_dags_history`, the CLI's
  `archive_takes_a_dag_out_of_service` (`sewers purge --yes`), and the
  UI's `DagActions` (unit and e2e).
- Backfill records: the conformance suite's `records_backfills` and
  `finds_the_runs_of_a_backfill`, recording in
  `crates/sewers-scheduler/tests/partitions.rs`, the API's
  `backfills_are_recorded_with_their_progress` and
  `cancelling_a_backfill_cancels_its_unfinished_runs`, the CLI's
  `backfills_queue_runs_for_serve_to_start` (`sewers backfills`), and the
  UI's `BackfillList` and backfill e2e flow.
- Run params (`sewers_core::params`; declared, resolved, `SEWERS_PARAM_*`):
  `crates/sewers-core/src/dag.rs` and `runner.rs` tests, the conformance
  suite's `records_run_params`, `crates/sewers-scheduler/tests/params.rs`,
  the API's `runs_are_triggered_with_params`, the CLI's
  `runs_are_given_params`, and the UI's trigger form (unit and e2e).
  Time zones of cron schedules: `crates/sewers-core/src/dag.rs` tests.
- The UI's accessibility: `web/e2e/a11y.spec.ts` (axe, WCAG 2.2 AA, both
  themes; unverifiable contrast and endless motion fail too). Its look
  and rules: `web/DESIGN.md`.
- What a process task sees (no ghosts; `docs/design/no-ghosts.md`): none
  of the scheduler's environment but `inherit_env`'s, its own scratch
  directory (`TMPDIR`, default working directory, removed afterwards),
  `$SEWERS_CONTEXT`, and programs given as paths next to the DAG:
  `crates/sewers-runner-process/src/lib.rs` tests; the context itself:
  `TaskContext::context` and `Scratch` in `crates/sewers-core/src/runner.rs`.
  The other runners' scratch directory and context: the Wasm runner's
  tests (WAT guests printing their environment and `context.json`), the
  Docker plugin's `a_container_gets_its_scratch_directory_and_context`
  (and the created-but-not-started case), the Kubernetes plugin's
  `a_pod_gets_its_scratch_directory_and_context` (fake) and its
  real-cluster twin; the SDKs' `context()` in `sdk/*/test*/`, against
  `sdk/context-example.json` (generated by `sewers-sdkgen`).
- Names checked at push (no ghosts): the conformance suite's
  `refuses_dags_naming_pools_that_dont_exist` and
  `refuses_dags_scheduled_on_assets_nobody_declares`; producers first in
  a batch: `registration_order` in `crates/sewers-core/src/store.rs`, the
  daemon's in `crates/sewers-scheduler/tests/asset_daemon.rs`, the CLI's
  `push_checks_names_and_registers_producers_first`; the API's
  `a_dag_must_name_pools_and_inputs_that_exist` (409).
- What an attempt was dispatched with (runner and settings, environment
  filled in, `env` values redacted): `dispatch_record` in
  `crates/sewers-core/src/runner.rs`, the conformance suite's
  `keeps_what_attempts_were_dispatched_with` (and cleared in
  `clears_tasks_of_finished_runs`), the scheduler's
  `each_task_records_what_it_was_dispatched_with`
  (`tests/environment.rs`), the API's `shows_a_run_and_its_tasks`, the
  UI's `DispatchedWith` (unit, and the clear flow in `e2e/actions.spec.ts`).
- Asset locations (claims; `crates/sewers-core/src/location.rs` and its
  tests): outputs as `{ key, location }` and the load-time checks in
  `dag.rs` (`outputs_are_keys_or_keys_with_locations`,
  `locations_are_checked_when_a_dag_is_loaded`) and `asset.rs`; the
  conformance suite's `asset_locations_are_claims`; the run loop's
  `a_task_learns_where_its_inputs_and_outputs_live`
  (`tests/asset_triggers.rs`); the API's
  `an_asset_cant_claim_another_assets_location` (409) and
  `lists_assets_with_their_producers`; the SDKs' `context()` tests; the
  asset page in `e2e/actions.spec.ts`.
- Workload identity (tokens per attempt; `sewers_core::identity`, the
  README's "Tokens instead of credentials"): the section, files and
  variables per target and the refresher in `identity.rs` tests (and
  `Scratch` in `runner.rs`); signing in `crates/sewers-identity`; the
  conformance suite's `keeps_identity_keys`; the scheduler's
  `tests/identity.rs`; process and Wasm runners' tests; the plugin
  host's (`tests/host.rs` version 1, `tests/remote.rs` refresh); Docker's
  `a_container_gets_its_identity_and_fresh_tokens`; Kubernetes'
  `a_pod_gets_its_identity_from_a_secret_its_job_owns` (fake) and its
  real-cluster twin; the API's `tests/identity.rs` (discovery and JWKS);
  the CLI's `tasks_get_tokens_the_published_keys_verify`; the UI's
  `DispatchedWith`. Keys held elsewhere (`identity.signing`):
  `crates/sewers-identity/tests/held.rs` (fake Vault, the `examples/signers`
  programs), the scheduler's `tokens_are_signed_by_a_key_vault_holds`, the
  CLI's `a_held_signing_key_never_reaches_the_store`, and against a real
  Vault `crates/sewers-identity/tests/vault.rs`, skipped unless
  `SEWERS_TEST_VAULT` is set (`scripts/vault-test.sh` runs one in Docker;
  here pass `VAULT_IMAGE=mirror.gcr.io/hashicorp/vault:1.20`; CI runs it).
  The log of issued tokens: the conformance suite's `logs_issued_tokens`
  (and `purges_archived_dags`), the scheduler's
  `every_token_signed_is_logged`, the API's
  `shows_the_tokens_a_runs_attempts_were_issued`, the CLI's
  `tasks_get_tokens_the_published_keys_verify` (`identity tokens`), the
  UI's `IssuedTokens`.
- Secret references (`sewers_core::secrets`): references and the
  plaintext nudge in `secrets.rs` tests, load-time checks in `runner.rs`'s
  `secrets_are_checked_when_a_dag_is_loaded`; the scheduler's
  `tests/secrets.rs` (references reach runners and the record); reading
  Vault with the attempt's login: `sewers-vault`'s `tests/fake.rs`, the
  process runner's `a_task_gets_its_vault_secrets_read_as_itself`, the
  Wasm runner's `a_guest_gets_its_vault_secrets`, the plugin host's
  `a_plugin_resolves_the_kinds_of_secrets_it_says`, Docker's
  `a_container_gets_its_vault_secrets_never_on_a_command_line`,
  Kubernetes' `a_pod_gets_secrets_from_kubernetes_and_vault_none_in_its_job`
  (fake) and `a_pod_reads_a_kubernetes_secret_by_reference_on_a_real_cluster`;
  the SDKs' `vault_secret`/`k8s_secret`; the CLI's
  `a_task_reads_its_vault_secret_and_sewers_keeps_none`; the UI's
  `DispatchedWith`.
- The examples: every DAG in `examples/` is validated by the CLI's
  `example_dags_are_valid` (`examples/env` holds environment files,
  loaded by `the_example_environment_files_load`); `examples/lake` runs
  end to end in `the_lake_example_writes_where_its_assets_live`.
- Real processes, Wasm and redb together: `crates/sewers/tests/end_to_end.rs`;
  the CLI binary: `crates/sewers/tests/cli.rs`.
