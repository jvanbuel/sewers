# Review against public Rust skills (September 2026)

The codebase was reviewed area by area against four public rule sets for
coding agents:

- [leonardomso/rust-skills](https://github.com/leonardomso/rust-skills)
  (265 rules: ownership, errors, async, API design, …)
- [actionbook/rust-skills](https://github.com/actionbook/rust-skills)
  (error handling, concurrency, resource lifecycles, unsafe, domain skills)
- [Microsoft's Rust guidelines](https://github.com/microsoft/rust-guidelines)
- the Rust reference of
  [awesome-skills/code-review-skill](https://github.com/awesome-skills/code-review-skill)

Every finding was checked against the code; the ones fixed each have a
test that failed first.

## Fixed

| Area | Finding | Test |
|---|---|---|
| Scheduler | An attempt's outcome could be applied to the next attempt of the same task (a clear racing its finish): events now carry the try number; retry timers too | `an_attempt_that_finishes_as_it_is_cleared_doesnt_end_the_next` |
| Scheduler | A retry delay near the end of time panicked on adoption (`ended_at + TimeDelta::MAX`) | saturating add |
| Scheduler | A store error during a tick or the adopt scan stopped `serve` without handing back leases | `a_store_blip_doesnt_stop_the_daemon` |
| Wasm runner | A cancelled, cleared or abandoned Wasm task kept running on its blocking thread (forever without a timeout) | `a_dropped_run_stops_its_guest` |
| Stores | Pruning the whole change feed lost the head: followers spun (all stores), and redb reused change numbers | conformance `pruning_keeps_the_newest_change` |
| Memory store | Materialization ids were reused after a purge (asset triggers could miss new data) | conformance `materialization_ids_are_never_reused` |
| Stores, core | Breaker times past the calendar (`window_secs: 1e13`) panicked inside a commit | conformance (`set_pool` refuses them) |
| Core | DAG names like `../../x` or `/abs`, and task ids `.`/`..`, became paths under the logs directory | `names_ids_and_durations_stay_within_bounds` |
| Core | Delays and timeouts past a century overflowed at run time | same |
| Core, API | A partition range had no size limit (one request could list millions) | `ranges_have_a_limit`, the API's asset-partitions test |
| Logs | `ObjectStoreLogs::read` overflowed reading from an offset with no limit | conformance `reads_from_any_offset_up_to_max` |
| API | People without revocation keys (GitHub) never saw access changes made on another instance | `access_changes_made_elsewhere_apply_to_people_signed_in` |
| API | Open event streams and followed logs outlived their session (expired, revoked, user deleted) | `open_event_streams_end_when_the_provider_signs_people_out` |
| API (SSO) | Logout tokens without `exp` were accepted (replayable) | `only_genuine_logout_tokens_sign_anyone_out` |
| API (SSO) | An email not marked verified (claim absent) was trusted as a username and for `allowed_domains` | `emails_must_be_verified_and_in_an_allowed_domain` |
| Plugins | A hung `status`/`logs` call stalled every remote attempt; kubectl had no request timeout | `a_backend_call_that_hangs_doesnt_stop_the_watching`, the fake kubectl requires `--request-timeout` |
| Plugins | A `submit` that timed out left the work running remotely | `a_submit_that_takes_too_long_is_cancelled` |
| Plugins | `ttl_secs: 0` deleted Jobs before sewers saw them finish (the task ran again); a Docker `image` starting with `-` was read as a flag | the plugins' prepare tests |
| Notifier | Webhook errors logged the target URL (Slack URLs hold a secret); redirects re-sent secret headers; a change-feed read error spun | `redirects_are_not_followed` |
| CLI | `serve --listen` on a taken port kept scheduling without its API, reporting it only at shutdown | `serve_stops_if_the_api_cannot_listen` |

Done afterwards:

- **Asset ownership on push**: pushing a DAG now also needs
  `materialize` on each asset it writes
  (`pushing_a_dag_that_writes_an_asset_needs_rights_on_the_asset`).
- **Session keys**: sessions are signed with a key from a random secret
  the store keeps and the root token, so a cookie can't be used to guess
  the token offline; a service account's session names its token's hash,
  so recreating the account doesn't revive it (`tests/sessions.rs`, the
  conformance suite's `keeps_one_session_secret`).

- **GitHub logins**: people are named by their account's numeric id by
  default (`a_login_taken_over_by_another_account_gets_nothing`).
- **Backfills** are recorded before their runs are created
  (`a_backfill_that_fails_part_way_is_on_record`).
- **Process runner**: SIGTERM, then SIGKILL after the task's
  `kill_grace` (default 10s), on timeout and cancellation; marked
  processes are signalled through pidfds, and the `/proc` sweep runs on
  the blocking pool (`a_timed_out_task_may_clean_up_before_it_is_killed`
  and neighbours).
- **Plugins**: the host reads at most 64 MiB of a plugin's answer (and
  64 KiB of its stderr), stopping a plugin that prints more
  (`a_plugin_that_prints_without_end_is_stopped`); the Kubernetes and
  Docker plugins read logs in bounded pieces, with `"more": true`
  holding back an attempt's end until its log is in
  (`a_long_log_is_read_a_piece_at_a_time_each_line_once`); a cluster
  that doesn't answer makes only its attempts `unknown`
  (`a_cluster_that_doesnt_answer_holds_up_only_its_own_attempts`); the
  API checks pushed DAGs on the blocking pool
  (`a_slow_check_doesnt_hold_up_other_requests`).
- **Postgres lock order**: DAG registrations and purges are serialised
  per DAG (an advisory lock); a commit locks every pool it may change in
  one ordered pass; breaker times come from the database's clock
  (`racing_pushes_and_purges_of_a_dag_dont_deadlock`, which deadlocked
  before).
- **Performance**: Postgres builds its filtered queries with only the
  predicates they need, so cached (generic) plans use the indexes, and a
  backfill's runs have an index
  (`filtered_queries_use_their_indexes_under_a_generic_plan`); redb
  indexes pools' slots and waiting lines by pool, so a claim reads only
  its pool's (`claims_dont_read_other_pools_slots_and_lines`, 50 times
  slower before next to another pool's 40 000 rows); object-store log
  chunks are named by where they end, so a read lists only the chunks
  after its offset (`following_a_long_log_lists_only_its_last_chunks`).
  redb's commands table is still scanned: it holds only commands not yet
  acknowledged, a handful at a time.

## Open

Nothing left from this review.
