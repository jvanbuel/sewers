# Alerts and metrics

## The problem

A failed run only showed up in the UI. Running sewers unattended needs it
to say when something is wrong (a run failed, a pool's breaker opened) and
to expose numbers a monitoring system can alert on (a backlog, a DAG that
hasn't succeeded in a day).

## Notifications

- **From the change feed, not the run loop.** Failures happen in several
  places: a task's last attempt, a cancel, a scheduler taking a run over,
  a breaker tripping in the store. They all end up in the store's change
  feed, so the notifier follows the feed and doesn't care where a change
  came from. It reads what the change refers to (the run's failed tasks
  and their errors, the pool's breaker) when it describes the event.
- **Once, however many schedulers.** Every `serve` follows the feed, so
  every one would send. The store's `claim_notification(key)` is true for
  the first caller only; the key is the webhook's name and the change's
  cursor (for a breaker, the pool and the time its opening ends, since
  one opening makes many pool changes). Claims are pruned with the feed.
- **At most once.** An alert is claimed, then POSTed, and retried after 1,
  5 and 30 s. If the webhook stays down, or the process dies meanwhile,
  the alert is lost and logged. At least once would need a stored outbox
  and receivers that tolerate duplicates; for alerts, which a human reads,
  a lost one after a minute of failures seemed the better trade.
  Following starts at the feed's head, so what happened while no scheduler
  ran isn't sent: a new scheduler doesn't replay a week of failures.
- **Configured per environment, not per DAG.** Webhook URLs are secrets
  and differ between environments; DAG files are pushed from repositories
  and versioned. So targets live in the environment file (with `${VAR}`
  expansion for secrets) and pick DAGs by name (`dags: ["billing_*"]`).
- **Two formats.** The event as JSON, for programs (PagerDuty's or
  Opsgenie's generic webhooks, a bot), and a one-line Slack message with a
  link to the UI, which Mattermost accepts too. Other chat tools can take
  the JSON through their own adapters.

## Metrics

- **Gauges from the store, at scrape time**, served by the API. Any API
  process reports the same whole-system numbers, and a scheduler without
  `--listen` needs no port. What they cover is what alerting needs:
  paused DAGs, active runs, whether the latest run failed and when a DAG
  last succeeded (for "stale" alerts), and pools' use and breakers.
- **Needs `read` on everything**, like listing all runs: scrapers get a
  viewer's token.

## Costs, and what could be done instead

- **No counters or histograms** (runs finished per hour, task durations):
  they need process state (scheduler instrumentation, and a port on every
  scheduler) or queries over run history at each scrape. Rates can be
  derived from the gauges only roughly.
- **A scrape costs a few queries per DAG**; with thousands of DAGs a
  longer scrape interval, or caching, would be needed.
- **No per-DAG notification settings in the DAG file**, e.g. owners to
  page; DAG names (and a naming convention) route alerts instead.

## Tests

`sewers-notify/tests/notify.rs` (a real scheduler and a local webhook
server: failed runs with their tasks, event and DAG filters, Slack text,
once across three notifiers, retries, opened breakers), the message unit
tests in `sewers-notify/src/message.rs`, the conformance suite's
`claims_each_notification_once`, the environment file's parsing, the CLI's
`serve_posts_failed_runs_to_webhooks`, and `sewers-api/tests/metrics.rs`.
