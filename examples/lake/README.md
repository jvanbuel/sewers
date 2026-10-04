# A small lake

Two DAGs that write where their assets live, not where their code says:

- [`orders.yaml`](orders.yaml) ([`tasks/load_orders.py`](tasks/load_orders.py)) writes a day of `demo/orders` to
  `/tmp/sewers-lake/orders/<day>`;
- [`revenue.yaml`](revenue.yaml) ([`tasks/revenue.py`](tasks/revenue.py)) runs when a day of `demo/orders` is
  written, and writes `demo/revenue` for that day.

Neither script has a path in it: each reads its outputs, and the inputs
its run consumed, with their locations for its day, from
`$SEWERS_CONTEXT` (see the README's "Asset-triggered runs"). The
locations are claims: another DAG declaring an output under
`/tmp/sewers-lake/orders` is refused when it is pushed.

```sh
sewers backfill examples/lake/orders.yaml --from 2026-09-21 --to 2026-09-23
sewers --environment examples/env/laptop.yaml serve examples/lake/*.yaml --listen 127.0.0.1:8080 --no-auth
```

`serve` runs the three days of orders, and each day of revenue as soon as
its orders are in. Then:

```sh
cat /tmp/sewers-lake/revenue/*/revenue.txt
sewers asset demo/revenue --from 2026-09-21 --to 2026-09-23   # materialized
sewers backfill examples/lake/orders.yaml --from 2026-09-22 --to 2026-09-22
# serve again: 2026-09-22's orders are written again, so its revenue runs again
```

The asset pages at <http://localhost:8080> show where each asset lives,
and each attempt's page what it ran with and as whom: with
[`laptop.yaml`](../env/laptop.yaml)'s `identity`, every attempt has a
token of its own (`SEWERS_IDENTITY_TOKEN_FILE`), whose keys the API
publishes at <http://localhost:8080/.well-known/jwks.json>. On a laptop
nothing trusts them; [`prod.yaml`](../env/prod.yaml) shows the same
DAGs with AWS, GCP and Vault federation, and Kubernetes defaults.
