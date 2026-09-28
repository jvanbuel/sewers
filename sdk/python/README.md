# sewers (Python)

Write [sewers](../../README.md) DAGs in Python 3.11+. No dependencies.

```python
from datetime import timedelta
from sewers import dag, daily, k8s, process

etl = dag("etl", schedule="partitions", partitions=daily("2026-01-01"), catchup=True)
extract = etl.task("extract", process(["python", "extract.py"]))
load = etl.task("load", k8s("ghcr.io/acme/etl:1.4"), outputs=["lake/orders"], retries=3,
                timeout=timedelta(hours=2))
extract >> load
```

`sewers validate etl.py` (and `push`, `serve`) runs the file and takes the
DAG it defines at module level; there's nothing to call. Type checkers (mypy, pyright) check every setting: the types
and the runner functions (`process`, `wasm`, `docker`, `k8s`, `empty`) in
`sewers.types` are generated from the DAG schema (`../schema.json`) by
`cargo run -p sewers-sdkgen`; don't edit them.

Tests: `PYTHONPATH=src python3 -m unittest discover -s tests` and `mypy src tests`
(`cargo test -p sewers-sdkgen` runs both).
