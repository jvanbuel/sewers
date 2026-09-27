# Writing DAGs with the SDKs

A DAG file can be YAML, or a program that prints the DAG. The SDKs help
write such programs in Python and TypeScript, with every setting checked by
your type checker and documented in your editor.

## Python

Python 3.11 or later; no dependencies.

```sh
pip install sewers          # or, from a checkout: pip install ./sdk/python
```

```python
from sewers import dag, daily, k8s, on_assets, process

etl = dag("etl", schedule="partitions", partitions=daily("2026-01-01"), catchup=True)

regions = ["eu", "us", "apac"]
extracts = [
    etl.task(f"extract_{r}", process(command=["python", "extract.py", r]), retries=3)
    for r in regions
]
load = etl.task(
    "load",
    k8s(image="ghcr.io/acme/etl:1.4", resources={"limits": {"memory": "2Gi"}}),
    outputs=["lake/orders"],
)
extracts >> load  # or load.after(*extracts)

if __name__ == "__main__":
    etl.emit()
```

- `dag(name, **options)` takes the DAG's fields (`schedule`, `partitions`,
  `defaults`, `max_active_runs`, ...) as keyword arguments.
- `.task(id, run, after=[...], **options)` adds a task and returns a
  handle; `a >> b` (or `b.after(a)`) makes `b` wait for `a`, and
  `[a, b] >> c` waits for both.
- `process(...)`, `wasm(...)`, `docker(...)`, `k8s(...)`, `empty()` build a
  task's `run:` block, one keyword argument per setting.
- `daily`, `hourly`, `cron_windows`, `static_keys` build partitions;
  `on_assets(*keys, mapping=...)` an asset schedule.
- `emit()` prints the DAG as JSON. `to_dict()` returns it, typed as
  `sewers.types.Dag`.

Everything is a `TypedDict`, so a DAG can also be written as plain dicts
and still be checked:

```python
from sewers.types import Dag

dag: Dag = {"name": "d", "tasks": [{"id": "t", "run": {"type": "empty"}}]}
```

## TypeScript

Node 22.18 or later runs TypeScript directly (it strips the types).

```sh
npm install @sewers/sdk
```

```ts
import { dag, daily, k8s, process } from "@sewers/sdk";

const etl = dag("etl", { schedule: "partitions", partitions: daily("2026-01-01") });
const extract = etl.task("extract", process({ command: ["python", "extract.py"] }));
etl.task("load", k8s({ image: "ghcr.io/acme/etl:1.4" }), {
  after: [extract],
  outputs: ["lake/orders"],
});

etl.emit();
```

The same builder, with options objects instead of keyword arguments, and
`after` instead of `>>`. `onAssets(keys, mapping?)`, `cronWindows`,
`staticKeys` are the camel-cased helpers.

## Deploying them

`sewers push etl.py` runs the program where you are (your machine, a CI
job) and registers the DAG it prints as the DAG's new version; every
`sewers serve` switches to it. With `--api URL --token T` it goes through
the REST API, so the schedulers' hosts need neither Python nor Node, nor
the SDK. See the README's "Deploying DAGs".

## How sewers runs them

`sewers validate`, `run` and `serve` load a `.py` file with `python3`
(`$SEWERS_PYTHON`), a `.ts`, `.mts`, `.js` or `.mjs` file with `node`
(`$SEWERS_NODE`), and any other executable file by running it, in the
file's directory, and read the DAG it prints (see
`sewers_core::source`). A program that fails, prints nothing or takes
longer than 60 s is an error, with the end of its stderr.

- **The program describes; it doesn't run tasks.** It runs whenever the file
  is loaded (`push`, `validate`, or `serve` given the file), and its output is stored like a YAML
  file's: runs keep the DAG as it was when they were created.
- **Paths are relative to the file**, as in YAML (`wasm(module="m.wasm")`).
- **Keep it deterministic.** Reading a config file or listing regions is
  fine; the DAG changes version whenever what it prints changes, so don't
  print the time.
- **Any language** can do the same: print the JSON (`sewers schema`
  describes it) from an executable.

## One spec, generated types

The SDKs are not written by hand: their types, and the function per runner,
are generated from the DAG's JSON Schema by `sewers-sdkgen`. The schema
comes from the Rust types that load DAGs (`sewers_core::schema`), and each
runner describes its own settings (`TaskRunner::config_schema`; plugins in
their `describe` answer). So a new DAG field, or a new setting of a runner,
reaches both SDKs with `cargo run -p sewers-sdkgen`, and a test fails until
it has.

`sewers schema` prints the schema for the runners at hand, your plugins
included. Point editors at it (the YAML language server:
`# yaml-language-server: $schema=schema.json`), or generate SDK types that
include your plugins:

```sh
sewers schema --plugin-dir plugins > schema.json
cargo run -p sewers-sdkgen -- --schema schema.json python > my_types.py
cargo run -p sewers-sdkgen -- --schema schema.json typescript > myTypes.ts
```

Why generated, why these shapes, and what it costs: see
[design/sdk.md](design/sdk.md).

## Releasing the SDKs

Both SDKs share a version. To release one:

1. Set it in `sdk/python/pyproject.toml` and `sdk/typescript/package.json`,
   and merge that.
2. Tag the commit `sdk-vX.Y.Z` and push the tag. The *Release SDKs*
   workflow checks that the tag matches both versions and that the
   generated types are current, builds and tries both packages
   (`scripts/check-sdk-packages.sh`, which CI also runs on every push), and
   publishes them.

Once, beforehand:

- **PyPI**: add a trusted publisher for the `sewers` project: this
  repository, workflow `release-sdks.yml`, environment `pypi`. No token is
  stored.
- **npm**: create the `sewers` organization (for the `@sewers` scope), and
  store an automation token as the `NPM_TOKEN` secret of the repository's
  `npm` environment. Packages are published with provenance.
- Create the `pypi` and `npm` environments in the repository's settings;
  requiring a reviewer there makes every release wait for an approval.
