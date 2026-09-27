# @sewers/sdk (TypeScript)

Write [sewers](../../README.md) DAGs in TypeScript. No dependencies.

```ts
import { dag, daily, k8s, process } from "@sewers/sdk";

const etl = dag("etl", { schedule: "partitions", partitions: daily("2026-01-01"), catchup: true });
const extract = etl.task("extract", process({ command: ["python", "extract.py"] }));
etl.task("load", k8s({ image: "ghcr.io/acme/etl:1.4" }), { after: [extract], outputs: ["lake/orders"] });

etl.emit();
```

`sewers validate etl.ts` (and `run`, `serve`) runs the file with Node
(22.18+, which runs TypeScript by stripping the types) and reads the DAG it
prints. The types and the runner functions (`process`, `wasm`, `docker`,
`k8s`, `empty`) in `src/types.ts` are generated from the DAG schema
(`../schema.json`) by `cargo run -p sewers-sdkgen`; don't edit them.

Tests: `npm test` and `npm run check` (`cargo test -p sewers-sdkgen` runs
both). `npm run build` compiles to `dist/` for publishing.
