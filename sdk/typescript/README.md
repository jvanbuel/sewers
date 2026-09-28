# @sewers/sdk (TypeScript)

Write [sewers](../../README.md) DAGs in TypeScript. No dependencies.

```ts
import { dag, daily, k8s, process } from "@sewers/sdk";

const etl = dag("etl", { schedule: "partitions", partitions: daily("2026-01-01"), catchup: true });
const extract = etl.task("extract", process({ command: ["python", "extract.py"] }));
etl.task("load", k8s({ image: "ghcr.io/acme/etl:1.4" }), { after: [extract], outputs: ["lake/orders"], timeout: "2h" });

export default etl;
```

`sewers validate etl.ts` (and `push`, `serve`) imports the module with
Node (22.18+, which runs TypeScript by stripping the types) and takes the
DAG it exports. Properties are camelCase; `toJSON()` writes them as DAG
files spell them. The types and the runner functions (`process`, `wasm`, `docker`,
`k8s`, `empty`) in `src/types.ts` are generated from the DAG schema
(`../schema.json`) by `cargo run -p sewers-sdkgen`; don't edit them.

Tests: `npm test` and `npm run check` (`cargo test -p sewers-sdkgen` runs
both). `npm run build` compiles to `dist/` for publishing.
