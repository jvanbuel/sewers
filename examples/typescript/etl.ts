// examples/etl/etl.yaml, in TypeScript. `sewers validate etl.ts` imports it
// with Node (22.18+). Outside this repository, import from "@sewers/sdk".
import { dag, process, wasm } from "../../sdk/typescript/src/index.ts";

const etl = dag("etl_ts", {
  description: "Extract two sources in parallel, transform in Wasm, then load.",
  maxActiveTasks: 4,
  defaults: { retries: 1, retryDelay: "1s", timeout: "1m" },
});

const orders = etl.task(
  "extract_orders",
  process({ command: ["sh", "-c", "echo extracting orders for run $SEWERS_RUN_ID; sleep 1"] }),
);
const customers = etl.task(
  "extract_customers",
  process({ command: ["sh", "-c", "echo extracting customers; sleep 1"] }),
);
const transform = etl.task(
  "transform",
  // Paths are relative to this file, as in YAML.
  wasm({ module: "../etl/greet.wat", fuel: 10_000_000, maxMemoryMb: 64, env: { STAGE: "transform" } }),
  { after: [orders, customers] },
);
etl.task("load", process({ command: ["sh", "-c", "echo loading; sleep 2; echo done"] }), {
  after: [transform],
  timeout: "30s",
});

export default etl;
