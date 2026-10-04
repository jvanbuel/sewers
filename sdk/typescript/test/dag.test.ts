// The builder: what it writes, and the mistakes it refuses.
import { test } from "node:test";
import assert from "node:assert/strict";

import {
  cronWindows,
  dag,
  daily,
  empty,
  hourly,
  k8s,
  k8sSecret,
  onAssets,
  process,
  staticKeys,
  vaultSecret,
} from "../src/index.ts";

test("a DAG is its tasks and options", () => {
  const etl = dag("etl", { schedule: "0 3 * * *", defaults: { retries: 2 } });
  etl.task("extract", process({ command: ["python", "extract.py"] }));
  etl.task("load", k8s({ image: "etl:1.4", namespace: "data", imagePullPolicy: "Never" }), {
    dependsOn: ["extract"],
    outputs: ["lake/orders"],
    retries: 5,
    timeout: "30m",
  });
  assert.deepEqual(etl.toJSON(), {
    name: "etl",
    schedule: "0 3 * * *",
    defaults: { retries: 2 },
    tasks: [
      { id: "extract", run: { type: "process", command: ["python", "extract.py"] } },
      {
        id: "load",
        run: { type: "k8s", image: "etl:1.4", namespace: "data", image_pull_policy: "Never" },
        depends_on: ["extract"],
        outputs: ["lake/orders"],
        retries: 5,
        timeout: "30m",
      },
    ],
  });
});

test("dependencies with after", () => {
  const d = dag("d");
  const a = d.task("a", empty());
  const b = d.task("b", empty(), { after: [a] });
  const c = d.task("c", empty()).after(a, b);
  d.task("e", empty(), { after: [c], dependsOn: ["a"] });
  b.after(a); // once is enough
  const deps = Object.fromEntries(d.toJSON().tasks.map((t) => [t.id, t.depends_on ?? []]));
  assert.deepEqual(deps, { a: [], b: ["a"], c: ["a", "b"], e: ["a", "c"] });
});

test("mistakes are refused where they are made", () => {
  const d = dag("d");
  d.task("a", empty());
  assert.throws(() => d.task("a", empty()), /`a` twice/);
  const other = dag("other").task("x", empty());
  assert.throws(() => d.task("b", empty(), { after: [other] }), /another DAG/);
});

test("partitions and asset schedules", () => {
  assert.deepEqual(daily("2026-01-01"), { daily: { start: "2026-01-01" } });
  assert.deepEqual(hourly("2026-01-01T00:00:00Z"), { hourly: { start: "2026-01-01T00:00:00Z" } });
  assert.deepEqual(cronWindows("0 */6 * * *", "2026-01-01"), {
    cron: { schedule: "0 */6 * * *", start: "2026-01-01" },
  });
  assert.deepEqual(staticKeys("eu", "us"), { static: ["eu", "us"] });
  assert.deepEqual(onAssets(["lake/orders"]), { assets: ["lake/orders"] });
  assert.deepEqual(onAssets(["lake/orders", "lake/fx"], "window"), {
    assets: ["lake/orders", "lake/fx"],
    mapping: "window",
  });
});

test("time zones and params", () => {
  const d = dag("report", {
    schedule: "0 9 * * 1",
    timezone: "Europe/Brussels",
    params: {
      days: { default: 7, description: "How far back" },
      dry_run: { default: false },
    },
  });
  d.task("t", empty());
  const json = JSON.parse(JSON.stringify(d));
  assert.equal(json.timezone, "Europe/Brussels");
  // Param names are kept as they are.
  assert.deepEqual(json.params, {
    days: { default: 7, description: "How far back" },
    dry_run: { default: false },
  });
});

test("emit prints the DAG as JSON", () => {
  const d = dag("d", { description: "for sewers" });
  d.task("t", empty());
  let out = "";
  d.emit((s) => (out += s));
  assert.deepEqual(JSON.parse(out), {
    name: "d",
    description: "for sewers",
    tasks: [{ id: "t", run: { type: "empty" } }],
  });
  assert.ok(out.endsWith("\n"));
  // JSON.stringify uses toJSON too.
  assert.equal(JSON.stringify(d) + "\n", out);
});

test("the builder keeps camelCase; env keeps its keys", () => {
  const d = dag("d", { maxActiveTasks: 2 });
  d.task("t", process({ command: ["x"], env: { MY_VAR: "1", camelKey: "2" } }), { retryDelay: 30 });
  assert.equal(d.definition().maxActiveTasks, 2);
  const wire = d.toJSON();
  assert.equal(wire.max_active_tasks, 2);
  assert.deepEqual(wire.tasks[0], {
    id: "t",
    run: { type: "process", command: ["x"], env: { MY_VAR: "1", camelKey: "2" } },
    retry_delay: 30,
  });
});

test("the JSON is a copy", () => {
  const d = dag("d");
  d.task("t", empty());
  d.toJSON().tasks.length = 0;
  assert.equal(d.toJSON().tasks.length, 1);
});

test("secrets are references, their names kept as written", () => {
  const d = dag("etl");
  d.task("load", k8s({ image: "etl:1.4" }), {
    secrets: {
      DB_PASSWORD: vaultSecret("secret/data/etl/db", "password"),
      apiKey: k8sSecret("etl-creds", "api-key"),
    },
  });
  assert.deepEqual(d.toJSON().tasks[0].secrets, {
    DB_PASSWORD: { vault: "secret/data/etl/db#password" },
    apiKey: { k8s: "etl-creds/api-key" },
  });
});
