// context(): a task reading what sewers says about its attempt.
import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { context } from "../src/index.ts";

// Written by sewers-sdkgen from TaskContext::context, so this checks the
// SDK against what sewers actually writes.
const example = new URL("../../context-example.json", import.meta.url).pathname;

test("reads the file sewers writes", () => {
  process.env.SEWERS_CONTEXT = example;
  try {
    const c = context();
    assert.equal(c.runId, "etl__2026-09-24");
    assert.equal(c.taskId, "load");
    assert.equal(c.tryNumber, 2);
    assert.equal(c.attemptId, JSON.parse(readFileSync(example, "utf8")).attempt_id);
    // Nanoseconds cut to what a Date holds.
    assert.deepEqual(c.logicalTime, new Date("2026-09-24T12:00:00.123Z"));
    assert.deepEqual(c.partition, {
      key: "2026-09-24",
      start: new Date("2026-09-24T00:00:00Z"),
      end: new Date("2026-09-25T00:00:00Z"),
    });
    assert.deepEqual(c.params, { days: "7", mode: "full" });
    assert.equal(c.scratchDir, "/sewers/scratch");
    // Where its outputs go and its inputs are, for this run.
    assert.deepEqual(c.outputs, [
      { key: "marts/revenue", partition: "2026-09-24", location: "s3://marts/revenue/2026-09-24/" },
    ]);
    assert.deepEqual(c.inputs, [
      { key: "lake/orders", partition: "2026-09-24", location: "s3://lake/orders/2026-09-24/" },
      { key: "ref/countries", partition: null, location: null },
    ]);
    assert.equal(c.output("marts/revenue").location, "s3://marts/revenue/2026-09-24/");
    assert.throws(() => c.output("marts/nope"), /marts\/nope/);
  } finally {
    delete process.env.SEWERS_CONTEXT;
  }
});

test("a path can be given", () => {
  assert.equal(context(example).taskId, "load");
});

test("an unpartitioned run has no partition", () => {
  const raw = JSON.parse(readFileSync(example, "utf8"));
  raw.partition = null;
  const path = join(mkdtempSync(join(tmpdir(), "sewers-")), "context.json");
  writeFileSync(path, JSON.stringify(raw));
  assert.equal(context(path).partition, null);
});

test("outside a task it says so", () => {
  delete process.env.SEWERS_CONTEXT;
  assert.throws(() => context(), /SEWERS_CONTEXT/);
});
