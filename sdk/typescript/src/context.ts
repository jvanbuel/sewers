/**
 * What sewers says about the attempt a task is running as.
 *
 * ```ts
 * import { context } from "@sewers/sdk";
 *
 * const c = context();
 * const day = c.partition?.key ?? c.logicalTime.toISOString().slice(0, 10);
 * const scratch = c.scratchDir; // also $TMPDIR; removed when the attempt ends
 * ```
 *
 * Every runner gives a task the file `$SEWERS_CONTEXT` names: the same
 * facts as the `SEWERS_*` variables, typed.
 */

// Node's, declared here so the SDK needs no @types/node.
declare const process: {
  env: Record<string, string | undefined>;
  getBuiltinModule(id: "node:fs"): { readFileSync(path: string, encoding: "utf8"): string };
};

/** The run's partition: its key, and for time partitions its window `[start, end)`. */
export type Partition = { key: string; start?: Date; end?: Date };

/** One attempt of one task. */
export type Context = {
  runId: string;
  taskId: string;
  /** Increases with every attempt of the task, whichever scheduler starts it. */
  tryNumber: number;
  /** Names this attempt (`sewers-` and 16 hex digits). */
  attemptId: string;
  /** The point in time the run is for; the same for every attempt of it. */
  logicalTime: Date;
  /** Where the attempt's own directory is (also `$TMPDIR`). */
  scratchDir: string;
  partition: Partition | null;
  params: Record<string, string>;
};

/**
 * Reads the attempt's context: from `path`, or the file `$SEWERS_CONTEXT`
 * names (set when sewers runs the task).
 */
export function context(path?: string): Context {
  const file = path ?? process.env.SEWERS_CONTEXT;
  if (!file) {
    throw new Error("SEWERS_CONTEXT is not set: context() is for tasks sewers runs");
  }
  const raw = JSON.parse(process.getBuiltinModule("node:fs").readFileSync(file, "utf8"));
  const p = raw.partition;
  const partition: Partition | null =
    p == null
      ? null
      : {
          key: p.key,
          ...(p.start !== undefined && { start: time(p.start) }),
          ...(p.end !== undefined && { end: time(p.end) }),
        };
  return {
    runId: raw.run_id,
    taskId: raw.task_id,
    tryNumber: Number(raw.try_number),
    attemptId: raw.attempt_id,
    logicalTime: time(raw.logical_time),
    scratchDir: raw.scratch_dir,
    partition,
    params: { ...(raw.params ?? {}) },
  };
}

/** RFC 3339, as sewers writes it: UTC, with up to nine fractional digits
 *  (a Date holds three). */
function time(text: string): Date {
  return new Date(text.replace(/(\.\d{3})\d+/, "$1"));
}
