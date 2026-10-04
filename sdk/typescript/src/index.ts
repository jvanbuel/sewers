/**
 * Write sewers DAGs in TypeScript.
 *
 * ```ts
 * import { dag, daily, k8s, process } from "@sewers/sdk";
 *
 * const etl = dag("etl", { schedule: "partitions", partitions: daily("2026-01-01") });
 * const extract = etl.task("extract", process({ command: ["python", "extract.py"] }));
 * etl.task("load", k8s({ image: "ghcr.io/acme/etl:1.4" }), {
 *   after: [extract],
 *   outputs: ["lake/orders"],
 *   timeout: "30m",
 * });
 *
 * export default etl;
 * ```
 *
 * `sewers validate etl.ts` (and `push`, `serve`) imports the module and
 * reads the DAG it exports. Properties are `camelCase`; `toJSON()` writes
 * them as DAG files spell them. The types, and a function per runner
 * (`process`, `k8s`, ...), are generated from the DAG schema
 * (`./types.ts`); this module only adds the builder.
 */

import type {
  AssetSchedule,
  CronPartitions,
  Dag,
  DagOptions,
  DailyPartitions,
  HourlyPartitions,
  Mapping,
  Run,
  SecretRef,
  StaticPartitions,
  Task,
  TaskOptions,
} from "./types.ts";
import { toWire } from "./types.ts";

export * from "./types.ts";
export { context, type AssetLocation, type Context, type Partition } from "./context.ts";

/** Starts a DAG named `name`; add tasks with {@link DagBuilder.task}. */
export function dag(name: string, options: DagOptions = {}): DagBuilder {
  return new DagBuilder(name, options);
}

/** A task's options, and the tasks it waits for. */
export type TaskBuilderOptions = TaskOptions & {
  /** Tasks (or their ids) this task waits for, next to `depends_on`. */
  after?: Array<TaskRef | string>;
};

/** A DAG in the form DAG files have (what sewers reads). */
export type WireDag = { name: string; tasks: Array<Record<string, unknown>> } & Record<string, unknown>;

/** A DAG being written. */
export class DagBuilder {
  readonly name: string;
  readonly #options: DagOptions;
  readonly #tasks: Task[] = [];

  /** How sewers finds the DAG a module exports (see `sewers_core::source`). */
  get [Symbol.for("sewers.dag")](): true {
    return true;
  }

  constructor(name: string, options: DagOptions = {}) {
    this.name = name;
    this.#options = options;
  }

  /**
   * Adds a task that runs `run` (`process(...)`, `k8s(...)`, ...) after
   * the tasks in `after` (and `dependsOn`).
   */
  task(id: string, run: Run, options: TaskBuilderOptions = {}): TaskRef {
    if (this.#tasks.some((t) => t.id === id)) {
      throw new Error(`DAG \`${this.name}\` has a task \`${id}\` twice`);
    }
    const { after = [], ...rest } = options;
    const task: Task = { id, run, ...rest };
    if (task.dependsOn) task.dependsOn = [...task.dependsOn];
    this.#tasks.push(task);
    return new TaskRef(this, task).after(...after);
  }

  /** The DAG as written here (a copy). */
  definition(): Dag {
    return structuredClone({ name: this.name, ...this.#options, tasks: this.#tasks });
  }

  /** The DAG as sewers reads it: DAG files' `snake_case` names. */
  toJSON(): WireDag {
    return toWire(this.definition(), "Dag") as WireDag;
  }

  /** Prints the DAG as JSON (to stdout), for sewers to read. */
  emit(write: (text: string) => void = stdout): void {
    write(JSON.stringify(this.toJSON()) + "\n");
  }
}

/** A task of a {@link DagBuilder}. */
export class TaskRef {
  readonly dag: DagBuilder;
  readonly #task: Task;

  constructor(dag: DagBuilder, task: Task) {
    this.dag = dag;
    this.#task = task;
  }

  get id(): string {
    return this.#task.id;
  }

  /** Makes this task wait for `upstream` (tasks or their ids). */
  after(...upstream: Array<TaskRef | string>): this {
    const deps = this.#task.dependsOn ?? [];
    for (const u of upstream) {
      if (u instanceof TaskRef && u.dag !== this.dag) {
        throw new Error(`\`${u.id}\` is a task of another DAG`);
      }
      const id = typeof u === "string" ? u : u.id;
      if (!deps.includes(id)) deps.push(id);
    }
    if (deps.length > 0) this.#task.dependsOn = deps;
    return this;
  }
}

/** One partition per UTC day from `start` (a date). */
export function daily(start: string): DailyPartitions {
  return { daily: { start } };
}

/** One partition per hour from `start` (on the hour). */
export function hourly(start: string): HourlyPartitions {
  return { hourly: { start } };
}

/** Partitions between consecutive times of a cron `schedule`. */
export function cronWindows(schedule: string, start: string): CronPartitions {
  return { cron: { schedule, start } };
}

/** A fixed list of partitions. */
export function staticKeys(...keys: string[]): StaticPartitions {
  return { static: keys };
}

/** A secret in Vault: `field` of the secret at `path` (as `vault read`
 *  takes it), read where the task runs with its own Vault login. */
export function vaultSecret(path: string, field: string): SecretRef {
  return { vault: `${path}#${field}` };
}

/** A key of a Kubernetes Secret in the pod's namespace, read by the kubelet. */
export function k8sSecret(secret: string, key: string): SecretRef {
  return { k8s: `${secret}/${key}` };
}

/** A schedule: a run when all of `assets` have new materializations. */
export function onAssets(assets: string[], mapping?: Mapping): AssetSchedule {
  return mapping === undefined ? { assets: [...assets] } : { assets: [...assets], mapping };
}

type Stdout = { process?: { stdout?: { write(text: string): unknown } } };

function stdout(text: string): void {
  const out = (globalThis as Stdout).process?.stdout;
  if (out) out.write(text);
  else console.log(text.replace(/\n$/, ""));
}
