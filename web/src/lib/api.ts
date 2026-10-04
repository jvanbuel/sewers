import createClient from "openapi-fetch";
import type { components, paths } from "./api/schema";

type S = components["schemas"];
export type Run = S["Run"];
export type RunState = S["RunState"];
export type TaskState = S["TaskState"];
export type DagSummary = S["DagSummary"];
export type DagDetail = S["DagDetail"];
export type DagVersion = S["DagVersion"];
export type DagDefinition = S["DagDefinition"];
export type PushedDag = S["PushedDag"];
export type DagDiff = S["DagDiff"];
export type Graph = S["Graph"];
export type IssuedToken = S["IssuedToken"];
export type Grid = S["Grid"];
export type RunList = S["RunList"];
export type TaskRun = S["TaskRun"];
export type ChangeEvent = S["ChangeEvent"];
export type Asset = S["Asset"];
export type AssetDetail = S["AssetDetail"];
export type Backfill = S["Backfill"];
export type SsoProvider = S["SsoProvider"];
export type Purged = S["Purged"];
export type BackfillDetail = S["BackfillDetail"];
export type Materialization = S["Materialization"];
export type PartitionStatus = S["PartitionStatus"];
export type Me = S["Me"];
export type PoolInfo = S["PoolInfo"];
export type PoolSettings = S["PoolSettings"];
export type BreakerConfig = S["BreakerConfig"];
export type FailureKind = S["FailureKind"];

export interface BackfillRequest {
  from?: string;
  to?: string;
  missingOnly?: boolean;
  /** Params of every run; the others get their defaults. */
  params?: Record<string, string>;
}

/** `params` if it has any, for request bodies. */
const someParams = (params?: Record<string, string>) =>
  params && Object.keys(params).length ? { params } : {};

/** A failed request, with the server's problem `detail` as its message. */
export class ApiError extends Error {
  constructor(
    public status: number,
    message: string,
  ) {
    super(message);
  }
}

export interface ApiOptions {
  fetch?: typeof globalThis.fetch;
  /** Empty (the default) means the page's own origin. */
  baseUrl?: string;
  /** Called when a request is refused for lack of a session. */
  onUnauthorized?: () => void;
}

export interface RunFilter {
  dag?: string;
  states?: RunState[];
  partition?: string;
  /** Runs with a task whose last failure was of this kind. */
  failure?: FailureKind;
  cursor?: string;
  limit?: number;
}

/** A piece of an attempt's log. */
export interface LogPiece {
  text: string;
  /** Offset to continue from. */
  next: number;
  /** The attempt has ended and nothing follows `next`. */
  complete: boolean;
}

export type Api = ReturnType<typeof createApi>;

export function createApi(opts: ApiOptions = {}) {
  const client = createClient<paths>({
    baseUrl: opts.baseUrl ?? "",
    fetch: opts.fetch,
    credentials: "same-origin",
  });

  /** Unwraps an openapi-fetch result, turning problems into ApiErrors. */
  async function ok<T>(
    call: Promise<{ data?: T; error?: unknown; response: Response }>,
    { loggingIn = false } = {},
  ): Promise<T> {
    const { data, error, response } = await call;
    if (response.ok) return data as T;
    if (response.status === 401 && !loggingIn) opts.onUnauthorized?.();
    const detail =
      (error as { detail?: string } | undefined)?.detail ??
      response.statusText ??
      "request failed";
    throw new ApiError(response.status, detail);
  }

  return {
    me: () => ok(client.GET("/api/v1/me")),
    /** Where people can sign in (none without single sign-on). */
    ssoProviders: async () =>
      (await ok(client.GET("/api/v1/auth/sso"))).providers,
    dags: async ({ archived = false } = {}) =>
      (
        await ok(
          client.GET("/api/v1/dags", {
            params: { query: archived ? { archived } : {} },
          }),
        )
      ).dags,
    dag: (dag: string) =>
      ok(client.GET("/api/v1/dags/{dag}", { params: { path: { dag } } })),
    graph: (dag: string) =>
      ok(client.GET("/api/v1/dags/{dag}/graph", { params: { path: { dag } } })),
    grid: (dag: string, limit = 25) =>
      ok(
        client.GET("/api/v1/dags/{dag}/grid", {
          params: { path: { dag }, query: { limit } },
        }),
      ),
    runs: (f: RunFilter = {}) =>
      ok(
        client.GET("/api/v1/runs", {
          params: {
            query: {
              dag: f.dag,
              state: f.states?.join(","),
              partition: f.partition,
              failure: f.failure,
              cursor: f.cursor,
              limit: f.limit,
            },
          },
        }),
      ),
    run: (run: string) =>
      ok(client.GET("/api/v1/runs/{run}", { params: { path: { run } } })),
    tasks: async (run: string) =>
      (
        await ok(
          client.GET("/api/v1/runs/{run}/tasks", { params: { path: { run } } }),
        )
      ).tasks,
    tokens: async (run: string, task: string) =>
      (
        await ok(
          client.GET("/api/v1/runs/{run}/tokens", {
            params: { path: { run }, query: { task } },
          }),
        )
      ).tokens,
    async log(
      run: string,
      task: string,
      attempt: number,
      offset = 0,
    ): Promise<LogPiece> {
      const { response } = await client.GET(
        "/api/v1/runs/{run}/tasks/{task}/attempts/{try}/log",
        {
          params: { path: { run, task, try: attempt }, query: { offset } },
          parseAs: "stream",
        },
      );
      if (!response.ok) {
        await ok(
          Promise.resolve({
            response,
            error: await response.json().catch(() => ({})),
          }),
        );
      }
      return {
        text: await response.text(),
        next: Number(response.headers.get("x-log-next-offset") ?? offset),
        complete: response.headers.get("x-log-complete") === "true",
      };
    },
    setPaused: (dag: string, paused: boolean) =>
      ok(
        client.PATCH("/api/v1/dags/{dag}", {
          params: { path: { dag } },
          body: { paused },
        }),
      ),
    /** A DAG's definitions, newest (the current one) first. */
    /** A DAG's backfills, newest first. */
    backfills: async (dag: string, limit = 20) =>
      (
        await ok(
          client.GET("/api/v1/dags/{dag}/backfills", {
            params: { path: { dag }, query: { limit } },
          }),
        )
      ).backfills,
    getBackfill: (id: string) =>
      ok(client.GET("/api/v1/backfills/{id}", { params: { path: { id } } })),
    /** Cancels the backfill's unfinished runs; returns their ids. */
    cancelBackfill: async (id: string) =>
      (
        await ok(
          client.POST("/api/v1/backfills/{id}/cancel", {
            params: { path: { id } },
          }),
        )
      ).cancelled,
    versions: async (dag: string, limit = 50) =>
      (
        await ok(
          client.GET("/api/v1/dags/{dag}/versions", {
            params: { path: { dag }, query: { limit } },
          }),
        )
      ).versions,
    version: (dag: string, hash: string) =>
      ok(
        client.GET("/api/v1/dags/{dag}/versions/{hash}", {
          params: { path: { dag, hash } },
        }),
      ),
    /** What version `hash` changed, from `against` (default: the one before). */
    diff: (dag: string, hash: string, against?: string) =>
      ok(
        client.GET("/api/v1/dags/{dag}/versions/{hash}/diff", {
          params: { path: { dag, hash }, query: against ? { against } : {} },
        }),
      ),
    /** Makes an earlier definition of `dag` current again. */
    activate: (dag: string, hash: string) =>
      ok(
        client.POST("/api/v1/dags/{dag}/versions/{hash}/activate", {
          params: { path: { dag, hash } },
        }),
      ),
    /** Takes a DAG out of service; its runs and versions are kept. */
    archive: (dag: string) =>
      ok(client.DELETE("/api/v1/dags/{dag}", { params: { path: { dag } } })),
    /** Deletes an archived DAG and its history for good (admins). */
    purge: (dag: string) =>
      ok(
        client.POST("/api/v1/dags/{dag}/purge", { params: { path: { dag } } }),
      ),
    restore: (dag: string) =>
      ok(
        client.PATCH("/api/v1/dags/{dag}", {
          params: { path: { dag } },
          body: { archived: false },
        }),
      ),
    /** Queues a run (of `partition`, for partitioned DAGs) with `params`. */
    trigger: (dag: string, partition?: string, params?: Record<string, string>) =>
      ok(
        client.POST("/api/v1/dags/{dag}/runs", {
          params: { path: { dag } },
          body: { ...(partition ? { partition } : {}), ...someParams(params) },
        }),
      ),
    backfill: (dag: string, b: BackfillRequest) =>
      ok(
        client.POST("/api/v1/dags/{dag}/backfills", {
          params: { path: { dag } },
          body: {
            from: b.from,
            to: b.to,
            missing_only: b.missingOnly ?? false,
            ...someParams(b.params),
          },
        }),
      ),
    cancel: (run: string) =>
      ok(
        client.POST("/api/v1/runs/{run}/cancel", { params: { path: { run } } }),
      ),
    clear: (run: string, task: string, downstream: boolean) =>
      ok(
        client.POST("/api/v1/runs/{run}/tasks/{task}/clear", {
          params: { path: { run, task } },
          body: { downstream },
        }),
      ),
    mark: (run: string, task: string, state: TaskState) =>
      ok(
        client.POST("/api/v1/runs/{run}/tasks/{task}/mark", {
          params: { path: { run, task } },
          body: { state },
        }),
      ),
    pools: async () => (await ok(client.GET("/api/v1/pools"))).pools,
    /** Creates or changes a pool; leaving out `breaker` removes its breaker. */
    setPool: (name: string, settings: PoolSettings) =>
      ok(
        client.PUT("/api/v1/pools/{name}", {
          params: { path: { name } },
          body: settings,
        }),
      ),
    async deletePool(name: string): Promise<void> {
      await ok(
        client.DELETE("/api/v1/pools/{name}", { params: { path: { name } } }),
      );
    },
    assets: async () => (await ok(client.GET("/api/v1/assets"))).assets,
    asset: (key: string) =>
      ok(client.GET("/api/v1/assets/{key}", { params: { path: { key } } })),
    assetPartitions: (
      key: string,
      range: { from?: string; to?: string } = {},
    ) =>
      ok(
        client.GET("/api/v1/assets/{key}/partitions", {
          params: { path: { key }, query: range },
        }),
      ),
    materializations: (
      key: string,
      page: { cursor?: string; limit?: number } = {},
    ) =>
      ok(
        client.GET("/api/v1/assets/{key}/materializations", {
          params: { path: { key }, query: page },
        }),
      ),
    login: (token: string) =>
      ok(client.POST("/api/v1/auth/session", { body: { token } }), {
        loggingIn: true,
      }),
    logout: () => ok(client.DELETE("/api/v1/auth/session")),
  };
}
