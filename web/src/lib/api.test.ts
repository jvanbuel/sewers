import { describe, expect, it, vi } from "vitest";
import { ApiError, createApi } from "./api";

type Call = { url: string; method: string; body: string | null };

/** A fetch that records calls and answers from `routes`. */
function fakeFetch(routes: Record<string, () => Response>) {
  const calls: Call[] = [];
  const fetch = vi.fn(
    async (input: Request | string | URL, init?: RequestInit) => {
      const req =
        input instanceof Request ? input : new Request(String(input), init);
      const url = new URL(req.url);
      calls.push({
        url: url.pathname + url.search,
        method: req.method,
        body: req.method === "GET" ? null : await req.text(),
      });
      const route = routes[`${req.method} ${url.pathname}`];
      return route ? route() : problem(404, "no such endpoint");
    },
  );
  return { fetch: fetch as unknown as typeof globalThis.fetch, calls };
}

const json = (body: unknown, status = 200) =>
  new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json" },
  });

const problem = (status: number, detail: string) =>
  new Response(
    JSON.stringify({ type: "about:blank", title: "x", status, detail }),
    {
      status,
      headers: { "content-type": "application/problem+json" },
    },
  );

const BASE = "http://sewers.test";

describe("api", () => {
  it("lists DAGs", async () => {
    const { fetch } = fakeFetch({
      "GET /api/v1/dags": () => json({ dags: [{ name: "etl" }] }),
    });
    const api = createApi({ fetch, baseUrl: BASE });
    expect((await api.dags()).map((d) => d.name)).toEqual(["etl"]);
  });

  it("passes run filters as query parameters", async () => {
    const { fetch, calls } = fakeFetch({
      "GET /api/v1/runs": () => json({ runs: [], next: null }),
    });
    const api = createApi({ fetch, baseUrl: BASE });
    await api.runs({
      dag: "etl",
      states: ["running", "failed"],
      failure: "user",
      cursor: "abc",
      limit: 10,
    });
    const url = new URL(BASE + calls[0].url);
    expect(url.searchParams.get("dag")).toBe("etl");
    expect(url.searchParams.get("state")).toBe("running,failed");
    expect(url.searchParams.get("failure")).toBe("user");
    expect(url.searchParams.get("cursor")).toBe("abc");
    expect(url.searchParams.get("limit")).toBe("10");
  });

  it("escapes ids in paths", async () => {
    const { fetch, calls } = fakeFetch({
      "GET /api/v1/runs/a%2Fb": () => json({ run_id: "a/b" }),
    });
    await createApi({ fetch, baseUrl: BASE }).run("a/b");
    expect(calls[0].url).toBe("/api/v1/runs/a%2Fb");
  });

  it("turns problems into ApiErrors", async () => {
    const { fetch } = fakeFetch({
      "GET /api/v1/dags/x": () => problem(404, "DAG `x` is not registered"),
    });
    const err = await createApi({ fetch, baseUrl: BASE })
      .dag("x")
      .catch((e) => e);
    expect(err).toBeInstanceOf(ApiError);
    expect(err.status).toBe(404);
    expect(err.message).toBe("DAG `x` is not registered");
  });

  it("reports being logged out", async () => {
    const onUnauthorized = vi.fn();
    const { fetch } = fakeFetch({
      "GET /api/v1/dags": () => problem(401, "log in"),
    });
    await createApi({ fetch, baseUrl: BASE, onUnauthorized })
      .dags()
      .catch(() => {});
    expect(onUnauthorized).toHaveBeenCalledOnce();
  });

  it("logs in with the token and out again", async () => {
    const onUnauthorized = vi.fn();
    const { fetch, calls } = fakeFetch({
      "POST /api/v1/auth/session": () => new Response(null, { status: 204 }),
      "DELETE /api/v1/auth/session": () => json({ redirect: null }),
    });
    const api = createApi({ fetch, baseUrl: BASE, onUnauthorized });
    await api.login("s3cret");
    expect(calls[0]).toMatchObject({ method: "POST" });
    expect(JSON.parse(calls[0].body!)).toEqual({ token: "s3cret" });
    expect(await api.logout()).toEqual({ redirect: null });
    expect(calls[1].method).toBe("DELETE");
  });

  it("says who is logged in", async () => {
    const me = { user: "alice", admin: false, roles: ["viewer"] };
    const { fetch, calls } = fakeFetch({
      "GET /api/v1/me": () => json(me),
    });
    expect(await createApi({ fetch, baseUrl: BASE }).me()).toEqual(me);
    expect(calls[0].url).toBe("/api/v1/me");
  });

  it("reads and manages pools", async () => {
    const warehouse = { name: "warehouse", slots: 4, running: 1, waiting: 2 };
    const { fetch, calls } = fakeFetch({
      "GET /api/v1/pools": () => json({ pools: [warehouse] }),
      "PUT /api/v1/pools/warehouse": () => json({ ...warehouse, slots: 6 }),
      "DELETE /api/v1/pools/warehouse": () =>
        new Response(null, { status: 204 }),
    });
    const api = createApi({ fetch, baseUrl: BASE });
    expect(await api.pools()).toEqual([warehouse]);
    const breaker = {
      failures: 5,
      window_secs: 600,
      cooldown_secs: 30,
      probe_timeout_secs: 60,
    };
    expect(
      (
        await api.setPool("warehouse", {
          slots: 6,
          description: "the DW",
          breaker,
        })
      ).slots,
    ).toBe(6);
    expect(JSON.parse(calls[1].body!)).toEqual({
      slots: 6,
      description: "the DW",
      breaker,
    });
    await api.deletePool("warehouse");
    expect(calls[2].method).toBe("DELETE");
  });

  it("a wrong token is an error, not a logout", async () => {
    const onUnauthorized = vi.fn();
    const { fetch } = fakeFetch({
      "POST /api/v1/auth/session": () => problem(401, "wrong token"),
    });
    const err = await createApi({ fetch, baseUrl: BASE, onUnauthorized })
      .login("nope")
      .catch((e) => e);
    expect(err.status).toBe(401);
    expect(onUnauthorized).not.toHaveBeenCalled();
  });

  it("reads a piece of a log with where to continue", async () => {
    const { fetch, calls } = fakeFetch({
      "GET /api/v1/runs/r1/tasks/t/attempts/2/log": () =>
        new Response("hello\n", {
          headers: { "x-log-next-offset": "16", "x-log-complete": "true" },
        }),
    });
    const piece = await createApi({ fetch, baseUrl: BASE }).log(
      "r1",
      "t",
      2,
      10,
    );
    expect(piece).toEqual({ text: "hello\n", next: 16, complete: true });
    expect(new URL(BASE + calls[0].url).searchParams.get("offset")).toBe("10");
  });

  describe("actions", () => {
    const api = (routes: Record<string, () => Response>) => {
      const f = fakeFetch(routes);
      return {
        api: createApi({ fetch: f.fetch, baseUrl: BASE }),
        calls: f.calls,
      };
    };

    it("pauses and unpauses", async () => {
      const { api: a, calls } = api({
        "PATCH /api/v1/dags/etl": () => json({ paused: true }),
      });
      expect((await a.setPaused("etl", true)).paused).toBe(true);
      expect(calls[0]).toMatchObject({
        method: "PATCH",
        body: '{"paused":true}',
      });
    });

    it("compares a version with another", async () => {
      const { api: a, calls } = api({
        "GET /api/v1/dags/etl/versions/h2/diff": () =>
          json({ from: "h1", to: "h2", fields: [], tasks_added: ["b"], tasks_removed: [], tasks_changed: [] }),
      });
      expect((await a.diff("etl", "h2", "h1")).tasks_added).toEqual(["b"]);
      expect(new URL(BASE + calls[0].url).searchParams.get("against")).toBe("h1");
      await a.diff("etl", "h2");
      expect(new URL(BASE + calls[1].url).searchParams.get("against")).toBeNull();
    });

    it("archives and restores DAGs, and lists archived ones on request", async () => {
      const { api: a, calls } = api({
        "DELETE /api/v1/dags/etl": () => json({ archived: true }),
        "PATCH /api/v1/dags/etl": () => json({ archived: false }),
        "GET /api/v1/dags": () => json({ dags: [] }),
      });
      expect((await a.archive("etl")).archived).toBe(true);
      expect((await a.restore("etl")).archived).toBe(false);
      expect(JSON.parse(calls[1].body!)).toEqual({ archived: false });
      await a.dags({ archived: true });
      expect(new URL(BASE + calls[2].url).searchParams.get("archived")).toBe("true");
      await a.dags();
      expect(new URL(BASE + calls[3].url).searchParams.get("archived")).toBeNull();
    });

    it("lists versions, reads one and makes one current", async () => {
      const { api: a, calls } = api({
        "GET /api/v1/dags/etl/versions": () =>
          json({ versions: [{ dag_hash: "h2", current: true }] }),
        "GET /api/v1/dags/etl/versions/h1": () =>
          json({ dag_hash: "h1", definition: { name: "etl" } }),
        "POST /api/v1/dags/etl/versions/h1/activate": () =>
          json({ changed: true, dag: { dag_hash: "h1" } }),
      });
      expect((await a.versions("etl"))[0].dag_hash).toBe("h2");
      expect((await a.version("etl", "h1")).definition).toEqual({ name: "etl" });
      expect((await a.activate("etl", "h1")).dag.dag_hash).toBe("h1");
      expect(calls[2].method).toBe("POST");
    });

    it("triggers runs, with a partition when given", async () => {
      const { api: a, calls } = api({
        "POST /api/v1/dags/orders/runs": () =>
          json({ run_id: "r1", state: "queued" }, 202),
      });
      expect((await a.trigger("orders", "2026-09-23")).run_id).toBe("r1");
      expect(JSON.parse(calls[0].body!)).toEqual({ partition: "2026-09-23" });
      await a.trigger("orders");
      expect(JSON.parse(calls[1].body!)).toEqual({});
      await a.trigger("orders", undefined, { mode: "full" });
      expect(JSON.parse(calls[2].body!)).toEqual({ params: { mode: "full" } });
      await a.trigger("orders", undefined, {});
      expect(JSON.parse(calls[3].body!)).toEqual({});
    });

    it("backfills", async () => {
      const { api: a, calls } = api({
        "POST /api/v1/dags/orders/backfills": () =>
          json({ id: "b1", queued: ["r1"], skipped: [] }, 202),
      });
      const b = await a.backfill("orders", {
        from: "2026-09-01",
        to: "2026-09-02",
        missingOnly: true,
        params: { mode: "full" },
      });
      expect(b.queued).toEqual(["r1"]);
      expect(JSON.parse(calls[0].body!)).toEqual({
        from: "2026-09-01",
        to: "2026-09-02",
        missing_only: true,
        params: { mode: "full" },
      });
    });

    it("lists single sign-on providers", async () => {
      const { api: a } = api({
        "GET /api/v1/auth/sso": () =>
          json({ providers: [{ id: "kc", name: "Keycloak", login: "/x" }] }),
      });
      expect((await a.ssoProviders()).map((p) => p.name)).toEqual([
        "Keycloak",
      ]);
    });

    it("purges archived DAGs", async () => {
      const { api: a, calls } = api({
        "POST /api/v1/dags/etl/purge": () => json({ dag: "etl", runs: 2 }),
      });
      expect((await a.purge("etl")).runs).toBe(2);
      expect(calls[0].method).toBe("POST");
    });

    it("reads and cancels backfills", async () => {
      const { api: a, calls } = api({
        "GET /api/v1/dags/orders/backfills": () =>
          json({ backfills: [{ id: "b1" }] }),
        "GET /api/v1/backfills/b1": () =>
          json({ backfill: { id: "b1" }, runs: [] }),
        "POST /api/v1/backfills/b1/cancel": () =>
          json({ cancelled: ["r1"] }, 202),
      });
      expect((await a.backfills("orders")).map((b) => b.id)).toEqual(["b1"]);
      expect(calls[0].url).toContain("limit=20");
      expect((await a.getBackfill("b1")).backfill.id).toBe("b1");
      expect(await a.cancelBackfill("b1")).toEqual(["r1"]);
    });

    it("cancels, clears and marks", async () => {
      const { api: a, calls } = api({
        "POST /api/v1/runs/r1/cancel": () => json({ id: 1, run_id: "r1" }, 202),
        "POST /api/v1/runs/r1/tasks/t/clear": () =>
          json({ run_id: "r1", state: "queued" }),
        "POST /api/v1/runs/r1/tasks/t/mark": () =>
          json({ run_id: "r1", state: "success" }),
      });
      await a.cancel("r1");
      await a.clear("r1", "t", true);
      await a.mark("r1", "t", "success");
      expect(calls.map((c) => [c.url, c.body])).toEqual([
        ["/api/v1/runs/r1/cancel", ""],
        ["/api/v1/runs/r1/tasks/t/clear", '{"downstream":true}'],
        ["/api/v1/runs/r1/tasks/t/mark", '{"state":"success"}'],
      ]);
    });

    it("surfaces refusals as errors", async () => {
      const { api: a } = api({
        "POST /api/v1/runs/r1/cancel": () =>
          problem(409, "run `r1` has finished"),
      });
      await expect(a.cancel("r1")).rejects.toEqual(
        new ApiError(409, "run `r1` has finished"),
      );
    });
  });

  describe("assets", () => {
    it("reads assets, escaping their keys", async () => {
      const { fetch, calls } = fakeFetch({
        "GET /api/v1/assets": () => json({ assets: [{ key: "lake/orders" }] }),
        "GET /api/v1/assets/lake%2Forders": () => json({ key: "lake/orders" }),
        "GET /api/v1/assets/lake%2Forders/partitions": () =>
          json({ partitions: [] }),
        "GET /api/v1/assets/lake%2Forders/materializations": () =>
          json({ materializations: [], next: null }),
      });
      const a = createApi({ fetch, baseUrl: BASE });
      expect((await a.assets()).map((x) => x.key)).toEqual(["lake/orders"]);
      await a.asset("lake/orders");
      await a.assetPartitions("lake/orders", {
        from: "2026-09-01",
        to: "2026-09-02",
      });
      await a.materializations("lake/orders", { cursor: "7", limit: 20 });
      expect(calls.map((c) => c.url)).toEqual([
        "/api/v1/assets",
        "/api/v1/assets/lake%2Forders",
        "/api/v1/assets/lake%2Forders/partitions?from=2026-09-01&to=2026-09-02",
        "/api/v1/assets/lake%2Forders/materializations?cursor=7&limit=20",
      ]);
    });
  });
});
