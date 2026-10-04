import {
  fireEvent,
  render,
  screen,
  waitFor,
  within,
} from "@testing-library/svelte";
import { describe, expect, it, vi } from "vitest";
import {
  ApiError,
  type Backfill,
  type DagDetail,
  type DagSummary,
  type DagVersion,
  type Grid,
  type PoolInfo,
  type Run,
  type TaskRun,
} from "../api";
import BackfillList from "./BackfillList.svelte";
import DagList from "./DagList.svelte";
import TaskTile from "./TaskTile.svelte";
import GridView from "./GridView.svelte";
import LogView from "./LogView.svelte";
import Login from "./Login.svelte";
import TaskList from "./TaskList.svelte";
import AssetList from "./AssetList.svelte";
import Confirm from "./Confirm.svelte";
import DagActions from "./DagActions.svelte";
import DagVersions from "./DagVersions.svelte";
import PartitionStrip from "./PartitionStrip.svelte";
import RunActions from "./RunActions.svelte";
import TaskActions from "./TaskActions.svelte";
import DispatchedWith from "./DispatchedWith.svelte";
import IssuedTokens from "./IssuedTokens.svelte";
import TimeZoneToggle from "./TimeZoneToggle.svelte";
import PoolTable from "./PoolTable.svelte";
import StateBadge from "./StateBadge.svelte";
import Channel from "./Channel.svelte";
import { prefs } from "../prefs.svelte";

const run = (id: string, state: Run["state"]): Run => ({
  run_id: id,
  dag: "etl",
  dag_hash: "h",
  state,
  trigger: "schedule",
  params: {},
  logical_time: "2026-09-25T03:00:00Z",
  created_at: "2026-09-25T03:00:00Z",
  started_at: "2026-09-25T03:00:01Z",
  ended_at: state === "running" ? null : "2026-09-25T03:00:42Z",
});

describe("Login", () => {
  it("exchanges the token for a session", async () => {
    const login = vi.fn(async () => undefined);
    const onLogin = vi.fn();
    render(Login, { login, onLogin });
    await fireEvent.input(screen.getByLabelText(/token/i), {
      target: { value: "s3cret" },
    });
    await fireEvent.click(screen.getByRole("button", { name: /log in/i }));
    await waitFor(() => expect(onLogin).toHaveBeenCalled());
    expect(login).toHaveBeenCalledWith("s3cret");
  });

  it("offers single sign-on, returning to the page asked for", () => {
    render(Login, {
      login: vi.fn(),
      onLogin: vi.fn(),
      providers: [
        { id: "kc", name: "Keycloak", login: "/api/v1/auth/sso/kc/login" },
        { id: "gh", name: "GitHub", login: "/api/v1/auth/sso/gh/login" },
      ],
      next: "/dags/etl?tab=grid",
    });
    expect(
      screen.getByRole("link", { name: "Sign in with Keycloak" }),
    ).toHaveAttribute(
      "href",
      "/api/v1/auth/sso/kc/login?next=%2Fdags%2Fetl%3Ftab%3Dgrid",
    );
    expect(
      screen.getByRole("link", { name: "Sign in with GitHub" }),
    ).toBeInTheDocument();
    // Tokens (service accounts, the root token) still work.
    expect(screen.getByLabelText(/token/i)).toBeInTheDocument();
  });

  it("says why single sign-on failed", () => {
    render(Login, {
      login: vi.fn(),
      onLogin: vi.fn(),
      providers: [{ id: "kc", name: "Keycloak", login: "/x" }],
      error: "the domain evil.test may not sign in here",
    });
    expect(screen.getByRole("alert")).toHaveTextContent(
      "the domain evil.test may not sign in here",
    );
  });

  it("says when the token is wrong", async () => {
    const login = vi.fn(async () => {
      throw new ApiError(401, "wrong token");
    });
    const onLogin = vi.fn();
    render(Login, { login, onLogin });
    await fireEvent.input(screen.getByLabelText(/token/i), {
      target: { value: "nope" },
    });
    await fireEvent.click(screen.getByRole("button", { name: /log in/i }));
    expect(await screen.findByRole("alert")).toHaveTextContent("wrong token");
    expect(onLogin).not.toHaveBeenCalled();
  });
});

describe("DagList", () => {
  const dags: DagSummary[] = [
    {
      name: "etl",
      description: "Nightly load",
      schedule: "0 3 * * *",
      paused: false,
      archived: false,
      max_active_runs: 1,
      task_count: 4,
      registered_by: "s1",
      registered_at: "2026-09-25T00:00:00Z",
      last_seen_at: "2026-09-25T00:00:00Z",
      next_fire: "2026-09-26T03:00:00Z",
      latest_run: run("etl__1", "failed"),
    },
    {
      name: "adhoc",
      paused: true,
      archived: false,
      max_active_runs: 1,
      task_count: 1,
      registered_by: "s1",
      registered_at: "2026-09-25T00:00:00Z",
      last_seen_at: "2026-09-25T00:00:00Z",
    },
  ];

  it("links each DAG and shows its schedule and latest run", () => {
    render(DagList, { dags });
    expect(screen.getByRole("link", { name: "etl" })).toHaveAttribute(
      "href",
      "/dags/etl",
    );
    expect(screen.getByText("0 3 * * *")).toBeInTheDocument();
    expect(screen.getByText("Nightly load")).toBeInTheDocument();
    expect(screen.getByText("failed")).toBeInTheDocument();
    expect(screen.getByText("paused")).toBeInTheDocument();
  });

  it("names a schedule's time zone unless it is UTC", () => {
    render(DagList, {
      dags: [
        { ...dags[0], timezone: "UTC" },
        { ...dags[0], name: "local", schedule: "0 9 * * *", timezone: "Europe/Brussels" },
      ],
    });
    expect(screen.getByText("Europe/Brussels")).toBeInTheDocument();
    expect(screen.queryByText("UTC")).not.toBeInTheDocument();
  });

  it("says when there is nothing yet", () => {
    render(DagList, { dags: [] });
    expect(screen.getByText(/no dags/i)).toBeInTheDocument();
  });
});

describe("GridView", () => {
  const grid: Grid = {
    tasks: ["extract", "load"],
    runs: [
      {
        run: run("etl__2", "running"),
        tasks: {
          extract: { state: "success", try_number: 1 },
          load: { state: "running", try_number: 2 },
        },
      },
      {
        run: run("etl__1", "failed"),
        tasks: {
          extract: { state: "failed", try_number: 3 },
          load: { state: "upstream_failed", try_number: 0 },
        },
      },
    ],
  };

  it("labels runs by partition, or by time in the chosen zone", () => {
    prefs.tz = "utc";
    const partitioned: Grid = {
      tasks: ["load"],
      runs: [
        {
          run: {
            ...run("orders__2026-09-20", "success"),
            partition: "2026-09-20",
          },
          tasks: { load: { state: "success", try_number: 1 } },
        },
        {
          run: run("etl__1", "success"),
          tasks: { load: { state: "success", try_number: 1 } },
        },
      ],
    };
    render(GridView, { grid: partitioned });
    const headers = screen.getAllByRole("columnheader").slice(1);
    expect(headers[0]).toHaveTextContent("09-20");
    expect(headers[0].querySelector("a")).toHaveAttribute(
      "title",
      "orders__2026-09-20 (partition 2026-09-20)",
    );
    expect(headers[1]).toHaveTextContent("09-25 03:00");
  });

  it("shows tasks by run, each cell linking to its run", () => {
    render(GridView, { grid });
    const rows = screen.getAllByRole("row");
    expect(rows[1]).toHaveTextContent("extract");
    expect(rows[2]).toHaveTextContent("load");
    const cell = screen.getByTitle("load in etl__2: running (attempt 2)");
    expect(cell.closest("a")).toHaveAttribute("href", "/runs/etl__2?task=load");
    expect(
      screen.getByTitle("load in etl__1: upstream failed"),
    ).toBeInTheDocument();
  });

  it("marks each state with its own shape, not colour alone", () => {
    render(GridView, { grid });
    const mark = (title: string) =>
      screen.getByTitle(title).querySelector("[data-mark]")?.getAttribute("data-mark");
    // A success is a filled tile, its shade the message; every other state
    // is drawn on its tile.
    expect(mark("extract in etl__2: success")).toBeUndefined();
    expect(mark("extract in etl__1: failed (attempt 3)")).toBe("failed");
    expect(mark("load in etl__1: upstream failed")).toBe("upstream_failed");
    expect(mark("load in etl__2: running (attempt 2)")).toBe("running");
  });
});

describe("GridView durations", () => {
  const at = (s: number) => new Date(Date.UTC(2026, 8, 29, 12, 0, s)).toISOString();
  const took = (secs: number) => ({
    state: "success" as const,
    try_number: 1,
    started_at: at(0),
    ended_at: at(secs),
  });
  const grid: Grid = {
    tasks: ["load"],
    runs: [
      { run: run("etl__4", "running"), tasks: { load: { state: "running", try_number: 1, started_at: at(0) } } },
      { run: run("etl__3", "success"), tasks: { load: took(8) } },
      { run: run("etl__2", "success"), tasks: { load: took(4) } },
      { run: run("etl__1", "success"), tasks: { load: took(2) } },
    ],
  };

  it("shades each success by how long it took, against the task's other runs", () => {
    render(GridView, { grid });
    const depth = (title: string) => screen.getByTitle(title).getAttribute("data-depth");
    expect(depth("load in etl__1: success, took 2s")).toBe("0");
    expect(depth("load in etl__2: success, took 4s")).toBe("0.5");
    expect(depth("load in etl__3: success, took 8s")).toBe("1");
    expect(screen.getByTitle("load in etl__3: success, took 8s")).toHaveClass("deep");
  });

  it("makes a running task pulse", () => {
    render(GridView, { grid });
    expect(screen.getByTitle("load in etl__4: running")).toHaveClass("pulse");
    expect(screen.getByTitle("load in etl__1: success, took 2s")).not.toHaveClass("pulse");
  });

  it("says what the shades mean", () => {
    render(GridView, { grid });
    expect(screen.getByText(/quick/i)).toBeInTheDocument();
    expect(screen.getByText(/slow/i)).toBeInTheDocument();
  });
});

describe("StateBadge", () => {
  it("names the state and draws its mark", () => {
    const { container } = render(StateBadge, { state: "up_for_retry" });
    expect(container).toHaveTextContent("up for retry");
    expect(container.querySelector('[data-mark="up_for_retry"]')).not.toBeNull();
  });
});

describe("TaskTile", () => {
  it("shows a task's name, runner and state, and selects it", async () => {
    const onSelect = vi.fn();
    const { container } = render(TaskTile, {
      name: "load",
      runner: "wasm",
      state: "running",
      onSelect,
    });
    const tile = container.querySelector('[data-task="load"]')!;
    expect(tile).toHaveAttribute("data-state", "running");
    expect(tile).toHaveTextContent("load");
    expect(tile).toHaveTextContent("wasm");
    // Its state is drawn, not only coloured.
    expect(tile.querySelector('[data-mark="running"]')).not.toBeNull();
    const button = screen.getByRole("button", { name: "load: running" });
    await fireEvent.click(button);
    expect(onSelect).toHaveBeenCalledWith("load");
  });

  it("says when a task has not run", () => {
    render(TaskTile, { name: "a", runner: "process" });
    expect(screen.getByRole("button", { name: "a: not run" })).toBeInTheDocument();
  });
});

describe("TaskList", () => {
  const tasks: TaskRun[] = [
    {
      task_id: "extract",
      state: "failed",
      try_number: 2,
      started_at: "2026-09-25T03:00:00Z",
      ended_at: "2026-09-25T03:00:05Z",
      last_error: "exit status 69",
      failure: "external",
    },
    {
      task_id: "transform",
      state: "failed",
      try_number: 1,
      last_error: "exit status 1",
      failure: "unknown",
    },
    { task_id: "load", state: "upstream_failed", try_number: 0 },
  ];

  it("shows each task with its attempts and error", async () => {
    const onSelect = vi.fn();
    render(TaskList, { tasks, selected: null, onSelect });
    expect(screen.getByText("exit status 69")).toBeInTheDocument();
    expect(screen.getByText("5s")).toBeInTheDocument();
    // Known kinds of failure are labelled; an unknown one isn't.
    expect(screen.getByText("external error")).toBeInTheDocument();
    expect(screen.queryByText(/unknown/)).not.toBeInTheDocument();
    expect(screen.getByText("upstream failed")).toBeInTheDocument();
    await fireEvent.click(screen.getByRole("button", { name: "extract" }));
    expect(onSelect).toHaveBeenCalledWith("extract");
  });
});

describe("TaskList, retries", () => {
  it("says when a task waiting to retry will", () => {
    prefs.tz = "utc";
    render(TaskList, {
      tasks: [
        {
          task_id: "flaky",
          state: "up_for_retry",
          try_number: 1,
          last_error: "exit status 75",
          failure: "external",
          retry_at: "2026-09-26T10:01:30Z",
        },
      ],
      selected: null,
      onSelect: vi.fn(),
    });
    expect(
      screen.getByText(/retries at 2026-09-26 10:01:30 UTC/),
    ).toBeInTheDocument();
  });
});

describe("PoolTable", () => {
  const config = {
    failures: 5,
    window_secs: 600,
    cooldown_secs: 30,
    probe_timeout_secs: 3600,
  };
  const pools: PoolInfo[] = [
    {
      name: "warehouse",
      slots: 4,
      running: 4,
      waiting: 7,
      description: "the DW",
      breaker: {
        ...config,
        state: {
          state: "open",
          until: "2026-09-26T10:01:30Z",
          cooldown_secs: 60,
        },
      },
    },
    { name: "api", slots: 1, running: 0, waiting: 0 },
    {
      name: "gpu",
      slots: 2,
      running: 1,
      waiting: 3,
      breaker: {
        ...config,
        state: {
          state: "half_open",
          probe_run: "train__2026",
          probe_task: "fit",
          deadline: "2026-09-26T11:00:00Z",
          cooldown_secs: 30,
        },
      },
    },
  ];
  const actions = () => ({
    setPool: vi.fn(async (name: string, settings: { slots: number }) => ({
      name,
      slots: settings.slots,
      running: 0,
      waiting: 0,
    })),
    deletePool: vi.fn(async () => undefined),
  });

  it("shows how full each pool is", () => {
    render(PoolTable, { pools, admin: false, actions: actions() });
    const row = screen.getByRole("row", { name: /warehouse/ });
    expect(row).toHaveTextContent("4 / 4");
    expect(row).toHaveTextContent("7 waiting");
    expect(row).toHaveTextContent("the DW");
    // Only admins change pools.
    expect(screen.queryByRole("button")).not.toBeInTheDocument();
  });

  it("shows where each breaker is", () => {
    render(PoolTable, { pools, admin: false, actions: actions() });
    const warehouse = screen.getByRole("row", { name: /warehouse/ });
    expect(warehouse).toHaveTextContent("shut until 2026-09-26 10:01:30 UTC");
    expect(warehouse).toHaveTextContent("trips at 5 failures in 10m");
    const gpu = screen.getByRole("row", { name: /gpu/ });
    expect(gpu).toHaveTextContent("testing with fit of train__2026");
    expect(screen.getByRole("row", { name: /api/ })).toHaveTextContent(
      "no breaker",
    );
  });

  it("lets admins resize, create and delete pools", async () => {
    const a = actions();
    const onChange = vi.fn();
    render(PoolTable, { pools, admin: true, actions: a, onChange });
    await fireEvent.input(screen.getByLabelText("Slots of warehouse"), {
      target: { value: "10" },
    });
    await fireEvent.click(
      screen.getByRole("button", { name: "Save warehouse" }),
    );
    // Resizing keeps the pool's description and breaker.
    await waitFor(() =>
      expect(a.setPool).toHaveBeenCalledWith("warehouse", {
        slots: 10,
        description: "the DW",
        breaker: config,
      }),
    );

    await fireEvent.input(screen.getByLabelText("New pool"), {
      target: { value: "tmp" },
    });
    await fireEvent.input(screen.getByLabelText("Slots"), {
      target: { value: "2" },
    });
    await fireEvent.click(screen.getByRole("button", { name: "Create" }));
    await waitFor(() =>
      expect(a.setPool).toHaveBeenCalledWith("tmp", { slots: 2 }),
    );

    await confirm("Delete api");
    await waitFor(() => expect(a.deletePool).toHaveBeenCalledWith("api"));
    expect(onChange).toHaveBeenCalled();
  });
});

describe("LogView", () => {
  it("reads the log piece by piece until it is complete", async () => {
    const pieces = [
      { text: "one\n", next: 4, complete: false },
      { text: "", next: 4, complete: false },
      { text: "two\n", next: 8, complete: true },
    ];
    const read = vi.fn(async (_offset: number) => pieces.shift()!);
    render(LogView, { read, pollMs: 5 });
    await waitFor(() =>
      expect(screen.getByTestId("log")).toHaveTextContent("one two"),
    );
    expect(await screen.findByText(/end of log/i)).toBeInTheDocument();
    expect(read.mock.calls.map((c) => c[0])).toEqual([0, 4, 4]);
    // Complete: no more reads.
    await new Promise((r) => setTimeout(r, 30));
    expect(read).toHaveBeenCalledTimes(3);
  });

  it("shows why a log cannot be read", async () => {
    const read = vi.fn(async () => {
      throw new ApiError(501, "this API has no log store");
    });
    render(LogView, { read, pollMs: 5 });
    expect(await screen.findByRole("alert")).toHaveTextContent("no log store");
  });
});

describe("Confirm", () => {
  it("acts only once confirmed", async () => {
    const action = vi.fn(async () => "ok");
    const onDone = vi.fn();
    render(Confirm, {
      label: "Cancel run",
      prompt: "Cancel run r1?",
      action,
      onDone,
    });
    await fireEvent.click(screen.getByRole("button", { name: "Cancel run" }));
    expect(action).not.toHaveBeenCalled();
    expect(screen.getByText("Cancel run r1?")).toBeInTheDocument();
    // Backing out does nothing.
    await fireEvent.click(screen.getByRole("button", { name: /never mind/i }));
    expect(action).not.toHaveBeenCalled();
    await fireEvent.click(screen.getByRole("button", { name: "Cancel run" }));
    await fireEvent.click(screen.getByRole("button", { name: /^yes/i }));
    await waitFor(() => expect(onDone).toHaveBeenCalledWith("ok"));
    expect(screen.queryByText("Cancel run r1?")).not.toBeInTheDocument();
  });

  it("shows why an action was refused", async () => {
    const action = vi.fn(async () => {
      throw new ApiError(409, "run `r1` has finished");
    });
    render(Confirm, { label: "Cancel run", prompt: "Sure?", action });
    await fireEvent.click(screen.getByRole("button", { name: "Cancel run" }));
    await fireEvent.click(screen.getByRole("button", { name: /^yes/i }));
    expect(await screen.findByRole("alert")).toHaveTextContent(
      "run `r1` has finished",
    );
  });
});

const ALL = [
  "read",
  "materialize",
  "pause",
  "trigger",
  "backfill",
  "cancel",
  "clear",
  "mark",
  "push",
];

const detail = (over: Partial<DagDetail> = {}): DagDetail => ({
  name: "orders",
  description: null,
  schedule: null,
  paused: false,
  archived: false,
  max_active_runs: 1,
  max_active_tasks: 16,
  dag_hash: "h",
  next_fire: null,
  partitions: null,
  inputs: [],
  params: [],
  tasks: [],
  allowed: ALL,
  ...over,
});

/** Clicks `label`, then confirms. */
async function confirm(label: RegExp | string) {
  await fireEvent.click(screen.getByRole("button", { name: label }));
  await fireEvent.click(screen.getByRole("button", { name: /^yes/i }));
}

describe("DagActions", () => {
  const actions = () => ({
    setPaused: vi.fn(async () => detail({ paused: true })),
    archive: vi.fn(async () => detail({ archived: true })),
    restore: vi.fn(async () => detail({ archived: false })),
    purge: vi.fn(async () => ({
      dag: "orders",
      runs: 3,
      versions: 1,
      backfills: 0,
      materializations: 2,
      assets: ["lake/orders"],
    })),
    trigger: vi.fn(async () => run("r9", "queued")),
    backfill: vi.fn(async () =>
      backfillOf({
        queued: ["r1", "r2"],
        skipped: [
          { partition: "2026-09-02", reason: "materialized", run_id: null },
        ],
      }),
    ),
  });

  it("pauses and unpauses", async () => {
    const a = actions();
    const onChange = vi.fn();
    render(DagActions, { dag: detail(), actions: a, onChange });
    await confirm("Pause");
    await waitFor(() =>
      expect(a.setPaused).toHaveBeenCalledWith("orders", true),
    );
    expect(onChange).toHaveBeenCalled();
  });

  it("deletes an archived DAG for good, if the caller is an admin", async () => {
    const a = actions();
    const onPurged = vi.fn();
    const { unmount } = render(DagActions, {
      dag: detail({ archived: true, allowed: [...ALL, "purge"] }),
      actions: a,
      onPurged,
    });
    await confirm("Delete for good");
    await waitFor(() => expect(a.purge).toHaveBeenCalledWith("orders"));
    expect(onPurged).toHaveBeenCalled();
    unmount();
    // Not while it is in service, nor for others.
    const { unmount: u2 } = render(DagActions, {
      dag: detail({ allowed: [...ALL, "purge"] }),
      actions: a,
    });
    expect(screen.queryByRole("button", { name: "Delete for good" })).toBeNull();
    u2();
    render(DagActions, { dag: detail({ archived: true }), actions: a });
    expect(screen.queryByRole("button", { name: "Delete for good" })).toBeNull();
  });

  it("archives a DAG, and restores an archived one", async () => {
    const a = actions();
    const onChange = vi.fn();
    const { unmount } = render(DagActions, { dag: detail(), actions: a, onChange });
    await confirm("Archive");
    await waitFor(() => expect(a.archive).toHaveBeenCalledWith("orders"));
    expect(onChange).toHaveBeenCalled();
    unmount();
    render(DagActions, { dag: detail({ archived: true }), actions: a });
    // Nothing else to do to an archived DAG.
    expect(screen.queryByRole("button", { name: "Pause" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Trigger run" })).toBeNull();
    await confirm("Restore");
    await waitFor(() => expect(a.restore).toHaveBeenCalledWith("orders"));
  });

  it("archiving needs push", () => {
    render(DagActions, {
      dag: detail({ allowed: ["read", "pause", "trigger"] }),
      actions: actions(),
    });
    expect(screen.queryByRole("button", { name: "Archive" })).toBeNull();
  });

  it("offers only what the caller may do", () => {
    const { unmount } = render(DagActions, {
      dag: detail({ allowed: ["read"] }),
      actions: actions(),
    });
    expect(screen.queryByRole("button")).not.toBeInTheDocument();
    expect(
      screen.queryByRole("region", { name: "Actions" }),
    ).not.toBeInTheDocument();
    unmount();
    render(DagActions, {
      dag: detail({
        allowed: ["read", "trigger"],
        partitions: "daily from 2026-01-01",
      }),
      actions: actions(),
    });
    expect(
      screen.getByRole("button", { name: "Trigger run" }),
    ).toBeInTheDocument();
    expect(
      screen.queryByRole("button", { name: "Pause" }),
    ).not.toBeInTheDocument();
    expect(
      screen.queryByRole("group", { name: /backfill/i }),
    ).not.toBeInTheDocument();
  });

  it("offers to unpause a paused DAG", () => {
    render(DagActions, { dag: detail({ paused: true }), actions: actions() });
    expect(screen.getByRole("button", { name: "Unpause" })).toBeInTheDocument();
  });

  it("triggers unpartitioned runs directly", async () => {
    const a = actions();
    render(DagActions, { dag: detail(), actions: a });
    expect(screen.queryByLabelText(/partition/i)).not.toBeInTheDocument();
    await confirm("Trigger run");
    await waitFor(() =>
      expect(a.trigger).toHaveBeenCalledWith("orders", undefined, {}),
    );
    expect(await screen.findByText(/queued run r9/i)).toBeInTheDocument();
    expect(
      screen.queryByRole("group", { name: /backfill/i }),
    ).not.toBeInTheDocument();
  });

  it("asks for params, offering their defaults and allowed values", async () => {
    const a = actions();
    render(DagActions, {
      dag: detail({
        partitions: "daily from 2026-01-01",
        params: [
          { name: "days", default: "7", description: "How far back", allowed: [] },
          { name: "mode", default: "incremental", description: null, allowed: ["incremental", "full"] },
          { name: "table", default: null, description: null, allowed: [] },
        ],
      }),
      actions: a,
    });
    expect(screen.getByLabelText(/days/)).toHaveAttribute("placeholder", "7");
    expect(screen.getByText("How far back")).toBeInTheDocument();
    expect(screen.getByLabelText(/mode/)).toHaveValue("incremental");
    await fireEvent.input(screen.getByLabelText("Partition"), {
      target: { value: "2026-09-23" },
    });
    // `table` has no default: runs need a value.
    expect(screen.getByRole("button", { name: "Trigger run" })).toBeDisabled();
    expect(screen.getByRole("button", { name: "Backfill" })).toBeDisabled();
    await fireEvent.input(screen.getByLabelText(/table/), {
      target: { value: "orders" },
    });
    await fireEvent.change(screen.getByLabelText(/mode/), {
      target: { value: "full" },
    });
    await confirm("Trigger run");
    await waitFor(() =>
      expect(a.trigger).toHaveBeenCalledWith("orders", "2026-09-23", {
        mode: "full",
        table: "orders",
      }),
    );
    await confirm("Backfill");
    await waitFor(() =>
      expect(a.backfill).toHaveBeenCalledWith("orders", {
        from: undefined,
        to: undefined,
        missingOnly: false,
        params: { mode: "full", table: "orders" },
      }),
    );
  });

  it("asks partitioned DAGs for a partition, and backfills them", async () => {
    const a = actions();
    render(DagActions, {
      dag: detail({ partitions: "daily from 2026-01-01" }),
      actions: a,
    });
    const trigger = screen.getByRole("button", { name: "Trigger run" });
    expect(trigger).toBeDisabled();
    await fireEvent.input(screen.getByLabelText("Partition"), {
      target: { value: "2026-09-23" },
    });
    await confirm("Trigger run");
    await waitFor(() =>
      expect(a.trigger).toHaveBeenCalledWith("orders", "2026-09-23", {}),
    );

    const backfill = screen.getByRole("group", { name: /backfill/i });
    await fireEvent.input(within(backfill).getByLabelText("From"), {
      target: { value: "2026-09-01" },
    });
    await fireEvent.input(within(backfill).getByLabelText("To"), {
      target: { value: "2026-09-03" },
    });
    await fireEvent.click(within(backfill).getByLabelText(/only missing/i));
    await confirm("Backfill");
    await waitFor(() =>
      expect(a.backfill).toHaveBeenCalledWith("orders", {
        from: "2026-09-01",
        to: "2026-09-03",
        missingOnly: true,
        params: {},
      }),
    );
    expect(await screen.findByText(/queued 2 runs/i)).toHaveTextContent(
      "2026-09-02 (materialized)",
    );
    expect(screen.getByRole("link", { name: /follow it/i })).toHaveAttribute(
      "href",
      "/backfills/b1",
    );
  });
});

const backfillOf = (over: Partial<Backfill> = {}): Backfill => ({
  id: "b1",
  dag: "orders",
  from: "2026-09-01",
  to: "2026-09-03",
  missing_only: false,
  params: {},
  by: "alice",
  created_at: "2026-09-25T03:00:00Z",
  queued: ["r1", "r2", "r3"],
  skipped: [],
  progress: { queued: 1, running: 1, success: 1, failed: 0 },
  ...over,
});

describe("BackfillList", () => {
  it("links each backfill and shows how far it got", () => {
    render(BackfillList, {
      backfills: [
        backfillOf(),
        backfillOf({
          id: "b0",
          from: null,
          to: null,
          progress: { queued: 0, running: 0, success: 2, failed: 1 },
        }),
      ],
    });
    const rows = screen.getAllByRole("row").slice(1);
    expect(within(rows[0]).getByRole("link")).toHaveAttribute(
      "href",
      "/backfills/b1",
    );
    expect(rows[0]).toHaveTextContent("2026-09-01 – 2026-09-03");
    expect(rows[0]).toHaveTextContent("1/3 succeeded");
    expect(rows[0]).toHaveTextContent("alice");
    expect(rows[1]).toHaveTextContent("every partition");
    expect(rows[1]).toHaveTextContent("2/3 succeeded, 1 failed");
  });

  it("says when there are none", () => {
    render(BackfillList, { backfills: [] });
    expect(screen.getByText(/no backfills/i)).toBeInTheDocument();
  });
});

const taskRun = (id: string, state: TaskRun["state"]): TaskRun => ({
  task_id: id,
  state,
  try_number: 1,
  started_at: null,
  ended_at: null,
  last_error: null,
  log_path: null,
});

describe("RunActions", () => {
  it("cancels active runs only", async () => {
    const cancel = vi.fn(async () => ({ id: 1, run_id: "r1" }));
    const onChange = vi.fn();
    const { unmount } = render(RunActions, {
      run: run("r1", "running"),
      allowed: ALL,
      cancel,
      onChange,
    });
    await confirm("Cancel run");
    await waitFor(() => expect(cancel).toHaveBeenCalledWith("r1"));
    expect(onChange).toHaveBeenCalled();
    unmount();
    render(RunActions, { run: run("r2", "success"), allowed: ALL, cancel });
    expect(
      screen.queryByRole("button", { name: "Cancel run" }),
    ).not.toBeInTheDocument();
  });

  it("offers nothing to those who may not cancel", () => {
    render(RunActions, {
      run: run("r1", "running"),
      allowed: ["read", "trigger"],
      cancel: vi.fn(),
    });
    expect(screen.queryByRole("button")).not.toBeInTheDocument();
  });
});

describe("TaskActions", () => {
  const actions = () => ({
    clear: vi.fn(async () => run("r1", "queued")),
    mark: vi.fn(async () => run("r1", "success")),
  });

  it("clears and marks tasks of finished runs", async () => {
    const a = actions();
    render(TaskActions, {
      run: run("r1", "failed"),
      task: taskRun("b", "failed"),
      allowed: ALL,
      actions: a,
    });
    // It says which task the buttons act on.
    expect(screen.getByRole("group", { name: "Task b" })).toBeInTheDocument();
    await confirm("Clear with downstream");
    await waitFor(() => expect(a.clear).toHaveBeenCalledWith("r1", "b", true));
    await confirm("Clear");
    await waitFor(() => expect(a.clear).toHaveBeenCalledWith("r1", "b", false));
    await confirm("Mark success");
    await waitFor(() =>
      expect(a.mark).toHaveBeenCalledWith("r1", "b", "success"),
    );
  });

  it("acts on tasks of an active run through its scheduler", async () => {
    const a = actions();
    render(TaskActions, {
      run: run("r1", "running"),
      task: taskRun("b", "running"),
      allowed: ALL,
      actions: a,
    });
    await confirm("Clear");
    await waitFor(() => expect(a.clear).toHaveBeenCalledWith("r1", "b", false));
    expect(await screen.findByRole("status")).toHaveTextContent(/scheduler/i);
    await confirm("Mark success");
    await waitFor(() =>
      expect(a.mark).toHaveBeenCalledWith("r1", "b", "success"),
    );
    // It has started: too late to skip it.
    expect(screen.queryByRole("button", { name: "Skip" })).toBeNull();
  });

  it("skips a task that hasn't started, and has nothing to clear", async () => {
    const a = actions();
    render(TaskActions, {
      run: run("r1", "running"),
      task: taskRun("c", "pending"),
      allowed: ALL,
      actions: a,
    });
    expect(screen.queryByRole("button", { name: "Clear" })).toBeNull();
    await confirm("Skip");
    await waitFor(() =>
      expect(a.mark).toHaveBeenCalledWith("r1", "c", "skipped"),
    );
  });

  it("offers only what the caller may do", () => {
    const { unmount } = render(TaskActions, {
      run: run("r1", "failed"),
      task: taskRun("b", "failed"),
      allowed: ["read", "clear"],
      actions: actions(),
    });
    expect(screen.getByRole("button", { name: "Clear" })).toBeInTheDocument();
    expect(
      screen.queryByRole("button", { name: /mark/i }),
    ).not.toBeInTheDocument();
    unmount();
    const { container } = render(TaskActions, {
      run: run("r1", "running"),
      task: taskRun("b", "running"),
      allowed: ["read"],
      actions: actions(),
    });
    expect(container).toHaveTextContent(/^$/);
  });
});

describe("PartitionStrip", () => {
  it("shows each partition by status", () => {
    render(PartitionStrip, {
      partitions: [
        {
          key: "2026-09-01",
          status: "materialized",
          materialization: 1,
          changed: [],
        },
        {
          key: "2026-09-02",
          status: "missing",
          materialization: null,
          changed: [],
        },
        {
          key: "2026-09-03",
          status: "stale",
          materialization: 3,
          changed: ["lake/orders"],
        },
      ],
    });
    const cells = screen.getAllByRole("listitem");
    expect(cells.map((c) => c.getAttribute("aria-label"))).toEqual([
      "2026-09-01: materialized",
      "2026-09-02: missing",
      "2026-09-03: stale (lake/orders changed)",
    ]);
    expect(cells[2]).toHaveClass("stale");
    expect(
      screen.getByText("1 materialized, 1 stale, 1 missing"),
    ).toBeInTheDocument();
    // Which partitions the strip covers.
    expect(screen.getByText("2026-09-01 – 2026-09-03")).toBeInTheDocument();
  });

  it("links each partition when told where to", () => {
    render(PartitionStrip, {
      partitions: [
        {
          key: "2026-09-01",
          status: "materialized",
          materialization: 1,
          changed: [],
        },
      ],
      href: (key: string) => `/runs?partition=${key}`,
    });
    expect(
      screen.getByRole("link", { name: "2026-09-01: materialized" }),
    ).toHaveAttribute("href", "/runs?partition=2026-09-01");
  });
});

describe("TimeZoneToggle", () => {
  it("switches between UTC and local time, and remembers it", async () => {
    prefs.tz = "utc";
    render(TimeZoneToggle);
    const toggle = screen.getByRole("button", { name: /time zone/i });
    expect(toggle).toHaveTextContent("UTC");
    await fireEvent.click(toggle);
    expect(toggle).toHaveTextContent("Local");
    expect(prefs.tz).toBe("local");
    expect(localStorage.getItem("sewers.tz")).toBe("local");
    await fireEvent.click(toggle);
    expect(prefs.tz).toBe("utc");
  });
});

describe("AssetList", () => {
  it("links assets and their producers", () => {
    render(AssetList, {
      assets: [
        {
          key: "lake/fx",
          producer: null,
          partitions: "daily from 2026-01-01",
          description: "Rates",
        },
        {
          key: "lake/orders",
          producer: "orders",
          partitions: null,
          description: null,
        },
      ],
    });
    expect(screen.getByRole("link", { name: "lake/fx" })).toHaveAttribute(
      "href",
      "/assets/lake%2Ffx",
    );
    expect(screen.getByRole("link", { name: "orders" })).toHaveAttribute(
      "href",
      "/dags/orders",
    );
    expect(screen.getByText("external")).toBeInTheDocument();
  });
});

describe("DagVersions", () => {
  const version = (hash: string, over: Partial<DagVersion> = {}): DagVersion => ({
    dag_hash: hash,
    registered_at: "2026-09-25T03:00:00Z",
    registered_by: "alice",
    current: false,
    task_count: 2,
    schedule: null,
    ...over,
  });
  const api = () => ({
    versions: vi.fn(async () => [
      version("h2aaaaaaaaaaaaaaaa", { current: true, registered_by: "ci" }),
      version("h1bbbbbbbbbbbbbbbb", { task_count: 1 }),
    ]),
    version: vi.fn(async (_: string, hash: string) => ({
      dag_hash: hash,
      definition: { name: "orders", tasks: [] },
    })),
    activate: vi.fn(async () => ({
      changed: true,
      dag: detail({ dag_hash: "h1bbbbbbbbbbbbbbbb" }),
    })),
    diff: vi.fn(async (_: string, hash: string, against?: string) => ({
      from: against ?? null,
      to: hash,
      fields: [{ path: "schedule", old: "0 3 * * *", new: "0 4 * * *" }],
      tasks_added: ["check"],
      tasks_removed: [],
      tasks_changed: [
        {
          task_id: "load",
          fields: [
            { path: "run.image", old: "etl:1.3", new: "etl:1.4" },
            { path: "run.namespace", old: "data", new: null },
          ],
        },
      ],
    })),
  });

  it("lists versions, newest first, marking the current one", async () => {
    render(DagVersions, { dag: detail(), api: api() });
    await screen.findByText("h2aaaaaaaaaa");
    const rows = screen.getAllByRole("row");
    expect(rows).toHaveLength(3);
    expect(within(rows[1]).getByText("h2aaaaaaaaaa")).toBeTruthy();
    expect(within(rows[1]).getByText(/current/i)).toBeTruthy();
    expect(within(rows[1]).getByText("ci")).toBeTruthy();
    expect(
      within(rows[1]).queryByRole("button", { name: /make current/i }),
    ).toBeNull();
    expect(within(rows[2]).getByText("h1bbbbbbbbbb")).toBeTruthy();
  });

  it("shows a version's definition", async () => {
    const a = api();
    render(DagVersions, { dag: detail(), api: a });
    await screen.findByText("h1bbbbbbbbbb");
    const row = screen.getAllByRole("row")[2];
    await fireEvent.click(within(row).getByRole("button", { name: /view/i }));
    await screen.findByText(/"name": "orders"/);
    expect(a.version).toHaveBeenCalledWith("orders", "h1bbbbbbbbbbbbbbbb");
  });

  it("shows what a version changed from the one before it", async () => {
    const a = api();
    render(DagVersions, { dag: detail(), api: a });
    await screen.findByText("h2aaaaaaaaaa");
    const row = screen.getAllByRole("row")[1];
    await fireEvent.click(within(row).getByRole("button", { name: /changes/i }));
    const changes = await screen.findByRole("region", { name: /changes in h2aaaaaaaaaa/i });
    expect(a.diff).toHaveBeenCalledWith(
      "orders",
      "h2aaaaaaaaaaaaaaaa",
      "h1bbbbbbbbbbbbbbbb",
    );
    const text = changes.textContent!;
    expect(text).toContain("h1bbbbbbbbbb");
    expect(text).toContain("schedule");
    expect(text).toContain('"0 4 * * *"');
    expect(text).toContain("check");
    expect(text).toContain("run.image");
    expect(text).toContain('"etl:1.4"');
    expect(text).toContain("run.namespace");
  });

  it("makes an earlier version current", async () => {
    const a = api();
    const onChange = vi.fn();
    render(DagVersions, { dag: detail(), api: a, onChange });
    await screen.findByText("h1bbbbbbbbbb");
    await confirm(/make current/i);
    await waitFor(() =>
      expect(a.activate).toHaveBeenCalledWith("orders", "h1bbbbbbbbbbbbbbbb"),
    );
    expect(onChange).toHaveBeenCalled();
  });

  it("offers going back only to those who may push", async () => {
    render(DagVersions, { dag: detail({ allowed: ["read"] }), api: api() });
    await screen.findByText("h1bbbbbbbbbb");
    expect(screen.queryByRole("button", { name: /make current/i })).toBeNull();
  });
});

describe("Channel", () => {
  it("rises with the number of runs running, without moving", async () => {
    const { container, rerender } = render(Channel, { running: 0 });
    const water = () => container.querySelector("[data-level]")!;
    expect(water()).toHaveAttribute("data-level", "low");
    await rerender({ running: 3 });
    expect(water()).toHaveAttribute("data-level", "mid");
    await rerender({ running: 40 });
    expect(water()).toHaveAttribute("data-level", "high");
    // Scenery: not announced.
    expect(container.firstElementChild).toHaveAttribute("aria-hidden", "true");
  });
});

describe("DispatchedWith", () => {
  it("says where the attempt ran: its runner and settings, variables by name", () => {
    render(DispatchedWith, {
      tryNumber: 2,
      settings: {
        type: "k8s",
        image: "etl:1.4",
        namespace: "data",
        resources: { limits: { memory: "1Gi" } },
        env: { REGION: "<redacted>", API_KEY: "<redacted>" },
      },
    });
    const section = screen.getByRole("region", { name: "Where attempt 2 ran" });
    const value = (term: string) =>
      within(section).getByText(term, { selector: "dt" }).nextElementSibling?.textContent;
    expect(value("runner")).toBe("k8s");
    expect(value("namespace")).toBe("data");
    expect(value("image")).toBe("etl:1.4");
    expect(value("resources")).toBe('{"limits":{"memory":"1Gi"}}');
    expect(value("env")).toBe("REGION, API_KEY (values not recorded)");
  });

  it("says who the attempt was: its tokens' subject, issuer and roles", () => {
    render(DispatchedWith, {
      tryNumber: 1,
      settings: {
        type: "docker",
        image: "etl:1.4",
        identity: {
          issuer: "https://sewers.example.com",
          subject: "dag:etl:task:load",
          aws_role: "arn:aws:iam::1:role/sewers-etl",
          vault_role: "sewers-etl",
        },
      },
    });
    const section = screen.getByRole("region", { name: "Where attempt 1 ran" });
    const value = (term: string) =>
      within(section).getByText(term, { selector: "dt" }).nextElementSibling?.textContent;
    expect(value("identity")).toBe("dag:etl:task:load");
    expect(value("issuer")).toBe("https://sewers.example.com");
    expect(value("AWS role")).toBe("arn:aws:iam::1:role/sewers-etl");
    expect(value("Vault role")).toBe("sewers-etl");
    // The identity comes after the runner's settings.
    const terms = within(section)
      .getAllByRole("term")
      .map((t) => t.textContent);
    expect(terms).toEqual(["runner", "image", "identity", "issuer", "AWS role", "Vault role"]);
  });

  it("names where each secret was, never a value", () => {
    render(DispatchedWith, {
      tryNumber: 1,
      settings: {
        type: "k8s",
        image: "etl:1.4",
        secrets: {
          API_KEY: "k8s etl-creds/api-key",
          DB_PASSWORD: "vault secret/data/etl/db#password",
        },
      },
    });
    const section = screen.getByRole("region", { name: "Where attempt 1 ran" });
    const value = within(section).getByText("secrets", { selector: "dt" }).nextElementSibling?.textContent;
    expect(value).toBe("API_KEY from k8s etl-creds/api-key, DB_PASSWORD from vault secret/data/etl/db#password");
  });

  it("shows nothing before the first attempt", () => {
    const { container } = render(DispatchedWith, { tryNumber: 0, settings: null });
    expect(container.textContent?.trim()).toBe("");
  });
});

describe("IssuedTokens", () => {
  const token = (jti: string, audience: string, at: string) => ({
    jti,
    task_id: "load",
    try_number: 2,
    attempt: "sewers-0123456789abcdef",
    subject: "dag:etl:task:load",
    audience,
    kid: "NzbLsXh8uDCcd-6MNwXF4W_7noWXFZAfHkxZsRGC9Xs",
    issued_at: at,
    expires_at: at.replace("10:0", "10:1"),
  });

  it("lists the attempt's tokens: whom each was for, when, and the key", () => {
    prefs.tz = "utc";
    render(IssuedTokens, {
      tryNumber: 2,
      tokens: [
        token("j1", "sts.amazonaws.com", "2026-09-24T10:00:00Z"),
        token("j2", "vault", "2026-09-24T10:07:30Z"),
        { ...token("old", "vault", "2026-09-24T09:00:00Z"), try_number: 1 },
      ],
    });
    const section = screen.getByRole("region", { name: "Tokens attempt 2 was issued" });
    expect(within(section).getByText(/2 tokens/)).toBeTruthy();
    const rows = within(section).getAllByRole("row").slice(1);
    expect(rows).toHaveLength(2);
    expect(within(rows[0]).getByText("sts.amazonaws.com")).toBeTruthy();
    expect(within(rows[1]).getByText("vault")).toBeTruthy();
    // The key, shortened, with the whole id at hand.
    const key = within(rows[0]).getByText("NzbLsXh8");
    expect(key.getAttribute("title")).toBe("NzbLsXh8uDCcd-6MNwXF4W_7noWXFZAfHkxZsRGC9Xs");
    // Never the tokens, only their ids.
    expect(section.textContent).toContain("j1");
  });

  it("shows nothing for an attempt without tokens", () => {
    const { container } = render(IssuedTokens, { tryNumber: 1, tokens: [] });
    expect(container.textContent?.trim()).toBe("");
  });
});
