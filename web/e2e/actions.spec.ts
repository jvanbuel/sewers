import { expect, test, type Page } from "@playwright/test";

const TOKEN = "e2e-token";

async function logIn(page: Page) {
  await page.goto("/");
  await page.getByLabel("API token").fill(TOKEN);
  await page.getByRole("button", { name: "Log in" }).click();
  await expect(page.getByRole("heading", { name: "DAGs" })).toBeVisible();
}

/** Clicks an action's button, then confirms it. */
async function confirm(page: Page, label: string) {
  await page.getByRole("button", { name: label, exact: true }).click();
  await page
    .getByRole("button", { name: new RegExp(`^Yes, ${label}`, "i") })
    .click();
}

/** Triggers a run of `dag` from its page and returns the run id. */
async function trigger(page: Page, dag: string): Promise<string> {
  await page.goto(`/dags/${dag}`);
  await confirm(page, "Trigger run");
  const status = page.getByRole("status");
  await expect(status).toContainText("Queued run");
  return (await status.textContent())!.match(/Queued run (\S+)\./)![1];
}

test("triggers a run, then clears its failed task", async ({ page }) => {
  await logIn(page);
  const runId = await trigger(page, "fixable");
  await page.goto(`/runs/${encodeURIComponent(runId)}`);
  // The first attempt fails, and `after` never runs.
  await expect(page.getByRole("heading", { name: runId })).toBeVisible();
  await expect(page.locator(".run-state")).toHaveText("failed", {
    timeout: 15_000,
  });

  await page.getByRole("button", { name: "fix", exact: true }).click();
  await confirm(page, "Clear with downstream");
  // Cleared, it runs again (attempt 2) and succeeds, and so does `after`.
  await expect(page.locator(".run-state")).toHaveText("success", {
    timeout: 15_000,
  });
  await expect(page.getByRole("row", { name: /^fix/ })).toContainText("2");
  // Where its latest attempt ran, as recorded when it started.
  const ran = page.getByRole("region", { name: "Where attempt 2 ran" });
  await expect(ran).toContainText("runner");
  await expect(ran).toContainText("process");
});

test("triggers a run with params, which its tasks see", async ({ page }) => {
  await logIn(page);
  await page.goto("/dags/report");
  const run = page.getByRole("button", { name: "Trigger run", exact: true });
  // `table` has no default.
  await expect(run).toBeDisabled();
  await page.getByLabel(/table/).fill("orders");
  await page.getByLabel(/mode/).selectOption("full");
  await confirm(page, "Trigger run");
  const status = page.getByRole("status");
  await expect(status).toContainText("Queued run");
  const runId = (await status.textContent())!.match(/Queued run (\S+)\./)![1];

  await page.goto(`/runs/${encodeURIComponent(runId)}`);
  await expect(page.getByLabel("Params")).toContainText("days=7");
  await expect(page.getByLabel("Params")).toContainText("mode=full");
  await expect(page.locator(".run-state")).toHaveText("success", {
    timeout: 15_000,
  });
  await page.getByRole("button", { name: "build", exact: true }).click();
  await expect(page.getByTestId("log")).toContainText("report orders full 7");
});

test("cancels a running run", async ({ page }) => {
  await logIn(page);
  const runId = await trigger(page, "slow");
  await page.goto(`/runs/${encodeURIComponent(runId)}`);
  await expect(page.locator(".run-state")).toHaveText("running", {
    timeout: 15_000,
  });
  await confirm(page, "Cancel run");
  await expect(page.locator(".run-state")).toHaveText("failed", {
    timeout: 15_000,
  });
  await expect(page.getByRole("row", { name: /^wait/ })).toContainText(
    "cancelled by api",
  );
});

test("marks a task of a running run done, and the run finishes", async ({
  page,
}) => {
  await logIn(page);
  const runId = await trigger(page, "slow");
  await page.goto(`/runs/${encodeURIComponent(runId)}`);
  await expect(page.getByRole("row", { name: /^wait/ })).toContainText(
    "running",
    { timeout: 15_000 },
  );
  await page.getByRole("button", { name: "wait", exact: true }).click();
  await confirm(page, "Mark success");
  await expect(page.getByRole("status").first()).toContainText("scheduler");
  // The minute-long attempt is stopped; the run succeeds.
  await expect(page.locator(".run-state")).toHaveText("success", {
    timeout: 15_000,
  });
});

test("pauses and unpauses a DAG", async ({ page }) => {
  await logIn(page);
  await page.goto("/dags/demo");
  await confirm(page, "Pause");
  await expect(page.getByText("paused", { exact: true })).toBeVisible();
  await confirm(page, "Unpause");
  await expect(page.getByText("paused", { exact: true })).toBeHidden();
});

test("a backfill fills in partitions, and triggers what reads them", async ({
  page,
}) => {
  await logIn(page);
  await page.goto("/dags/orders");
  await page.getByLabel("From").fill("2026-09-01");
  await page.getByLabel("To").fill("2026-09-03");
  await confirm(page, "Backfill");
  await expect(page.getByRole("status")).toContainText("Queued 3 runs");

  // Its page follows the runs to the end.
  await page.getByRole("link", { name: "Follow it" }).click();
  await expect(page.getByText("Partitions 2026-09-01 to 2026-09-03")).toBeVisible();
  await expect(page.getByRole("row")).toHaveCount(4);
  await expect(page.getByText("3/3 succeeded")).toBeVisible({ timeout: 15_000 });
  // And the DAG lists it.
  await page.getByRole("link", { name: "orders" }).first().click();
  await page.getByRole("tab", { name: "Backfills" }).click();
  await expect(page.getByText("3/3 succeeded")).toBeVisible();

  await page.getByRole("link", { name: "Assets" }).click();
  await expect(page.getByRole("link", { name: "lake/orders" })).toBeVisible();
  await page.getByRole("link", { name: "lake/orders" }).click();
  // Where it lives, as its producer declared it.
  await expect(page.getByText("s3://e2e/orders/{partition}/")).toBeVisible();
  await page.getByLabel("From").fill("2026-08-31");
  await page.getByLabel("To").fill("2026-09-03");
  await page.getByRole("button", { name: "Show" }).click();
  for (const day of ["01", "02", "03"]) {
    await expect(page.getByLabel(`2026-09-${day}: materialized`)).toBeVisible({
      timeout: 15_000,
    });
  }
  await expect(page.getByLabel("2026-08-31: missing")).toBeVisible();
  await expect(page.getByRole("link", { name: "revenue" })).toBeVisible();

  // revenue ran for each of those days, triggered by lake/orders.
  await page.goto(`/assets/${encodeURIComponent("marts/revenue")}`);
  await page.getByLabel("From").fill("2026-09-01");
  await page.getByLabel("To").fill("2026-09-03");
  await page.getByRole("button", { name: "Show" }).click();
  for (const day of ["01", "02", "03"]) {
    await expect(page.getByLabel(`2026-09-${day}: materialized`)).toBeVisible({
      timeout: 15_000,
    });
  }
});

test("a viewer sees DAGs and runs but no actions", async ({
  page,
  request,
}) => {
  // An admin (the root token) creates the user; the token is shown once.
  const name = `viewer-${Date.now()}`;
  const res = await request.post("/api/v1/users", {
    headers: { Authorization: `Bearer ${TOKEN}` },
    data: { name, roles: ["viewer"] },
  });
  expect(res.status()).toBe(201);
  const { token } = await res.json();

  await page.goto("/");
  await page.getByLabel("API token").fill(token);
  await page.getByRole("button", { name: "Log in" }).click();
  await expect(page.getByRole("heading", { name: "DAGs" })).toBeVisible();
  await expect(page.locator("header")).toContainText(name);

  await page.goto("/dags/demo");
  await expect(page.getByRole("heading", { name: "demo" })).toBeVisible();
  await expect(page.locator('a[href^="/runs/demo__"]').first()).toBeVisible({
    timeout: 15_000,
  });
  await expect(page.getByRole("button", { name: "Trigger run" })).toHaveCount(
    0,
  );
  await expect(page.getByRole("button", { name: "Pause" })).toHaveCount(0);
});

test('an admin creates and resizes a pool, and sees it fill', async ({ page }) => {
	await logIn(page);
	await page.getByRole('link', { name: 'Pools' }).click();
	await expect(page.getByRole('heading', { name: 'Pools' })).toBeVisible();
	const name = `e2e-${Date.now()}`;
	await page.getByLabel('New pool').fill(name);
	await page.getByLabel('Slots', { exact: true }).fill('3');
	await page.getByRole('button', { name: 'Create' }).click();
	const row = page.getByRole('row', { name: new RegExp(name) });
	await expect(row).toContainText('0 / 3');
	await page.getByLabel(`Slots of ${name}`).fill('5');
	await page.getByRole('button', { name: `Save ${name}` }).click();
	await expect(row).toContainText('0 / 5');
});

test("a pushed version shows up, and an earlier one can be made current again", async ({
  page,
  request,
}) => {
  const headers = { Authorization: `Bearer ${TOKEN}` };
  const first = (await (await request.get("/api/v1/dags/orders", { headers })).json())
    .dag_hash as string;
  const stored = await (
    await request.get(`/api/v1/dags/orders/versions/${first}`, { headers })
  ).json();
  // What `sewers push` does, from CI say.
  const pushed = await request.put("/api/v1/dags/orders", {
    headers,
    data: { ...stored.definition, description: "Second version" },
  });
  expect(pushed.status()).toBe(200);
  const second = (await pushed.json()).dag.dag_hash as string;

  await logIn(page);
  await page.goto("/dags/orders");
  await expect(page.getByText("Second version")).toBeVisible();
  await page.getByRole("tab", { name: "Versions" }).click();
  const rows = page.getByRole("row");
  await expect(rows).toHaveCount(3);
  await expect(rows.nth(1)).toContainText(second.slice(0, 12));
  await expect(rows.nth(1)).toContainText("current");
  await expect(rows.nth(1)).toContainText("admin");
  await expect(rows.nth(2)).toContainText(first.slice(0, 12));

  await rows.nth(1).getByRole("button", { name: "Changes" }).click();
  const changes = page.getByRole("region", { name: /^Changes in/ });
  await expect(changes).toContainText("description");
  await expect(changes).toContainText('"Second version"');
  await rows.nth(1).getByRole("button", { name: "Hide changes" }).click();

  await rows.nth(2).getByRole("button", { name: "View" }).click();
  await expect(page.locator("pre")).toContainText('"name": "orders"');

  await confirm(page, "Make current");
  await expect(rows).toHaveCount(4);
  await expect(rows.nth(1)).toContainText(first.slice(0, 12));
  await expect(rows.nth(1)).toContainText("current");
  await expect(page.getByText("Second version")).toHaveCount(0);
});

test("an archived DAG leaves the list until it is restored", async ({ page }) => {
  await logIn(page);
  await page.goto("/dags/fixable");
  await confirm(page, "Archive");
  await expect(page.locator("h1 .tag", { hasText: "archived" })).toBeVisible();

  await page.goto("/");
  await expect(page.getByRole("link", { name: "demo", exact: true })).toBeVisible();
  await expect(page.getByRole("link", { name: "fixable", exact: true })).toHaveCount(0);
  await page.getByLabel("Show archived").check();
  await expect(page.getByRole("link", { name: "fixable", exact: true })).toBeVisible();

  await page.goto("/dags/fixable");
  await confirm(page, "Restore");
  await expect(page.locator("h1 .tag", { hasText: "archived" })).toHaveCount(0);
});

test("an archived DAG can be deleted for good", async ({ page }) => {
  await logIn(page);
  await page.goto("/dags/slow");
  await confirm(page, "Archive");
  await expect(page.locator("h1 .tag", { hasText: "archived" })).toBeVisible();
  await confirm(page, "Delete for good");
  await expect(page).toHaveURL(/\/$/);
  await page.goto("/dags/slow");
  await expect(page.getByRole("alert")).toContainText("not registered");
});
