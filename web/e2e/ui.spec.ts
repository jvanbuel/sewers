import { expect, test, type Page } from '@playwright/test';

const TOKEN = 'e2e-token';

async function logIn(page: Page) {
	await page.goto('/');
	await page.getByLabel('API token').fill(TOKEN);
	await page.getByRole('button', { name: 'Log in' }).click();
	await expect(page.getByRole('heading', { name: 'DAGs' })).toBeVisible();
}

test('asks for the token, and refuses a wrong one', async ({ page }) => {
	await page.goto('/');
	await page.getByLabel('API token').fill('wrong');
	await page.getByRole('button', { name: 'Log in' }).click();
	await expect(page.getByRole('alert')).toContainText('wrong token');
	await page.getByLabel('API token').fill(TOKEN);
	await page.getByRole('button', { name: 'Log in' }).click();
	await expect(page.getByRole('link', { name: 'demo' })).toBeVisible();
	await expect(page.getByText('End-to-end test DAG.')).toBeVisible();
});

test('the grid fills in live as runs happen', async ({ page }) => {
	await logIn(page);
	await page.getByRole('link', { name: 'demo' }).click();
	await expect(page.getByRole('heading', { name: 'demo' })).toBeVisible();
	// Rows are tasks, in execution order.
	const rows = page.getByRole('row');
	await expect(rows.nth(1)).toContainText('greet');
	await expect(rows.nth(3)).toContainText('report');
	// A run every 2 seconds: new columns and finished cells arrive
	// through the event stream, without reloading the page.
	const successes = page.locator('.grid td .state-success');
	await expect(successes.first()).toBeVisible({ timeout: 15_000 });
	const before = await page.locator('.grid thead th.col').count();
	await expect
		.poll(() => page.locator('.grid thead th.col').count(), { timeout: 15_000 })
		.toBeGreaterThan(before);

	await page.getByRole('tab', { name: 'Graph' }).click();
	await expect(page.locator('[data-task]')).toHaveCount(3);
});

test('a run shows its tasks and their logs, per attempt', async ({ page }) => {
	await logIn(page);
	await page.goto('/runs?dag=demo');
	// The oldest run on the page is the most likely to have finished.
	const done = page.locator('tbody tr', { has: page.locator('.state-success') }).first();
	await expect(done).toBeVisible({ timeout: 20_000 });
	await done.getByRole('link').first().click();

	await expect(page.getByRole('heading', { name: 'Tasks' })).toBeVisible();
	// The way back up: the DAG it is a run of.
	await expect(
		page.getByRole('navigation', { name: 'Breadcrumb' }).getByRole('link', { name: 'demo' })
	).toHaveAttribute('href', '/dags/demo');
	await page.getByRole('button', { name: 'greet', exact: true }).click();
	await expect(page.getByTestId('log')).toContainText('hello e2e');
	await expect(page.getByText('End of log.')).toBeVisible();

	// `flaky` failed once, then succeeded: both attempts' logs are there.
	await page.getByRole('button', { name: 'flaky', exact: true }).click();
	await expect(page.getByTestId('log')).toContainText('fine');
	await page.getByLabel('Attempt').selectOption({ label: 'attempt 1' });
	await expect(page.getByTestId('log')).toContainText('boom');
});

test('client-side routes survive a reload', async ({ page }) => {
	await logIn(page);
	await page.goto('/dags/demo');
	await expect(page.getByRole('heading', { name: 'demo' })).toBeVisible();
});

test('the runs list filters by DAG and state, in the URL', async ({ page, request }) => {
	// A run of `fixable` fails (its first attempt always does).
	const res = await request.post('/api/v1/dags/fixable/runs', {
		headers: { Authorization: `Bearer ${TOKEN}` },
		data: {}
	});
	const { run_id } = await res.json();
	await logIn(page);
	await page.goto('/runs');
	await page.getByLabel('DAG').selectOption('fixable');
	await page.getByLabel('State').selectOption('failed');
	await expect(page).toHaveURL(/dag=fixable/);
	await expect(page).toHaveURL(/state=failed/);
	const row = page.getByRole('row', { name: new RegExp(run_id.slice('fixable__'.length)) });
	await expect(row).toBeVisible({ timeout: 15_000 });
	const rows = page.locator('tbody tr');
	for (const text of await rows.allTextContents()) {
		expect(text).toContain('failed');
	}
	// The filter survives a reload.
	await page.reload();
	await expect(page.getByLabel('State')).toHaveValue('failed');
});

test('works at phone width', async ({ page }) => {
	await page.setViewportSize({ width: 390, height: 800 });
	await logIn(page);
	for (const path of ['/', '/dags/demo', '/runs', '/assets']) {
		await page.goto(path);
		await page.waitForLoadState('networkidle');
		// Nothing makes the page scroll sideways (wide tables scroll inside).
		const width = await page.evaluate(() => document.documentElement.scrollWidth);
		expect(width, path).toBeLessThanOrEqual(390);
		const logout = await page.getByRole('button', { name: 'Log out' }).boundingBox();
		expect(logout && logout.x + logout.width, path).toBeLessThanOrEqual(390);
	}
	// A run's state is in view on a phone, not scrolled off to the side.
	await page.goto('/runs?dag=demo');
	const badge = page.locator('tbody tr .badge').first();
	await expect(badge).toBeVisible({ timeout: 20_000 });
	const box = await badge.boundingBox();
	expect(box && box.x + box.width).toBeLessThanOrEqual(390);
});
