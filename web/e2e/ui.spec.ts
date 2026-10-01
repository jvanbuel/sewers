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
	await page.getByLabel('Attempt', { exact: true }).selectOption({ label: 'attempt 1' });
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

test('the graph scrolls under a finger on a phone, sideways and down the page', async ({
	browser,
	request
}) => {
	const res = await request.post('/api/v1/dags/demo/runs', {
		headers: { Authorization: `Bearer ${TOKEN}` },
		data: {}
	});
	const { run_id } = await res.json();
	const context = await browser.newContext({
		viewport: { width: 390, height: 480 },
		hasTouch: true,
		isMobile: true
	});
	const page = await context.newPage();
	await logIn(page);
	await page.goto(`/runs/${encodeURIComponent(run_id)}`);
	const graph = page.locator('.graph');
	await expect(graph.locator('[data-task="report"]')).toBeVisible();
	expect(await graph.evaluate((g) => g.scrollWidth > g.clientWidth)).toBe(true);
	expect(await page.evaluate(() => document.documentElement.scrollHeight > innerHeight)).toBe(true);

	const cdp = await context.newCDPSession(page);
	const r = (await graph.boundingBox())!;
	const swipe = async (dx: number, dy: number) => {
		const x = r.x + r.width / 2;
		const y = r.y + r.height / 2;
		await cdp.send('Input.dispatchTouchEvent', { type: 'touchStart', touchPoints: [{ x, y }] });
		for (let i = 1; i <= 10; i++) {
			await cdp.send('Input.dispatchTouchEvent', {
				type: 'touchMove',
				touchPoints: [{ x: x + (dx * i) / 10, y: y + (dy * i) / 10 }]
			});
			// A frame between moves, as a finger gives, so it reads as a scroll.
			await page.waitForTimeout(16);
		}
		await cdp.send('Input.dispatchTouchEvent', { type: 'touchEnd', touchPoints: [] });
	};
	await swipe(-120, 0);
	await expect.poll(() => graph.evaluate((g) => g.scrollLeft)).toBeGreaterThan(0);
	await swipe(0, -120);
	await expect.poll(() => page.evaluate(() => scrollY)).toBeGreaterThan(0);
	await context.close();
});
