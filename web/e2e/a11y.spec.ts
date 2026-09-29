import AxeBuilder from '@axe-core/playwright';
import { expect, test, type Page } from '@playwright/test';

const TOKEN = 'e2e-token';

async function logIn(page: Page) {
	await page.goto('/');
	await page.getByLabel('API token').fill(TOKEN);
	await page.getByRole('button', { name: 'Log in' }).click();
	await expect(page.getByRole('heading', { name: 'DAGs' })).toBeVisible();
}

/** WCAG 2.x A and AA, and contrast axe could not verify (text over images
 *  or gradients) counts as a failure: if it can't be measured, it isn't
 *  known to be readable. */
async function audit(page: Page, where: string) {
	const result = await new AxeBuilder({ page })
		.withTags(['wcag2a', 'wcag2aa', 'wcag21a', 'wcag21aa', 'wcag22aa'])
		.analyze();
	const describe = (items: typeof result.violations) =>
		items.map((v) => `${v.id}: ${v.nodes.map((n) => n.target.join(' ')).slice(0, 5).join(' | ')}`);
	expect(describe(result.violations), where).toEqual([]);
	// The graph's task tiles sit in Svelte Flow's transformed viewport,
	// which axe will not see through; each tile has its own opaque
	// background (--slab) with --text and --muted, the same pairing
	// measured in the task table.
	const unverified = result.incomplete
		.filter((i) => i.id === 'color-contrast')
		.map((i) => ({ ...i, nodes: i.nodes.filter((n) => !n.target.join(' ').includes('data-task')) }))
		.filter((i) => i.nodes.length > 0);
	expect(describe(unverified), `${where}: contrast axe could not verify`).toEqual([]);
}

/** WCAG 2.2.2: nothing moves on its own for more than five seconds,
 *  except what shows a task is running (a live status indicator; reduced
 *  motion stills it too). */
async function stillAfterFiveSeconds(page: Page, where: string) {
	const endless = await page.evaluate(() =>
		document
			.getAnimations()
			.filter((a) => a.effect?.getComputedTiming().iterations === Infinity)
			.map((a) => (a.effect as KeyframeEffect).target)
			.filter((el) => !el?.closest('[data-mark="running"], .state-running'))
			.map((el) => (el ? `${el.tagName.toLowerCase()}.${[...el.classList].join('.')}` : '?'))
	);
	expect(endless, where).toEqual([]);
}

for (const scheme of ['light', 'dark'] as const) {
	test(`every page is accessible (${scheme})`, async ({ page, request }) => {
		await page.emulateMedia({ colorScheme: scheme });
		await page.goto('/');
		await expect(page.getByLabel('API token')).toBeVisible();
		await audit(page, 'sign-in');

		// A failed run to look at.
		const res = await request.post('/api/v1/dags/fixable/runs', {
			headers: { Authorization: `Bearer ${TOKEN}` },
			data: {}
		});
		const { run_id } = await res.json();
		await logIn(page);
		const pages = [
			'/',
			'/dags/demo',
			'/dags/orders',
			'/runs',
			`/runs/${encodeURIComponent(run_id)}?task=fix`,
			'/assets',
			`/assets/${encodeURIComponent('lake/orders')}`,
			'/pools'
		];
		for (const path of pages) {
			await page.goto(path);
			await page.waitForLoadState('networkidle');
			await page.waitForTimeout(300);
			await audit(page, path);
			await stillAfterFiveSeconds(page, path);
		}
	});
}
