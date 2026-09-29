import { expect, test } from '@playwright/test';

const TOKEN = 'e2e-token';

test('a person signs in through the identity provider, and their group grants access', async ({
	page,
	request
}) => {
	// Their group at the provider may read.
	const granted = await request.post('/api/v1/policies', {
		headers: { Authorization: `Bearer ${TOKEN}` },
		data: { ptype: 'g', values: ['group:idp/data-eng', 'viewer'] }
	});
	expect(granted.ok()).toBeTruthy();

	await page.goto('/runs');
	await page.getByRole('link', { name: 'Sign in with Test IdP' }).click();
	// Back where they started, signed in as the provider's person.
	await expect(page).toHaveURL(/\/runs$/);
	await expect(page.locator('header .who')).toContainText('idp:alice');
	await page.goto('/');
	await expect(page.getByRole('link', { name: 'demo', exact: true })).toBeVisible();
	// A viewer: no actions.
	await page.goto('/dags/demo');
	await expect(page.getByRole('button', { name: 'Trigger run' })).toHaveCount(0);

	// Signing out goes through the provider, and back to the sign-in page.
	const atProvider = page.waitForRequest((r) => new URL(r.url()).pathname === '/logout');
	await page.getByRole('button', { name: 'Log out' }).click();
	expect(new URL((await atProvider).url()).searchParams.get('id_token_hint')).toBeTruthy();
	await expect(page.getByRole('link', { name: 'Sign in with Test IdP' })).toBeVisible();
	expect(new URL(page.url()).pathname).toBe('/');
});

test('a failed sign-in says why', async ({ page }) => {
	await page.goto('/?sso_error=the%20domain%20evil.test%20may%20not%20sign%20in%20here');
	await expect(page.getByRole('alert')).toContainText('may not sign in here');
});
