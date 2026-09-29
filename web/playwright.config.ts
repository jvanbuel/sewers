import { defineConfig } from '@playwright/test';
import { mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';

// Runs the real `sewers` binary (built with the UI embedded:
// `npm run build`, then `cargo build -p sewers`) serving e2e/dags.
const bin = process.env.SEWERS_BIN ?? resolve('../target/debug/sewers');
const port = Number(process.env.E2E_PORT ?? 18090);
const data = mkdtempSync(join(tmpdir(), 'sewers-e2e-'));
export const TOKEN = 'e2e-token';
const idpPort = Number(process.env.E2E_IDP_PORT ?? 18091);
// People sign in through a fake OpenID Connect provider (e2e/fake-idp.mjs).
const sso = join(data, 'sso.yaml');
writeFileSync(
	sso,
	`public_url: http://127.0.0.1:${port}
providers:
  - id: idp
    name: Test IdP
    type: oidc
    issuer: http://127.0.0.1:${idpPort}
    client_id: sewers-e2e
    client_secret: e2e-secret
    username_claim: preferred_username
    sign_out_at_provider: true
`
);
const dags = ['demo', 'fixable', 'slow', 'orders', 'revenue', 'report']
	.map((d) => `e2e/dags/${d}.yaml`)
	.join(' ');

export default defineConfig({
	testDir: 'e2e',
	timeout: 30_000,
	fullyParallel: false,
	workers: 1,
	use: {
		baseURL: `http://127.0.0.1:${port}`,
		launchOptions: process.env.CHROMIUM_PATH
			? { executablePath: process.env.CHROMIUM_PATH }
			: undefined
	},
	webServer: [
		{
			command: `node e2e/fake-idp.mjs`,
			url: `http://127.0.0.1:${idpPort}/health`,
			env: { IDP_PORT: String(idpPort) },
			reuseExistingServer: false
		},
		{
			command: `${bin} serve ${dags} --listen 127.0.0.1:${port} --insecure-cookies --sso ${sso}`,
			url: `http://127.0.0.1:${port}/api/v1/health`,
			env: {
				SEWERS_API_TOKEN: TOKEN,
				SEWERS_DB: join(data, 'sewers.redb'),
				SEWERS_LOGS: join(data, 'logs')
			},
			timeout: 60_000,
			reuseExistingServer: false
		}
	]
});
