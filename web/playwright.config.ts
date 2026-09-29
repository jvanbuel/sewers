import { defineConfig } from '@playwright/test';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';

// Runs the real `sewers` binary (built with the UI embedded:
// `npm run build`, then `cargo build -p sewers`) serving e2e/dags.
const bin = process.env.SEWERS_BIN ?? resolve('../target/debug/sewers');
const port = Number(process.env.E2E_PORT ?? 18090);
const data = mkdtempSync(join(tmpdir(), 'sewers-e2e-'));
export const TOKEN = 'e2e-token';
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
	webServer: {
		command: `${bin} serve ${dags} --listen 127.0.0.1:${port} --insecure-cookies`,
		url: `http://127.0.0.1:${port}/api/v1/health`,
		env: {
			SEWERS_API_TOKEN: TOKEN,
			SEWERS_DB: join(data, 'sewers.redb'),
			SEWERS_LOGS: join(data, 'logs')
		},
		timeout: 60_000,
		reuseExistingServer: false
	}
});
