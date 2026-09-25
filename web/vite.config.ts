import { sveltekit } from '@sveltejs/kit/vite';
import { svelteTesting } from '@testing-library/svelte/vite';
import { defineConfig } from 'vitest/config';

export default defineConfig({
	plugins: [sveltekit(), svelteTesting()],
	server: {
		// `npm run dev` next to `sewers serve --listen 127.0.0.1:8080`.
		proxy: { '/api': process.env.SEWERS_API_URL ?? 'http://127.0.0.1:8080' }
	},
	test: {
		environment: 'jsdom',
		include: ['src/**/*.test.ts'],
		setupFiles: ['src/setup-tests.ts']
	}
});
