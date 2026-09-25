import { describe, expect, it, vi } from 'vitest';
import { ApiError, createApi } from './api';

type Call = { url: string; method: string; body: string | null };

/** A fetch that records calls and answers from `routes`. */
function fakeFetch(routes: Record<string, () => Response>) {
	const calls: Call[] = [];
	const fetch = vi.fn(async (input: Request | string | URL, init?: RequestInit) => {
		const req = input instanceof Request ? input : new Request(String(input), init);
		const url = new URL(req.url);
		calls.push({
			url: url.pathname + url.search,
			method: req.method,
			body: req.method === 'GET' ? null : await req.text()
		});
		const route = routes[`${req.method} ${url.pathname}`];
		return route ? route() : problem(404, 'no such endpoint');
	});
	return { fetch: fetch as unknown as typeof globalThis.fetch, calls };
}

const json = (body: unknown, status = 200) =>
	new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json' } });

const problem = (status: number, detail: string) =>
	new Response(JSON.stringify({ type: 'about:blank', title: 'x', status, detail }), {
		status,
		headers: { 'content-type': 'application/problem+json' }
	});

const BASE = 'http://sewers.test';

describe('api', () => {
	it('lists DAGs', async () => {
		const { fetch } = fakeFetch({ 'GET /api/v1/dags': () => json({ dags: [{ name: 'etl' }] }) });
		const api = createApi({ fetch, baseUrl: BASE });
		expect((await api.dags()).map((d) => d.name)).toEqual(['etl']);
	});

	it('passes run filters as query parameters', async () => {
		const { fetch, calls } = fakeFetch({
			'GET /api/v1/runs': () => json({ runs: [], next: null })
		});
		const api = createApi({ fetch, baseUrl: BASE });
		await api.runs({ dag: 'etl', states: ['running', 'failed'], cursor: 'abc', limit: 10 });
		const url = new URL(BASE + calls[0].url);
		expect(url.searchParams.get('dag')).toBe('etl');
		expect(url.searchParams.get('state')).toBe('running,failed');
		expect(url.searchParams.get('cursor')).toBe('abc');
		expect(url.searchParams.get('limit')).toBe('10');
	});

	it('escapes ids in paths', async () => {
		const { fetch, calls } = fakeFetch({
			'GET /api/v1/runs/a%2Fb': () => json({ run_id: 'a/b' })
		});
		await createApi({ fetch, baseUrl: BASE }).run('a/b');
		expect(calls[0].url).toBe('/api/v1/runs/a%2Fb');
	});

	it('turns problems into ApiErrors', async () => {
		const { fetch } = fakeFetch({ 'GET /api/v1/dags/x': () => problem(404, 'DAG `x` is not registered') });
		const err = await createApi({ fetch, baseUrl: BASE })
			.dag('x')
			.catch((e) => e);
		expect(err).toBeInstanceOf(ApiError);
		expect(err.status).toBe(404);
		expect(err.message).toBe('DAG `x` is not registered');
	});

	it('reports being logged out', async () => {
		const onUnauthorized = vi.fn();
		const { fetch } = fakeFetch({ 'GET /api/v1/dags': () => problem(401, 'log in') });
		await createApi({ fetch, baseUrl: BASE, onUnauthorized })
			.dags()
			.catch(() => {});
		expect(onUnauthorized).toHaveBeenCalledOnce();
	});

	it('logs in with the token and out again', async () => {
		const onUnauthorized = vi.fn();
		const { fetch, calls } = fakeFetch({
			'POST /api/v1/auth/session': () => new Response(null, { status: 204 }),
			'DELETE /api/v1/auth/session': () => new Response(null, { status: 204 })
		});
		const api = createApi({ fetch, baseUrl: BASE, onUnauthorized });
		await api.login('s3cret');
		expect(calls[0]).toMatchObject({ method: 'POST' });
		expect(JSON.parse(calls[0].body!)).toEqual({ token: 's3cret' });
		await api.logout();
		expect(calls[1].method).toBe('DELETE');
	});

	it('a wrong token is an error, not a logout', async () => {
		const onUnauthorized = vi.fn();
		const { fetch } = fakeFetch({
			'POST /api/v1/auth/session': () => problem(401, 'wrong token')
		});
		const err = await createApi({ fetch, baseUrl: BASE, onUnauthorized })
			.login('nope')
			.catch((e) => e);
		expect(err.status).toBe(401);
		expect(onUnauthorized).not.toHaveBeenCalled();
	});

	it('reads a piece of a log with where to continue', async () => {
		const { fetch, calls } = fakeFetch({
			'GET /api/v1/runs/r1/tasks/t/attempts/2/log': () =>
				new Response('hello\n', {
					headers: { 'x-log-next-offset': '16', 'x-log-complete': 'true' }
				})
		});
		const piece = await createApi({ fetch, baseUrl: BASE }).log('r1', 't', 2, 10);
		expect(piece).toEqual({ text: 'hello\n', next: 16, complete: true });
		expect(new URL(BASE + calls[0].url).searchParams.get('offset')).toBe('10');
	});
});
