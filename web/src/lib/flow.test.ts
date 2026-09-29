import { describe, expect, it } from 'vitest';
import { toFlow } from './flow';

const graph = {
	nodes: ['a', 'b', 'c', 'd'].map((id) => ({ id, runner: 'process' })),
	edges: [
		{ from: 'a', to: 'b' },
		{ from: 'a', to: 'c' },
		{ from: 'c', to: 'd' }
	]
};

describe('toFlow', () => {
	it('lays tasks out left to right, upstream first, without overlaps', () => {
		const { nodes } = toFlow(graph, {});
		const x = Object.fromEntries(nodes.map((n) => [n.id, n.position.x]));
		expect(x.a).toBeLessThan(x.b);
		expect(x.a).toBeLessThan(x.c);
		expect(x.c).toBeLessThan(x.d);
		const spots = new Set(nodes.map((n) => `${n.position.x},${n.position.y}`));
		expect(spots.size).toBe(4);
	});

	it('gives each node its task, runner and state', () => {
		const { nodes } = toFlow(graph, { a: 'success' });
		const a = nodes.find((n) => n.id === 'a')!;
		expect(a.type).toBe('task');
		expect(a.data).toMatchObject({ name: 'a', runner: 'process', state: 'success' });
		expect(nodes.find((n) => n.id === 'b')!.data.state).toBeUndefined();
	});

	it('says what each pipe carries: water, a flow into a running task, sludge behind a failure', () => {
		const { edges } = toFlow(graph, {
			a: 'success',
			b: 'running',
			c: 'failed',
			d: 'upstream_failed'
		});
		const carries = Object.fromEntries(edges.map((e) => [e.id, e.class]));
		expect(carries).toEqual({
			'a>b': 'pipe flowing',
			'a>c': 'pipe wet',
			'c>d': 'pipe clogged'
		});
		expect(toFlow(graph, {}).edges.every((e) => e.class === 'pipe dry')).toBe(true);
	});
});
