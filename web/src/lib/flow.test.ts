import { describe, expect, it } from 'vitest';
import { GRAPH_PAD, MIN_ZOOM, NODE_H, NODE_W, graphBox, toFlow } from './flow';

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

	it('makes boxes wide enough for a twenty-character name', () => {
		// The name is 0.82rem mono (0.6em a character); around it are the
		// padding (0.7rem each side), the 24px mark, a 0.6rem gap and the border.
		const rem = 16;
		const name = 20 * 0.82 * rem * 0.6;
		const chrome = 2 * 0.7 * rem + 24 + 0.6 * rem + 3;
		expect(NODE_W).toBeGreaterThanOrEqual(Math.ceil(name + chrome));
	});

	describe('graphBox', () => {
		// Two boxes side by side: the drawing spans 8..(8 + 2 NODE_W + 48) across.
		const nodes = [
			{ position: { x: 8, y: 8 } },
			{ position: { x: 8 + NODE_W + 48, y: 8 } }
		];
		const drawing = 2 * NODE_W + 48;

		it('draws at full size when there is room, and no larger', () => {
			const box = graphBox(nodes, 2000);
			expect(box.zoom).toBe(1);
			expect(box.width).toBe(2000);
			expect(box.height).toBe(NODE_H + 2 * GRAPH_PAD);
			expect(box.viewport).toEqual({ x: GRAPH_PAD - 8, y: GRAPH_PAD - 8, zoom: 1 });
		});

		it('shrinks to fit the width it has', () => {
			const avail = drawing * 0.9 + 2 * GRAPH_PAD;
			const box = graphBox(nodes, avail);
			expect(box.zoom).toBeCloseTo(0.9);
			expect(box.width).toBe(avail);
			expect(box.height).toBeCloseTo(NODE_H * 0.9 + 2 * GRAPH_PAD);
		});

		it('never shrinks names past legible, and is then wider than the page, to scroll', () => {
			const box = graphBox(nodes, 200);
			expect(box.zoom).toBe(MIN_ZOOM);
			expect(box.width).toBeCloseTo(drawing * MIN_ZOOM + 2 * GRAPH_PAD);
			expect(box.width).toBeGreaterThan(200);
		});
	});
});
