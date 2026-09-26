import { describe, expect, it } from 'vitest';
import { COVER_Y, layout } from './graph';

const node = (id: string) => ({ id, runner: 'empty' });

describe('layout', () => {
	it('puts each task one layer after its deepest upstream', () => {
		const l = layout(
			['a', 'b', 'c', 'd'].map(node),
			[
				{ from: 'a', to: 'b' },
				{ from: 'a', to: 'c' },
				{ from: 'b', to: 'd' },
				{ from: 'c', to: 'd' }
			]
		);
		const layer = Object.fromEntries(l.nodes.map((n) => [n.id, n.layer]));
		expect(layer).toEqual({ a: 0, b: 1, c: 1, d: 2 });
	});

	it('uses the longest path, so edges only point forward', () => {
		// a -> b -> c, and a shortcut a -> c: c must still sit after b.
		const l = layout(['a', 'b', 'c'].map(node), [
			{ from: 'a', to: 'b' },
			{ from: 'b', to: 'c' },
			{ from: 'a', to: 'c' }
		]);
		const byId = Object.fromEntries(l.nodes.map((n) => [n.id, n]));
		for (const e of l.edges) expect(byId[e.to].layer).toBeGreaterThan(byId[e.from].layer);
		expect(byId.c.layer).toBe(2);
	});

	it('never overlaps nodes and sizes the canvas to fit', () => {
		const ids = ['root', ...Array.from({ length: 6 }, (_, i) => `leaf${i}`)];
		const l = layout(
			ids.map(node),
			ids.slice(1).map((to) => ({ from: 'root', to }))
		);
		const seen = new Set(l.nodes.map((n) => `${n.x},${n.y}`));
		expect(seen.size).toBe(l.nodes.length);
		for (const n of l.nodes) {
			expect(n.x + n.width).toBeLessThanOrEqual(l.width);
			expect(n.y + n.height).toBeLessThanOrEqual(l.height);
		}
	});

	it('runs each pipe between the covers of the tasks it joins', () => {
		// A plan drawing: every task is a manhole cover (centred at the top
		// of its box, its name underneath), and a dependency is a pipe from
		// one cover to the next.
		const l = layout(['a', 'b'].map(node), [{ from: 'a', to: 'b' }]);
		const [a, b] = l.nodes;
		const [e] = l.edges;
		expect([e.x1, e.y1]).toEqual([a.x + a.width / 2, a.y + COVER_Y]);
		expect([e.x2, e.y2]).toEqual([b.x + b.width / 2, b.y + COVER_Y]);
		// Room for the name below the cover.
		expect(a.height - COVER_Y).toBeGreaterThanOrEqual(24);
	});

	it('handles an empty graph', () => {
		expect(layout([], []).nodes).toEqual([]);
	});
});
