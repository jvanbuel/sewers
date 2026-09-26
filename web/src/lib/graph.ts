export interface GraphNode {
	id: string;
	runner: string;
}
export interface GraphEdge {
	from: string;
	to: string;
}
export interface PlacedNode extends GraphNode {
	layer: number;
	x: number;
	y: number;
	width: number;
	height: number;
}
export interface PlacedEdge extends GraphEdge {
	x1: number;
	y1: number;
	x2: number;
	y2: number;
}
export interface Layout {
	nodes: PlacedNode[];
	edges: PlacedEdge[];
	width: number;
	height: number;
}

const NODE_W = 150;
const NODE_H = 62;
const GAP_X = 36;
const GAP_Y = 10;
const PAD = 16;

/** Distance between the centres of adjacent layers. */
export const LAYER_STEP = NODE_W + GAP_X;

/** Where a task's cover sits within its box, from the top. */
export const COVER_Y = 18;

/**
 * Lays a DAG out left to right in layers: a task sits one layer after its
 * deepest upstream (longest path), so every edge points forward. Within a
 * layer, tasks are ordered by the average position of their upstreams,
 * which keeps most edges short and uncrossed. Good enough for pipelines of
 * tens to hundreds of tasks.
 */
export function layout(nodes: GraphNode[], edges: GraphEdge[]): Layout {
	const upstream = new Map<string, string[]>(nodes.map((n) => [n.id, []]));
	const downstream = new Map<string, string[]>(nodes.map((n) => [n.id, []]));
	for (const e of edges) {
		upstream.get(e.to)?.push(e.from);
		downstream.get(e.from)?.push(e.to);
	}

	// Longest-path layering in topological order (Kahn's algorithm).
	const layer = new Map<string, number>();
	const waiting = new Map(nodes.map((n) => [n.id, upstream.get(n.id)!.length]));
	const ready = nodes.filter((n) => waiting.get(n.id) === 0).map((n) => n.id);
	while (ready.length > 0) {
		const id = ready.shift()!;
		const l = Math.max(-1, ...upstream.get(id)!.map((u) => layer.get(u) ?? 0)) + 1;
		layer.set(id, l);
		for (const d of downstream.get(id)!) {
			const left = waiting.get(d)! - 1;
			waiting.set(d, left);
			if (left === 0) ready.push(d);
		}
	}

	// Order each layer by the mean row of its upstreams (barycenter).
	const layers: GraphNode[][] = [];
	for (const n of nodes) (layers[layer.get(n.id) ?? 0] ??= []).push(n);
	const row = new Map<string, number>();
	for (const members of layers) {
		const key = (n: GraphNode) => {
			const ups = upstream.get(n.id)!;
			return ups.length ? ups.reduce((s, u) => s + (row.get(u) ?? 0), 0) / ups.length : 0;
		};
		members
			.map((n, i) => ({ n, i, k: key(n) }))
			.sort((a, b) => a.k - b.k || a.i - b.i)
			.forEach(({ n }, r) => row.set(n.id, r));
	}

	const placed: PlacedNode[] = nodes.map((n) => ({
		...n,
		layer: layer.get(n.id) ?? 0,
		x: PAD + (layer.get(n.id) ?? 0) * (NODE_W + GAP_X),
		y: PAD + (row.get(n.id) ?? 0) * (NODE_H + GAP_Y),
		width: NODE_W,
		height: NODE_H
	}));
	const byId = new Map(placed.map((n) => [n.id, n]));
	const placedEdges: PlacedEdge[] = edges.flatMap((e) => {
		const a = byId.get(e.from);
		const b = byId.get(e.to);
		if (!a || !b) return [];
		return [
			{
				...e,
				x1: a.x + a.width / 2,
				y1: a.y + COVER_Y,
				x2: b.x + b.width / 2,
				y2: b.y + COVER_Y
			}
		];
	});
	const rows = Math.max(0, ...layers.map((l) => l?.length ?? 0));
	return {
		nodes: placed,
		edges: placedEdges,
		width: layers.length ? 2 * PAD + layers.length * NODE_W + (layers.length - 1) * GAP_X : 0,
		height: rows ? 2 * PAD + rows * NODE_H + (rows - 1) * GAP_Y : 0
	};
}
