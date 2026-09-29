// The DAG as Svelte Flow nodes and edges, laid out by dagre: the only graph
// code here is the mapping; layout and drawing are the libraries'.
import dagre from '@dagrejs/dagre';
import type { Edge, Node } from '@xyflow/svelte';
import type { Graph, TaskState } from './api';

/** A task's box, in px (the node component draws to this size). */
export const NODE_W = 224;
export const NODE_H = 56;

export type TaskData = { name: string; runner: string; state?: TaskState };
export type TaskNode = Node<TaskData, 'task'>;

/**
 * What a pipe carries: sludge behind a failure, water once its source has
 * run, flowing while the task it feeds is running; dry before.
 */
function carries(from?: TaskState, to?: TaskState): string {
	if (from === 'failed' || from === 'upstream_failed') return 'clogged';
	if (from === 'success' && to === 'running') return 'flowing';
	if (from === 'success' || from === 'skipped') return 'wet';
	return 'dry';
}

export function toFlow(
	graph: Graph,
	states: Partial<Record<string, TaskState>>
): { nodes: TaskNode[]; edges: Edge[] } {
	const g = new dagre.graphlib.Graph();
	g.setGraph({ rankdir: 'LR', nodesep: 24, ranksep: 48, marginx: 8, marginy: 8 });
	g.setDefaultEdgeLabel(() => ({}));
	for (const n of graph.nodes) g.setNode(n.id, { width: NODE_W, height: NODE_H });
	for (const e of graph.edges) g.setEdge(e.from, e.to);
	dagre.layout(g);
	const nodes: TaskNode[] = graph.nodes.map((n) => {
		const { x, y } = g.node(n.id);
		return {
			id: n.id,
			type: 'task',
			// dagre gives centres; Svelte Flow wants top-left corners.
			position: { x: x - NODE_W / 2, y: y - NODE_H / 2 },
			width: NODE_W,
			height: NODE_H,
			data: { name: n.id, runner: n.runner, state: states[n.id] }
		};
	});
	const edges: Edge[] = graph.edges.map((e) => ({
		id: `${e.from}>${e.to}`,
		source: e.from,
		target: e.to,
		type: 'smoothstep',
		class: `pipe ${carries(states[e.from], states[e.to])}`
	}));
	return { nodes, edges };
}

/** Space around the drawing, in px. */
export const GRAPH_PAD = 16;
/** The smallest the drawing gets: past this the names are too small to
 *  read, so the box grows wider than the page and scrolls instead. */
export const MIN_ZOOM = 0.8;

/**
 * The graph's box on the page, `avail` px wide at most: the drawing at full
 * size if it fits, shrunk to fit if it can be, or at MIN_ZOOM and wider
 * than `avail`. Tall enough for the drawing, and no taller.
 */
export function graphBox(
	nodes: { position: { x: number; y: number } }[],
	avail: number
): { width: number; height: number; zoom: number; viewport: { x: number; y: number; zoom: number } } {
	const xs = nodes.map((n) => n.position.x);
	const ys = nodes.map((n) => n.position.y);
	const left = nodes.length ? Math.min(...xs) : 0;
	const top = nodes.length ? Math.min(...ys) : 0;
	const w = (nodes.length ? Math.max(...xs) + NODE_W : NODE_W) - left;
	const h = (nodes.length ? Math.max(...ys) + NODE_H : NODE_H) - top;
	const zoom = Math.min(1, Math.max(MIN_ZOOM, (avail - 2 * GRAPH_PAD) / w));
	return {
		width: Math.max(avail, w * zoom + 2 * GRAPH_PAD),
		height: h * zoom + 2 * GRAPH_PAD,
		zoom,
		viewport: { x: GRAPH_PAD - left * zoom, y: GRAPH_PAD - top * zoom, zoom }
	};
}
