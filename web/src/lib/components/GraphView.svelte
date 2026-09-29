<script lang="ts">
	import { SvelteFlow } from '@xyflow/svelte';
	import '@xyflow/svelte/dist/style.css';
	import type { Graph, TaskState } from '../api';
	import { NODE_H, toFlow } from '../flow';
	import TaskNode from './TaskNode.svelte';

	let {
		graph,
		states = {},
		onSelect
	}: {
		graph: Graph;
		states?: Partial<Record<string, TaskState>>;
		onSelect?: (task: string) => void;
	} = $props();

	const nodeTypes = { task: TaskNode };
	const flow = $derived(toFlow(graph, states));
	let nodes = $state.raw<ReturnType<typeof toFlow>['nodes']>([]);
	let edges = $state.raw<ReturnType<typeof toFlow>['edges']>([]);
	$effect(() => {
		nodes = flow.nodes.map((n) => ({ ...n, data: { ...n.data, onSelect } }));
		edges = flow.edges;
	});
	// Tall enough for the drawing at full size, and no taller.
	const height = $derived(
		Math.max(...flow.nodes.map((n) => n.position.y + NODE_H), NODE_H) + 48
	);
</script>

<div class="graph slab" style:height="{height}px" aria-label="Task graph" role="group">
	<SvelteFlow
		bind:nodes
		bind:edges
		{nodeTypes}
		colorMode="system"
		fitView
		fitViewOptions={{ maxZoom: 1, padding: 0.1 }}
		minZoom={0.3}
		maxZoom={1.5}
		nodesDraggable={false}
		nodesConnectable={false}
		elementsSelectable={false}
		nodesFocusable={false}
		edgesFocusable={false}
		zoomOnScroll={false}
		preventScrolling={false}
		zoomOnDoubleClick={false}
	/>
</div>

<style>
	.graph {
		overflow: hidden;
	}
	/* The library's canvas takes the page's colours. */
	.graph :global(.svelte-flow) {
		--xy-background-color: var(--slab);
		--xy-node-background-color: transparent;
		--xy-node-border: none;
		--xy-node-boxshadow-hover: none;
		--xy-attribution-background-color: transparent;
		border-radius: 6px;
	}
	.graph :global(.svelte-flow__node) {
		padding: 0;
		border: 0;
		background: none;
	}
	.graph :global(.svelte-flow__attribution a) {
		color: var(--muted);
		font-size: 0.72rem;
	}
	.graph :global(.svelte-flow__handle) {
		opacity: 0;
		pointer-events: none;
	}
	/* Pipes: what each carries. */
	.graph :global(.pipe .svelte-flow__edge-path) {
		stroke-width: 4;
		stroke: var(--pipe);
	}
	.graph :global(.pipe.wet .svelte-flow__edge-path) {
		stroke: var(--water);
	}
	.graph :global(.pipe.flowing .svelte-flow__edge-path) {
		stroke: var(--water-glint);
		stroke-width: 5;
	}
	.graph :global(.pipe.clogged .svelte-flow__edge-path) {
		stroke: var(--sludge);
		stroke-dasharray: 8 4;
	}
</style>
