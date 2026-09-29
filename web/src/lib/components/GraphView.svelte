<script lang="ts">
	import { SvelteFlow } from '@xyflow/svelte';
	import '@xyflow/svelte/dist/style.css';
	import type { Graph, TaskState } from '../api';
	import { graphBox, toFlow } from '../flow';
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
	// Sized from the layout: shrunk to fit the page's width down to a
	// legible size, and past that wider than the page, scrolling sideways.
	let avail = $state(0);
	const box = $derived(graphBox(flow.nodes, avail));
	let viewport = $state({ x: 0, y: 0, zoom: 1 });
	$effect(() => {
		viewport = box.viewport;
	});
</script>

<div class="graph slab" bind:clientWidth={avail} aria-label="Task graph" role="group">
	<div class="box" style:width="{box.width}px" style:height="{box.height}px">
		<SvelteFlow
			bind:nodes
			bind:edges
			bind:viewport
			{nodeTypes}
			colorMode="system"
			minZoom={0.1}
			maxZoom={1}
			nodesDraggable={false}
			nodesConnectable={false}
			elementsSelectable={false}
			nodesFocusable={false}
			edgesFocusable={false}
			panOnDrag={false}
			zoomOnScroll={false}
			zoomOnPinch={false}
			preventScrolling={false}
			zoomOnDoubleClick={false}
		/>
	</div>
</div>

<style>
	.graph {
		overflow-x: auto;
		overflow-y: hidden;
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
	/* The library turns off touch scrolling on its pane, for dragging the
	   view; ours is fixed, so a finger scrolls the box sideways and the
	   page up and down. */
	.graph :global(.svelte-flow__pane) {
		touch-action: pan-x pan-y;
	}
	/* The library leaves its edge and marker svgs unsized (300 x 150 by
	   default); they draw with overflow visible, so a pixel is enough, and
	   their boxes then stay off what follows the graph. */
	.graph :global(svg.svelte-flow__edge-wrapper),
	.graph :global(svg.svelte-flow__marker) {
		width: 1px;
		height: 1px;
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
