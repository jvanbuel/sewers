<script lang="ts">
	import type { Graph, TaskState } from '../api';
	import { layout } from '../graph';

	let {
		graph,
		states = {},
		onSelect
	}: {
		graph: Graph;
		states?: Partial<Record<string, TaskState>>;
		onSelect?: (task: string) => void;
	} = $props();

	const placed = $derived(layout(graph.nodes, graph.edges));
</script>

<div class="scroll">
	<svg width={placed.width} height={placed.height} role="img" aria-label="Task graph">
		{#each placed.edges as e (e.from + '>' + e.to)}
			{@const mid = (e.x1 + e.x2) / 2}
			<path
				data-edge
				class="edge"
				d="M {e.x1} {e.y1} C {mid} {e.y1}, {mid} {e.y2}, {e.x2} {e.y2}"
			/>
		{/each}
		{#each placed.nodes as n (n.id)}
			{@const state = states[n.id] ?? 'none'}
			<g
				data-task={n.id}
				data-state={state}
				class="node state-{state}"
				transform="translate({n.x} {n.y})"
				role="button"
				tabindex="0"
				onclick={() => onSelect?.(n.id)}
				onkeydown={(e) => e.key === 'Enter' && onSelect?.(n.id)}
			>
				<rect width={n.width} height={n.height} rx="6" />
				<text x="10" y={n.height / 2 + 4}>{n.id}</text>
				<text class="runner" x={n.width - 8} y={n.height / 2 + 4} text-anchor="end">{n.runner}</text>
			</g>
		{/each}
	</svg>
</div>

<style>
	.scroll {
		overflow: auto;
	}
	.edge {
		fill: none;
		stroke: var(--border-strong);
		stroke-width: 1.5;
	}
	.node {
		cursor: pointer;
	}
	.node rect {
		fill: var(--state-bg);
		stroke: var(--state-border);
	}
	.node text {
		fill: var(--text);
		font-size: 13px;
	}
	.node .runner {
		fill: var(--muted);
		font-size: 11px;
	}
</style>
