<script lang="ts">
	import type { Graph, TaskState } from '../api';
	import { COVER_Y, LAYER_STEP, layout } from '../graph';
	import StateGlyph from './StateGlyph.svelte';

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

	/**
	 * What a pipe carries: sludge behind a failure, water once its source
	 * has run, flowing while the task it feeds is running; dry before.
	 */
	const flow = (from: string, to: string) => {
		const src = states[from];
		if (src === 'failed' || src === 'upstream_failed') return 'clogged';
		if (src === 'success' && states[to] === 'running') return 'flowing';
		if (src === 'success' || src === 'skipped') return 'wet';
		return 'dry';
	};

	/** Names longer than a box are shortened (the full one is the tooltip). */
	const short = (id: string) => (id.length > 20 ? `${id.slice(0, 19)}…` : id);
	/**
	 * A pipe runs along its source's row and turns only in the last gap
	 * before the task it feeds, so it doesn't cut across the tasks between.
	 */
	const pipe = (e: { x1: number; y1: number; x2: number; y2: number }) => {
		const turn = Math.max(e.x1, e.x2 - LAYER_STEP);
		const mid = (turn + e.x2) / 2;
		return `M ${e.x1} ${e.y1} L ${turn} ${e.y1} C ${mid} ${e.y1}, ${mid} ${e.y2}, ${e.x2} ${e.y2}`;
	};
</script>

<!-- A plan drawing of the pipeline: every task a manhole cover, painted by
     state, and every dependency a pipe between two covers. -->
<div class="scroll slab">
<div class="drawing" style="width: {placed.width}px; height: {placed.height}px">
	<svg width={placed.width} height={placed.height} role="group" aria-label="Task graph">
		{#each placed.edges as e (e.from + '>' + e.to)}
			{@const carries = flow(e.from, e.to)}
			<path data-edge class="wall" d={pipe(e)} />
			<path class="bore {carries}" data-pipe="{e.from}>{e.to}" data-flow={carries} d={pipe(e)} />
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
				aria-label="{n.id}: {state.replaceAll('_', ' ')}"
				onclick={() => onSelect?.(n.id)}
				onkeydown={(e) => e.key === 'Enter' && onSelect?.(n.id)}
			>
				<title>{n.id} ({n.runner})</title>
				<circle class="cover" cx={n.width / 2} cy={COVER_Y} r="13" />
				<g transform="translate({n.width / 2 - 9} {COVER_Y - 9}) scale(0.75)">
					<StateGlyph {state} />
				</g>
			</g>
		{/each}
	</svg>
	<!-- Names are set as text over the drawing, so they can be measured,
	     selected and zoomed like the rest of the page. -->
	{#each placed.nodes as n (n.id)}
		<!-- svelte-ignore a11y_click_events_have_key_events, a11y_no_static_element_interactions (the task's cover is the keyboard's way in) -->
		<span
			class="label"
			data-label={n.id}
			aria-hidden="true"
			style="left: {n.x}px; top: {n.y + COVER_Y + 17}px; width: {n.width}px"
			onclick={() => onSelect?.(n.id)}
		><span class="name">{short(n.id)}</span><span class="runner">{n.runner}</span></span
		>
	{/each}
</div>
</div>

<style>
	.scroll {
		overflow: auto;
		padding: 0.5rem;
	}
	/* A pipe in plan: its wall, and inside it whatever it carries. */
	.wall {
		fill: none;
		stroke: var(--pipe);
		stroke-width: 10;
		stroke-linecap: round;
	}
	.bore {
		fill: none;
		stroke: var(--pipe-bore);
		stroke-width: 5;
		stroke-linecap: round;
	}
	.bore.wet {
		stroke: var(--water);
	}
	/* Flowing into a running task: fuller, lighter water. */
	.bore.flowing {
		stroke: var(--water-glint);
		stroke-width: 6;
	}
	.bore.clogged {
		stroke: var(--sludge);
		stroke-dasharray: 7 3 2 4;
	}
	/* The whole box is the target, without a shape drawn under the text. */
	.node {
		cursor: pointer;
		outline: none;
		pointer-events: bounding-box;
	}
	.cover {
		fill: var(--state-bg);
		stroke: var(--state-border);
		stroke-width: 2.5;
		transition: stroke-width 0.12s;
	}
	.node:hover .cover,
	.node:focus-visible .cover {
		stroke: var(--text);
		stroke-width: 3;
	}
	/* A running task pulses. */
	.node.state-running .cover {
		animation: pulse 1.8s ease-in-out infinite;
	}
	@keyframes pulse {
		0%,
		100% {
			stroke-width: 2.5;
			stroke-opacity: 1;
		}
		50% {
			stroke-width: 6;
			stroke-opacity: 0.45;
		}
	}
	/* Keyboard focus shows as a ring round the cover. */
	.node:focus-visible .cover {
		stroke: var(--accent);
		stroke-width: 4;
	}
	.drawing {
		position: relative;
	}
	svg {
		display: block;
	}
	.label {
		position: absolute;
		display: grid;
		justify-items: center;
		line-height: 1.25;
		cursor: pointer;
	}
	/* On the slab's own colour, so a pipe passing behind never muddies
	   the name. */
	.label > span {
		display: block;
		line-height: 1.3;
		background: var(--slab);
		padding: 0 0.3rem;
		border-radius: 3px;
	}
	.name {
		color: var(--text);
		font-family: var(--font-mono);
		font-size: 0.8rem;
		font-weight: 500;
		white-space: nowrap;
	}
	.runner {
		color: var(--muted);
		font-size: 0.72rem;
	}
</style>
