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
	<svg width={placed.width} height={placed.height} role="img" aria-label="Task graph">
		{#each placed.edges as e (e.from + '>' + e.to)}
			{@const carries = flow(e.from, e.to)}
			<path data-edge class="wall" d={pipe(e)} />
			<path class="bore {carries}" data-pipe="{e.from}>{e.to}" data-flow={carries} d={pipe(e)} />
			{#if carries === 'flowing'}<path class="current" d={pipe(e)} />{/if}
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
				<rect class="hit" width={n.width} height={n.height} />
				{#if state === 'failed'}
					<!-- A failure stinks: fumes rising off its cover. -->
					<g class="stink" transform="translate({n.width / 2} {COVER_Y - 17})">
						<path d="M -7 0 c -3 -4 3 -6 0 -10 s 3 -6 0 -10" />
						<path d="M 0 -2 c -3 -4 3 -6 0 -10 s 3 -6 0 -10" />
						<path d="M 7 0 c -3 -4 3 -6 0 -10 s 3 -6 0 -10" />
					</g>
				{/if}
				<circle class="cover" cx={n.width / 2} cy={COVER_Y} r="13" />
				<g transform="translate({n.width / 2 - 9} {COVER_Y - 9}) scale(0.75)">
					<StateGlyph {state} />
				</g>
				<text class="name" x={n.width / 2} y={COVER_Y + 30} text-anchor="middle">{short(n.id)}</text>
				<text class="runner" x={n.width / 2} y={COVER_Y + 42} text-anchor="middle">{n.runner}</text>
			</g>
		{/each}
	</svg>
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
	.bore.wet,
	.bore.flowing {
		stroke: var(--water);
	}
	.bore.clogged {
		stroke: var(--sludge);
		stroke-dasharray: 7 3 2 4;
	}
	/* Glints riding the current. */
	.current {
		fill: none;
		stroke: var(--water-glint);
		stroke-width: 1.6;
		stroke-linecap: round;
		stroke-dasharray: 3 14;
		animation: current 0.9s linear infinite;
	}
	@keyframes current {
		to {
			stroke-dashoffset: -17;
		}
	}
	.stink path {
		fill: none;
		stroke: var(--stink);
		stroke-width: 1.6;
		stroke-linecap: round;
		opacity: 0;
		animation: stink 2.8s ease-out infinite;
	}
	.stink path:nth-child(2) {
		animation-delay: 0.9s;
	}
	.stink path:nth-child(3) {
		animation-delay: 1.8s;
	}
	@keyframes stink {
		0% {
			opacity: 0;
			transform: translateY(4px);
		}
		30% {
			opacity: 0.9;
		}
		100% {
			opacity: 0;
			transform: translateY(-9px);
		}
	}
	@media (prefers-reduced-motion: reduce) {
		.stink path {
			opacity: 0.8;
		}
	}
	.node {
		cursor: pointer;
		outline: none;
	}
	.hit {
		fill: transparent;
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
	.name {
		fill: var(--text);
		font-family: var(--font-mono);
		font-size: 12px;
		font-weight: 500;
	}
	.runner {
		fill: var(--muted);
		font-family: var(--font-body);
		font-size: 9.5px;
		text-transform: uppercase;
		letter-spacing: 0.08em;
	}
</style>
