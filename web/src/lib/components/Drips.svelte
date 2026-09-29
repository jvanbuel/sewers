<script lang="ts">
	import type { ChangeEvent } from '../api';

	/**
	 * A drop falls from the ceiling into the channel each time a run
	 * finishes: clear water for a success, rust for a failure.
	 */
	let { subscribe }: { subscribe: (fn: (c: ChangeEvent) => void) => () => void } = $props();

	type Drop = { id: number; x: number; state: 'success' | 'failed' };
	let drops = $state<Drop[]>([]);
	let next = 0;

	$effect(() =>
		subscribe((c) => {
			if (c.type !== 'run_state' || (c.state !== 'success' && c.state !== 'failed')) return;
			const drop: Drop = { id: next++, x: 6 + Math.random() * 88, state: c.state };
			// A handful at most: a burst of runs is a downpour, not a flood.
			drops = [...drops.slice(-5), drop];
			setTimeout(() => (drops = drops.filter((d) => d.id !== drop.id)), 2600);
		})
	);
</script>

<div class="drips" aria-hidden="true">
	{#each drops as d (d.id)}
		<span class="drop" data-state={d.state} style="left: {d.x}%"></span>
	{/each}
</div>

<style>
	.drips {
		position: fixed;
		inset: var(--ceiling-h) 0 0 0;
		pointer-events: none;
		z-index: 3;
		overflow: hidden;
	}
	.drop {
		position: absolute;
		top: 0;
		width: 7px;
		height: 10px;
		margin-left: -3.5px;
		border-radius: 50% 50% 50% 50% / 62% 62% 38% 38%;
		background: var(--drop, var(--water-glint));
		box-shadow: inset -1px -2px 2px rgb(0 0 0 / 0.35);
		/* It gathers on the ceiling, lets go, and falls into the channel. */
		animation: fall 2.4s cubic-bezier(0.55, 0, 0.85, 0.35) forwards;
	}
	.drop[data-state='failed'] {
		--drop: var(--rust);
	}
	@keyframes fall {
		0% {
			transform: translateY(-8px) scale(0.3);
		}
		30% {
			transform: translateY(0) scale(1, 1.15);
		}
		96% {
			opacity: 1;
		}
		100% {
			transform: translateY(calc(100vh - var(--ceiling-h) - var(--channel-h) + 4px)) scale(0.9, 1.3);
			opacity: 0;
		}
	}
	@media (prefers-reduced-motion: reduce) {
		.drips {
			display: none;
		}
	}
</style>
