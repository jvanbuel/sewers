<script lang="ts">
	/**
	 * The channel along the bottom of every page: the sewer's own water,
	 * standing higher the busier the plant is. Low when nothing runs,
	 * high with ten runs or more. It does not move on its own.
	 */
	let { running }: { running: number } = $props();

	const level = $derived(running === 0 ? 'low' : running < 10 ? 'mid' : 'high');
	// A still surface, gently uneven.
	const d = `M 0 14 ${' q 75 -5 150 0 t 150 0'.repeat(8)} V 60 H 0 Z`;
</script>

<div class="channel" aria-hidden="true">
	<div class="water" data-level={level}>
		<svg viewBox="0 0 2400 60" preserveAspectRatio="none"><path {d} /></svg>
	</div>
</div>

<style>
	.channel {
		position: fixed;
		inset: auto 0 0 0;
		height: var(--channel-h);
		pointer-events: none;
		z-index: 2;
		overflow: hidden;
		background: var(--channel-bed);
		border-top: 1px solid var(--channel-lip);
	}
	.water {
		position: absolute;
		inset: auto 0 0 0;
		height: var(--level);
		transition: height 0.8s cubic-bezier(0.25, 1, 0.5, 1);
	}
	[data-level='low'] {
		--level: 30%;
	}
	[data-level='mid'] {
		--level: 60%;
	}
	[data-level='high'] {
		--level: 92%;
	}
	svg {
		display: block;
		width: 100%;
		height: 100%;
	}
	path {
		fill: var(--water);
		stroke: var(--water-glint);
		stroke-width: 1;
		stroke-opacity: 0.5;
		vector-effect: non-scaling-stroke;
	}
</style>
