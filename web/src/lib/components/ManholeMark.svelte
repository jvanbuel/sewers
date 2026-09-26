<script lang="ts">
	/** A manhole cover seen from above: the app's mark. */
	let { size = 28 }: { size?: number } = $props();
</script>

<svg width={size} height={size} viewBox="0 0 32 32" aria-hidden="true" class="mark">
	<circle cx="16" cy="16" r="15" class="rim" />
	<circle cx="16" cy="16" r="11.5" class="plate" />
	<!-- The raised grip pattern cast into the cover. -->
	<g class="grip">
		{#each [-6, -2, 2, 6] as y (y)}
			{#each [-6, -2, 2, 6] as x (x)}
				{#if x * x + y * y < 64}
					<rect x={16 + x - 1} y={16 + y - 1} width="2" height="2" rx="0.4" />
				{/if}
			{/each}
		{/each}
	</g>
</svg>

<style>
	.mark {
		flex: none;
		display: block;
	}
	.rim {
		fill: none;
		stroke: currentColor;
		stroke-width: 2;
	}
	.plate {
		fill: none;
		stroke: currentColor;
		stroke-width: 1;
		opacity: 0.55;
	}
	.grip rect {
		fill: currentColor;
	}
</style>
