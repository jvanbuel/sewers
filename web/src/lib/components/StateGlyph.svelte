<svelte:options namespace="svg" />

<script lang="ts">
	/**
	 * A task or run state drawn on a 24-unit square, so states differ in
	 * shape and not only in colour: a tick, a cross, a falling arrow (an
	 * upstream failure), a turning arc, a retry arrow, three waiting dots,
	 * a slash for skipped, and nothing yet for pending.
	 */
	let { state }: { state: string } = $props();
</script>

<g class="glyph" data-mark={state}>
	{#if state === 'success'}
		<path d="M7 12.5l3.2 3.2L17 8.8" />
	{:else if state === 'failed'}
		<path d="M8.2 8.2l7.6 7.6M15.8 8.2l-7.6 7.6" />
	{:else if state === 'upstream_failed'}
		<path d="M12 6.8v9.4M8.3 12.6l3.7 3.7 3.7-3.7" />
	{:else if state === 'running'}
		<path class="spin" d="M12 6.5a5.5 5.5 0 1 1-5.5 5.5" />
	{:else if state === 'up_for_retry'}
		<path d="M16.6 13.4a4.8 4.8 0 1 1-1.2-4.6M16.2 5.8v3.4h-3.4" />
	{:else if state === 'queued'}
		<circle class="dot" cx="8" cy="12" r="1.25" />
		<circle class="dot" cx="12" cy="12" r="1.25" />
		<circle class="dot" cx="16" cy="12" r="1.25" />
	{:else if state === 'skipped'}
		<path d="M8.5 15.5l7-7" />
	{/if}
</g>

<style>
	.glyph {
		fill: none;
		stroke: var(--state-fg, currentColor);
		stroke-width: 2.4;
		stroke-linecap: round;
		stroke-linejoin: round;
	}
	.dot {
		fill: var(--state-fg, currentColor);
		stroke: none;
	}
	/* Work in progress turns; with reduced motion the arc alone says it. */
	.spin {
		transform-origin: 12px 12px;
		animation: turn 1.4s linear infinite;
	}
	@keyframes turn {
		to {
			transform: rotate(360deg);
		}
	}
</style>
