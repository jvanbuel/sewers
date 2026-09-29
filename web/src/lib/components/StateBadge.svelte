<script lang="ts">
	import { stateLabel } from '../format';
	import StateMark from './StateMark.svelte';

	let { state }: { state: string } = $props();
</script>

<span class="badge state-{state}"><StateMark {state} />{stateLabel(state)}</span>

<style>
	.badge {
		display: inline-flex;
		align-items: center;
		gap: 0.3rem;
		padding: 0.08rem 0.55rem 0.08rem 0.4rem;
		border-radius: 999px;
		font-size: 0.78rem;
		font-weight: 600;
		white-space: nowrap;
		background: var(--state-bg);
		color: var(--state-fg);
		border: 1px solid var(--state-border);
	}
	.badge :global(.mark) {
		font-size: 1.05em;
	}
</style>
