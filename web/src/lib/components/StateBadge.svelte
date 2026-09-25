<script lang="ts">
	import { stateLabel } from '../format';

	let { state }: { state: string } = $props();
</script>

<span class="badge state-{state}">{stateLabel(state)}</span>

<style>
	.badge {
		display: inline-block;
		padding: 0.1rem 0.5rem;
		border-radius: 999px;
		font-size: 0.8rem;
		white-space: nowrap;
		background: var(--state-bg);
		color: var(--state-fg);
		border: 1px solid var(--state-border);
	}
</style>
