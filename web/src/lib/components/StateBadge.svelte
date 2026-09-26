<script lang="ts">
	import { stateLabel } from '../format';

	let { state }: { state: string } = $props();
</script>

<span class="badge state-{state}">{stateLabel(state)}</span>

<style>
	.badge {
		display: inline-flex;
		align-items: center;
		gap: 0.35rem;
		padding: 0.08rem 0.55rem 0.08rem 0.4rem;
		border-radius: 999px;
		font-size: 0.78rem;
		font-weight: 600;
		white-space: nowrap;
		background: var(--state-bg);
		color: var(--state-fg);
		border: 1px solid var(--state-border);
	}
	/* A small cover, like the grid's. */
	.badge::before {
		content: '';
		width: 0.5rem;
		height: 0.5rem;
		border-radius: 50%;
		border: 2px solid var(--state-border);
	}
</style>
