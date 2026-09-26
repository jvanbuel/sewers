<script lang="ts">
	import type { PartitionStatus } from '../api';

	let { partitions }: { partitions: PartitionStatus[] } = $props();

	/** Reuses the state colours: built = success, stale = retry, missing = none. */
	const stateClass: Record<string, string> = {
		materialized: 'state-success',
		stale: 'state-up_for_retry',
		missing: 'state-none'
	};

	const label = (p: PartitionStatus) =>
		`${p.key ?? 'whole asset'}: ${p.status}` +
		(p.changed.length ? ` (${p.changed.join(', ')} changed)` : '');

	const summary = $derived(
		(['materialized', 'stale', 'missing'] as const)
			.map((s) => [s, partitions.filter((p) => p.status === s).length] as const)
			.filter(([, n]) => n > 0)
			.map(([s, n]) => `${n} ${s}`)
			.join(', ')
	);
</script>

<ul class="strip" aria-label="Partitions">
	{#each partitions as p (p.key)}
		<li class="{p.status} {stateClass[p.status] ?? 'state-none'}" aria-label={label(p)} title={label(p)}></li>
	{/each}
</ul>
<p class="small muted">{summary}</p>

<style>
	.strip {
		display: flex;
		flex-wrap: wrap;
		gap: 3px;
		list-style: none;
		padding: 0;
		margin: 0.5rem 0 0.25rem;
	}
	li {
		width: 14px;
		height: 22px;
		border-radius: 3px;
		background: var(--state-bg);
		border: 1px solid var(--state-border);
	}
</style>
