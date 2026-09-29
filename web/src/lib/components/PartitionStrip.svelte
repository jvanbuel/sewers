<script lang="ts">
	import type { PartitionStatus } from '../api';
	import StateMark from './StateMark.svelte';

	let {
		partitions,
		href
	}: {
		partitions: PartitionStatus[];
		/** Where a partition links to, e.g. its runs. */
		href?: (key: string) => string;
	} = $props();

	/** Reuses the states' colours and marks: built = success, stale =
	 *  retry, missing = none. */
	const state: Record<string, string> = {
		materialized: 'success',
		stale: 'up_for_retry',
		missing: 'none'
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
		<li
			class="{p.status} state-{state[p.status] ?? 'none'}"
			aria-label={href && p.key ? undefined : label(p)}
			title={label(p)}
		>
			{#if href && p.key}<a href={href(p.key)} aria-label={label(p)}
					><StateMark state={state[p.status] ?? 'none'} /></a
				>{:else}<StateMark state={state[p.status] ?? 'none'} />{/if}
		</li>
	{/each}
</ul>
{#if partitions.length > 1 && partitions[0].key}
	<p class="small muted range">{partitions[0].key} – {partitions[partitions.length - 1].key}</p>
{/if}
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
	li a {
		display: grid;
		place-items: center;
		width: 100%;
		height: 100%;
	}
	.range {
		margin: 0;
	}
	/* Big enough to point at (24px), each with its state's mark. */
	li {
		display: grid;
		place-items: center;
		width: 24px;
		height: 28px;
		border-radius: 3px;
		background: var(--state-bg);
		border: 1px solid var(--state-border);
		font-size: 0.8rem;
	}
</style>
