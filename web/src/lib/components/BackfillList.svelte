<script lang="ts">
	import type { Backfill } from '../api';
	import { formatTime } from '../format';
	import { prefs } from '../prefs.svelte';
	import BackfillProgress from './BackfillProgress.svelte';

	let { backfills }: { backfills: Backfill[] } = $props();
</script>

{#if backfills.length === 0}
	<p class="muted">No backfills yet.</p>
{:else}
	<table>
		<thead>
			<tr><th>Backfill</th><th>Partitions</th><th>Progress</th><th>By</th><th>When</th></tr>
		</thead>
		<tbody>
			{#each backfills as b (b.id)}
				<tr>
					<td><a href="/backfills/{encodeURIComponent(b.id)}"><code>{b.id}</code></a></td>
					<td>{b.from && b.to ? `${b.from} – ${b.to}` : 'every partition'}</td>
					<td><BackfillProgress progress={b.progress} /></td>
					<td>{b.by}</td>
					<td class="small">{formatTime(b.created_at, prefs.tz)}</td>
				</tr>
			{/each}
		</tbody>
	</table>
{/if}
