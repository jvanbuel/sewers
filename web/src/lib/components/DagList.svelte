<script lang="ts">
	import type { DagSummary } from '../api';
	import { formatTime } from '../format';
	import { prefs } from '../prefs.svelte';
	import StateBadge from './StateBadge.svelte';

	let { dags }: { dags: DagSummary[] } = $props();
</script>

{#if dags.length === 0}
	<p class="muted">
		No DAGs registered yet. They appear once a scheduler serves them (<code>sewers serve dag.yaml</code>).
	</p>
{:else}
	<table>
		<thead>
			<tr><th>DAG</th><th>Schedule</th><th>Latest run</th><th>Next run</th></tr>
		</thead>
		<tbody>
			{#each dags as dag (dag.name)}
				<tr>
					<td>
						<a class="name" href="/dags/{encodeURIComponent(dag.name)}">{dag.name}</a>
						{#if dag.paused}<span class="tag">paused</span>{/if}
						{#if dag.archived}<span class="tag">archived</span>{/if}
						{#if dag.description}<div class="muted small desc">{dag.description}</div>{/if}
					</td>
					<td>
						<code>{dag.schedule ?? '—'}</code>
						{#if dag.timezone && dag.timezone !== 'UTC'}<div class="muted small">{dag.timezone}</div>{/if}
					</td>
					<td>
						{#if dag.latest_run}
							<a href="/runs/{encodeURIComponent(dag.latest_run.run_id)}">
								<StateBadge state={dag.latest_run.state} />
							</a>
						{:else}
							<span class="muted">never run</span>
						{/if}
					</td>
					<td class="small">
						{dag.next_fire && !dag.paused ? formatTime(dag.next_fire, prefs.tz) : '—'}
					</td>
				</tr>
			{/each}
		</tbody>
	</table>
{/if}

<style>
	td {
		vertical-align: middle;
		padding-block: 0.85rem;
	}
	.name {
		font-weight: 650;
	}
	.desc {
		margin-top: 0.2rem;
	}
</style>
