<script lang="ts">
	import { page } from '$app/state';
	import { api, live } from '$lib/app.svelte';
	import type { Run } from '$lib/api';
	import StateBadge from '$lib/components/StateBadge.svelte';
	import { duration } from '$lib/format';

	const dag = $derived(page.url.searchParams.get('dag') ?? undefined);
	let runs = $state<Run[]>([]);
	let next = $state<string | null>(null);
	let error = $state<string | null>(null);

	async function load(more = false) {
		try {
			const pageOfRuns = await api.runs({ dag, cursor: more ? (next ?? undefined) : undefined, limit: 50 });
			runs = more ? [...runs, ...pageOfRuns.runs] : pageOfRuns.runs;
			next = pageOfRuns.next ?? null;
		} catch (e) {
			error = String((e as Error).message);
		}
	}

	$effect(() => {
		void dag;
		load();
		return live.subscribe((c) => {
			if (c.type === 'run_created' || c.type === 'run_state') load();
		});
	});
</script>

<h1>Runs{dag ? ` of ${dag}` : ''}</h1>
{#if error}<p class="error" role="alert">{error}</p>{/if}
<table>
	<thead>
		<tr><th>Run</th><th>DAG</th><th>State</th><th>Logical time</th><th>Duration</th><th>Trigger</th></tr>
	</thead>
	<tbody>
		{#each runs as run (run.run_id)}
			<tr>
				<td><a href="/runs/{encodeURIComponent(run.run_id)}">{run.run_id}</a></td>
				<td><a href="/dags/{encodeURIComponent(run.dag)}">{run.dag}</a></td>
				<td><StateBadge state={run.state} /></td>
				<td class="small">{new Date(run.logical_time).toLocaleString()}</td>
				<td>{duration(run.started_at ?? null, run.ended_at ?? null)}</td>
				<td class="small muted">{run.trigger}</td>
			</tr>
		{/each}
	</tbody>
</table>
{#if next}<p><button onclick={() => load(true)}>Older runs</button></p>{/if}
