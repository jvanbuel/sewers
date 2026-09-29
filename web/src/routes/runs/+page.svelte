<script lang="ts">
	import { goto } from '$app/navigation';
	import { page } from '$app/state';
	import { api, live } from '$lib/app.svelte';
	import type { FailureKind, Run, RunState } from '$lib/api';
	import StateBadge from '$lib/components/StateBadge.svelte';
	import { duration, formatTime, stateLabel } from '$lib/format';
	import { prefs } from '$lib/prefs.svelte';

	const STATES: RunState[] = ['queued', 'running', 'success', 'failed'];

	// The filters live in the URL, so a filtered list can be shared.
	const dag = $derived(page.url.searchParams.get('dag') ?? '');
	const stateFilter = $derived((page.url.searchParams.get('state') ?? '') as RunState | '');
	const partition = $derived(page.url.searchParams.get('partition') ?? '');
	const failure = $derived((page.url.searchParams.get('failure') ?? '') as FailureKind | '');
	const FAILURES: [FailureKind, string][] = [
		['user', 'user error'],
		['external', 'external error'],
		['timeout', 'timeout'],
		['task', 'task error'],
		['unknown', 'other error']
	];

	let dags = $state<string[]>([]);
	let runs = $state<Run[]>([]);
	let next = $state<string | null>(null);
	let error = $state<string | null>(null);
	let partitionInput = $state('');

	function setFilter(name: string, value: string) {
		const url = new URL(page.url);
		if (value) url.searchParams.set(name, value);
		else url.searchParams.delete(name);
		goto(url, { replaceState: true, keepFocus: true, noScroll: true });
	}

	async function load(more = false) {
		try {
			const pageOfRuns = await api.runs({
				dag: dag || undefined,
				states: stateFilter ? [stateFilter] : undefined,
				partition: partition || undefined,
				failure: failure || undefined,
				cursor: more ? (next ?? undefined) : undefined,
				limit: 50
			});
			runs = more ? [...runs, ...pageOfRuns.runs] : pageOfRuns.runs;
			next = pageOfRuns.next ?? null;
			error = null;
		} catch (e) {
			error = String((e as Error).message);
		}
	}

	$effect(() => {
		api.dags().then(
			(ds) => (dags = ds.map((d) => d.name)),
			() => {}
		);
	});

	$effect(() => {
		void [dag, stateFilter, partition, failure];
		partitionInput = partition;
		load();
		return live.subscribe((c) => {
			if (c.type === 'run_created' || c.type === 'run_state') load();
		});
	});

	/** The run id without its DAG's name, which has its own column. */
	const shortId = (run: Run) =>
		run.run_id.startsWith(`${run.dag}__`) ? run.run_id.slice(run.dag.length + 2) : run.run_id;
</script>

<h1>Runs</h1>
<form class="filters" onsubmit={(e) => e.preventDefault()}>
	<label
		>DAG
		<select value={dag} onchange={(e) => setFilter('dag', e.currentTarget.value)}>
			<option value="">all</option>
			{#each dags as name (name)}<option value={name}>{name}</option>{/each}
		</select>
	</label>
	<label
		>State
		<select value={stateFilter} onchange={(e) => setFilter('state', e.currentTarget.value)}>
			<option value="">all</option>
			{#each STATES as s (s)}<option value={s}>{stateLabel(s)}</option>{/each}
		</select>
	</label>
	<label
		>Failure
		<select value={failure} onchange={(e) => setFilter('failure', e.currentTarget.value)}>
			<option value="">any</option>
			{#each FAILURES as [kind, label] (kind)}<option value={kind}>{label}</option>{/each}
		</select>
	</label>
	<label
		>Partition
		<input
			bind:value={partitionInput}
			placeholder="e.g. 2026-09-23"
			onchange={() => setFilter('partition', partitionInput.trim())}
		/>
	</label>
</form>
{#if error}<p class="error" role="alert">{error}</p>{/if}
<div class="scroll">
	<table class="stack">
		<thead>
			<tr
				><th>Run</th><th>DAG</th><th>State</th><th>Partition</th><th>Logical time</th><th
					>Duration</th
				><th>Trigger</th></tr
			>
		</thead>
		<tbody>
			{#each runs as run (run.run_id)}
				<tr>
					<td class="small lead"
						><a href="/runs/{encodeURIComponent(run.run_id)}" title={run.run_id}>{shortId(run)}</a></td
					>
					<td><a href="/dags/{encodeURIComponent(run.dag)}">{run.dag}</a></td>
					<td class="end"><StateBadge state={run.state} /></td>
					<td><code>{run.partition ?? ''}</code></td>
					<td class="small nowrap">{formatTime(run.logical_time, prefs.tz)}</td>
					<td class="nowrap">{duration(run.started_at ?? null, run.ended_at ?? null)}</td>
					<td class="small muted">{run.trigger}</td>
				</tr>
			{:else}
				<tr><td colspan="7" class="muted">No runs match.</td></tr>
			{/each}
		</tbody>
	</table>
</div>
{#if next}<p><button onclick={() => load(true)}>Older runs</button></p>{/if}

<style>
	.filters {
		display: flex;
		flex-wrap: wrap;
		gap: 0.75rem;
		align-items: center;
		margin-bottom: 1rem;
	}
	.nowrap {
		white-space: nowrap;
	}
</style>
