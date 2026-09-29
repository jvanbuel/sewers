<script lang="ts">
	import Breadcrumb from '$lib/components/Breadcrumb.svelte';
	import { formatTime, plural } from '$lib/format';
	import { prefs } from '$lib/prefs.svelte';
	import { goto } from '$app/navigation';
	import { page } from '$app/state';
	import { api, live } from '$lib/app.svelte';
	import type { Backfill, DagDetail, Graph, Grid } from '$lib/api';
	import BackfillList from '$lib/components/BackfillList.svelte';
	import DagActions from '$lib/components/DagActions.svelte';
	import DagVersions from '$lib/components/DagVersions.svelte';
	import GraphView from '$lib/components/GraphView.svelte';
	import GridView from '$lib/components/GridView.svelte';
	import { applyToGrid } from '$lib/live';

	const name = $derived(page.params.dag ?? '');
	let dag = $state<DagDetail | null>(null);
	let grid = $state<Grid | null>(null);
	let graph = $state<Graph | null>(null);
	let tab = $state<'grid' | 'graph' | 'versions' | 'backfills'>('grid');
	let backfills = $state<Backfill[] | null>(null);

	async function showBackfills() {
		tab = 'backfills';
		backfills = await api.backfills(name).catch(() => []);
	}
	let error = $state<string | null>(null);

	async function load(dagName: string) {
		try {
			[dag, grid, graph] = await Promise.all([
				api.dag(dagName),
				api.grid(dagName),
				api.graph(dagName)
			]);
		} catch (e) {
			error = String((e as Error).message);
		}
	}

	$effect(() => {
		const dagName = name;
		load(dagName);
		return live.subscribe((change) => {
			if (!grid) return;
			const next = applyToGrid(grid, dagName, change);
			if (next === 'reload') api.grid(dagName).then((g) => (grid = g));
			else grid = next;
			if (change.type === 'dag_purged' && change.dag === dagName) {
				dag = null;
				error = `${dagName} was deleted, with its history.`;
				return;
			}
			if (
				change.type === 'dag_paused' ||
				change.type === 'dag_registered' ||
				change.type === 'dag_archived'
			) {
				if (change.dag === dagName) api.dag(dagName).then((d) => (dag = d));
			}
		});
	});
</script>

{#if error}
	<p class="error" role="alert">{error}</p>
{:else if dag}
	<header class="page-head">
		<Breadcrumb trail={[{ href: '/', label: 'DAGs' }]} />
		<h1 class="title">
			<span class="plaque">{dag.name}</span>
			{#if dag.paused}<span class="tag">paused</span>{/if}
			{#if dag.archived}<span class="tag">archived</span>{/if}
		</h1>
		{#if dag.description}<p>{dag.description}</p>{/if}
		{#if dag.archived}
			<p class="small">Archived: no scheduler serves it. Its runs and versions are kept.</p>
		{/if}
		<p class="small muted">
		{#if dag.schedule}Schedule <code>{dag.schedule}</code> ({dag.timezone ?? 'UTC'}){#if dag.next_fire && !dag.paused},
				next {formatTime(dag.next_fire, prefs.tz)}{/if}.
		{:else}No schedule.{/if}
		{plural(dag.tasks.length, 'task')}, at most {plural(dag.max_active_runs, 'active run')}.
		{#if dag.partitions}Partitioned {dag.partitions}.{/if}
		{#if dag.inputs.length}
			Runs when
			{#each dag.inputs as key, i (key)}{i ? ', ' : ''}<a href="/assets/{encodeURIComponent(key)}"
					>{key}</a
				>{/each}
			{dag.inputs.length === 1 ? 'is' : 'are'} materialized.
		{/if}
		</p>
	</header>
	<DagActions {dag} actions={api} onChange={() => load(name)} onPurged={() => goto('/')} />
	<div class="tabs" role="tablist">
		<button role="tab" aria-selected={tab === 'grid'} onclick={() => (tab = 'grid')}>Grid</button>
		<button role="tab" aria-selected={tab === 'graph'} onclick={() => (tab = 'graph')}>Graph</button>
		<button role="tab" aria-selected={tab === 'versions'} onclick={() => (tab = 'versions')}
			>Versions</button
		>
		{#if dag.partitions}
			<button role="tab" aria-selected={tab === 'backfills'} onclick={showBackfills}
				>Backfills</button
			>
		{/if}
		<a href="/runs?dag={encodeURIComponent(dag.name)}">All runs</a>
	</div>
	{#if tab === 'grid' && grid}
		{#if grid.runs.length}<GridView {grid} />{:else}<p class="muted">No runs yet.</p>{/if}
	{:else if tab === 'graph' && graph}
		<GraphView {graph} />
	{:else if tab === 'versions'}
		<DagVersions {dag} {api} onChange={() => load(name)} />
	{:else if tab === 'backfills' && backfills}
		<BackfillList {backfills} />
	{/if}
{:else}
	<p class="muted">Loading…</p>
{/if}

<style>
	.tabs {
		display: flex;
		gap: 0.25rem;
		align-items: flex-end;
		margin: 1.5rem 0 0.75rem;
		border-bottom: 2px solid var(--border);
	}
	/* The gallery's name on its plaque, full size. */
	.title {
		display: flex;
		flex-wrap: wrap;
		align-items: center;
		gap: 0.5rem 0.25rem;
		margin-bottom: 0.4rem;
		text-shadow: none;
		opacity: 1;
	}
	.title .plaque {
		font-size: 2.4rem;
		padding: 0.28em 0.7em 0.22em;
		letter-spacing: 0.06em;
		box-shadow:
			inset 0 0 0 3px var(--enamel),
			inset 0 0 0 5px var(--enamel-rim),
			0 3px 8px rgb(0 0 0 / 0.5);
	}
	.title .tag {
		font-size: 0.95rem;
		color: var(--paint);
		border-color: var(--paint);
	}
	@media (max-width: 640px) {
		.title .plaque {
			font-size: 1.8rem;
		}
	}
	.tabs {
		text-shadow: 0 1px 2px var(--vault);
	}
	.tabs button {
		border: 0;
		border-bottom: 3px solid transparent;
		border-radius: 0;
		background: none;
		box-shadow: none;
		color: var(--muted);
		padding: 0.4rem 0.8rem;
		margin-bottom: -2px;
		font-family: var(--font-plaque);
		font-size: 1.02rem;
		font-weight: 700;
		text-transform: uppercase;
		letter-spacing: 0.06em;
	}
	.tabs button:active:not(:disabled) {
		transform: none;
		box-shadow: none;
	}
	.tabs button:hover:not(:disabled) {
		color: var(--text);
	}
	.tabs [aria-selected='true'] {
		border-bottom-color: var(--accent);
		color: var(--text);
	}
	.tabs a {
		margin-left: auto;
		padding: 0.4rem 0;
		font-size: 0.88rem;
	}
</style>
