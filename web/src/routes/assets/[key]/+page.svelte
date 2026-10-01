<script lang="ts">
	import Breadcrumb from '$lib/components/Breadcrumb.svelte';
	import { page } from '$app/state';
	import { api, live } from '$lib/app.svelte';
	import type { AssetDetail, Materialization, PartitionStatus } from '$lib/api';
	import PartitionStrip from '$lib/components/PartitionStrip.svelte';
	import { formatTime } from '$lib/format';
	import { prefs } from '$lib/prefs.svelte';

	const key = $derived(page.params.key ?? '');
	let asset = $state<AssetDetail | null>(null);
	let partitions = $state<PartitionStatus[]>([]);
	let history = $state<Materialization[]>([]);
	let next = $state<string | null>(null);
	let from = $state('');
	let to = $state('');
	let error = $state<string | null>(null);

	async function loadPartitions(k: string) {
		const range = from && to ? { from, to } : to ? { to } : {};
		try {
			partitions = (await api.assetPartitions(k, range)).partitions;
			error = null;
		} catch (e) {
			error = String((e as Error).message);
		}
	}

	async function load(k: string) {
		try {
			const [a, h] = await Promise.all([api.asset(k), api.materializations(k, { limit: 20 })]);
			asset = a;
			history = h.materializations;
			next = h.next ?? null;
			await loadPartitions(k);
		} catch (e) {
			error = String((e as Error).message);
		}
	}

	async function more() {
		if (!next) return;
		const h = await api.materializations(key, { cursor: next, limit: 20 });
		history = [...history, ...h.materializations];
		next = h.next ?? null;
	}

	$effect(() => {
		const k = key;
		load(k);
		return live.subscribe((c) => {
			if (c.type === 'materialized' && c.asset === k) load(k);
		});
	});
</script>

{#if error}<p class="error" role="alert">{error}</p>{/if}
{#if asset}
	<header class="page-head">
		<Breadcrumb trail={[{ href: '/assets', label: 'Assets' }]} />
		<h1>{asset.key}</h1>
		{#if asset.description}<p>{asset.description}</p>{/if}
		<p class="small muted">
		Written by
		{#if asset.producer}<a href="/dags/{encodeURIComponent(asset.producer)}">{asset.producer}</a>
		{:else}a system outside sewers{/if}.
		{asset.partitions ? `Partitioned ${asset.partitions}.` : 'Not partitioned.'}
		{#if asset.location}Lives at <code>{asset.location}</code>.{/if}
		{#if asset.consumers.length}
			Triggers
			{#each asset.consumers as dag, i (dag)}{i ? ', ' : ''}<a href="/dags/{encodeURIComponent(dag)}"
					>{dag}</a
				>{/each}.
		{/if}
	</p>
	</header>

	<h2>Partitions</h2>
	{#if asset.partitions}
		<form
			class="range"
			onsubmit={(e) => {
				e.preventDefault();
				loadPartitions(key);
			}}
		>
			<label>From <input bind:value={from} placeholder="default: 30 back" /></label>
			<label>To <input bind:value={to} placeholder="default: now" /></label>
			<button type="submit">Show</button>
		</form>
	{/if}
	<PartitionStrip
		{partitions}
		href={asset.producer
			? (k) =>
					`/runs?dag=${encodeURIComponent(asset!.producer!)}&partition=${encodeURIComponent(k)}`
			: undefined}
	/>

	<h2>Materializations</h2>
	{#if history.length}
		<table>
			<thead>
				<tr><th>When</th><th>Partition</th><th>Written by</th></tr>
			</thead>
			<tbody>
				{#each history as m (m.id)}
					<tr>
						<td class="small">{formatTime(m.at, prefs.tz)}</td>
						<td><code>{m.partition ?? '—'}</code></td>
						<td class="small">
							{#if m.run_id}
								<a href="/runs/{encodeURIComponent(m.run_id)}?task={encodeURIComponent(m.task_id ?? '')}"
									>{m.run_id}</a
								>
								({m.task_id}, attempt {m.try_number})
							{:else}{m.by}{/if}
						</td>
					</tr>
				{/each}
			</tbody>
		</table>
		{#if next}<button onclick={more}>More</button>{/if}
	{:else}
		<p class="muted">Never materialized.</p>
	{/if}
{:else if !error}
	<p class="muted">Loading…</p>
{/if}

<style>
	.range {
		display: flex;
		gap: 0.75rem;
		align-items: center;
		flex-wrap: wrap;
	}
</style>
