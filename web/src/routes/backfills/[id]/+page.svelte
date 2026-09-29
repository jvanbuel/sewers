<script lang="ts">
	import Breadcrumb from '$lib/components/Breadcrumb.svelte';
	import { page } from '$app/state';
	import { api, live } from '$lib/app.svelte';
	import type { BackfillDetail } from '$lib/api';
	import BackfillProgress from '$lib/components/BackfillProgress.svelte';
	import Confirm from '$lib/components/Confirm.svelte';
	import StateBadge from '$lib/components/StateBadge.svelte';
	import { duration, formatTime } from '$lib/format';
	import { prefs } from '$lib/prefs.svelte';

	const id = $derived(page.params.id ?? '');
	let detail = $state<BackfillDetail | null>(null);
	/** What the caller may do to the backfill's DAG. */
	let allowed = $state<string[]>([]);
	let message = $state<string | null>(null);
	let error = $state<string | null>(null);

	const backfill = $derived(detail?.backfill ?? null);
	const unfinished = $derived(
		backfill ? backfill.progress.queued + backfill.progress.running : 0
	);

	async function load(backfillId: string) {
		try {
			detail = await api.getBackfill(backfillId);
			allowed = await api
				.dag(detail.backfill.dag)
				.then((d) => d.allowed)
				.catch(() => []);
		} catch (e) {
			error = String((e as Error).message);
		}
	}

	$effect(() => {
		const backfillId = id;
		load(backfillId);
		// Follow its runs as they start and finish.
		return live.subscribe((change) => {
			if (
				(change.type === 'run_state' || change.type === 'run_created') &&
				detail?.backfill.queued.includes(change.run_id)
			) {
				api.getBackfill(backfillId).then((d) => (detail = d));
			}
		});
	});
</script>

{#if error}
	<p class="error" role="alert">{error}</p>
{:else if backfill && detail}
	<header class="page-head">
		<Breadcrumb
			trail={[
				{ href: '/', label: 'DAGs' },
				{ href: `/dags/${encodeURIComponent(backfill.dag)}`, label: backfill.dag }
			]}
		/>
		<h1>Backfill <code>{backfill.id}</code></h1>
		<p class="small muted">
			{backfill.from && backfill.to
				? `Partitions ${backfill.from} to ${backfill.to}`
				: 'Every partition'}{backfill.missing_only ? ', only missing ones' : ''}; asked by
			{backfill.by}
			{formatTime(backfill.created_at, prefs.tz)}.
		</p>
		{#if Object.keys(backfill.params).length}
			<p class="small" aria-label="Params">
				{#each Object.entries(backfill.params) as [name, value] (name)}
					<code>{name}={value}</code>{' '}
				{/each}
			</p>
		{/if}
	</header>
	<div class="row">
		<BackfillProgress progress={backfill.progress} />
		{#if unfinished && allowed.includes('cancel')}
			<Confirm
				danger
				label="Cancel backfill"
				prompt={`Cancel the ${unfinished} run${unfinished === 1 ? '' : 's'} of this backfill that haven't finished?`}
				action={() => api.cancelBackfill(backfill.id)}
				onDone={(ids) => {
					const n = (ids as string[]).length;
					message = `Told ${n} run${n === 1 ? '' : 's'} to stop.`;
				}}
			/>
		{/if}
	</div>
	{#if message}<p class="small" role="status">{message}</p>{/if}
	{#if backfill.skipped.length}
		<p class="small muted">
			Skipped
			{#each backfill.skipped as s, i (s.partition)}{i ? ', ' : ''}<code>{s.partition}</code>
				({#if s.run_id}<a href="/runs/{encodeURIComponent(s.run_id)}">already running</a
					>{:else}already materialized{/if}){/each}.
		</p>
	{/if}
	<h2>Runs</h2>
	{#if detail.runs.length}
		<table>
			<thead>
				<tr><th>Partition</th><th>State</th><th>Run</th><th>Took</th></tr>
			</thead>
			<tbody>
				{#each detail.runs as run (run.run_id)}
					<tr>
						<td><code>{run.partition}</code></td>
						<td><StateBadge state={run.state} /></td>
						<td><a href="/runs/{encodeURIComponent(run.run_id)}">{run.run_id}</a></td>
						<td class="small"
							>{run.started_at ? duration(run.started_at, run.ended_at ?? null) : '—'}</td
						>
					</tr>
				{/each}
			</tbody>
		</table>
	{:else}
		<p class="muted">It queued no runs.</p>
	{/if}
{:else}
	<p class="muted">Loading…</p>
{/if}

<style>
	.row {
		display: flex;
		gap: 1rem;
		align-items: center;
		flex-wrap: wrap;
	}
</style>
