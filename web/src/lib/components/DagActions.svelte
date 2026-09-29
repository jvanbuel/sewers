<script lang="ts">
	import type { Backfill, BackfillRequest, DagDetail, Purged, Run } from '../api';
	import { untrack } from 'svelte';
	import Confirm from './Confirm.svelte';

	let {
		dag,
		actions,
		onChange,
		onPurged
	}: {
		dag: DagDetail;
		actions: {
			setPaused: (dag: string, paused: boolean) => Promise<DagDetail>;
			archive: (dag: string) => Promise<DagDetail>;
			restore: (dag: string) => Promise<DagDetail>;
			purge: (dag: string) => Promise<Purged>;
			trigger: (
				dag: string,
				partition?: string,
				params?: Record<string, string>
			) => Promise<Run>;
			backfill: (dag: string, b: BackfillRequest) => Promise<Backfill>;
		};
		onChange?: () => void;
		/** After the DAG was deleted for good. */
		onPurged?: (p: Purged) => void;
	} = $props();

	let partition = $state('');
	let from = $state('');
	let to = $state('');
	let missingOnly = $state(false);
	let message = $state<string | null>(null);
	// The backfill just queued, to follow on its page.
	let backfillId = $state<string | null>(null);
	// Param values by name: a choice starts at its default; a text field
	// empty means the default. A new definition keeps what was entered.
	let values = $state<Record<string, string>>(untrack(() => initialValues(dag)));
	function initialValues(d: DagDetail): Record<string, string> {
		return Object.fromEntries(
			d.params.map((p) => [p.name, p.allowed.length ? (p.default ?? '') : ''])
		);
	}
	// What runs are given: the values that differ from the defaults.
	const given = $derived(
		Object.fromEntries(
			dag.params
				.map((p) => [p.name, (values[p.name] ?? '').trim()] as const)
				.filter(([name, v]) => v !== '' && v !== dag.params.find((p) => p.name === name)?.default)
		)
	);
	const missing = $derived(
		dag.params.some((p) => p.default == null && !(values[p.name] ?? '').trim())
	);

	const partitioned = $derived(dag.partitions != null);
	// An archived DAG can only be restored, or deleted for good.
	const can = (action: string) =>
		dag.allowed.includes(action) && (!dag.archived || action === 'push' || action === 'purge');
	const any = $derived(
		can('pause') ||
			can('trigger') ||
			(partitioned && can('backfill')) ||
			can('push') ||
			(dag.archived && can('purge'))
	);

	function describe(b: Backfill): string {
		const n = b.queued.length;
		let text = `Queued ${n} run${n === 1 ? '' : 's'}`;
		if (b.skipped.length) {
			text += `; skipped ${b.skipped.map((s) => `${s.partition} (${s.reason})`).join(', ')}`;
		}
		return text + '.';
	}
</script>

{#if any}
<section class="actions" aria-label="Actions">
	<div class="row">
		{#if can('push')}
			{#if dag.archived}
				<Confirm
					label="Restore"
					prompt={`Serve ${dag.name} again?`}
					action={() => actions.restore(dag.name)}
					onDone={() => onChange?.()}
				/>
			{:else}
				<Confirm
					danger
					label="Archive"
					prompt={`Stop serving ${dag.name} and hide it? Its runs and versions are kept; pushing it again restores it.`}
					action={() => actions.archive(dag.name)}
					onDone={() => onChange?.()}
				/>
			{/if}
		{/if}
		{#if dag.archived && can('purge')}
			<Confirm
				danger
				label="Delete for good"
				prompt={`Delete ${dag.name} and its whole history (runs, versions, backfills, what it materialized)? This can't be undone.`}
				action={() => actions.purge(dag.name)}
				onDone={(p) => onPurged?.(p as Purged)}
			/>
		{/if}
		{#if can('pause')}
			<Confirm
				label={dag.paused ? 'Unpause' : 'Pause'}
				prompt={dag.paused ? `Let ${dag.name} run again?` : `Stop starting runs of ${dag.name}?`}
				action={() => actions.setPaused(dag.name, !dag.paused)}
				onDone={() => onChange?.()}
			/>
		{/if}
		{#if can('trigger')}
			{#if partitioned}
				<label>Partition <input bind:value={partition} placeholder="e.g. 2026-09-23" /></label>
			{/if}
			<Confirm
				primary
				label="Trigger run"
				prompt={partitioned
					? `Queue a run of ${dag.name} for ${partition}?`
					: `Queue a run of ${dag.name}?`}
				disabled={(partitioned && !partition.trim()) || missing}
				action={() =>
					actions.trigger(dag.name, partitioned ? partition.trim() : undefined, given)}
				onDone={(r) => {
					message = `Queued run ${(r as Run).run_id}.`;
					backfillId = null;
					onChange?.();
				}}
			/>
		{/if}
	</div>
	{#if dag.params.length && (can('trigger') || (partitioned && can('backfill')))}
		<fieldset class="params">
			<legend>Params</legend>
			{#each dag.params as p (p.name)}
				<div class="param">
					<label>
						<code>{p.name}</code>
						{#if p.allowed.length}
							<select bind:value={values[p.name]}>
								{#if p.default == null}<option value="">choose…</option>{/if}
								{#each p.allowed as v (v)}<option value={v}>{v}</option>{/each}
							</select>
						{:else}
							<input
								bind:value={values[p.name]}
								placeholder={p.default ?? 'required'}
								required={p.default == null}
							/>
						{/if}
					</label>
					{#if p.description}<span class="small muted">{p.description}</span>{/if}
				</div>
			{/each}
		</fieldset>
	{/if}
	{#if partitioned && can('backfill')}
		<fieldset>
			<legend>Backfill</legend>
			<label>From <input bind:value={from} placeholder="first partition" /></label>
			<label>To <input bind:value={to} placeholder="last partition" /></label>
			<label><input type="checkbox" bind:checked={missingOnly} /> Only missing partitions</label>
			<Confirm
				label="Backfill"
				prompt={`Queue a run per partition from ${from || 'the first'} to ${to || 'the last'}?`}
				disabled={missing}
				action={() =>
					actions.backfill(dag.name, {
						from: from.trim() || undefined,
						to: to.trim() || undefined,
						missingOnly,
						params: given
					})}
				onDone={(b) => {
					message = describe(b as Backfill);
					backfillId = (b as Backfill).id;
					onChange?.();
				}}
			/>
		</fieldset>
	{/if}
	{#if message}
		<p class="small" role="status">
			{message}
			{#if backfillId}<a href="/backfills/{encodeURIComponent(backfillId)}">Follow it</a>.{/if}
		</p>
	{/if}
</section>
{/if}

<style>
	.actions {
		margin: 1rem 0;
	}
	.row {
		display: flex;
		gap: 0.75rem;
		align-items: center;
		flex-wrap: wrap;
	}
	fieldset {
		display: flex;
		gap: 0.75rem;
		align-items: center;
		flex-wrap: wrap;
		margin-top: 0.75rem;
		border: 1px solid var(--border);
		border-radius: 6px;
	}
	.param {
		display: flex;
		flex-direction: column;
		gap: 0.2rem;
	}
</style>
