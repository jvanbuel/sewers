<script lang="ts">
	import type { Backfill, BackfillRequest, DagDetail, Run } from '../api';
	import Confirm from './Confirm.svelte';

	let {
		dag,
		actions,
		onChange
	}: {
		dag: DagDetail;
		actions: {
			setPaused: (dag: string, paused: boolean) => Promise<DagDetail>;
			archive: (dag: string) => Promise<DagDetail>;
			restore: (dag: string) => Promise<DagDetail>;
			trigger: (dag: string, partition?: string) => Promise<Run>;
			backfill: (dag: string, b: BackfillRequest) => Promise<Backfill>;
		};
		onChange?: () => void;
	} = $props();

	let partition = $state('');
	let from = $state('');
	let to = $state('');
	let missingOnly = $state(false);
	let message = $state<string | null>(null);

	const partitioned = $derived(dag.partitions != null);
	// An archived DAG can only be restored.
	const can = (action: string) =>
		dag.allowed.includes(action) && (!dag.archived || action === 'push');
	const any = $derived(
		can('pause') || can('trigger') || (partitioned && can('backfill')) || can('push')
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
				disabled={partitioned && !partition.trim()}
				action={() => actions.trigger(dag.name, partitioned ? partition.trim() : undefined)}
				onDone={(r) => {
					message = `Queued run ${(r as Run).run_id}.`;
					onChange?.();
				}}
			/>
		{/if}
	</div>
	{#if partitioned && can('backfill')}
		<fieldset>
			<legend>Backfill</legend>
			<label>From <input bind:value={from} placeholder="first partition" /></label>
			<label>To <input bind:value={to} placeholder="last partition" /></label>
			<label><input type="checkbox" bind:checked={missingOnly} /> Only missing partitions</label>
			<Confirm
				label="Backfill"
				prompt={`Queue a run per partition from ${from || 'the first'} to ${to || 'the last'}?`}
				action={() =>
					actions.backfill(dag.name, {
						from: from.trim() || undefined,
						to: to.trim() || undefined,
						missingOnly
					})}
				onDone={(b) => {
					message = describe(b as Backfill);
					onChange?.();
				}}
			/>
		</fieldset>
	{/if}
	{#if message}<p class="small" role="status">{message}</p>{/if}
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
</style>
