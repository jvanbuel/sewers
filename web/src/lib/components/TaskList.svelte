<script lang="ts">
	import type { TaskRun } from '../api';
	import { duration, formatTime } from '../format';
	import { prefs } from '../prefs.svelte';
	import StateBadge from './StateBadge.svelte';

	let {
		tasks,
		selected,
		onSelect
	}: { tasks: TaskRun[]; selected: string | null; onSelect: (task: string) => void } = $props();

	/** Labels for the kinds of failure worth telling apart. */
	const kinds: Record<string, string> = {
		user: 'user error',
		external: 'external error',
		timeout: 'timeout',
		task: 'task error'
	};
</script>

<table class="stack">
	<thead>
		<tr><th>Task</th><th>State</th><th>Attempts</th><th>Duration</th><th>Error</th></tr>
	</thead>
	<tbody>
		{#each tasks as t (t.task_id)}
			<tr class:selected={t.task_id === selected}>
				<td class="lead"
					><button class="link" onclick={() => onSelect(t.task_id)}>{t.task_id}</button></td
				>
				<td class="end"><StateBadge state={t.state} /></td>
				<td data-label="attempt">{t.try_number}</td>
				<td>{duration(t.started_at ?? null, t.ended_at ?? null)}</td>
				<td class="error small wide">
					{#if t.failure && kinds[t.failure]}<span class="kind">{kinds[t.failure]}</span>{/if}
					{t.last_error ?? ''}
					{#if t.state === 'up_for_retry' && t.retry_at}
						<div class="muted">retries at {formatTime(t.retry_at, prefs.tz)}</div>
					{/if}
				</td>
			</tr>
		{/each}
	</tbody>
</table>

<style>
	.kind {
		font-weight: 600;
		margin-right: 0.4rem;
	}
	tr.selected {
		background: var(--surface-2);
	}
</style>
