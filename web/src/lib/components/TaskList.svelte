<script lang="ts">
	import type { TaskRun } from '../api';
	import { duration } from '../format';
	import StateBadge from './StateBadge.svelte';

	let {
		tasks,
		selected,
		onSelect
	}: { tasks: TaskRun[]; selected: string | null; onSelect: (task: string) => void } = $props();
</script>

<table>
	<thead>
		<tr><th>Task</th><th>State</th><th>Attempts</th><th>Duration</th><th>Error</th></tr>
	</thead>
	<tbody>
		{#each tasks as t (t.task_id)}
			<tr class:selected={t.task_id === selected}>
				<td><button class="link" onclick={() => onSelect(t.task_id)}>{t.task_id}</button></td>
				<td><StateBadge state={t.state} /></td>
				<td>{t.try_number}</td>
				<td>{duration(t.started_at ?? null, t.ended_at ?? null)}</td>
				<td class="error small">{t.last_error ?? ''}</td>
			</tr>
		{/each}
	</tbody>
</table>

<style>
	tr.selected {
		background: var(--surface-2);
	}
</style>
