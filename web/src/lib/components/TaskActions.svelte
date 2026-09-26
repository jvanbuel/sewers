<script lang="ts">
	import type { Run, TaskRun, TaskState } from '../api';
	import Confirm from './Confirm.svelte';

	let {
		run,
		task,
		allowed,
		actions,
		onChange
	}: {
		run: Run;
		task: TaskRun;
		/** What the caller may do to the run's DAG (`DagDetail.allowed`). */
		allowed: string[];
		actions: {
			clear: (run: string, task: string, downstream: boolean) => Promise<Run>;
			mark: (run: string, task: string, state: TaskState) => Promise<Run>;
		};
		onChange?: () => void;
	} = $props();

	const finished = $derived(run.state === 'success' || run.state === 'failed');
	const done = () => onChange?.();
	const canClear = $derived(allowed.includes('clear'));
	const canMark = $derived(allowed.includes('mark'));
</script>

{#if canClear || canMark}
<div class="task-actions" role="group" aria-label="Task {task.task_id}">
	<span class="caption">Task <code>{task.task_id}</code></span>
	{#if finished}
		{#if canClear}
		<Confirm
			label="Clear"
			prompt={`Run ${task.task_id} again?`}
			action={() => actions.clear(run.run_id, task.task_id, false)}
			onDone={done}
		/>
		<Confirm
			label="Clear with downstream"
			prompt={`Run ${task.task_id} and everything after it again?`}
			action={() => actions.clear(run.run_id, task.task_id, true)}
			onDone={done}
		/>
		{/if}
		{#if canMark}
		<Confirm
			label="Mark success"
			prompt={`Mark ${task.task_id} as succeeded?`}
			action={() => actions.mark(run.run_id, task.task_id, 'success')}
			onDone={done}
		/>
		<Confirm
			label="Mark failed"
			prompt={`Mark ${task.task_id} as failed?`}
			danger
			action={() => actions.mark(run.run_id, task.task_id, 'failed')}
			onDone={done}
		/>
		{/if}
	{:else}
		<p class="small muted">Clear or mark tasks once the run has finished.</p>
	{/if}
</div>
{/if}

<style>
	.caption {
		font-size: 0.7rem;
		font-weight: 700;
		text-transform: uppercase;
		letter-spacing: 0.1em;
		color: var(--muted);
		margin-right: 0.25rem;
	}
	.caption code {
		text-transform: none;
		letter-spacing: 0;
		color: var(--text);
		font-size: 0.8rem;
	}
	.task-actions {
		display: flex;
		gap: 0.5rem;
		flex-wrap: wrap;
		align-items: center;
		margin: 0.9rem 0 0.5rem;
	}
</style>
