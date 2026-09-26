<script lang="ts">
	import type { Run, TaskRun, TaskState } from '../api';
	import Confirm from './Confirm.svelte';

	let {
		run,
		task,
		actions,
		onChange
	}: {
		run: Run;
		task: TaskRun;
		actions: {
			clear: (run: string, task: string, downstream: boolean) => Promise<Run>;
			mark: (run: string, task: string, state: TaskState) => Promise<Run>;
		};
		onChange?: () => void;
	} = $props();

	const finished = $derived(run.state === 'success' || run.state === 'failed');
	const done = () => onChange?.();
</script>

<div class="task-actions">
	{#if finished}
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
	{:else}
		<p class="small muted">Clear or mark tasks once the run has finished.</p>
	{/if}
</div>

<style>
	.task-actions {
		display: flex;
		gap: 0.5rem;
		flex-wrap: wrap;
		align-items: center;
		margin: 0.5rem 0;
	}
</style>
