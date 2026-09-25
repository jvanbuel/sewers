<script lang="ts">
	import type { Grid } from '../api';
	import { stateLabel } from '../format';

	let { grid }: { grid: Grid } = $props();

	const time = (iso: string) =>
		new Date(iso).toLocaleString(undefined, {
			month: 'short',
			day: 'numeric',
			hour: '2-digit',
			minute: '2-digit'
		});
</script>

<div class="scroll">
	<table class="grid">
		<thead>
			<tr>
				<th>Task</th>
				{#each grid.runs as { run } (run.run_id)}
					<th class="col">
						<a href="/runs/{encodeURIComponent(run.run_id)}" title={run.run_id}>
							<span class="cell state-{run.state}"></span>
							<span class="small">{time(run.logical_time)}</span>
						</a>
					</th>
				{/each}
			</tr>
		</thead>
		<tbody>
			{#each grid.tasks as task (task)}
				<tr>
					<th scope="row">{task}</th>
					{#each grid.runs as r (r.run.run_id)}
						{@const cell = r.tasks[task]}
						<td>
							{#if cell}
								{@const label = `${task} in ${r.run.run_id}: ${stateLabel(cell.state)}${
									cell.try_number > 1 ? ` (attempt ${cell.try_number})` : ''
								}`}
								<a
									href="/runs/{encodeURIComponent(r.run.run_id)}?task={encodeURIComponent(task)}"
									aria-label={label}
								>
									<span class="cell state-{cell.state}" title={label}></span>
								</a>
							{/if}
						</td>
					{/each}
				</tr>
			{/each}
		</tbody>
	</table>
</div>

<style>
	.scroll {
		overflow-x: auto;
	}
	.grid td,
	.grid th.col {
		text-align: center;
		padding: 0.2rem;
	}
	.grid th.col a {
		display: grid;
		justify-items: center;
		gap: 0.2rem;
	}
	.cell {
		display: inline-block;
		width: 1.1rem;
		height: 1.1rem;
		border-radius: 4px;
		background: var(--state-bg);
		border: 1px solid var(--state-border);
	}
</style>
