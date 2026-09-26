<script lang="ts">
	import type { Grid } from '../api';
	import { formatTime, shortKey, stateLabel } from '../format';
	import { prefs } from '../prefs.svelte';

	let { grid }: { grid: Grid } = $props();
</script>

<div class="scroll">
	<table class="grid">
		<thead>
			<tr>
				<th>Task</th>
				{#each grid.runs as { run } (run.run_id)}
					<th class="col">
						<a
							href="/runs/{encodeURIComponent(run.run_id)}"
							title={run.partition
								? `${run.run_id} (partition ${run.partition})`
								: `${run.run_id} (${formatTime(run.logical_time, prefs.tz)})`}
						>
							<span class="cell state-{run.state}"></span>
							<span class="small label"
								>{run.partition
									? shortKey(run.partition)
									: formatTime(run.logical_time, prefs.tz, 'short')}</span
							>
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
	/* A plan-view drawing: each task is a pipe, each run a manhole cover
	   on it, painted by state. */
	.scroll {
		overflow-x: auto;
		background: var(--surface);
		border: 1px solid var(--border);
		border-radius: 8px;
		padding: 0.5rem 0.75rem 0.75rem;
	}
	.grid {
		width: auto;
		border-collapse: separate;
		border-spacing: 0;
	}
	.grid tbody tr:hover {
		background: none;
	}
	.grid th,
	.grid td {
		border: 0;
	}
	.grid tbody th {
		font-family: var(--font-mono);
		font-size: 0.82rem;
		font-weight: 500;
		color: var(--text);
		text-transform: none;
		letter-spacing: 0;
		padding: 0.35rem 1rem 0.35rem 0.25rem;
		white-space: nowrap;
	}
	.grid td,
	.grid th.col {
		text-align: center;
		padding: 0.35rem 0.55rem;
		position: relative;
	}
	/* The pipe running through each task's row. */
	.grid tbody td::before {
		content: '';
		position: absolute;
		left: 0;
		right: 0;
		top: 50%;
		height: 4px;
		margin-top: -2px;
		background: var(--pipe);
	}
	.grid tbody td:last-child::before {
		right: 50%;
	}
	.grid th.col a {
		display: grid;
		justify-items: center;
		gap: 0.3rem;
		text-decoration: none;
	}
	.label {
		white-space: nowrap;
		font-family: var(--font-mono);
		font-size: 0.72rem;
		font-weight: 500;
		color: var(--muted);
		text-transform: none;
		letter-spacing: 0;
	}
	a:hover .label {
		color: var(--accent);
	}
	.cell {
		position: relative;
		display: inline-block;
		width: 1.25rem;
		height: 1.25rem;
		border-radius: 50%;
		background: var(--state-bg);
		border: 2px solid var(--state-border);
		/* The cover's inner ring. */
		box-shadow: inset 0 0 0 2px var(--state-bg), inset 0 0 0 3px var(--state-border);
		vertical-align: middle;
		transition: transform 0.12s;
	}
	td a:hover .cell,
	th a:hover .cell {
		transform: scale(1.18);
	}
</style>
