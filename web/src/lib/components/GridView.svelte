<script lang="ts">
	import type { Grid } from '../api';
	import { columnLabels, duration, durationDepths, formatTime, stateLabel } from '../format';
	import { prefs } from '../prefs.svelte';
	import StateMark from './StateMark.svelte';

	let { grid }: { grid: Grid } = $props();
	const labels = $derived(columnLabels(grid.runs.map((r) => r.run), prefs.tz));

	/** How long a finished attempt took, in ms. */
	const took = (c: { started_at?: string | null; ended_at?: string | null }) =>
		c.started_at && c.ended_at ? Date.parse(c.ended_at) - Date.parse(c.started_at) : null;
	/** Per task, per run: how deep to shade its success, against the
	 *  task's other successes in view. */
	const depths = $derived(
		Object.fromEntries(
			grid.tasks.map((task) => {
				const cells = grid.runs.map((r) => r.tasks[task]);
				const ds = durationDepths(
					cells.map((c) => (c?.state === 'success' ? took(c) : null))
				);
				return [task, ds];
			})
		)
	);
</script>

<div class="scroll slab">
	<table class="grid">
		<thead>
			<tr>
				<th>Task</th>
				{#each grid.runs as { run }, i (run.run_id)}
					{@const label = labels[i]}
					<th class="col" class:new-day={label.day !== null}>
						<a
							href="/runs/{encodeURIComponent(run.run_id)}"
							title={run.partition
								? `${run.run_id} (partition ${run.partition})`
								: `${run.run_id} (${formatTime(run.logical_time, prefs.tz)})`}
						>
							<span class="cell state-{run.state}"><StateMark state={run.state} /></span>
							<span class="label"
								><span class="day">{label.day ?? ''}</span>
								<span class="time">{label.time}</span></span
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
					{#each grid.runs as r, i (r.run.run_id)}
						{@const cell = r.tasks[task]}
						<td>
							{#if cell}
								{@const depth = depths[task][i]}
								{@const label = `${task} in ${r.run.run_id}: ${stateLabel(cell.state)}${
									cell.try_number > 1 ? ` (attempt ${cell.try_number})` : ''
								}${depth !== null ? `, took ${duration(cell.started_at ?? null, cell.ended_at ?? null)}` : ''}`}
								<a
									href="/runs/{encodeURIComponent(r.run.run_id)}?task={encodeURIComponent(task)}"
									aria-label={label}
								>
									<span
										class="cell state-{cell.state}"
										class:shaded={depth !== null}
										class:deep={depth !== null && depth > 0.55}
										class:pulse={cell.state === 'running'}
										data-depth={depth}
										style:--depth={depth}
										title={label}><StateMark state={cell.state} /></span
									>
								</a>
							{/if}
						</td>
					{/each}
				</tr>
			{/each}
		</tbody>
	</table>
</div>
<p class="legend small muted">
	<span class="swatch shaded" style:--depth="0"></span> quick
	<span class="ramp" aria-hidden="true"></span>
	<span class="swatch shaded deep" style:--depth="1"></span> slow: how long each success took,
	against the task's other runs here (log scale). Running tasks pulse.
</p>

<style>
	/* A logbook: a row per task, a column per run, and a cover per task
	   in each run, painted by state. (The pipes are in the graph view:
	   they join different tasks, not one task's runs.) */
	.scroll {
		overflow-x: auto;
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
	.grid th.col a {
		display: grid;
		justify-items: center;
		gap: 0.3rem;
		text-decoration: none;
	}
	/* The day over the time, shown only where a new day begins. */
	.label {
		display: grid;
		white-space: nowrap;
		font-family: var(--font-mono);
		font-size: 0.72rem;
		font-weight: 500;
		line-height: 1.3;
		color: var(--muted);
		text-transform: none;
		letter-spacing: 0;
	}
	.day {
		min-height: 1.3em;
		color: var(--text);
	}
	/* A hairline where a new day begins (not before the first column). */
	th.col.new-day:not(:nth-child(2)) {
		box-shadow: inset 1px 0 0 var(--border);
	}
	a:hover .label {
		color: var(--accent);
	}
	/* A manhole cover, with the state drawn on it. */
	.cell {
		display: inline-grid;
		place-items: center;
		width: 1.4rem;
		height: 1.4rem;
		border-radius: 50%;
		background: var(--state-bg);
		border: 2px solid var(--state-border);
		font-size: 0.95rem;
		vertical-align: middle;
		transition: transform 0.15s cubic-bezier(0.2, 0.7, 0.3, 1);
	}
	/* A success, shaded by how long it took: shallow water for its
	   quickest runs, deep for its slowest. */
	.cell.shaded,
	.swatch.shaded {
		background: color-mix(in oklab, var(--deep) calc(var(--depth) * 100%), var(--shallow));
		border-color: color-mix(in oklab, var(--deep) calc(var(--depth) * 100%), var(--shallow-edge));
	}
	.cell.deep {
		--state-fg: var(--deep-ink);
	}
	/* Still running: a slow, steady pulse. */
	.cell.pulse {
		animation: pulse 1.8s ease-in-out infinite;
	}
	@keyframes pulse {
		0% {
			box-shadow: 0 0 0 0 color-mix(in srgb, var(--state-border) 70%, transparent);
		}
		70%,
		100% {
			box-shadow: 0 0 0 7px transparent;
		}
	}
	.legend {
		display: flex;
		flex-wrap: wrap;
		align-items: center;
		gap: 0.35rem;
		margin: 0.6rem 0 0;
	}
	.swatch {
		display: inline-block;
		width: 0.9rem;
		height: 0.9rem;
		border-radius: 50%;
		border: 2px solid;
	}
	.ramp {
		display: inline-block;
		width: 3.5rem;
		height: 0.5rem;
		border-radius: 3px;
		background: linear-gradient(90deg, var(--shallow), var(--deep));
	}
	/* Room for a finger on phones, without spreading the grid on desks. */
	@media (pointer: coarse) {
		.grid td a,
		.grid th.col a {
			display: inline-grid;
			min-width: 2.75rem;
			min-height: 2.75rem;
			place-items: center;
		}
	}
	td a:hover .cell,
	th a:hover .cell {
		transform: scale(1.18);
	}
</style>
