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
				<th class="corner">Run</th>
				{#each grid.runs as { run }, i (run.run_id)}
					{@const label = labels[i]}
					<th class="col" class:new-day={label.day !== null}>
						<a
							href="/runs/{encodeURIComponent(run.run_id)}"
							title={run.partition
								? `${run.run_id} (partition ${run.partition})`
								: `${run.run_id} (${formatTime(run.logical_time, prefs.tz)})`}
						>
							<span class="label"
								>{#if label.day}<span class="day">{label.day}</span>{' '}{/if}<span
									class="time">{label.time}</span
								></span
							>
							<span class="cell state-{run.state}"><StateMark state={run.state} /></span>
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
										title={label}
											>{#if cell.state !== 'success'}<StateMark state={cell.state} />{/if}</span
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
	/* A heatmap: a row per task, a column per run, a tile per task in each
	   run. A success is a plain tile shaded by how long it took; every
	   other state is drawn on its tile. */
	.scroll {
		overflow-x: auto;
		padding: 0.75rem 1rem 1rem;
	}
	.grid {
		width: auto;
		border-collapse: separate;
		border-spacing: 3px;
	}
	.grid tbody tr:hover {
		background: none;
	}
	.grid th,
	.grid td {
		border: 0;
		padding: 0;
	}
	.grid thead th {
		vertical-align: bottom;
		padding-bottom: 6px;
	}
	/* Names the row of run tiles beside it. */
	.corner {
		font-size: 0.82rem;
		font-weight: 600;
		color: var(--muted);
		text-align: left;
		padding-right: 0.9rem;
		line-height: 24px;
	}

	.grid tbody th {
		font-family: var(--font-mono);
		font-size: 0.82rem;
		font-weight: 500;
		color: var(--text);
		padding-right: 0.9rem;
		white-space: nowrap;
	}
	.grid th.col a {
		display: grid;
		justify-items: center;
		gap: 0.35rem;
		text-decoration: none;
	}
	.grid td a {
		display: block;
	}
	/* Times read upwards, so a column is only a tile wide. */
	.label {
		writing-mode: vertical-rl;
		transform: rotate(180deg);
		white-space: nowrap;
		font-family: var(--font-mono);
		font-size: 0.72rem;
		font-weight: 500;
		line-height: 1;
		color: var(--muted);
	}
	.day {
		color: var(--text);
		font-weight: 600;
	}
	/* A hairline where a new day begins (not before the first column). */
	th.col.new-day:not(:nth-child(2)) {
		box-shadow: -2px 0 0 var(--border);
	}
	a:hover .label {
		color: var(--accent);
	}
	.cell {
		display: grid;
		place-items: center;
		width: 24px;
		height: 24px;
		border-radius: 4px;
		background: var(--state-bg);
		box-shadow: inset 0 0 0 1.5px var(--state-border);
		font-size: 0.9rem;
	}
	/* A success, shaded by how long it took: shallow for its quickest
	   runs, deep for its slowest. No outline: the fill is the message. */
	.cell.shaded,
	.swatch.shaded {
		background: color-mix(in oklab, var(--deep) calc(var(--depth) * 100%), var(--shallow));
		box-shadow: none;
	}
	.cell.deep {
		--state-fg: var(--deep-ink);
	}
	td a:hover .cell,
	th a:hover .cell,
	a:focus-visible .cell {
		outline: 2px solid var(--text);
		outline-offset: 1px;
	}
	/* Still running: a slow, steady pulse. */
	.cell.pulse {
		animation: pulse 1.8s ease-in-out infinite;
	}
	@keyframes pulse {
		0% {
			box-shadow:
				inset 0 0 0 1.5px var(--state-border),
				0 0 0 0 color-mix(in srgb, var(--state-border) 70%, transparent);
		}
		70%,
		100% {
			box-shadow:
				inset 0 0 0 1.5px var(--state-border),
				0 0 0 6px transparent;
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
		border-radius: 3px;
	}
	.ramp {
		display: inline-block;
		width: 3.5rem;
		height: 0.9rem;
		border-radius: 3px;
		background: linear-gradient(90deg, var(--shallow), var(--deep));
	}
</style>
