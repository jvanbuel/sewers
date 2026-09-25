import type { ChangeEvent, Grid } from './api';

/** The parts of the browser's `EventSource` used here (tests fake it). */
export interface EventSourceLike {
	addEventListener(type: string, fn: (e: MessageEvent) => void): void;
	close(): void;
}

/** Event names of the change feed (`ChangeEvent.type`). */
const KINDS = [
	'run_created',
	'run_state',
	'task_state',
	'dag_registered',
	'dag_paused',
	'command'
] as const;

/**
 * One connection to `/api/v1/events`, shared by every subscriber and
 * closed when the last one leaves. The browser reconnects by itself and
 * resumes with `Last-Event-ID`, so nothing is missed across blips.
 */
export class Live {
	/** The newest change seen (or the stream's starting point). */
	cursor: string | null = null;
	private source: EventSourceLike | null = null;
	private subscribers = new Set<(change: ChangeEvent) => void>();

	constructor(private open: (url: string) => EventSourceLike) {}

	subscribe(fn: (change: ChangeEvent) => void): () => void {
		this.subscribers.add(fn);
		if (!this.source) this.connect();
		return () => {
			this.subscribers.delete(fn);
			if (this.subscribers.size === 0) {
				this.source?.close();
				this.source = null;
			}
		};
	}

	private connect() {
		const source = this.open('/api/v1/events');
		source.addEventListener('hello', (e) => {
			this.cursor = e.lastEventId || JSON.parse(e.data).cursor;
		});
		for (const kind of KINDS) {
			source.addEventListener(kind, (e) => {
				const change = JSON.parse(e.data) as ChangeEvent;
				this.cursor = e.lastEventId || change.cursor;
				for (const fn of this.subscribers) fn(change);
			});
		}
		this.source = source;
	}
}

/**
 * `grid` (of DAG `dag`) after `change`: a new grid when a shown run or
 * task changed, `'reload'` when a run of this DAG appeared (the grid
 * needs its full row set), or `grid` itself when the change is elsewhere.
 */
export function applyToGrid(grid: Grid, dag: string, change: ChangeEvent): Grid | 'reload' {
	switch (change.type) {
		case 'run_created':
			return change.dag === dag ? 'reload' : grid;
		case 'run_state': {
			if (!grid.runs.some((r) => r.run.run_id === change.run_id)) return grid;
			return {
				...grid,
				runs: grid.runs.map((r) =>
					r.run.run_id === change.run_id ? { ...r, run: { ...r.run, state: change.state } } : r
				)
			};
		}
		case 'task_state': {
			if (!grid.runs.some((r) => r.run.run_id === change.run_id)) return grid;
			return {
				...grid,
				runs: grid.runs.map((r) =>
					r.run.run_id === change.run_id
						? {
								...r,
								tasks: {
									...r.tasks,
									[change.task_id]: { state: change.state, try_number: change.try_number }
								}
							}
						: r
				)
			};
		}
		default:
			return grid;
	}
}
