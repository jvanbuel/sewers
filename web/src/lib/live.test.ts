import { describe, expect, it } from 'vitest';
import type { ChangeEvent, Grid } from './api';
import { Live, applyToGrid, type EventSourceLike } from './live';

class FakeSource implements EventSourceLike {
	static opened: FakeSource[] = [];
	listeners = new Map<string, ((e: MessageEvent) => void)[]>();
	closed = false;
	constructor(public url: string) {
		FakeSource.opened.push(this);
	}
	addEventListener(type: string, fn: (e: MessageEvent) => void) {
		this.listeners.set(type, [...(this.listeners.get(type) ?? []), fn]);
	}
	close() {
		this.closed = true;
	}
	emit(type: string, data: unknown, id: string) {
		const e = new MessageEvent(type, { data: JSON.stringify(data), lastEventId: id });
		for (const fn of this.listeners.get(type) ?? []) fn(e);
	}
}

const change = (c: Partial<ChangeEvent> & { type: string }, cursor = '1') =>
	({ at: '2026-09-25T00:00:00Z', cursor, ...c }) as ChangeEvent;

describe('Live', () => {
	it('opens one stream, shared by subscribers, and closes it after the last', () => {
		FakeSource.opened = [];
		const live = new Live((url) => new FakeSource(url));
		const a: ChangeEvent[] = [];
		const b: ChangeEvent[] = [];
		const offA = live.subscribe((c) => a.push(c));
		const offB = live.subscribe((c) => b.push(c));
		expect(FakeSource.opened).toHaveLength(1);
		expect(FakeSource.opened[0].url).toBe('/api/v1/events');

		const ev = change({ type: 'run_created', run_id: 'r1', dag: 'd', state: 'queued' }, '7');
		FakeSource.opened[0].emit('run_created', ev, '7');
		expect(a).toEqual([ev]);
		expect(b).toEqual([ev]);
		expect(live.cursor).toBe('7');

		offA();
		expect(FakeSource.opened[0].closed).toBe(false);
		offB();
		expect(FakeSource.opened[0].closed).toBe(true);
	});

	it('passes on every kind of change, including materializations and pools', () => {
		FakeSource.opened = [];
		const live = new Live((url) => new FakeSource(url));
		const got: string[] = [];
		live.subscribe((c) => got.push(c.type));
		const kinds = ['materialized', 'pool_changed', 'dag_paused'] as const;
		for (const kind of kinds) FakeSource.opened[0].emit(kind, change({ type: kind }), '1');
		expect(got).toEqual(kinds);
	});

	it('takes the starting cursor from hello', () => {
		FakeSource.opened = [];
		const live = new Live((url) => new FakeSource(url));
		live.subscribe(() => {});
		FakeSource.opened[0].emit('hello', { cursor: '41' }, '41');
		expect(live.cursor).toBe('41');
	});
});

const grid = (): Grid => ({
	tasks: ['a', 'b'],
	runs: [
		{
			run: {
				run_id: 'r1',
				dag: 'd',
				dag_hash: 'h',
				state: 'running',
				trigger: 'manual',
				params: {},
				logical_time: '2026-09-25T00:00:00Z',
				created_at: '2026-09-25T00:00:00Z'
			},
			tasks: {
				a: { state: 'running', try_number: 1 },
				b: { state: 'pending', try_number: 0 }
			}
		}
	]
});

describe('applyToGrid', () => {
	it('updates a task cell in place', () => {
		const g = grid();
		const next = applyToGrid(
			g,
			'd',
			change({ type: 'task_state', run_id: 'r1', dag: 'd', task_id: 'a', state: 'success', try_number: 1 })
		);
		expect(next).not.toBe('reload');
		expect((next as Grid).runs[0].tasks.a).toEqual({ state: 'success', try_number: 1 });
		expect(g.runs[0].tasks.a.state).toBe('running'), 'the input is not mutated';
	});

	it('updates a run state', () => {
		const next = applyToGrid(
			grid(),
			'd',
			change({ type: 'run_state', run_id: 'r1', dag: 'd', state: 'success' })
		) as Grid;
		expect(next.runs[0].run.state).toBe('success');
	});

	it('asks for a reload when a run of this DAG appears', () => {
		const next = applyToGrid(
			grid(),
			'd',
			change({ type: 'run_created', run_id: 'r2', dag: 'd', state: 'queued' })
		);
		expect(next).toBe('reload');
	});

	it('ignores other DAGs and unrelated changes', () => {
		const g = grid();
		expect(
			applyToGrid(g, 'd', change({ type: 'run_created', run_id: 'x', dag: 'other', state: 'queued' }))
		).toBe(g);
		expect(applyToGrid(g, 'd', change({ type: 'dag_paused', dag: 'd', paused: true }))).toBe(g);
	});
});
