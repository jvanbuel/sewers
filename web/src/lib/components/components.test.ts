import { fireEvent, render, screen, waitFor } from '@testing-library/svelte';
import { describe, expect, it, vi } from 'vitest';
import { ApiError, type DagSummary, type Grid, type Run, type TaskRun } from '../api';
import DagList from './DagList.svelte';
import GraphView from './GraphView.svelte';
import GridView from './GridView.svelte';
import LogView from './LogView.svelte';
import Login from './Login.svelte';
import TaskList from './TaskList.svelte';

const run = (id: string, state: Run['state']): Run => ({
	run_id: id,
	dag: 'etl',
	dag_hash: 'h',
	state,
	trigger: 'schedule',
	logical_time: '2026-09-25T03:00:00Z',
	created_at: '2026-09-25T03:00:00Z',
	started_at: '2026-09-25T03:00:01Z',
	ended_at: state === 'running' ? null : '2026-09-25T03:00:42Z'
});

describe('Login', () => {
	it('exchanges the token for a session', async () => {
		const login = vi.fn(async () => undefined);
		const onLogin = vi.fn();
		render(Login, { login, onLogin });
		await fireEvent.input(screen.getByLabelText(/token/i), { target: { value: 's3cret' } });
		await fireEvent.click(screen.getByRole('button', { name: /log in/i }));
		await waitFor(() => expect(onLogin).toHaveBeenCalled());
		expect(login).toHaveBeenCalledWith('s3cret');
	});

	it('says when the token is wrong', async () => {
		const login = vi.fn(async () => {
			throw new ApiError(401, 'wrong token');
		});
		const onLogin = vi.fn();
		render(Login, { login, onLogin });
		await fireEvent.input(screen.getByLabelText(/token/i), { target: { value: 'nope' } });
		await fireEvent.click(screen.getByRole('button', { name: /log in/i }));
		expect(await screen.findByRole('alert')).toHaveTextContent('wrong token');
		expect(onLogin).not.toHaveBeenCalled();
	});
});

describe('DagList', () => {
	const dags: DagSummary[] = [
		{
			name: 'etl',
			description: 'Nightly load',
			schedule: '0 3 * * *',
			paused: false,
			max_active_runs: 1,
			task_count: 4,
			registered_by: 's1',
			registered_at: '2026-09-25T00:00:00Z',
			last_seen_at: '2026-09-25T00:00:00Z',
			next_fire: '2026-09-26T03:00:00Z',
			latest_run: run('etl__1', 'failed')
		},
		{
			name: 'adhoc',
			paused: true,
			max_active_runs: 1,
			task_count: 1,
			registered_by: 's1',
			registered_at: '2026-09-25T00:00:00Z',
			last_seen_at: '2026-09-25T00:00:00Z'
		}
	];

	it('links each DAG and shows its schedule and latest run', () => {
		render(DagList, { dags });
		expect(screen.getByRole('link', { name: 'etl' })).toHaveAttribute('href', '/dags/etl');
		expect(screen.getByText('0 3 * * *')).toBeInTheDocument();
		expect(screen.getByText('Nightly load')).toBeInTheDocument();
		expect(screen.getByText('failed')).toBeInTheDocument();
		expect(screen.getByText('paused')).toBeInTheDocument();
	});

	it('says when there is nothing yet', () => {
		render(DagList, { dags: [] });
		expect(screen.getByText(/no dags/i)).toBeInTheDocument();
	});
});

describe('GridView', () => {
	const grid: Grid = {
		tasks: ['extract', 'load'],
		runs: [
			{
				run: run('etl__2', 'running'),
				tasks: {
					extract: { state: 'success', try_number: 1 },
					load: { state: 'running', try_number: 2 }
				}
			},
			{
				run: run('etl__1', 'failed'),
				tasks: {
					extract: { state: 'failed', try_number: 3 },
					load: { state: 'upstream_failed', try_number: 0 }
				}
			}
		]
	};

	it('shows tasks by run, each cell linking to its run', () => {
		render(GridView, { grid });
		const rows = screen.getAllByRole('row');
		expect(rows[1]).toHaveTextContent('extract');
		expect(rows[2]).toHaveTextContent('load');
		const cell = screen.getByTitle('load in etl__2: running (attempt 2)');
		expect(cell.closest('a')).toHaveAttribute('href', '/runs/etl__2?task=load');
		expect(screen.getByTitle('load in etl__1: upstream failed')).toBeInTheDocument();
	});
});

describe('GraphView', () => {
	it('draws a node per task, coloured by its state', () => {
		const { container } = render(GraphView, {
			graph: {
				nodes: [
					{ id: 'a', runner: 'process' },
					{ id: 'b', runner: 'wasm' }
				],
				edges: [{ from: 'a', to: 'b' }]
			},
			states: { a: 'success', b: 'running' }
		});
		const nodes = container.querySelectorAll('[data-task]');
		expect(nodes).toHaveLength(2);
		expect(container.querySelector('[data-task="a"]')).toHaveAttribute('data-state', 'success');
		expect(container.querySelector('[data-task="b"]')).toHaveAttribute('data-state', 'running');
		expect(container.querySelectorAll('path[data-edge]')).toHaveLength(1);
	});
});

describe('TaskList', () => {
	const tasks: TaskRun[] = [
		{
			task_id: 'extract',
			state: 'failed',
			try_number: 2,
			started_at: '2026-09-25T03:00:00Z',
			ended_at: '2026-09-25T03:00:05Z',
			last_error: 'exit status 1'
		},
		{ task_id: 'load', state: 'upstream_failed', try_number: 0 }
	];

	it('shows each task with its attempts and error', async () => {
		const onSelect = vi.fn();
		render(TaskList, { tasks, selected: null, onSelect });
		expect(screen.getByText('exit status 1')).toBeInTheDocument();
		expect(screen.getByText('5s')).toBeInTheDocument();
		expect(screen.getByText('upstream failed')).toBeInTheDocument();
		await fireEvent.click(screen.getByRole('button', { name: 'extract' }));
		expect(onSelect).toHaveBeenCalledWith('extract');
	});
});

describe('LogView', () => {
	it('reads the log piece by piece until it is complete', async () => {
		const pieces = [
			{ text: 'one\n', next: 4, complete: false },
			{ text: '', next: 4, complete: false },
			{ text: 'two\n', next: 8, complete: true }
		];
		const read = vi.fn(async (_offset: number) => pieces.shift()!);
		render(LogView, { read, pollMs: 5 });
		await waitFor(() => expect(screen.getByTestId('log')).toHaveTextContent('one two'));
		expect(await screen.findByText(/end of log/i)).toBeInTheDocument();
		expect(read.mock.calls.map((c) => c[0])).toEqual([0, 4, 4]);
		// Complete: no more reads.
		await new Promise((r) => setTimeout(r, 30));
		expect(read).toHaveBeenCalledTimes(3);
	});

	it('shows why a log cannot be read', async () => {
		const read = vi.fn(async () => {
			throw new ApiError(501, 'this API has no log store');
		});
		render(LogView, { read, pollMs: 5 });
		expect(await screen.findByRole('alert')).toHaveTextContent('no log store');
	});
});
