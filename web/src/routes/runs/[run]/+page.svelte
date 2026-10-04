<script lang="ts">
	import Breadcrumb from '$lib/components/Breadcrumb.svelte';
	import { goto } from '$app/navigation';
	import { page } from '$app/state';
	import { api, live } from '$lib/app.svelte';
	import type { Graph, IssuedToken, Run, TaskRun } from '$lib/api';
	import GraphView from '$lib/components/GraphView.svelte';
	import LogView from '$lib/components/LogView.svelte';
	import RunActions from '$lib/components/RunActions.svelte';
	import TaskActions from '$lib/components/TaskActions.svelte';
	import DispatchedWith from '$lib/components/DispatchedWith.svelte';
	import IssuedTokens from '$lib/components/IssuedTokens.svelte';
	import StateBadge from '$lib/components/StateBadge.svelte';
	import TaskList from '$lib/components/TaskList.svelte';
	import { duration, formatTime } from '$lib/format';
	import { prefs } from '$lib/prefs.svelte';

	const runId = $derived(page.params.run ?? '');
	const selected = $derived(page.url.searchParams.get('task'));
	let run = $state<Run | null>(null);
	let tasks = $state<TaskRun[]>([]);
	let graph = $state<Graph | null>(null);
	/** What the caller may do to the run's DAG. */
	let allowed = $state<string[]>([]);
	let attempt = $state<number | null>(null);
	/** The selected task's tokens, when its attempts had an identity. */
	let tokens = $state<IssuedToken[]>([]);
	let error = $state<string | null>(null);

	const states = $derived(Object.fromEntries(tasks.map((t) => [t.task_id, t.state])));
	const task = $derived(tasks.find((t) => t.task_id === selected) ?? null);
	const shownAttempt = $derived(attempt ?? task?.try_number ?? 0);

	async function load(id: string) {
		try {
			[run, tasks] = await Promise.all([api.run(id), api.tasks(id)]);
			if (!graph && run) {
				const dag = run.dag;
				[graph, allowed] = await Promise.all([
					api.graph(dag).catch(() => null),
					api
						.dag(dag)
						.then((d) => d.allowed)
						.catch(() => [])
				]);
			}
		} catch (e) {
			error = String((e as Error).message);
		}
	}

	$effect(() => {
		const id = runId;
		graph = null;
		load(id);
		return live.subscribe((c) => {
			if ((c.type === 'task_state' || c.type === 'run_state') && c.run_id === id) load(id);
		});
	});

	// Tokens are only issued to attempts with an identity: ask then.
	$effect(() => {
		const [id, t, identity] = [runId, task?.task_id, task?.dispatched_with?.identity];
		if (!t || !identity) {
			tokens = [];
			return;
		}
		api.tokens(id, t)
			.then((list) => (tokens = list))
			.catch(() => (tokens = []));
	});

	function select(taskId: string) {
		attempt = null;
		const url = new URL(page.url);
		url.searchParams.set('task', taskId);
		goto(url, { replaceState: true, noScroll: true, keepFocus: true });
	}
</script>

{#if error}
	<p class="error" role="alert">{error}</p>
{:else if run}
	<header class="page-head">
		<Breadcrumb
			trail={[
				{ href: '/', label: 'DAGs' },
				{ href: `/dags/${encodeURIComponent(run.dag)}`, label: run.dag }
			]}
		/>
		<h1 class="run-id">{run.run_id} <span class="run-state"><StateBadge state={run.state} /></span></h1>
		<p class="small muted">
			for {formatTime(run.logical_time, prefs.tz)} · {run.trigger}
			{#if run.partition}· partition <code>{run.partition}</code>{/if}
			{#if run.started_at}· took {duration(run.started_at, run.ended_at ?? null)}{/if}
		</p>
		{#if Object.keys(run.params ?? {}).length}
			<p class="small" aria-label="Params">
				{#each Object.entries(run.params) as [name, value] (name)}
					<code>{name}={value}</code>{' '}
				{/each}
			</p>
		{/if}
	</header>
	<RunActions {run} {allowed} cancel={api.cancel} onChange={() => load(runId)} />
	{#if graph}<GraphView {graph} {states} onSelect={select} />{/if}
	<h2>Tasks</h2>
	<TaskList {tasks} {selected} onSelect={select} />
	{#if task}
		<TaskActions {run} {task} {allowed} actions={api} onChange={() => load(runId)} />
		<DispatchedWith settings={task.dispatched_with} tryNumber={task.try_number} />
		<IssuedTokens {tokens} tryNumber={shownAttempt} />
		<h2>
			Log of {task.task_id}
			{#if task.try_number > 1}
				<select bind:value={attempt} aria-label="Attempt">
					{#each Array.from({ length: task.try_number }, (_, i) => task.try_number - i) as n (n)}
						<option value={n === task.try_number ? null : n}>attempt {n}</option>
					{/each}
				</select>
			{/if}
		</h2>
		{#if shownAttempt > 0}
			{#key `${task.task_id}/${shownAttempt}`}
				<LogView read={(offset) => api.log(run!.run_id, task.task_id, shownAttempt, offset)} />
			{/key}
		{:else}
			<p class="muted">Not started yet.</p>
		{/if}
	{/if}
{:else}
	<p class="muted">Loading…</p>
{/if}

<style>
	/* Run ids are identifiers: set them like the rest of the data. */
	.run-id {
		font-family: var(--font-mono);
		font-weight: 500;
		font-size: 1.35rem;
		letter-spacing: 0;
		display: flex;
		flex-wrap: wrap;
		align-items: center;
		gap: 0.6rem;
	}
</style>
