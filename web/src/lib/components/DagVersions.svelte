<script lang="ts">
	import type { DagDefinition, DagDetail, DagDiff, DagVersion, PushedDag } from '../api';
	import { formatTime } from '../format';
	import { prefs } from '../prefs.svelte';
	import Confirm from './Confirm.svelte';

	/** A DAG's definitions, newest first; one can be viewed, or made current again. */
	let {
		dag,
		api,
		onChange
	}: {
		dag: DagDetail;
		api: {
			versions: (dag: string) => Promise<DagVersion[]>;
			version: (dag: string, hash: string) => Promise<DagDefinition>;
			activate: (dag: string, hash: string) => Promise<PushedDag>;
			diff: (dag: string, hash: string, against?: string) => Promise<DagDiff>;
		};
		onChange?: () => void;
	} = $props();

	let versions = $state<DagVersion[] | null>(null);
	let error = $state<string | null>(null);
	/** The version whose definition is shown, and that definition. */
	let open = $state<string | null>(null);
	let definition = $state<string | null>(null);
	/** The row whose changes are shown (a version can be several rows). */
	let comparing = $state<number | null>(null);
	let changes = $state<DagDiff | null>(null);
	let changesError = $state<string | null>(null);

	const short = (hash: string) => hash.slice(0, 12);
	const canPush = $derived(dag.allowed.includes('push'));

	async function load(name: string) {
		try {
			versions = await api.versions(name);
			error = null;
		} catch (e) {
			error = (e as Error).message;
		}
	}

	async function toggle(hash: string) {
		if (open === hash) {
			open = null;
			return;
		}
		open = hash;
		definition = null;
		try {
			const d = await api.version(dag.name, hash);
			if (open === hash) definition = JSON.stringify(d.definition, null, 2);
		} catch (e) {
			definition = `Cannot load it: ${(e as Error).message}`;
		}
	}

	/** Shows what row `i` changed from the row below it (the version before). */
	async function compare(i: number) {
		if (comparing === i) {
			comparing = null;
			return;
		}
		comparing = i;
		changes = null;
		changesError = null;
		const list = versions ?? [];
		try {
			const d = await api.diff(dag.name, list[i].dag_hash, list[i + 1]?.dag_hash);
			if (comparing === i) changes = d;
		} catch (e) {
			changesError = (e as Error).message;
		}
	}

	const show = (v: unknown) => (v === null || v === undefined ? '—' : JSON.stringify(v));

	// Again whenever the current version changes (a push, from anywhere).
	$effect(() => {
		void dag.dag_hash;
		load(dag.name);
	});
</script>

{#if error}
	<p class="error small" role="alert">{error}</p>
{:else if versions === null}
	<p class="muted">Loading…</p>
{:else if versions.length === 0}
	<p class="muted">No versions recorded.</p>
{:else}
	<div class="scroll">
		<table>
			<thead>
				<tr><th>Version</th><th>Since</th><th>By</th><th>Tasks</th><th>Schedule</th><th></th></tr>
			</thead>
			<tbody>
				{#each versions as v, i (v.dag_hash + v.registered_at)}
					<tr>
						<th scope="row">
							<code>{short(v.dag_hash)}</code>
							{#if v.current}<span class="tag">current</span>{/if}
						</th>
						<td class="small">{formatTime(v.registered_at, prefs.tz)}</td>
						<td class="small">{v.registered_by}</td>
						<td class="small">{v.task_count}</td>
						<td class="small">{#if v.schedule}<code>{v.schedule}</code>{:else}none{/if}</td>
						<td class="buttons">
							<button aria-expanded={comparing === i} onclick={() => compare(i)}
								>{comparing === i ? 'Hide changes' : 'Changes'}</button
							>
							<button
								aria-expanded={open === v.dag_hash}
								onclick={() => toggle(v.dag_hash)}>{open === v.dag_hash ? 'Hide' : 'View'}</button
							>
							{#if canPush && !v.current}
								<Confirm
									label="Make current"
									prompt={`Make version ${short(v.dag_hash)} of ${dag.name} current? Schedulers switch to it; runs already created keep theirs.`}
									action={() => api.activate(dag.name, v.dag_hash)}
									onDone={() => onChange?.()}
								/>
							{/if}
						</td>
					</tr>
				{/each}
			</tbody>
		</table>
	</div>
	{#if comparing !== null && versions[comparing]}
		<section class="changes" aria-label="Changes in {short(versions[comparing].dag_hash)}">
			{#if changesError}
				<p class="error small" role="alert">{changesError}</p>
			{:else if !changes}
				<p class="muted">Loading…</p>
			{:else}
				<p class="small muted">
					{#if changes.from}Compared with <code>{short(changes.from)}</code>.{:else}The first
						version.{/if}
				</p>
				{#if !changes.fields.length && !changes.tasks_added.length && !changes.tasks_removed.length && !changes.tasks_changed.length}
					<p>No changes.</p>
				{/if}
				<ul>
					{#each changes.fields as f (f.path)}
						<li><code>{f.path}</code>: {show(f.old)} → {show(f.new)}</li>
					{/each}
					{#each changes.tasks_added as t (t)}
						<li class="added">+ task <code>{t}</code></li>
					{/each}
					{#each changes.tasks_removed as t (t)}
						<li class="removed">− task <code>{t}</code></li>
					{/each}
					{#each changes.tasks_changed as t (t.task_id)}
						<li>
							~ task <code>{t.task_id}</code>
							<ul>
								{#each t.fields as f (f.path)}
									<li><code>{f.path}</code>: {show(f.old)} → {show(f.new)}</li>
								{/each}
							</ul>
						</li>
					{/each}
				</ul>
			{/if}
		</section>
	{/if}
	{#if open}
		<section aria-label="Definition {short(open)}">
			<pre>{definition ?? 'Loading…'}</pre>
		</section>
	{/if}
	<p class="small muted">
		A new version is made by <code>sewers push</code>, by <code>sewers serve</code> with DAG files, or
		by making an earlier one current.
	</p>
{/if}

<style>
	.buttons {
		display: flex;
		gap: 0.4rem;
		align-items: center;
		flex-wrap: wrap;
	}
	.changes ul {
		margin: 0.25rem 0;
		padding-left: 1.25rem;
		overflow-wrap: anywhere;
	}
	.added {
		color: var(--accent);
	}
	.removed {
		color: var(--danger);
	}
	pre {
		max-height: 30rem;
		overflow: auto;
		padding: 0.75rem;
		border: 1px solid var(--border);
		border-radius: 6px;
		background: var(--surface-2);
		font-size: 0.85rem;
	}
</style>
