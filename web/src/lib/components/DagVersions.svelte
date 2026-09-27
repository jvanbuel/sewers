<script lang="ts">
	import type { DagDefinition, DagDetail, DagVersion, PushedDag } from '../api';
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
		};
		onChange?: () => void;
	} = $props();

	let versions = $state<DagVersion[] | null>(null);
	let error = $state<string | null>(null);
	/** The version whose definition is shown, and that definition. */
	let open = $state<string | null>(null);
	let definition = $state<string | null>(null);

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
				{#each versions as v (v.dag_hash + v.registered_at)}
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
