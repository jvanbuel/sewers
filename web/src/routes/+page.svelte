<script lang="ts">
	import { api, live } from '$lib/app.svelte';
	import type { DagSummary } from '$lib/api';
	import DagList from '$lib/components/DagList.svelte';

	let dags = $state<DagSummary[] | null>(null);
	let error = $state<string | null>(null);
	let archived = $state(false);

	async function load() {
		try {
			dags = await api.dags({ archived });
		} catch (e) {
			error = String((e as Error).message);
		}
	}

	$effect(() => {
		load();
		// Any run or DAG change may alter a row; reload at most twice a second.
		let pending: ReturnType<typeof setTimeout> | undefined;
		const off = live.subscribe(() => {
			pending ??= setTimeout(() => {
				pending = undefined;
				load();
			}, 500);
		});
		return () => {
			off();
			clearTimeout(pending);
		};
	});
</script>

<h1>DAGs</h1>
<label class="small"
	><input type="checkbox" bind:checked={archived} onchange={() => load()} /> Show archived</label
>
{#if error}<p class="error" role="alert">{error}</p>{/if}
{#if dags}<DagList {dags} />{:else if !error}<p class="muted">Loading…</p>{/if}
