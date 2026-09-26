<script lang="ts">
	import { api, live, session } from '$lib/app.svelte';
	import type { PoolInfo } from '$lib/api';
	import PoolTable from '$lib/components/PoolTable.svelte';

	let pools = $state<PoolInfo[]>([]);
	let error = $state<string | null>(null);

	async function load() {
		try {
			pools = await api.pools();
			error = null;
		} catch (e) {
			error = String((e as Error).message);
		}
	}

	$effect(() => {
		load();
		return live.subscribe((c) => {
			if (c.type === 'pool_changed') load();
		});
	});
</script>

<h1>Pools</h1>
<p class="small muted">
	Shared limits on how many tasks run at once, across every run and scheduler. Tasks join one with
	<code>pool:</code>; waiting tasks get slots by priority, then first come, first served.
</p>
{#if error}<p class="error" role="alert">{error}</p>{/if}
<PoolTable {pools} admin={session.me?.admin ?? false} actions={api} onChange={load} />
