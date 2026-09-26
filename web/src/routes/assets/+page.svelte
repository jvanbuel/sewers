<script lang="ts">
	import { api } from '$lib/app.svelte';
	import type { Asset } from '$lib/api';
	import AssetList from '$lib/components/AssetList.svelte';

	let assets = $state<Asset[] | null>(null);
	let error = $state<string | null>(null);

	$effect(() => {
		api.assets().then(
			(a) => (assets = a),
			(e) => (error = String((e as Error).message))
		);
	});
</script>

<h1>Assets</h1>
{#if error}
	<p class="error" role="alert">{error}</p>
{:else if assets}
	<AssetList {assets} />
{:else}
	<p class="muted">Loading…</p>
{/if}
