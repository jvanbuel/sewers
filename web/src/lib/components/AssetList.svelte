<script lang="ts">
	import type { Asset } from '../api';

	let { assets }: { assets: Asset[] } = $props();
</script>

{#if assets.length}
	<table>
		<thead>
			<tr><th>Asset</th><th>Written by</th><th>Partitions</th><th>Description</th></tr>
		</thead>
		<tbody>
			{#each assets as a (a.key)}
				<tr>
					<td><a href="/assets/{encodeURIComponent(a.key)}">{a.key}</a></td>
					<td>
						{#if a.producer}<a href="/dags/{encodeURIComponent(a.producer)}">{a.producer}</a>
						{:else}<span class="tag">external</span>{/if}
					</td>
					<td class="small">{a.partitions ?? 'unpartitioned'}</td>
					<td class="small muted">{a.description ?? ''}</td>
				</tr>
			{/each}
		</tbody>
	</table>
{:else}
	<p class="muted">
		No assets yet. DAG tasks declare the assets they write with <code>outputs:</code>.
	</p>
{/if}
