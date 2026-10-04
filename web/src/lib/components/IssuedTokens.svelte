<script lang="ts">
	/** The tokens an attempt was issued (workload identity), refreshes
	 *  included: whom each was for, when, and which key signed it. Never
	 *  the tokens themselves. */
	import type { IssuedToken } from '$lib/api';
	import { formatTime } from '$lib/format';
	import { prefs } from '$lib/prefs.svelte';

	let { tokens, tryNumber }: { tokens: IssuedToken[]; tryNumber: number } = $props();

	const mine = $derived(tokens.filter((t) => t.try_number === tryNumber));
	const heading = $derived(`Tokens attempt ${tryNumber} was issued`);
</script>

{#if mine.length}
	<section class="slab" aria-label={heading}>
		<details>
			<summary
				><h3>{heading}</h3>
				<span class="muted small">{mine.length} token{mine.length === 1 ? '' : 's'}, as {mine[0].subject}</span></summary
			>
			<div class="scroll">
				<table>
					<thead>
						<tr><th>For</th><th>Issued</th><th>Expires</th><th>Key</th><th>Id</th></tr>
					</thead>
					<tbody>
						{#each mine as t (t.jti)}
							<tr>
								<td><code>{t.audience}</code></td>
								<td>{formatTime(t.issued_at, prefs.tz)}</td>
								<td>{formatTime(t.expires_at, prefs.tz)}</td>
								<td><code title={t.kid}>{t.kid.slice(0, 8)}</code></td>
								<td><code class="small">{t.jti}</code></td>
							</tr>
						{/each}
					</tbody>
				</table>
			</div>
		</details>
	</section>
{/if}

<style>
	section {
		padding: 0.75rem 1rem;
		margin: 1rem 0;
	}
	summary {
		cursor: pointer;
		display: flex;
		flex-wrap: wrap;
		align-items: baseline;
		gap: 0.25rem 0.75rem;
	}
	h3 {
		display: inline;
		margin: 0;
		font-size: 0.95rem;
		font-weight: 650;
	}
	.scroll {
		overflow-x: auto;
		margin-top: 0.5rem;
	}
	td code {
		overflow-wrap: anywhere;
	}
</style>
