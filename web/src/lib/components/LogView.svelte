<script lang="ts">
	import { ApiError, type LogPiece } from '../api';

	let { read, pollMs = 1000 }: { read: (offset: number) => Promise<LogPiece>; pollMs?: number } =
		$props();

	let text = $state('');
	let complete = $state(false);
	let error = $state<string | null>(null);

	// Reads from where the last piece ended until the attempt is over.
	$effect(() => {
		const fetchPiece = read;
		const every = pollMs;
		let stopped = false;
		text = '';
		complete = false;
		error = null;
		(async () => {
			let offset = 0;
			while (!stopped) {
				try {
					const piece = await fetchPiece(offset);
					if (stopped) return;
					text += piece.text;
					offset = piece.next;
					if (piece.complete) {
						complete = true;
						return;
					}
				} catch (e) {
					if (!stopped) error = e instanceof ApiError ? e.message : String(e);
					return;
				}
				await new Promise((r) => setTimeout(r, every));
			}
		})();
		return () => {
			stopped = true;
		};
	});
</script>

{#if error}
	<p class="error" role="alert">{error}</p>
{:else}
	<pre class="log" data-testid="log">{text}</pre>
	<p class="muted small">{complete ? 'End of log.' : 'Following…'}</p>
{/if}

<style>
	.log {
		background: var(--iron);
		color: var(--iron-text);
		border-radius: 8px;
		padding: 0.9rem 1rem;
		max-height: 60vh;
		overflow: auto;
		white-space: pre-wrap;
		margin: 0;
		font-size: 0.82rem;
		line-height: 1.6;
	}
</style>
