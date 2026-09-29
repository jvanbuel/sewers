<script lang="ts">
	import type { Backfill } from '../api';

	let { progress }: { progress: Backfill['progress'] } = $props();
	const total = $derived(progress.queued + progress.running + progress.success + progress.failed);
	const pct = (n: number) => (total ? (100 * n) / total : 0);
	const text = $derived(
		[
			`${progress.success}/${total} succeeded`,
			...(
				[
					[progress.failed, 'failed'],
					[progress.running, 'running'],
					[progress.queued, 'queued']
				] as const
			)
				.filter(([n]) => n > 0)
				.map(([n, what]) => `${n} ${what}`)
		].join(', ')
	);
</script>

<div class="progress" title={text}>
	<div class="bar" aria-hidden="true">
		<span class="state-success" style:width="{pct(progress.success)}%"></span>
		<span class="state-failed" style:width="{pct(progress.failed)}%"></span>
		<span class="state-running" style:width="{pct(progress.running)}%"></span>
	</div>
	<span class="small">{text}</span>
</div>

<style>
	.progress {
		display: flex;
		align-items: center;
		gap: 0.5rem;
	}
	.bar {
		display: flex;
		width: 6rem;
		height: 0.5rem;
		border-radius: 3px;
		background: var(--border);
		overflow: hidden;
	}
	.bar span {
		display: block;
		height: 100%;
		background: var(--state-border);
	}
</style>
