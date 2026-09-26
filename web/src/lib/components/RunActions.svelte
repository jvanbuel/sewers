<script lang="ts">
	import type { Run } from '../api';
	import Confirm from './Confirm.svelte';

	let {
		run,
		cancel,
		onChange
	}: { run: Run; cancel: (run: string) => Promise<unknown>; onChange?: () => void } = $props();

	const active = $derived(run.state === 'queued' || run.state === 'running');
</script>

{#if active}
	<Confirm
		label="Cancel run"
		prompt="Stop this run? Running tasks are aborted and the run fails."
		danger
		action={() => cancel(run.run_id)}
		onDone={() => onChange?.()}
	/>
{/if}
