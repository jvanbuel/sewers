<script lang="ts">
	import type { TaskState } from '../api';
	import { stateLabel } from '../format';
	import StateMark from './StateMark.svelte';

	/** A task in the graph: a tile like the grid's, with its name and runner. */
	let {
		name,
		runner,
		state,
		onSelect
	}: { name: string; runner: string; state?: TaskState; onSelect?: (task: string) => void } =
		$props();

	const shown = $derived(state ?? 'none');
</script>

<button
	type="button"
	class="tile state-{shown}"
	class:pulse={state === 'running'}
	data-task={name}
	data-state={shown}
	aria-label="{name}: {state ? stateLabel(state) : 'not run'}"
	title="{name} ({runner})"
	onclick={() => onSelect?.(name)}
>
	<span class="mark"><StateMark state={shown} /></span>
	<span class="text">
		<span class="name">{name}</span>
		<span class="runner">{runner}</span>
	</span>
</button>

<style>
	.tile {
		display: flex;
		align-items: center;
		gap: 0.6rem;
		width: 100%;
		height: 100%;
		padding: 0 0.7rem;
		border-radius: 6px;
		border: 1.5px solid var(--state-border);
		background: var(--slab);
		color: var(--text);
		text-align: left;
		font-weight: 400;
		cursor: pointer;
	}
	.tile:hover:not(:disabled) {
		border-color: var(--text);
	}
	.mark {
		display: grid;
		place-items: center;
		flex: none;
		width: 24px;
		height: 24px;
		border-radius: 4px;
		background: var(--state-bg);
		color: var(--state-fg);
		font-size: 0.9rem;
	}
	.text {
		display: grid;
		min-width: 0;
		line-height: 1.25;
	}
	.name {
		font-family: var(--font-mono);
		font-size: 0.82rem;
		font-weight: 500;
		overflow: hidden;
		text-overflow: ellipsis;
		white-space: nowrap;
	}
	.runner {
		font-size: 0.75rem;
		color: var(--muted);
	}
	/* Still running: a slow, steady pulse. */
	.pulse {
		animation: pulse 1.8s ease-in-out infinite;
	}
	@keyframes pulse {
		0% {
			box-shadow: 0 0 0 0 color-mix(in srgb, var(--state-border) 70%, transparent);
		}
		70%,
		100% {
			box-shadow: 0 0 0 7px transparent;
		}
	}
</style>
