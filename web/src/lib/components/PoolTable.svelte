<script lang="ts">
	import type { BreakerConfig, PoolInfo, PoolSettings } from '../api';
	import { formatTime } from '../format';
	import { prefs } from '../prefs.svelte';
	import Confirm from './Confirm.svelte';

	let {
		pools,
		admin,
		actions,
		onChange
	}: {
		pools: PoolInfo[];
		/** Whether the viewer may change pools. */
		admin: boolean;
		actions: {
			setPool: (name: string, settings: PoolSettings) => Promise<PoolInfo>;
			deletePool: (name: string) => Promise<void>;
		};
		onChange?: () => void;
	} = $props();

	/** Edited sizes, by pool. */
	let sizes = $state<Record<string, number>>({});
	let newName = $state('');
	let newSlots = $state(1);
	let error = $state<string | null>(null);

	async function save(name: string, settings: PoolSettings) {
		error = null;
		try {
			await actions.setPool(name, settings);
			onChange?.();
		} catch (e) {
			error = (e as Error).message;
		}
	}

	/** A pool's settings with a new size; the rest kept as they are. */
	function resized(p: PoolInfo, slots: number): PoolSettings {
		const settings: PoolSettings = { slots, description: p.description ?? undefined };
		if (p.breaker) {
			const { failures, window_secs, cooldown_secs, probe_timeout_secs } = p.breaker;
			settings.breaker = { failures, window_secs, cooldown_secs, probe_timeout_secs };
		}
		return settings;
	}

	/** Seconds in the largest unit that divides them: 600 is 10m. */
	function secs(n: number): string {
		for (const [unit, size] of [
			['d', 86400],
			['h', 3600],
			['m', 60]
		] as const) {
			if (n > 0 && n % size === 0) return `${n / size}${unit}`;
		}
		return `${n}s`;
	}

	function trips(b: BreakerConfig): string {
		return `trips at ${b.failures} failure${b.failures === 1 ? '' : 's'} in ${secs(b.window_secs)}`;
	}
</script>

{#if pools.length === 0}
	<p class="muted">No pools yet.</p>
{:else}
	<div class="scroll">
		<table>
			<thead>
				<tr
					><th>Pool</th><th>In use</th><th>Waiting</th><th>Breaker</th><th>Description</th>{#if admin}<th
							>Size</th
						>{/if}</tr
				>
			</thead>
			<tbody>
				{#each pools as p (p.name)}
					<tr>
						<th scope="row">{p.name}</th>
						<td>
							<span class="meter" style="--fill: {p.slots ? Math.min(1, p.running / p.slots) : 1}"
								><span></span></span
							>
							{p.running} / {p.slots}
						</td>
						<td class:muted={p.waiting === 0}>{p.waiting} waiting</td>
						<td class="breaker">
							{#if !p.breaker}
								<span class="muted small">no breaker</span>
							{:else}
								{@const st = p.breaker.state}
								{#if st.state === 'closed'}
									<span class="valve state-success">flowing</span>
								{:else if st.state === 'open'}
									<span class="valve state-failed">shut until {formatTime(st.until, prefs.tz)}</span>
								{:else}
									<span class="valve state-up_for_retry"
										>testing with {st.probe_task} of {st.probe_run}</span
									>
								{/if}
								<div class="muted small">{trips(p.breaker)}</div>
							{/if}
						</td>
						<td class="small">{p.description ?? ''}</td>
						{#if admin}
							<td class="edit">
								<input
									type="number"
									min="0"
									aria-label="Slots of {p.name}"
									value={sizes[p.name] ?? p.slots}
									oninput={(e) => (sizes[p.name] = Number(e.currentTarget.value))}
								/>
								<button
									aria-label="Save {p.name}"
									onclick={() => save(p.name, resized(p, sizes[p.name] ?? p.slots))}>Save</button
								>
								<Confirm
									label="Delete {p.name}"
									text="Delete"
									prompt="Delete {p.name}? Waiting tasks will fail."
									danger
									quiet
									action={() => actions.deletePool(p.name)}
									onDone={() => onChange?.()}
								/>
							</td>
						{/if}
					</tr>
				{/each}
			</tbody>
		</table>
	</div>
{/if}

{#if admin}
	<form
		class="create"
		onsubmit={(e) => {
			e.preventDefault();
			if (newName.trim()) save(newName.trim(), { slots: newSlots }).then(() => (newName = ''));
		}}
	>
		<label>New pool <input bind:value={newName} placeholder="e.g. warehouse" /></label>
		<label>Slots <input type="number" min="0" bind:value={newSlots} /></label>
		<button type="submit">Create</button>
	</form>
{/if}
{#if error}<p class="error small" role="alert">{error}</p>{/if}

<style>
	.meter {
		display: inline-block;
		width: 4rem;
		height: 0.5rem;
		border-radius: 3px;
		background: var(--surface-2);
		border: 1px solid var(--border);
		vertical-align: middle;
		margin-right: 0.4rem;
		overflow: hidden;
	}
	.meter span {
		display: block;
		height: 100%;
		width: calc(var(--fill) * 100%);
		background: var(--accent);
	}
	.valve {
		display: inline-block;
		padding: 0.05rem 0.45rem;
		border-radius: 999px;
		border: 1px solid var(--state-border);
		background: var(--state-bg);
		color: var(--state-fg);
		font-size: 0.85em;
		font-weight: 600;
		white-space: nowrap;
	}
	.edit {
		display: flex;
		gap: 0.4rem;
		align-items: center;
		flex-wrap: wrap;
	}
	.edit input {
		width: 5rem;
	}
	/* Deleting is rare: out of the way at the end of the row. */
	.edit :global(.confirm) {
		margin-left: 0.6rem;
	}
	.create {
		display: flex;
		gap: 0.75rem;
		align-items: center;
		flex-wrap: wrap;
		margin-top: 1rem;
	}
	.create input[type='number'] {
		width: 5rem;
	}
</style>
