<script lang="ts">
	import type { PoolInfo } from '../api';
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
			setPool: (name: string, slots: number, description?: string) => Promise<PoolInfo>;
			deletePool: (name: string) => Promise<void>;
		};
		onChange?: () => void;
	} = $props();

	/** Edited sizes, by pool. */
	let sizes = $state<Record<string, number>>({});
	let newName = $state('');
	let newSlots = $state(1);
	let error = $state<string | null>(null);

	async function save(name: string, slots: number, description?: string | null) {
		error = null;
		try {
			await actions.setPool(name, slots, description ?? undefined);
			onChange?.();
		} catch (e) {
			error = (e as Error).message;
		}
	}
</script>

{#if pools.length === 0}
	<p class="muted">No pools yet.</p>
{:else}
	<div class="scroll">
		<table>
			<thead>
				<tr><th>Pool</th><th>In use</th><th>Waiting</th><th>Description</th>{#if admin}<th></th>{/if}</tr>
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
									onclick={() => save(p.name, sizes[p.name] ?? p.slots, p.description)}>Save</button
								>
								<Confirm
									label="Delete {p.name}"
									prompt="Delete {p.name}? Waiting tasks will fail."
									danger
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
			if (newName.trim()) save(newName.trim(), newSlots).then(() => (newName = ''));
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
	.edit {
		display: flex;
		gap: 0.4rem;
		align-items: center;
		flex-wrap: wrap;
	}
	.edit input {
		width: 5rem;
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
