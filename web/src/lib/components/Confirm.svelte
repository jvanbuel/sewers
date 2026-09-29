<script lang="ts">
	/** A button that asks before it acts, and says why an action failed. */
	let {
		label,
		prompt,
		action,
		onDone,
		disabled = false,
		danger = false,
		primary = false,
		quiet = false,
		text
	}: {
		label: string;
		prompt: string;
		action: () => Promise<unknown>;
		onDone?: (result: unknown) => void;
		disabled?: boolean;
		danger?: boolean;
		/** The page's main action. */
		primary?: boolean;
		/** A link-like button, for actions repeated down a table. */
		quiet?: boolean;
		/** What the button shows, when shorter than its `label`. */
		text?: string;
	} = $props();

	let asking = $state(false);
	let busy = $state(false);
	let error = $state<string | null>(null);

	async function go() {
		busy = true;
		error = null;
		try {
			const result = await action();
			asking = false;
			onDone?.(result);
		} catch (e) {
			error = (e as Error).message;
		} finally {
			busy = false;
		}
	}
</script>

<span class="confirm">
	{#if asking}
		<span class="prompt">{prompt}</span>
		<button class:danger class:primary={!danger} onclick={go} disabled={busy}
			>Yes, {label.toLowerCase()}</button
		>
		<button onclick={() => (asking = false)} disabled={busy}>Never mind</button>
	{:else}
		<button
			class:danger
			class:primary
			class:link={quiet}
			aria-label={text ? label : undefined}
			{disabled}
			onclick={() => {
				asking = true;
				error = null;
			}}>{text ?? label}</button
		>
	{/if}
	{#if error}<span class="error small" role="alert">{error}</span>{/if}
</span>

<style>
	.confirm {
		display: inline-flex;
		gap: 0.4rem;
		align-items: center;
		flex-wrap: wrap;
	}
	.prompt {
		font-weight: 600;
	}
	button.danger {
		border-color: var(--danger);
		color: var(--danger);
	}
	button.link.danger:hover:not(:disabled) {
		text-decoration: underline;
		text-underline-offset: 2px;
	}
</style>
