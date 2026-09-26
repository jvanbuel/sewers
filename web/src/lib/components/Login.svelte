<script lang="ts">
	import { ApiError } from '../api';
	import ManholeMark from './ManholeMark.svelte';

	let { login, onLogin }: { login: (token: string) => Promise<unknown>; onLogin: () => void } =
		$props();

	let token = $state('');
	let error = $state<string | null>(null);
	let busy = $state(false);

	async function submit(e: SubmitEvent) {
		e.preventDefault();
		busy = true;
		error = null;
		try {
			await login(token);
			onLogin();
		} catch (err) {
			error = err instanceof ApiError ? err.message : String(err);
		} finally {
			busy = false;
		}
	}
</script>

<div class="ground">
	<form class="login" onsubmit={submit}>
		<div class="brand"><ManholeMark size={44} /><h1>sewers</h1></div>
		<p class="muted small">A scheduler for pipelines. Log in with an API token.</p>
		<label for="token">API token</label>
		<input id="token" type="password" bind:value={token} autocomplete="current-password" required />
		<button class="primary" disabled={busy}>Log in</button>
		{#if error}<p class="error small" role="alert">{error}</p>{/if}
	</form>
</div>

<style>
	.ground {
		min-height: 100vh;
		display: grid;
		place-items: center;
		padding: 1rem;
	}
	.login {
		width: min(23rem, 100%);
		display: grid;
		gap: 0.6rem;
		background: var(--surface);
		border: 1px solid var(--border);
		border-top: 6px solid var(--iron);
		border-radius: 10px;
		padding: 1.75rem;
	}
	.brand {
		display: flex;
		align-items: center;
		gap: 0.75rem;
		color: var(--text);
	}
	h1 {
		margin: 0;
		font-size: 2.6rem;
		text-transform: uppercase;
		letter-spacing: 0.04em;
	}
	p {
		margin: 0 0 0.5rem;
	}
	label {
		display: block;
		font-weight: 600;
	}
	button {
		margin-top: 0.25rem;
	}
</style>
