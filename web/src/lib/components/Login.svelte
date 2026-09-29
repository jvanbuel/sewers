<script lang="ts">
	import { ApiError, type SsoProvider } from '../api';
	import ManholeMark from './ManholeMark.svelte';

	let {
		login,
		onLogin,
		providers = [],
		next = '/',
		error: ssoError = null
	}: {
		login: (token: string) => Promise<unknown>;
		onLogin: () => void;
		/** Single sign-on providers, if any. */
		providers?: SsoProvider[];
		/** Where to come back to after signing in. */
		next?: string;
		/** Why the last single sign-on failed. */
		error?: string | null;
	} = $props();

	let token = $state('');
	let tokenError = $state<string | null>(null);
	const error = $derived(tokenError ?? ssoError);
	let busy = $state(false);

	async function submit(e: SubmitEvent) {
		e.preventDefault();
		busy = true;
		tokenError = null;
		try {
			await login(token);
			onLogin();
		} catch (err) {
			tokenError = err instanceof ApiError ? err.message : String(err);
		} finally {
			busy = false;
		}
	}
</script>

<div class="ground">
	<form class="login" onsubmit={submit}>
		<div class="brand"><ManholeMark size={44} /><h1>sewers</h1></div>
		{#if providers.length}
			<p class="muted small">A scheduler for pipelines.</p>
			{#each providers as p (p.id)}
				<a class="button primary sso" href="{p.login}?next={encodeURIComponent(next)}"
					>Sign in with {p.name}</a
				>
			{/each}
			<p class="muted small or">Or, for service accounts, an API token:</p>
		{:else}
			<p class="muted small">A scheduler for pipelines. Log in with an API token.</p>
		{/if}
		<label for="token">API token</label>
		<input id="token" type="password" bind:value={token} autocomplete="current-password" required />
		<button class={providers.length ? '' : 'primary'} disabled={busy}>Log in</button>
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
	.sso {
		display: block;
		text-align: center;
		text-decoration: none;
	}
	.or {
		margin-top: 0.75rem;
	}
</style>
