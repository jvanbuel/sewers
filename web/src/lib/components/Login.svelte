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
	<div class="opening" aria-hidden="true"></div>
	<form class="login slab" onsubmit={submit}>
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
	/* Below the street: the way in is the open manhole overhead, its
	   daylight falling down the shaft onto where you stand. */
	.ground {
		position: relative;
		min-height: 100vh;
		display: grid;
		place-items: center;
		padding: 12rem 1rem 4rem;
		overflow: hidden;
	}
	.opening {
		position: absolute;
		top: -5.5rem;
		left: 50%;
		width: 15rem;
		height: 15rem;
		margin-left: -7.5rem;
		border-radius: 50%;
		background: radial-gradient(circle, rgb(255 250 225 / 0.85) 0 55%, rgb(255 244 200 / 0.35) 66%, transparent 70%);
		/* The cast-iron frame of the opening. */
		box-shadow:
			0 0 0 10px var(--iron),
			0 0 0 13px var(--iron-2),
			0 10px 30px 12px rgb(0 0 0 / 0.55);
	}
	.opening::after {
		content: '';
		position: absolute;
		top: 60%;
		left: 50%;
		width: 26rem;
		height: 80vh;
		margin-left: -13rem;
		background: linear-gradient(180deg, rgb(255 248 215 / 0.2), transparent 75%);
		clip-path: polygon(34% 0, 66% 0, 100% 100%, 0 100%);
		pointer-events: none;
	}
	.login {
		position: relative;
		width: min(23rem, 100%);
		display: grid;
		gap: 0.6rem;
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
		font-family: var(--font-brand);
		font-size: 2.8rem;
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
