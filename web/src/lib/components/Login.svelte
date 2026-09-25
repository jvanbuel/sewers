<script lang="ts">
	import { ApiError } from '../api';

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

<form class="login card" onsubmit={submit}>
	<h1>sewers</h1>
	<label>
		API token
		<input type="password" bind:value={token} autocomplete="current-password" required />
	</label>
	<button disabled={busy}>Log in</button>
	{#if error}<p class="error" role="alert">{error}</p>{/if}
</form>

<style>
	.login {
		max-width: 22rem;
		margin: 15vh auto;
		display: grid;
		gap: 0.75rem;
	}
	label {
		display: grid;
		gap: 0.25rem;
	}
</style>
