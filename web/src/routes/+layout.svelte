<script lang="ts">
	import '../app.css';
	import Login from '$lib/components/Login.svelte';
	import { api, session } from '$lib/app.svelte';

	let { children } = $props();

	async function logout() {
		await api.logout().catch(() => {});
		session.needsLogin = true;
	}
</script>

{#if session.needsLogin}
	<Login login={api.login} onLogin={() => location.reload()} />
{:else}
	<header>
		<a class="brand" href="/">sewers</a>
		<nav>
			<a href="/">DAGs</a>
			<a href="/runs">Runs</a>
			<a href="/assets">Assets</a>
			<a href="/api/v1/docs" rel="external">API</a>
		</nav>
		<button class="link" onclick={logout}>Log out</button>
	</header>
	<main>{@render children()}</main>
{/if}

<style>
	header {
		display: flex;
		align-items: center;
		gap: 1.5rem;
		padding: 0.75rem 1.5rem;
		border-bottom: 1px solid var(--border);
		background: var(--surface);
	}
	.brand {
		font-weight: 700;
		color: var(--text);
	}
	nav {
		display: flex;
		gap: 1rem;
		flex: 1;
	}
	main {
		max-width: 80rem;
		margin: 0 auto;
		padding: 1.5rem;
	}
</style>
