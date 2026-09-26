<script lang="ts">
	import '../app.css';
	import Login from '$lib/components/Login.svelte';
	import TimeZoneToggle from '$lib/components/TimeZoneToggle.svelte';
	import { api, session } from '$lib/app.svelte';


	let { children } = $props();

	const me = $derived(session.me);
	$effect(() => {
		if (!session.needsLogin) api.me().then((m) => (session.me = m), () => {});
	});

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
			<a href="/pools">Pools</a>
			<a href="/api/v1/docs" rel="external">API</a>
		</nav>
		{#if me}
			<span class="small muted" title={me.roles.length ? `roles: ${me.roles.join(', ')}` : ''}>
				{me.user ?? (me.admin ? 'admin' : '')}
			</span>
		{/if}
		<TimeZoneToggle />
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
	@media (max-width: 640px) {
		header {
			flex-wrap: wrap;
			gap: 0.4rem 1rem;
			padding: 0.6rem 1rem;
		}
		nav {
			flex-basis: 100%;
			order: 1;
		}
		main {
			padding: 1rem;
		}
	}
</style>
