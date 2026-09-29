<script lang="ts">
	// Bundled, so a self-hosted scheduler never fetches fonts from elsewhere.
	import '@fontsource/big-shoulders-stencil-display/latin-800';
	import '@fontsource-variable/public-sans/index.css';
	import '@fontsource/ibm-plex-mono/latin-400';
	import '@fontsource/ibm-plex-mono/latin-500';
	import '../app.css';
	import Login from '$lib/components/Login.svelte';
	import ManholeMark from '$lib/components/ManholeMark.svelte';
	import TimeZoneToggle from '$lib/components/TimeZoneToggle.svelte';
	import { page } from '$app/state';
	import { api, session } from '$lib/app.svelte';
	import type { SsoProvider } from '$lib/api';


	let { children } = $props();

	const me = $derived(session.me);
	$effect(() => {
		if (!session.needsLogin) api.me().then((m) => (session.me = m), () => {});
	});
	// For the sign-in page: the providers, and why a sign-in failed.
	let providers = $state<SsoProvider[]>([]);
	$effect(() => {
		if (session.needsLogin) api.ssoProviders().then((p) => (providers = p), () => {});
	});
	const ssoError = $derived(page.url.searchParams.get('sso_error'));
	const next = $derived(
		ssoError ? '/' : page.url.pathname + page.url.search
	);

	const sections = [
		{ href: '/', label: 'DAGs', match: (p: string) => p === '/' || p.startsWith('/dags') },
		{ href: '/runs', label: 'Runs', match: (p: string) => p.startsWith('/runs') },
		{ href: '/assets', label: 'Assets', match: (p: string) => p.startsWith('/assets') },
		{ href: '/pools', label: 'Pools', match: (p: string) => p.startsWith('/pools') }
	];

	async function logout() {
		const out = await api.logout().catch(() => null);
		// Signing out at the identity provider too: it sends the browser back.
		if (out?.redirect) location.assign(out.redirect);
		else session.needsLogin = true;
	}
</script>

{#if session.needsLogin}
	<Login
		login={api.login}
		onLogin={() => location.reload()}
		{providers}
		{next}
		error={ssoError}
	/>
{:else}
	<header>
		<a class="brand" href="/" aria-label="sewers home"><ManholeMark /><span>sewers</span></a>
		<nav aria-label="Sections">
			{#each sections as s (s.href)}
				<a href={s.href} aria-current={s.match(page.url.pathname) ? 'page' : undefined}>{s.label}</a>
			{/each}
			<a href="/api/v1/docs" rel="external">API</a>
		</nav>
		<div class="who">
			{#if me}
				<span title={me.roles.length ? `roles: ${me.roles.join(', ')}` : ''}>
					{me.user ?? (me.admin ? 'admin' : '')}
				</span>
			{/if}
			<TimeZoneToggle />
			<button class="link" onclick={logout}>Log out</button>
		</div>
	</header>
	<main>{@render children()}</main>
{/if}

<style>
	header {
		display: flex;
		align-items: center;
		gap: 2rem;
		padding: 0 1.5rem;
		min-height: 3.5rem;
		background: var(--iron);
		color: var(--iron-text);
		/* A cast rim along the bottom edge. */
		box-shadow: inset 0 -3px 0 var(--iron-2);
	}
	.brand {
		display: flex;
		align-items: center;
		gap: 0.55rem;
		color: var(--iron-text);
		font-family: var(--font-display);
		font-weight: 800;
		font-size: 1.55rem;
		letter-spacing: 0.04em;
		text-transform: uppercase;
		text-decoration: none;
	}
	nav {
		display: flex;
		gap: 0.25rem;
		flex: 1;
		align-self: stretch;
	}
	nav a {
		display: flex;
		align-items: center;
		padding: 0 0.75rem;
		color: var(--iron-muted);
		font-weight: 600;
		font-size: 0.9rem;
		border-bottom: 3px solid transparent;
		text-decoration: none;
	}
	nav a:hover {
		color: var(--iron-text);
	}
	nav a[aria-current='page'] {
		color: var(--iron-text);
		border-bottom-color: var(--iron-accent);
	}
	.who {
		display: flex;
		align-items: center;
		gap: 1rem;
		font-size: 0.85rem;
		color: var(--iron-muted);
	}
	.who :global(button.link) {
		color: var(--iron-text);
	}
	main {
		max-width: 80rem;
		margin: 0 auto;
		padding: 2rem 1.5rem 4rem;
	}
	@media (max-width: 720px) {
		header {
			flex-wrap: wrap;
			gap: 0.25rem 1rem;
			padding: 0.5rem 1rem 0;
		}
		.brand {
			font-size: 1.3rem;
		}
		.who {
			margin-left: auto;
		}
		nav {
			order: 1;
			flex-basis: 100%;
			overflow-x: auto;
			min-height: 2.5rem;
		}
		nav a {
			padding: 0 0.6rem;
		}
		main {
			padding: 1.25rem 1rem 3rem;
		}
	}
</style>
