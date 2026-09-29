<script lang="ts">
	// Bundled, so a self-hosted scheduler never fetches fonts from elsewhere.
	import '@fontsource/big-shoulders-stencil-display/latin-800';
	import '@fontsource/big-shoulders-display/latin-700';
	import '@fontsource-variable/public-sans/index.css';
	import '@fontsource/ibm-plex-mono/latin-400';
	import '@fontsource/ibm-plex-mono/latin-500';
	import '../app.css';
	import Channel from '$lib/components/Channel.svelte';
	import Login from '$lib/components/Login.svelte';
	import ManholeMark from '$lib/components/ManholeMark.svelte';
	import TimeZoneToggle from '$lib/components/TimeZoneToggle.svelte';
	import { page } from '$app/state';
	import { api, live, session } from '$lib/app.svelte';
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

	// How busy the plant is: the channel flows faster the more runs are going.
	let running = $state(0);
	$effect(() => {
		if (session.needsLogin) return;
		const count = () =>
			api.runs({ states: ['running'], limit: 50 }).then((p) => (running = p.runs.length), () => {});
		count();
		let pending: ReturnType<typeof setTimeout> | undefined;
		const off = live.subscribe((c) => {
			if (c.type !== 'run_state' && c.type !== 'run_created') return;
			pending ??= setTimeout(() => {
				pending = undefined;
				count();
			}, 1000);
		});
		return () => {
			off();
			clearTimeout(pending);
		};
	});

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
		<div class="grate" aria-hidden="true"></div>
		<a class="brand" href="/" aria-label="sewers home"><ManholeMark /><span>sewers</span></a>
		<nav aria-label="Sections">
			{#each sections as s (s.href)}
				<a
					href={s.href}
					aria-current={s.match(page.url.pathname) ? 'page' : undefined}>{s.label}</a
				>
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
	<Channel {running} />
{/if}

<style>
	/* The ceiling: a cast-iron beam, with the street grate along its top. */
	header {
		position: relative;
		z-index: 4;
		display: flex;
		align-items: center;
		gap: 2rem;
		padding: 0.4rem 1.5rem 0;
		min-height: var(--ceiling-h);
		background-color: var(--iron);
		color: var(--iron-text);
		border-bottom: 1px solid var(--iron-2);
	}
	/* The grate: slots of daylight between the bars (nothing sits on it). */
	.grate {
		position: absolute;
		inset: 0 0 auto 0;
		height: 5px;
		background: repeating-linear-gradient(90deg, var(--iron) 0 10px, var(--grate) 10px 13px);
	}
	.brand {
		display: flex;
		align-items: center;
		gap: 0.55rem;
		color: var(--iron-text);
		font-family: var(--font-brand);
		font-weight: 800;
		font-size: 1.55rem;
		letter-spacing: 0.04em;
		text-transform: uppercase;
		text-decoration: none;
	}
	.brand:hover {
		text-decoration: none;
		color: var(--iron-accent);
	}
	nav {
		display: flex;
		align-items: center;
		gap: 0.35rem;
		flex: 1;
	}
	nav a {
		padding: 0.3rem 0.7rem;
		border-radius: 4px;
		color: var(--iron-muted);
		font-weight: 600;
		font-size: 0.95rem;
		text-decoration: none;
	}
	nav a:hover {
		color: var(--iron-text);
		text-decoration: none;
	}
	/* The gallery you are in: its enamel plaque. */
	nav a[aria-current='page'] {
		background: var(--enamel);
		color: var(--enamel-ink);
		box-shadow: inset 0 0 0 1px var(--enamel), inset 0 0 0 2.5px var(--enamel-rim);
	}
	.who {
		display: flex;
		align-items: center;
		gap: 1rem;
		font-size: 0.88rem;
		color: var(--iron-muted);
	}
	.who :global(button.link) {
		color: var(--iron-text);
	}
	/* The ledge: one stone walkway down the middle of the gallery, which
	   everything on the page stands on; the wall shows either side. */
	main {
		position: relative;
		z-index: 1;
		max-width: 82rem;
		min-height: calc(100vh - var(--ceiling-h));
		margin: 0 auto;
		padding: 2.25rem 2rem calc(var(--channel-h) + 3.5rem);
		background: var(--ledge);
		border-inline: 1px solid var(--ledge-edge);
		box-shadow: 0 0 60px 10px rgb(0 0 0 / 0.35);
	}
	@media (max-width: 720px) {
		header {
			flex-wrap: wrap;
			gap: 0.25rem 1rem;
			padding: 0.6rem 1rem 0.5rem;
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
			padding: 0.2rem 0;
		}
		main {
			padding: 1.5rem 1rem calc(var(--channel-h) + 3rem);
			border-inline: 0;
		}
	}
</style>
