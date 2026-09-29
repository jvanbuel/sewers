<script lang="ts">
	// Bundled, so a self-hosted scheduler never fetches fonts from elsewhere.
	import '@fontsource/big-shoulders-stencil-display/latin-800';
	import '@fontsource/big-shoulders-display/latin-700';
	import '@fontsource-variable/public-sans/index.css';
	import '@fontsource/ibm-plex-mono/latin-400';
	import '@fontsource/ibm-plex-mono/latin-500';
	import '../app.css';
	import Channel from '$lib/components/Channel.svelte';
	import Drips from '$lib/components/Drips.svelte';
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
		<a class="brand" href="/" aria-label="sewers home"><ManholeMark /><span>sewers</span></a>
		<nav aria-label="Sections">
			{#each sections as s (s.href)}
				<a
					class="plaque"
					href={s.href}
					aria-current={s.match(page.url.pathname) ? 'page' : undefined}>{s.label}</a
				>
			{/each}
			<a class="plaque" href="/api/v1/docs" rel="external">API</a>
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
	<Drips subscribe={(fn) => live.subscribe(fn)} />
	<Channel {running} />
{/if}

<style>
	/* The ceiling: a cast-iron beam, with the street grate along its top
	   letting daylight fall in shafts down the wall. */
	header {
		position: relative;
		z-index: 4;
		display: flex;
		align-items: center;
		gap: 2rem;
		padding: 0.5rem 1.5rem 0;
		min-height: var(--ceiling-h);
		background:
			/* the grate: slots of daylight between the bars */
			repeating-linear-gradient(90deg, var(--iron) 0 9px, color-mix(in srgb, var(--iron-text) 55%, var(--iron)) 9px 12px) top / 100% 6px no-repeat,
			/* a row of rivets along the beam */
			radial-gradient(circle at 50% 50%, var(--iron-2) 0 1.6px, transparent 2.2px) bottom 5px left 0 / 22px 8px repeat-x,
			linear-gradient(180deg, var(--iron-2), var(--iron) 70%);
		color: var(--iron-text);
		box-shadow: 0 6px 14px -4px rgb(0 0 0 / 0.6);
	}
	header::after {
		content: '';
		position: absolute;
		left: 0;
		right: 0;
		top: 100%;
		height: 60vh;
		pointer-events: none;
		/* A few shafts, slanting the way the sun comes through the grate. */
		background:
			linear-gradient(104deg, transparent 12%, var(--daylight) 14.5%, transparent 18%),
			linear-gradient(104deg, transparent 31%, var(--daylight) 32%, transparent 33.5%),
			linear-gradient(104deg, transparent 58%, var(--daylight) 61%, transparent 65%),
			linear-gradient(104deg, transparent 83%, var(--daylight) 84.5%, transparent 86%);
		mask-image: linear-gradient(180deg, black, transparent 80%);
	}
	.brand {
		display: flex;
		align-items: center;
		gap: 0.55rem;
		color: var(--iron-text);
		font-family: var(--font-display);
		font-weight: 800;
		font-size: 1.6rem;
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
		gap: 0.6rem;
		flex: 1;
	}
	/* The galleries' plaques: the one you are in lit, the others in the
	   dark. */
	nav .plaque {
		font-size: 1.15rem;
		padding: 0.24em 0.75em 0.18em;
		filter: saturate(0.7) brightness(0.8);
		transition: filter 0.2s, transform 0.2s;
	}
	nav .plaque:hover {
		filter: none;
	}
	nav .plaque[aria-current='page'] {
		filter: none;
		transform: translateY(-1px);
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
		position: relative;
		z-index: 1;
		max-width: 80rem;
		margin: 0 auto;
		padding: 2.5rem 1.5rem calc(var(--channel-h) + 4rem);
	}
	@media (max-width: 720px) {
		header {
			flex-wrap: wrap;
			gap: 0.25rem 1rem;
			padding: 0.6rem 1rem 0.5rem;
		}
		.brand {
			font-size: 1.35rem;
		}
		.who {
			margin-left: auto;
		}
		nav {
			order: 1;
			flex-basis: 100%;
			overflow-x: auto;
			padding: 0.35rem 0.1rem;
			gap: 0.45rem;
		}
		nav .plaque {
			font-size: 0.9rem;
		}
		main {
			padding: 1.5rem 1rem calc(var(--channel-h) + 3rem);
		}
	}
</style>
