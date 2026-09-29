<script lang="ts">
	/** The pages above this one, as links: the way back up. */
	let { trail }: { trail: { href: string; label: string }[] } = $props();
</script>

<nav aria-label="Breadcrumb">
	<ol>
		{#each trail as { href, label } (href)}
			<li><a {href}>{label}</a></li>
		{/each}
	</ol>
</nav>

<style>
	ol {
		display: flex;
		flex-wrap: wrap;
		gap: 0.2rem;
		margin: 0;
		padding: 0;
		list-style: none;
		font-size: 0.88rem;
	}
	li {
		display: flex;
		align-items: center;
		gap: 0.2rem;
	}
	/* A slash after each step: they all lead to the page below them. */
	li::after {
		content: '/';
		color: var(--border-strong);
		padding: 0 0.15rem;
	}
	a {
		color: var(--muted);
	}
	a:hover {
		color: var(--accent);
	}
</style>
