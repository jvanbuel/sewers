<script lang="ts">
	/** Where a task's latest attempt ran: the runner and settings recorded
	 *  when it started, the environment file's filled in as they were then.
	 *  `env` values aren't recorded, only the variables' names. With an
	 *  identity, who it was: its tokens' subject, issuer and roles (never
	 *  the tokens). */
	let {
		settings,
		tryNumber
	}: { settings: Record<string, unknown> | null | undefined; tryNumber: number } = $props();

	const heading = $derived(`Where attempt ${tryNumber} ran`);
	const rows = $derived(
		settings
			? [
					['runner', String(settings.type ?? '')],
					...Object.entries(settings)
						.filter(([key]) => key !== 'type' && key !== 'identity')
						.map(([key, value]) => [key, shown(key, value)]),
					...identityRows(settings.identity)
				]
			: []
	);

	/** Labels of the identity's entries, in the order shown. */
	const IDENTITY: [string, string][] = [
		['subject', 'identity'],
		['issuer', 'issuer'],
		['aws_role', 'AWS role'],
		['gcp_provider', 'GCP provider'],
		['gcp_service_account', 'GCP service account'],
		['azure_client', 'Azure client'],
		['vault_role', 'Vault role']
	];

	function identityRows(identity: unknown): string[][] {
		if (!identity || typeof identity !== 'object') return [];
		const entries = identity as Record<string, unknown>;
		return IDENTITY.filter(([key]) => typeof entries[key] === 'string').map(([key, label]) => [
			label,
			entries[key] as string
		]);
	}

	function shown(key: string, value: unknown): string {
		if (key === 'env' && value && typeof value === 'object' && !Array.isArray(value)) {
			return `${Object.keys(value).join(', ')} (values not recorded)`;
		}
		// Where each secret was: sewers never had their values.
		if (key === 'secrets' && value && typeof value === 'object' && !Array.isArray(value)) {
			return Object.entries(value)
				.map(([name, from]) => `${name} from ${from}`)
				.join(', ');
		}
		return typeof value === 'string' ? value : JSON.stringify(value);
	}
</script>

{#if settings}
	<section class="slab" aria-label={heading}>
		<h3>{heading}</h3>
		<dl>
			{#each rows as [term, value] (term)}
				<dt>{term}</dt>
				<dd><code>{value}</code></dd>
			{/each}
		</dl>
	</section>
{/if}

<style>
	section {
		padding: 0.75rem 1rem;
		margin: 1rem 0;
	}
	h3 {
		margin: 0 0 0.5rem;
		font-size: 0.95rem;
		font-weight: 650;
	}
	dl {
		display: grid;
		grid-template-columns: max-content minmax(0, 1fr);
		gap: 0.3rem 1rem;
		margin: 0;
	}
	dt {
		color: var(--muted);
		font-size: 0.88rem;
	}
	dd {
		margin: 0;
		overflow-wrap: anywhere;
	}
</style>
