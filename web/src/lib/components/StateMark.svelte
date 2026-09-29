<script lang="ts">
	import StateGlyph from './StateGlyph.svelte';

	/** A state's mark, sized by the surrounding text (1em). */
	let { state }: { state: string } = $props();
</script>

<svg class="mark" viewBox="0 0 24 24" aria-hidden="true" focusable="false"
	><StateGlyph {state} /></svg
>

<style>
	.mark {
		width: 1em;
		height: 1em;
		flex: none;
		overflow: visible;
	}
</style>
