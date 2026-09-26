<script lang="ts">
	import { prefs } from '../prefs.svelte';
</script>

<button
	class="link small"
	aria-label="Time zone: {prefs.tz === 'utc' ? 'UTC' : 'local'} (switch)"
	title="Show times in {prefs.tz === 'utc' ? 'local time' : 'UTC'}"
	onclick={() => prefs.toggleTz()}>{prefs.tz === 'utc' ? 'UTC' : 'Local'}</button
>
