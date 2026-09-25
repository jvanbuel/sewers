/** Elapsed time between two ISO timestamps (to now if `end` is null). */
export function duration(start: string | null, end: string | null): string {
	if (!start) return '';
	const ms = (end ? Date.parse(end) : Date.now()) - Date.parse(start);
	let s = Math.max(0, Math.floor(ms / 1000));
	const h = Math.floor(s / 3600);
	const m = Math.floor((s % 3600) / 60);
	s %= 60;
	if (h) return `${h}h ${m}m`;
	if (m) return `${m}m ${s}s`;
	return `${s}s`;
}

/** `up_for_retry` → `up for retry`. */
export function stateLabel(state: string): string {
	return state.replaceAll('_', ' ');
}
