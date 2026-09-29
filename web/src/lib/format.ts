/** Elapsed time between two ISO timestamps (to now if `end` is null). */
export function duration(start: string | null, end: string | null): string {
	if (!start) return '';
	const ms = Math.max(0, (end ? Date.parse(end) : Date.now()) - Date.parse(start));
	if (ms < 1000) return `${ms}ms`;
	if (ms < 10_000) return `${Math.floor(ms / 100) / 10}s`;
	let s = Math.floor(ms / 1000);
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

export type TimeZone = 'utc' | 'local';

/** A timestamp in `tz`, naming the zone (`full`) or compact (`short`). */
export function formatTime(
	iso: string | null | undefined,
	tz: TimeZone,
	style: 'full' | 'short' = 'full'
): string {
	if (!iso) return '';
	const parts = Object.fromEntries(
		new Intl.DateTimeFormat('en-US', {
			timeZone: tz === 'utc' ? 'UTC' : undefined,
			year: 'numeric',
			month: '2-digit',
			day: '2-digit',
			hour: '2-digit',
			minute: '2-digit',
			second: '2-digit',
			hourCycle: 'h23',
			timeZoneName: 'short'
		})
			.formatToParts(new Date(iso))
			.map((p) => [p.type, p.value])
	);
	const { year, month, day, hour, minute, second } = parts;
	if (style === 'short') return `${month}-${day} ${hour}:${minute}`;
	const zone = tz === 'utc' ? 'UTC' : parts.timeZoneName.replaceAll(' ', '');
	return `${year}-${month}-${day} ${hour}:${minute}:${second} ${zone}`;
}

/** A partition key made compact for dense places (`2026-09-20` → `09-20`). */
export function shortKey(key: string): string {
	const m = /^\d{4}-(\d{2}-\d{2})(?:T(\d{2}:\d{2})(?::\d{2})?)?$/.exec(key);
	if (!m) return key;
	return m[2] ? `${m[1]} ${m[2]}` : m[1];
}

/** `1 task`, `3 tasks`. */
export function plural(n: number, noun: string): string {
	return `${n} ${noun}${n === 1 ? '' : 's'}`;
}

/** A grid column's label: the day where one begins, and the time. */
export type ColumnLabel = { day: string | null; time: string };

/**
 * Labels for a row of runs (newest first): partitioned runs by their
 * partition; others by the minute they are for, with seconds where two
 * runs share a minute, and the day only where it changes.
 */
export function columnLabels(
	runs: { logical_time: string; partition?: string | null }[],
	tz: TimeZone
): ColumnLabel[] {
	const times = runs.map((r) => {
		const [day, clock] = formatTime(r.logical_time, tz, 'full').split(' ');
		return { day: day.slice(5), clock };
	});
	const minute = (i: number) => `${times[i].day} ${times[i].clock.slice(0, 5)}`;
	const counts = new Map<string, number>();
	runs.forEach((r, i) => {
		if (!r.partition) counts.set(minute(i), (counts.get(minute(i)) ?? 0) + 1);
	});
	let lastDay: string | null = null;
	return runs.map((r, i) => {
		if (r.partition) return { day: null, time: shortKey(r.partition) };
		const { day, clock } = times[i];
		const shared = (counts.get(minute(i)) ?? 0) > 1;
		const label = { day: day === lastDay ? null : day, time: shared ? clock : clock.slice(0, 5) };
		lastDay = day;
		return label;
	});
}

/**
 * How deep to shade each of a task's durations: 0 for its quickest, 1 for
 * its slowest, on a log scale (twice as slow is the same step at any
 * size). The scale spans at least a factor of 4, so jitter between runs
 * of about the same length stays light instead of looking like drift.
 * Missing durations stay missing.
 */
export function durationDepths(ms: (number | null)[]): (number | null)[] {
	const logs = ms.map((m) => (m === null ? null : Math.log(Math.max(1, m))));
	const known = logs.filter((l): l is number => l !== null);
	if (known.length === 0) return logs;
	const lo = Math.min(...known);
	const span = Math.max(Math.max(...known) - lo, Math.log(4));
	return logs.map((l) => (l === null ? null : Math.round(((l - lo) / span) * 1000) / 1000));
}
