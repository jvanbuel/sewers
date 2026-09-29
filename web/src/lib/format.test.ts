import { describe, expect, it } from 'vitest';
import { columnLabels, duration, durationDepths, formatTime, plural, shortKey, stateLabel } from './format';

describe('duration', () => {
	it('is compact and human', () => {
		const at = (s: number) => new Date(Date.UTC(2026, 0, 1, 0, 0, s)).toISOString();
		expect(duration(at(0), at(0))).toBe('0ms');
		expect(duration(at(0), at(42))).toBe('42s');
		expect(duration(at(0), at(125))).toBe('2m 5s');
		expect(duration(at(0), at(3 * 3600 + 7 * 60))).toBe('3h 7m');
	});

	it('measures to now while something is still running', () => {
		const started = new Date(Date.now() - 5000).toISOString();
		expect(duration(started, null)).toMatch(/^[45]s$/);
	});

	it('shows what happens within a second', () => {
		const t0 = '2026-01-01T00:00:00.000Z';
		expect(duration(t0, '2026-01-01T00:00:00.230Z')).toBe('230ms');
		expect(duration(t0, '2026-01-01T00:00:04.250Z')).toBe('4.2s');
		expect(duration(t0, '2026-01-01T00:00:12.900Z')).toBe('12s');
	});

	it('is empty for things that never started', () => {
		expect(duration(null, null)).toBe('');
	});
});

describe('stateLabel', () => {
	it('reads well', () => {
		expect(stateLabel('up_for_retry')).toBe('up for retry');
		expect(stateLabel('upstream_failed')).toBe('upstream failed');
		expect(stateLabel('success')).toBe('success');
	});
});

describe('formatTime', () => {
	const t = '2026-09-26T11:34:12.500Z';

	it('says which time zone it is in', () => {
		expect(formatTime(t, 'utc')).toBe('2026-09-26 11:34:12 UTC');
		expect(formatTime(t, 'local')).toMatch(/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2} \S+$/);
	});

	it('has a short form for dense places', () => {
		expect(formatTime(t, 'utc', 'short')).toBe('09-26 11:34');
		expect(formatTime(t, 'local', 'short')).toMatch(/^\d{2}-\d{2} \d{2}:\d{2}$/);
	});

	it('is empty without a time', () => {
		expect(formatTime(null, 'utc')).toBe('');
	});
});

describe('shortKey', () => {
	it('drops the year from date-like partition keys', () => {
		expect(shortKey('2026-09-20')).toBe('09-20');
		expect(shortKey('2026-09-20T03:00:00')).toBe('09-20 03:00');
	});

	it('leaves other keys alone', () => {
		expect(shortKey('eu')).toBe('eu');
		expect(shortKey('2026-09')).toBe('2026-09');
	});
});

describe('plural', () => {
	it('counts in words', () => {
		expect(plural(1, 'task')).toBe('1 task');
		expect(plural(3, 'task')).toBe('3 tasks');
		expect(plural(0, 'run')).toBe('0 runs');
	});
});

describe('columnLabels', () => {
	const at = (iso: string, partition: string | null = null) => ({ logical_time: iso, partition });

	it('names each day once, and a minute unless two runs share it', () => {
		expect(
			columnLabels(
				[
					at('2026-09-29T12:06:34Z'),
					at('2026-09-29T12:06:32Z'),
					at('2026-09-29T12:05:58Z'),
					at('2026-09-28T23:59:00Z')
				],
				'utc'
			)
		).toEqual([
			{ day: '09-29', time: '12:06:34' },
			{ day: null, time: '12:06:32' },
			{ day: null, time: '12:05' },
			{ day: '09-28', time: '23:59' }
		]);
	});

	it('labels partitioned runs by their partition', () => {
		expect(
			columnLabels([at('2026-09-29T12:00:00Z', '2026-09-20'), at('2026-09-29T12:00:00Z', 'eu')], 'utc')
		).toEqual([
			{ day: null, time: '09-20' },
			{ day: null, time: 'eu' }
		]);
	});
});

describe('durationDepths', () => {
	it('shades a task\'s runs from its quickest to its slowest, on a log scale', () => {
		expect(durationDepths([1000, 2000, 4000, null])).toEqual([0, 0.5, 1, null]);
		expect(durationDepths([60_000, 120_000, 240_000, 480_000])).toEqual([0, 0.333, 0.667, 1]);
	});

	it('keeps jitter light: under 4x apart spans less than the whole range', () => {
		const [a, b] = durationDepths([1000, 1100]) as number[];
		expect(a).toBe(0);
		expect(b).toBeGreaterThan(0.05);
		expect(b).toBeLessThan(0.1);
		expect(durationDepths([5000])).toEqual([0]);
		expect(durationDepths([])).toEqual([]);
	});
});
