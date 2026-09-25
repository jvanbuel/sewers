import { describe, expect, it } from 'vitest';
import { duration, stateLabel } from './format';

describe('duration', () => {
	it('is compact and human', () => {
		const at = (s: number) => new Date(Date.UTC(2026, 0, 1, 0, 0, s)).toISOString();
		expect(duration(at(0), at(0))).toBe('0s');
		expect(duration(at(0), at(42))).toBe('42s');
		expect(duration(at(0), at(125))).toBe('2m 5s');
		expect(duration(at(0), at(3 * 3600 + 7 * 60))).toBe('3h 7m');
	});

	it('measures to now while something is still running', () => {
		const started = new Date(Date.now() - 5000).toISOString();
		expect(duration(started, null)).toMatch(/^[45]s$/);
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
