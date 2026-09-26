// Viewer preferences, kept in this browser (when it lets us).
import type { TimeZone } from './format';

const KEY = 'sewers.tz';

function load(): TimeZone {
	try {
		return localStorage.getItem(KEY) === 'local' ? 'local' : 'utc';
	} catch {
		return 'utc';
	}
}

export class Prefs {
	/** Times are shown in UTC (like schedules) unless the viewer picks local. */
	tz = $state<TimeZone>(load());

	toggleTz() {
		this.tz = this.tz === 'utc' ? 'local' : 'utc';
		try {
			localStorage.setItem(KEY, this.tz);
		} catch {
			// Not remembered; still switched for this page.
		}
	}
}

export const prefs = new Prefs();
