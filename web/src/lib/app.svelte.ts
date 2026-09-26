// The app's shared pieces: the API client, one live connection, and
// whether the user needs to log in.
import { createApi, type Me } from './api';
import { Live } from './live';

class Session {
	needsLogin = $state(false);
	/** Who is logged in, once known. */
	me = $state<Me | null>(null);
}

export const session = new Session();

export const api = createApi({
	onUnauthorized: () => {
		session.needsLogin = true;
	}
});

export const live = new Live((url) => new EventSource(url, { withCredentials: true }));
