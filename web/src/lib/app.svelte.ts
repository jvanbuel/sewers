// The app's shared pieces: the API client, one live connection, and
// whether the user needs to log in.
import { createApi } from './api';
import { Live } from './live';

class Session {
	needsLogin = $state(false);
}

export const session = new Session();

export const api = createApi({
	onUnauthorized: () => {
		session.needsLogin = true;
	}
});

export const live = new Live((url) => new EventSource(url, { withCredentials: true }));
