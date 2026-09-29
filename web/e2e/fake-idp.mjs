// A fake OpenID Connect provider for the end-to-end tests: signs in
// whoever `?as=` (or the default person) says, at once, with RS256 ID
// tokens. Not for anything but tests.
import { createServer } from 'node:http';
import { createHash, createSign, generateKeyPairSync, randomBytes } from 'node:crypto';

const port = Number(process.env.IDP_PORT ?? 18091);
const issuer = `http://127.0.0.1:${port}`;
const { privateKey, publicKey } = generateKeyPairSync('rsa', { modulusLength: 2048 });
const jwk = { ...publicKey.export({ format: 'jwk' }), kid: 'e2e', alg: 'RS256', use: 'sig' };
const person = {
	sub: 'e2e-alice',
	preferred_username: 'alice',
	email: 'alice@example.com',
	email_verified: true,
	groups: ['/data-eng']
};
const codes = new Map();

const b64 = (b) => Buffer.from(b).toString('base64url');
function sign(claims) {
	const head = b64(JSON.stringify({ alg: 'RS256', typ: 'JWT', kid: 'e2e' }));
	const body = b64(JSON.stringify(claims));
	const signer = createSign('RSA-SHA256');
	signer.update(`${head}.${body}`);
	return `${head}.${body}.${b64(signer.sign(privateKey))}`;
}

function json(res, status, value) {
	res.writeHead(status, { 'content-type': 'application/json' });
	res.end(JSON.stringify(value));
}

createServer((req, res) => {
	const url = new URL(req.url, issuer);
	if (url.pathname === '/.well-known/openid-configuration') {
		return json(res, 200, {
			issuer,
			authorization_endpoint: `${issuer}/authorize`,
			token_endpoint: `${issuer}/token`,
			jwks_uri: `${issuer}/jwks`,
			end_session_endpoint: `${issuer}/logout`,
			response_types_supported: ['code'],
			id_token_signing_alg_values_supported: ['RS256']
		});
	}
	if (url.pathname === '/jwks') return json(res, 200, { keys: [jwk] });
	if (url.pathname === '/authorize') {
		const q = url.searchParams;
		const code = b64(randomBytes(16));
		codes.set(code, {
			nonce: q.get('nonce'),
			challenge: q.get('code_challenge'),
			redirect: q.get('redirect_uri')
		});
		res.writeHead(302, { location: `${q.get('redirect_uri')}?code=${code}&state=${q.get('state')}` });
		return res.end();
	}
	if (url.pathname === '/token' && req.method === 'POST') {
		let body = '';
		req.on('data', (c) => (body += c));
		req.on('end', () => {
			const form = new URLSearchParams(body);
			const pending = codes.get(form.get('code'));
			codes.delete(form.get('code'));
			const verifier = form.get('code_verifier') ?? '';
			const challenge = createHash('sha256').update(verifier).digest('base64url');
			if (!pending || pending.challenge !== challenge) return json(res, 400, { error: 'invalid_grant' });
			const now = Math.floor(Date.now() / 1000);
			const idToken = sign({
				...person,
				iss: issuer,
				aud: 'sewers-e2e',
				iat: now,
				exp: now + 300,
				nonce: pending.nonce
			});
			json(res, 200, { access_token: 'e2e-access', token_type: 'Bearer', id_token: idToken });
		});
		return;
	}
	if (url.pathname === '/logout') {
		// Signs out whoever the hint names, and sends the browser back.
		const hint = url.searchParams.get('id_token_hint') ?? '';
		const claims = JSON.parse(Buffer.from(hint.split('.')[1] ?? '', 'base64url').toString() || '{}');
		if (claims.sub !== person.sub) return json(res, 400, { error: 'unknown id_token_hint' });
		res.writeHead(302, { location: url.searchParams.get('post_logout_redirect_uri') });
		return res.end();
	}
	if (url.pathname === '/health') return json(res, 200, { ok: true });
	json(res, 404, { error: 'not found' });
}).listen(port, '127.0.0.1');
