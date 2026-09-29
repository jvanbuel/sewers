# Single sign-on

People sign in to the UI through an identity provider; programs keep
using tokens. Both end up as subjects of the same access policy
(the README's "Users and access", `sewers_api::authz`).

## Who is who

| Caller | How | Subject in policy rules |
|---|---|---|
| Root token (`SEWERS_API_TOKEN`) | `Authorization: Bearer` | — (may do anything) |
| Service account (`sewers user add`) | its token, as a bearer token or exchanged for a session | its name, e.g. `ci-deployer` |
| Person, signed in through provider `P` | session cookie | `P:<username>`, e.g. `keycloak:alice` |
| …and each of their groups `G` at `P` | (from the provider, at sign-in) | `group:P/<G>`, e.g. `group:keycloak/data-eng` |

A person may do what any of their subjects may. Access is granted with
the existing rules: `sewers policy add g group:keycloak/data-eng operator`,
`sewers policy add g keycloak:alice admin`, or `p` rules on any of these
subjects. Subjects carry the provider's id so that a group or login at one
provider can't pass for one at another.

Service accounts are the existing token users, unchanged: they exist next
to single sign-on for CI jobs, scripts and other services, and are the
only way to call the API without a browser.

## Providers

One file (`sewers serve --sso sso.yaml`, or `SEWERS_SSO`) lists them:

- `type: oidc`: any OpenID Connect provider found by its `issuer`
  (discovery): Keycloak, Okta, Microsoft Entra ID, Google. The username
  comes from `username_claim` (default `email`; an email must not be
  marked unverified), groups from `groups_claim` (default `groups`),
  read from the ID token and else from the userinfo endpoint. Leading
  `/` (Keycloak's full group paths) are dropped. `allowed_domains`
  restricts sign-in to email domains (for Google, also the `hd` claim).
- `type: github`: GitHub's OAuth apps (not OIDC). The username is the
  login; groups are the user's organizations (`acme`) and teams
  (`acme/data-eng`), read with `read:org`. `allowed_orgs` restricts
  sign-in to members. `api_url`/`web_url` point at GitHub Enterprise
  Server.

Provider notes (setup steps in `docs/sso.md`; `scripts/keycloak-test.sh`
signs in through a real Keycloak):

- **Keycloak**: add a "Group Membership" mapper to the client (claim
  `groups`, "Full group path" either way).
- **Okta**: add a `groups` claim to the authorization server (filter e.g.
  "Matches regex `.*`"), in the ID token.
- **Entra ID**: single-tenant issuer only
  (`https://login.microsoftonline.com/<tenant>/v2.0`). Groups arrive as
  object ids. Someone in more groups than fit the token (200) gets an
  overage marker (`_claim_names`) instead; sewers then asks Microsoft
  Graph (`POST /me/getMemberObjects`, transitive, with the access token
  from the same sign-in, which `User.Read` suffices for). Graph is only
  asked for issuers at `login.microsoftonline.com`, or where `graph_url`
  says (national clouds), so no other provider's access token leaves for
  Microsoft. If Graph refuses, the person signs in without groups, and
  sewers logs why. Use `username_claim: preferred_username` (email isn't
  a verified claim there).
- **Google**: its ID tokens carry no groups. With the scope
  `cloud-identity.groups.readonly`, sewers asks the Cloud Identity API
  (`groups/-/memberships:searchDirectGroups`, paged) with the person's
  own access token for the groups they are a direct member of, named by
  their email; the transitive search needs Google's premium editions.
  Only asked for the issuer `https://accounts.google.com` or where
  `cloud_identity_url` says. Without the scope, grant access per person
  (`google:alice@acme.com`); restrict with `allowed_domains`.

## The flow

`GET /api/v1/auth/sso/{provider}/login?next=/path` redirects to the
provider with a random `state`, `nonce` and PKCE challenge, kept in a
short-lived signed cookie (`SameSite=Lax`, so it comes back on the
provider's redirect). `GET …/callback` checks `state`, exchanges the code
(with the PKCE verifier and the client secret), verifies the ID token
(signature against the provider's JWKS, issuer, audience, expiry,
nonce), builds the identity and sets the session cookie, then redirects
to `next` (only a path on this server).

## Sessions

Sessions stay stateless: the signed cookie names the person and their
groups, for `session_hours` (default 8). A person's groups are read at
sign-in, so a change at the provider applies at the next sign-in; to
keep the cookie small, only groups some policy rule names are kept, so a
rule for a new group also applies from the next sign-in. Rotating the
root token ends every session.

## Signing out

`DELETE /api/v1/auth/session` drops the session cookie. With
`sign_out_at_provider: true` on an OIDC provider, it also answers where
to sign out there (`{"redirect": …}`, else `null`): the provider's
`end_session_endpoint` (RP-initiated logout) with the person's ID token
as `id_token_hint`, the `client_id`, and `<public_url>/` as
`post_logout_redirect_uri`; the UI sends the browser there, and the
provider sends it back. The ID token is kept from sign-in in its own
cookie (`sewers_id_token`, `HttpOnly`, `SameSite=Strict`, only sent to
`/api/v1/auth/session`); one too long for a cookie isn't kept, and the
provider then asks whether to sign out. Off by default: signing out at
the provider ends the person's session in every application using it.
Providers without an end session endpoint (Google, GitHub) sign out of
sewers only.

## Not done

- The provider signing people out of sewers (back-channel or
  front-channel logout): sessions are stateless, so there is nothing to
  end; they last `session_hours`.
- Nested Google groups (Cloud Identity's transitive search needs Google's
  premium editions).
- Tokens for people (personal access tokens): people use service accounts
  for scripts.
