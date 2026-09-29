# Single sign-on

People sign in to the UI through your identity provider: Keycloak, Okta,
Microsoft Entra ID, Google (all OpenID Connect) or GitHub. Their groups
there decide what they may do. Programs keep using tokens: service
accounts. See `docs/design/sso.md` for how it works.

## Set it up

1. Register sewers with the provider (below): its redirect (callback) URL
   is `<public_url>/api/v1/auth/sso/<id>/callback`, with `<id>` the
   provider's id in the file below.
2. Describe the providers in a file:

   ```yaml
   public_url: https://sewers.example.com   # where browsers reach sewers
   session_hours: 8                         # optional
   providers:
     - id: keycloak                         # lowercase; names people keycloak:<username>
       name: Keycloak                       # on the sign-in button
       type: oidc
       issuer: https://sso.example.com/realms/main
       client_id: sewers
       client_secret_env: KEYCLOAK_SECRET   # or client_secret: … in the file
       username_claim: preferred_username   # default: email
       groups_claim: groups                 # default: groups
       allowed_domains: [example.com]       # optional: only these email domains
       sign_out_at_provider: true           # optional: signing out of sewers signs out there too
       # scopes: [openid, profile, email]   # the default
     - id: github
       type: github
       client_id: Ov23li…
       client_secret_env: GITHUB_SECRET
       allowed_orgs: [acme]                 # optional: only members of these
       # username: login                    # default id (see GitHub below)
   ```

3. Start the API with it: `sewers serve --listen … --sso sso.yaml` (or
   `sewers api --sso …`, or `SEWERS_SSO=sso.yaml`). It needs
   `SEWERS_API_TOKEN` (sessions are signed with it and a random secret
   kept in the store; rotating it signs everyone out), and HTTPS in production (session cookies are `Secure`).
   Mistakes in the file stop sewers at start.

The sign-in page then offers a button per provider, next to the token
form for service accounts.

## Grant access

A person is a subject named `<provider id>:<username>`, and each of
their groups `group:<provider id>/<group>`. Grant roles (or any rule) to
either:

```sh
sewers policy add g group:keycloak/data-eng operator   # a whole group
sewers policy add g group:github/acme/platform admin   # a GitHub team
sewers policy add g keycloak:alice admin               # one person
sewers policy add p group:okta/analysts 'dag/reporting_*' trigger
```

People without any rule can sign in but see nothing. `GET /api/v1/me`
(and the name in the UI's header) shows who someone is, their groups and
their roles.

Groups are read when someone signs in, so changes at the provider apply
from their next sign-in; sessions last `session_hours` (default 8). Only
groups that some rule names are kept in the session (cookies are small),
so a rule for a group nobody's rule named before also applies from the
next sign-in.

## Service accounts

For CI jobs, scripts and other services, create a service account and
give it a token:

```sh
sewers user add ci-deployer --role operator   # prints its token, once
sewers policy add p ci-deployer 'dag/*' push  # e.g. let CI push DAGs
sewers user remove ci-deployer                # its token stops working
```

They call the API with `Authorization: Bearer <token>`. To rotate a token,
remove the account and add it again. The root token
(`SEWERS_API_TOKEN`) may do anything; keep it for setting up.

## Providers

### Keycloak

1. In the realm, create a client: type OpenID Connect, *Client
   authentication* on, *Standard flow* on; *Valid redirect URIs*
   `https://sewers.example.com/api/v1/auth/sso/keycloak/callback`.
   Copy the secret from *Credentials*.
2. *Client scopes* → the client's dedicated scope → *Add mapper* → *By
   configuration* → *Group Membership*: token claim name `groups`, *Add to
   ID token* on. With *Full group path* on, groups are named by path
   without the leading `/` (`group:keycloak/data-eng`, or
   `group:keycloak/org/data-eng` for a subgroup).
3. `issuer: https://<host>/realms/<realm>`,
   `username_claim: preferred_username`.
4. For `sign_out_at_provider`: *Valid post logout redirect URIs*
   `https://sewers.example.com/`.
5. So that signing out of Keycloak (or an admin ending the session) signs
   out of sewers: *Backchannel logout URL*
   `https://sewers.example.com/api/v1/auth/sso/keycloak/backchannel-logout`,
   *Backchannel logout session required* on.

`scripts/keycloak-test.sh` signs in through a real Keycloak (in Docker)
with the realm in `crates/sewers-api/tests/fixtures/keycloak-realm.json`.

### Okta

1. *Applications* → *Create App Integration* → OIDC, *Web Application*,
   grant type *Authorization Code*; sign-in redirect URI
   `https://sewers.example.com/api/v1/auth/sso/okta/callback`; assign it
   to the people or groups who may sign in.
2. Groups: on the app's *Sign On* tab, *OpenID Connect ID Token* → *Groups
   claim type* Filter, *Groups claim filter* `groups` *Matches regex*
   `.*` (or a narrower filter). With a custom authorization server, add a
   `groups` claim to it instead (ID token, *Groups* value type).
3. `issuer: https://<org>.okta.com` for the org authorization server (the
   one step 2 configures), or `https://<org>.okta.com/oauth2/<server>`
   for a custom one.
4. For `sign_out_at_provider`: *Sign-out redirect URIs*
   `https://sewers.example.com/`.

### Microsoft Entra ID

1. *App registrations* → *New registration*, single tenant; *Redirect
   URI* (Web) `https://sewers.example.com/api/v1/auth/sso/entra/callback`.
   *Certificates & secrets* → a client secret.
2. *Token configuration* → *Add groups claim* → *Security groups* (or
   *Groups assigned to the application*, better with many groups), ID
   token. Groups arrive as object ids: grant
   `group:entra/<object id>`. For someone in more than 200 groups, Entra
   leaves them out of the token ("overage"), and sewers reads them from
   Microsoft Graph with the sign-in's access token: keep the default
   scopes (or add `User.Read`), and the API permission `User.Read` the
   registration starts with. Graph returns all of a person's groups and
   directory roles, nested ones included. Alternatives are *Groups
   assigned to the application*, or *App roles* with
   `groups_claim: roles` (then grant `group:entra/<role value>`). Group
   names in the token (`sAMAccountName`, for groups synced from Active
   Directory) don't work with overage, as Graph only has ids.
3. `issuer: https://login.microsoftonline.com/<tenant id>/v2.0` (never
   `common` or `organizations`), `username_claim: preferred_username`
   (Entra doesn't verify the `email` claim; use `oid` for an id that never
   changes). In a national cloud (e.g. `login.microsoftonline.us`), also
   set `graph_url` (`https://graph.microsoft.us`).
4. For `sign_out_at_provider`: add `https://sewers.example.com/` as a
   redirect URI too (Entra returns there after signing out).

### Google

1. Google Cloud console → *APIs & Services* → *Credentials* → *OAuth
   client ID*, *Web application*; *Authorized redirect URI*
   `https://sewers.example.com/api/v1/auth/sso/google/callback`.
2. `issuer: https://accounts.google.com`, and
   `allowed_domains: [example.com]` so only your Workspace accounts sign in
   (the default username is the verified email).
3. Groups: Google's ID tokens carry none, so sewers reads a person's
   Google Workspace groups from the Cloud Identity API, with their own
   access token. Enable the *Cloud Identity API* in the OAuth client's
   project, and add its scope:

   ```yaml
       scopes: [openid, email, profile, https://www.googleapis.com/auth/cloud-identity.groups.readonly]
   ```

   (on the consent screen, add the same scope). Groups are named by
   their email: grant `group:google/data-eng@example.com`. Only direct
   memberships count (nested groups need Google's premium editions), and
   only groups the person may see the members of. Without the scope,
   grant access per person (`google:alice@example.com`).

### GitHub

1. *Settings* → *Developer settings* → *OAuth Apps* → *New OAuth App*
   (an OAuth app, not a GitHub App); *Authorization callback URL*
   `https://sewers.example.com/api/v1/auth/sso/github/callback`.
2. sewers asks for `read:user read:org`: groups are the person's
   organizations (`group:github/acme`) and teams
   (`group:github/acme/platform`, by team slug). An organization with
   third-party application restrictions must approve the app, or its
   memberships stay hidden (and `allowed_orgs` refuses its members).
3. People are named by their account's numeric id (`github:583231`),
   which never changes: logins can be renamed, and a login given up can
   be registered by someone else, who would otherwise inherit its rules.
   Find an id at `https://api.github.com/users/<login>` (or see it in
   `GET /api/v1/me`). `username: login` names them by login instead
   (`github:octocat`), at that risk. Granting access to organizations
   and teams avoids naming people at all.
4. GitHub Enterprise Server: `web_url: https://ghe.example.com`,
   `api_url: https://ghe.example.com/api/v3`.

## When sign-in fails

The sign-in page says why (`?sso_error=…`), and sewers logs it: a
mismatched or expired sign-in (start again), a refused code (check the
client secret and the redirect URL), an email domain not in
`allowed_domains`, an unverified email (with `username_claim: email`
or `allowed_domains`, the ID token must say `email_verified: true`), or
a missing claim (check the provider's mapper for `username_claim` and
`groups_claim`).

## Signing out

Signing out ends the sewers session. With `sign_out_at_provider: true`,
it signs the person out at the provider too, which then sends them back
to `<public_url>/`: register that as a post-logout redirect URL (below).
That ends their session in every application using the provider, so it
is off by default. Google and GitHub don't offer it.

The provider can sign people out of sewers too, where it supports
OpenID Connect back-channel logout (Keycloak, Auth0, Ping, among
others): register
`https://sewers.example.com/api/v1/auth/sso/<id>/backchannel-logout` as
the client's back-channel logout URL (with the session required, so
signing out on one device ends only that session). sewers then ends the
session within a second. Entra ID, Okta, Google and GitHub don't offer
it: there, a session lasts until it expires (`session_hours`).
