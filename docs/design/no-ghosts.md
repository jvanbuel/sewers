# No ghosts

What a task can reach, how it learns where things are, and who decides
it may. Partly built: every runner gives its tasks a scratch directory
and a context file, and process tasks a closed environment (phase 1);
the phases at the end say what comes next.

## The idea

Dan Gohman's "No ghosts!" (blog.sunfishcode.online/no-ghosts, 2022) calls
a resource referenced by plain data (a string, a number, where copies
made independently are interchangeable) a *ghost*, and names what goes
wrong with them:

- **They leak.** Whoever has the string has the access.
- **They drift.** The name outlives, or stops matching, what it named.
- **They collide.** Two parts of a system pick the same name.

The remedy is handles: pass exactly the resource that's needed, not a
name to be looked up in some ambient namespace, and never a coarse
handle ("root", "the whole environment") where a fine one would do.

A scheduler can't give a Linux process a true handle to an S3 prefix. The
rule sewers can follow: **names at the edges, checked once; handles
inside.** A name is resolved by one owner, checked at push, and the task
is given what was resolved and granted, never left to resolve it itself
against whatever is around at run time.

The Wasm runner already works this way: no inherited environment, no
network, and only the directories preopened for it.

## The ghosts today

- **The whole environment.** The process runner doesn't clear the
  environment (`crates/sewers-runner-process/src/lib.rs`), so every task
  inherits the scheduler's: its API token, database URL, the log store's
  cloud credentials. Plugins are spawned the same way. Tasks run in the
  scheduler's working directory and share `/tmp` (the e2e `fixable` DAG
  keeps a marker in `/tmp` named after the run id: a textbook ghost).
- **Assets are names with nothing behind them.** `lake/orders` has no
  location; each task hardcodes its paths, so key and data can drift
  apart. A successful task's declared outputs are recorded as
  materialized without anything checking they were written. An asset
  schedule may name an asset nobody declares; nothing flags it, and the
  DAG just never runs.
- **No secrets.** Credentials reach tasks as plaintext in `env:`, or
  inherited from the scheduler.
- **Names checked late.** An unknown pool fails the task at dispatch.
  Environment-file settings (Kubernetes context and namespace, Docker
  network) are read afresh at each dispatch, so a retry can land
  somewhere its first attempt didn't, and nothing records where an
  attempt actually went.

Not ghosts, or harmless ones: DAG ids, asset keys and pool names as
*identifiers* people read and write in policies. Names are the right tool
there, as long as one registry owns each and every boundary checks it.

## Who owns what

The scheduler owns nothing but its own state (runs, attempts, schedules,
logs). If it resolved every location and handed out every credential it
would be the ambient authority over everything, the coarse handle the
post warns about. Three roles, kept apart:

1. **Owning a resource.** Buckets, tables, clusters and secrets belong to
   whoever provisions them, in their own tools (Terraform, cloud IAM,
   Vault). sewers never creates them or holds standing credentials for
   them.
2. **Claiming an asset.** Who may produce an asset is a policy decision
   made by people; sewers records and enforces it. This mostly exists: one
   producer per asset, and pushing a DAG that writes an asset needs
   `materialize` on it. Claims extend to locations (below).
3. **Proving who is asking.** sewers attests *which attempt of which task
   of which DAG* is calling, and the resource's owner decides, in their
   own IAM, what that identity may do. sewers vouches; it doesn't grant.

## Decisions

### A closed environment per attempt

- Process tasks start from an **empty environment**, plus what
  `inherit_env` names (by default nothing; usually set in the
  environment file, for every task):

  ```yaml
  runners:
    process:
      inherit_env: [PATH, LANG, TZ]
  ```

  A DAG's `env:` and the `SEWERS_*` variables come on top, as before.
  Programs named without a path are still found on the scheduler's
  `PATH` (sewers resolves the name, the task doesn't get it), and `sh`
  has its own default; a program given as a path is resolved next to the
  DAG, like `cwd`, not against wherever the scheduler was started.
- **Plugins keep the scheduler's environment.** They are part of the
  deployment, installed by its operator, and need what it has (a
  kubeconfig, `DOCKER_HOST`); the tasks they start run in containers
  that don't inherit it.
- Each attempt gets its own **scratch directory**
  (`$TMPDIR/sewers-scratch/<attempt id>` of the scheduler, mode 0700),
  created empty before it starts and removed when it ends, however it
  ends (a failed attempt's too, for now; see open questions). It is the
  attempt's working directory when the task names none, and its `TMPDIR`.
- A **context file** in the scratch directory, `$SEWERS_CONTEXT` (JSON),
  holds everything sewers resolved for the attempt: ids, logical time,
  partition, params, inputs, outputs, the token file. The `SEWERS_*`
  variables stay, for scripts; the SDKs read the file
  (`sewers.context()`, typed, generated from the schema like the DAG
  types).
- Docker and Kubernetes already don't inherit the host environment; the
  change there is the scratch directory (a mounted volume) and the
  context file.

### Assets with locations, as claims

- An asset may declare **where it lives**, in the producing DAG's
  `outputs:` or an asset file:

  ```yaml
  outputs:
    - key: lake/orders
      location: s3://lake/orders/{partition}/
  ```

  A location is a URI template; `{partition}` is the only variable.
  Assets without one keep working as today.
- A location is part of the **claim**: registering a DAG (push) rejects
  a location that overlaps another asset's (one a prefix of the other),
  as it rejects a second producer today. This is the collision check.
- The context file gives each attempt its inputs' and outputs' resolved
  locations, so a task writes where its asset says, not where its code
  happens to say. A Wasm task gets the output's local directory
  preopened, which is a real handle.
- A task may **report what it wrote** (a file next to the context), and a
  DAG may require it (`outputs: {report: required}`): a success that
  doesn't report an output fails. Without the requirement, success
  implies materialization, as now.
- Knowing where an asset is doesn't let a task write there: that is the
  identity's job.

### Workload identity: a token per attempt

- sewers **issues** a short-lived signed token (an OIDC ID token, JWT)
  per attempt, with claims `dag`, `task`, `run`, `attempt`, `try` and
  `outputs`, and audiences from the environment file. Keys live in the
  store (like the session secret) or in a KMS; rotation keeps the old
  public key published until its tokens have expired.
- The **issuer URL** serves the discovery document and the public keys
  (JWKS). AWS and Azure fetch them over public HTTPS; the scheduler
  needn't be public, as the two documents can be published as static
  files (a bucket, a CDN), as self-managed Kubernetes clusters do for
  service-account tokens. Vault takes the public keys directly. (Check
  whether GCP workload identity federation accepts an uploaded JWKS.)
- The token is written to a file in the scratch directory, and the
  variables the cloud SDKs already read are set, so tasks need no code:

  | Target | Variables |
  |---|---|
  | AWS | `AWS_WEB_IDENTITY_TOKEN_FILE`, `AWS_ROLE_ARN` (AssumeRoleWithWebIdentity) |
  | GCP | `GOOGLE_APPLICATION_CREDENTIALS` → an external-account config reading the file |
  | Azure | `AZURE_FEDERATED_TOKEN_FILE`, `AZURE_CLIENT_ID`, `AZURE_TENANT_ID` |
  | Vault | JWT auth with the token; also the way to databases (short-lived credentials) |
  | Your own services | verify against the JWKS |

- **Refresh.** Tokens live minutes, tasks hours. sewers rewrites the file
  (atomically, by rename, in a directory so bind mounts see it) before
  it expires, for as long as the attempt runs; the SDKs re-read it when
  their credentials expire. The kubelet does the same for pods.
- **Configuration**, in the environment file; the resource owner's own
  policy decides what each role may do:

  ```yaml
  identity:
    issuer: https://oidc.example.com/sewers
    ttl: 15m
    aws:   { role: "arn:aws:iam::123456789012:role/sewers-{dag}" }
    vault: { address: https://vault.internal, role: "sewers-{dag}" }
  ```

- **Only what the store knows.** sewers issues a token only for an
  attempt it has started, with claims copied from the stored run and DAG
  version, never from the request. Every issued token is logged
  (attempt, claims, expiry), and shown on the attempt in the UI.
- **Secret references** remain for systems that can't federate:
  `secrets: {DB_PASSWORD: {k8s: db-creds/password}}` or `{vault: …}`,
  resolved *at the target* (a `secretKeyRef` in the pod; the Vault
  agent), so the value never passes through sewers. Plaintext in `env:`
  keeps working, with a warning at push for names that look like
  secrets.

### Per runner

| Runner | How the token and context arrive | What isolates them |
|---|---|---|
| process | files in the attempt's scratch directory | the Unix user (see below) |
| docker | copied into that container only, before it starts, under `/sewers` | the container |
| wasm | the scratch directory preopened | the sandbox (without network, tokens are mostly moot) |
| Kubernetes | projected into the pod (the context from an annotation, as today), **or** the cluster's own workload identity with a service account per DAG | the pod |
| remote workers (future) | the worker asks sewers for its attempt's token, as itself; sewers only issues for attempts it assigned to that worker | the worker's machine |

### Names checked at push, and attempts that say where they went

- Registering a DAG rejects an unknown pool, and an asset schedule on an
  asset nobody produces or declares. (Pools created later: the push is
  refused with the pool's name; `sewers pool set` first.)
- Each attempt records the runner settings it was dispatched with, after
  the environment file filled them in (context, namespace, image, role),
  so where it ran is a fact, not a guess from today's file.

## What this doesn't fix

- **Plain processes on a shared host.** They run as one Unix user; a task
  can read another's token file. On a shared host the host is the trust
  boundary. Say so plainly; offer a user per DAG (systemd `DynamicUser`,
  where the scheduler may switch users, with token files readable only
  by that user); and point sensitive work at Docker or Wasm. Tokens are
  still far better than what's there today: they expire in minutes, name
  one attempt, and are logged.
- **The signing key is the crown jewel.** Whoever holds it can speak as
  any DAG. Something has to vouch that a process is task X; vouching is
  narrower than holding every credential, and is bounded by claims only
  from the store, owners trusting only the claims they choose, short
  lifetimes, a KMS, and the log of issued tokens.
- **Machine identity is too coarse.** An EC2 instance profile or GCE's
  metadata server gives every task on the machine the same access, the
  coarse handle again. Per-attempt tokens scope per DAG on the same
  machine; nothing stops a task from calling the metadata server, short
  of the network (containers, or blocking it on the host).
- **Local development.** `sewers run` on a laptop has no public issuer:
  tasks use Vault, or the developer's own credentials let through with
  `inherit_env`, explicitly, never silently.

## Phases

Each test-first, as usual.

1. **Closed environment, scratch directory, context file.** Done for
   process tasks (`sewers-runner-process` tests: a task sees none of the
   scheduler's variables but `inherit_env`'s; gets its own `TMPDIR` and
   working directory, gone after the attempt, timed out or not; reads
   `$SEWERS_CONTEXT`; a relative program is next to the DAG), and the
   e2e `fixable` DAG asks `SEWERS_TRY_NUMBER` instead of a marker in
   `/tmp`. Done for the other runners too: Wasm preopens the same host
   directory as `/sewers`; the plugin protocol carries the context
   (`sewers_context`); Docker copies `/sewers` into the container before
   starting it (not a bind mount, so a remote daemon works); Kubernetes
   projects it from a pod annotation with the downward API, next to an
   `emptyDir`. The SDKs' `context()` read it, tested against
   `sdk/context-example.json`, which `sewers-sdkgen` writes from
   `TaskContext::context`.
2. **Push-time name checks and recorded dispatch settings.** Name checks
   done: `register_dag` refuses an unknown pool (`UnknownPool`) or an
   input no DAG writes and no asset file declares (`UnknownInput`), in
   all three stores (conformance suite); the API answers 409; `push`,
   `push --api` and `serve` register a batch's producers first
   (`registration_order`), and `serve` logs and skips a DAG the store
   refuses, serving the rest. Dispatch settings done: a task's latest
   attempt records its runner and settings, environment filled in, `env`
   values redacted (`dispatch_record`), in the commit that starts it
   (`TaskInstance::dispatched_with`, all three stores, conformance's
   `keeps_what_attempts_were_dispatched_with`; cleared with the task);
   the run loop runs exactly what it recorded (the scheduler's
   `each_task_records_what_it_was_dispatched_with`); the API returns it,
   the run page shows it. A reattached attempt keeps its record. Only the
   latest attempt's is kept, as a task instance holds one attempt.
3. **Asset locations as claims.** Done, but for output reports:
   `sewers_core::location` (checking, resolving, overlap path segment by
   path segment); outputs are `key` or `{ key, location }` (written back
   as a plain key without one, so existing DAGs keep their versions),
   asset files may give a location, both checked at load; registering
   refuses a location overlapping another asset's (`LocationTaken`; all
   three stores, conformance's `asset_locations_are_claims`; Postgres
   takes one advisory lock for claims); the context gives each task its
   outputs and its run's consumed inputs with resolved locations, read
   by the SDKs' `context()`; the API and the asset page show locations.
   Not done: a Wasm task's output preopened as a directory (a location
   is rarely a local path), and output reports (next).
4. **Tokens.** Done. The environment file's `identity` section
   (`sewers_core::identity`: issuer, `ttl`, and per target its role or
   client, `{dag}` and `{task}` filled in) gives each attempt
   `Credentials`: one token per target, each with its own audience
   (decided: per target, as AWS, GCP, Azure and Vault each expect their
   own), with claims from the stored run and DAG and subject
   `dag:<dag>:task:<task>`. Keys are RSA (RS256, which every target
   accepts; `sewers-identity`), kept in the store (conformance's
   `keeps_identity_keys`): the first scheduler that needs one makes it,
   all sign with the newest, and `sewers identity rotate` adds one,
   keeping the previous published and dropping older ones. Delivery:
   process and Wasm tasks get the files in their scratch directory's
   `identity/`, rewritten by a thread at half the tokens' life
   (`Refresher`); plugins that `describe` themselves with `identity: true`
   get them in the attempt, and version 2 a batched `refresh` call
   (Docker copies them into the container again; Kubernetes patches a
   Secret per attempt, owned by its Job); other plugins get none. The
   API serves the discovery document and JWKS under the issuer's path,
   and `sewers identity publish` writes them as static files. The
   attempt's dispatch record carries its identity (subject, issuer,
   roles; never a token), shown on the run page. Tested: the core's
   files and variables per target and the refresher; the scheduler's
   `tests/identity.rs` (claims from the store, verified against the
   stored key; rotation); the process, Wasm, plugin host (both
   versions, refresh), Docker (real daemon) and Kubernetes (fake, and
   a real-cluster twin) runners; the API's `tests/identity.rs`; the
   CLI's `tasks_get_tokens_the_published_keys_verify` (a process task's
   token verified against what `identity publish` wrote, before and
   after a rotation). Keys can be held in a KMS
   (`identity.signing`: Vault Transit through `sewers-vault`, or a signer
   program, `examples/signers`), the store keeping only their public part
   (an `IdentityKey` with no private part); tested against the fake Vault,
   OpenSSL and a fake `aws`, and a real Vault (`scripts/vault-test.sh`:
   Transit-signed tokens accepted by Vault's own JWT auth). Every
   token signed is logged (`IssuedToken`, `record_issued_tokens`; the
   scheduler's signer hands each to a writer that logs them in batches,
   flushed before a run's driver returns), shown by the API
   (`/runs/{run}/tokens`), the CLI (`identity tokens`) and the run page.
5. **Secret references.** Done. A task's `secrets:` names each value's
   place (`sewers_core::secrets::SecretRef`: `vault: <path>#<field>` or
   `k8s: <secret>/<key>`), checked at load against what its runner
   resolves (`TaskRunner::secret_kinds`, plugins' `describe`), never
   alongside a same-named `env` variable. Runners get the references
   (`TaskContext::secrets`, the protocol's `AttemptContext::secrets`)
   and read Vault's as the attempt (`Credentials::vault_login`,
   `sewers_vault::tasks`): process and Wasm in the scheduler's runner,
   Docker and Kubernetes in their plugins (a private env file; the
   attempt's identity Secret, not the Job). The attempt's record names
   the references. `validate` and `push` warn about plaintext
   secret-looking `env` variables. Decided: Vault is read by the runner
   with the attempt's own login rather than by a Vault agent beside the
   task: no sidecar to run, the same for every runner, and the value
   reaches only the task's environment.

## Open questions

- How long to keep a failed attempt's scratch directory, and whether its
  contents belong in the log store.
- Decided: `inherit_env` defaults to nothing. Deployments whose tasks
  relied on the scheduler's variables list them in the environment file;
  DAGs stored with a relative program (`./load.sh`) before programs were
  resolved next to the DAG need pushing again.
- Whether a location template needs more than `{partition}` (a run's
  logical date, say), or whether that is the partition's job.
- Decided: an audience per target (each target's token its own file).
- Whether an attempt spanning two rotations should keep its first key:
  its refreshed tokens are signed with the newest key, so a key dropped
  after two rotations never strands a running attempt, but an issuer
  serving static files must be published again after each rotation.
- Whether sewers should also verify its own tokens for task-to-sewers
  calls (a task reporting outputs or artifacts over the API), replacing
  files in the scratch directory for remote runners.
