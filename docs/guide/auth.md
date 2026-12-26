# Authentication

wRPC's auth story is three seams and one subpath that pre-wires them. This
page is the map; the deep material lives where each seam is defined —
[Sessions](./sessions) for the server half, the
[client guide](./client#authenticating) for the hooks.

## The lifecycle

```mermaid
sequenceDiagram
  participant C as client
  participant S as server
  C->>S: connect (credential rides the carrier)
  Note over C: authenticate hook — awaited,<br>BEFORE subscriptions restore
  S-->>C: session restored (or signIn runs)
  C->>S: re-subscribe / load — already authorized
  Note over C,S: … credential expires mid-session …
  S-->>C: 401/403 on a call or a re-subscribe
  Note over C: refresh hook — single-flight,<br>one re-issue per caller
```

Three client options make it work end to end:

| Option | When it runs | What it is for |
| --- | --- | --- |
| [`headers`](./metadata#declared-headers-the-headers-client-option) | resolved on **every** open | presents the stored credential, so the server restores the session before any packet is dispatched |
| [`authenticate`](./client#authenticating) | awaited on first connect and on every reconnect, **before** the restore re-sends subscriptions | signs in when there is nothing to present |
| [`refresh`](./client#refreshing-a-credential) | on a refusal with a listed code (calls **and** re-subscribes) | single-flight credential renewal with a one-shot retry |

## The server half: token carriers

*Where* the token lives on the wire is the injected
[`sessions.transport`](./sessions#pluggable-token-carriers) — the HttpOnly
cookie is the byte-identical default. Two ready-made strategies ship in
**`@alexify/wrpc/auth`**:

- **`bearerTransport()`** — `Authorization: Bearer <token>` on http/sse and
  on ws from Node; on browser ws the token rides a `wrpc.bearer.<token>` **subprotocol offer**,
  a real upgrade header, so it never lands in the connect URL or the access
  logs that keep URLs. Where the query IS the carrier — `carrier: 'query'`,
  or WebTransport — a declared `authorization` header is sent as asked and
  the client logs `declared.exposed` once, because that URL will be kept.
- **`payloadTransport({ field })`** — a field of the declared
  [`meta`](./metadata) bag, either `x-wrpc-meta` spelling.

Both are non-ambient (`ambient: false`): the credential is script-attached,
so the safe-method CSRF rule the cookie needs does not apply to them.

## The client half: stores and `bearerAuth()`

The same subpath carries token **stores** (`get`/`set`/`delete`, sync or
async — a `Map` qualifies): `memoryStore()`, `webStorage(localStorage)`,
`cookieStorage(document)` (Secure by default). `bearerAuth()` composes a
store with your `signIn`/`refresh` calls into the three options above:

```js
const { bearerAuth, webStorage } = require('@alexify/wrpc/auth');

const client = await connect(url, {
  ...bearerAuth({
    store: webStorage(localStorage),
    signIn: (c) => c.call('auth/signIn', credentials()),
    refresh: (c, tokens) => c.call('auth/refresh', { token: tokens.refresh }),
  }),
});
```

See [the full walk-through](./sessions#the-client-half-stores-and-bearerauth)
for the store contract, rotation and the server procedures these calls pair
with.

## What heals what

| Failure | What handles it |
| --- | --- |
| First connect, nothing stored | `authenticate` → `signIn` |
| Reconnect with a live stored token | the carrier restores the session before the re-subscribe — no hook code runs |
| A call refused 401/403 mid-session | `refresh`, single-flight; the call re-issues once — never for a 403 `forbidden`; a 401 `revoked` signs out |
| A **re-subscribe** refused after a long outage | the same `refresh`, then the subscription re-opens once — feeds heal exactly like calls |
| The refresh's own call refused | surfaces its refusal (never deadlocks the run it belongs to) |
| Two tabs renew one pair of rotating tokens | `bearerAuth` renews in turn (Web Locks), and a tab that finds the pair renewed uses it |
| The refresh refused the credential (401, 403) | the client [signs out](./client#signing-out); `bearerAuth` clears the store, so the next connect signs in fresh |
| The refresh failed for now (503, a closed socket) | [tried again](./client#when-a-refresh-fails) a growing wait apart, then rested by a breaker — never a sign-out, and the store keeps the pair |

Observability: a failing run logs `refresh.failed`, emits `'refresh-failed'`
and counts on `wrpc.client.refreshes` — see [Telemetry](./telemetry).

## Per-call checks {#per-call-checks}

By default a session is a fact about the **connection**: restored once, from
the token the handshake (or the HTTP request) presented, and an
`access: 'session'` procedure only asks whether it is still there — `403`
when it is not. On a socket that lives for hours, a token that expired, a
role an administrator removed or a logout made through another instance goes
unnoticed until the client reconnects.

The `auth` option turns that into a check on **every** call, subscribe and
inbound event: identity first (`401`), then [rights](#rights) (`403`).

```js
const server = new Server({
  router,
  sessions: { transport: bearerTransport() },
  auth: {
    // May this user do this kind of thing at all? Before the payload is parsed.
    preAuthorize: (context, principal, authz) => {
      if (principal.roles.length === 0) return false; // Kerberos throws on it: a 503, not a 403
      return kerberos.isAllowed({ principal, ...useOf(authz) });
    },
    // May they do it to this very record? With the validated args.
    authorize: async (context, principal, authz, args) => {
      const record = await records.findById(args.id);
      context.state.record = record; // the handler need not read it again
      return kerberos.isAllowed({ principal, resource: toResource(record), action: authz.action });
    },
    revalidate: 30_000, // re-read the session row every 30 s per connection
    challenge: 'Bearer', // the WWW-Authenticate of an HTTP 401
  },
});
```

Without `auth` on the server and on every level of the router, nothing changes:
the `403` / `503` of the session check is the one 3.1 answered.

```mermaid
flowchart TB
  P{"access: 'public'?"} -->|yes| H["handler"]
  P -->|no| E{"policy enabled?"}
  E -->|no| L["3.1 check: a session or 403 / 503"]
  E -->|yes| C{"a packet credential?"}
  C -->|yes| K["the credential's session or an authenticate function"]
  C -->|no| S["the connection's session"]
  K --> I{"identity holds?"}
  S --> I
  I -->|"missing, invalid, expired, revoked"| U["401 with the reason"]
  I -->|yes| PA{"preAuthorize allows?"}
  PA -->|no| F["403 forbidden"]
  PA -->|"yes: the payload is<br>parsed and validated"| A{"authorize allows?"}
  A -->|no| F
  A -->|"yes: queue, preHandler"| H
```

### Codes and reasons

| Answer | `details.reason` | When |
| --- | --- | --- |
| `401` | `missing` | no token was presented |
| `401` | `invalid` | a token the store does not know, and no `authenticate` function vouches for, or one that returned `null` |
| `401` | `expired` | the principal's `expiresAt` passed, the store no longer has the row, or the token was renewed elsewhere |
| `401` | `revoked` | the session was ended — a logout of the same token, on any connection |
| `403` | `forbidden` | a `preAuthorize` or an `authorize` function said anything but `true` |
| `429` | — | this connection presented 32 credentials that were nobody's within ten seconds; the store is not asked until they passed |
| `503` | `undecided` | a `preAuthorize` or an `authorize` function threw: nobody knows. Nothing ran, and another try may succeed |
| `503` | — | the store could not be asked; retryable, and never a reason to sign out |

A logout ends the session of **its own token**: another device of the same user
holds another token and keeps working.

### Who the caller is

The connection's principal is its session's `state`, available to a handler
as `context.principal`. An `expiresAt` there (epoch milliseconds) expires it
without a store read. `authenticate: 'connection'` checks only that;
`authenticate: 'call'` (the default) adds `revalidate` — the session row read
again once the interval has passed since the store was last asked (`'call'`: on
every call, `0`: never) — and the `authenticate` functions, run per call. A
store that throws, or answers nothing for five seconds, keeps the session; after
three failures in a row it is rested for the whole host and then asked once.

```js
auth: {
  authenticate: async (context, { principal }) => {
    if (principal === null) return null; // a token the store does not know
    const user = await users.findById(principal.id); // fresh roles, on every call
    return user && !user.blocked ? { id: user.id, roles: user.roles, expiresAt: principal.expiresAt } : null;
  },
}
```

`null` is the one answer that says nobody. Any object is somebody, an empty one
included, and `principal` is `null` for a token the store does not know: a
function that answers `{ ...principal }` without looking lets every such token
in as `{}`.

A packet carries a credential of its own in `auth` (the client's
[`credential`](./client#refreshing-a-credential) option), and a [REST](./rest)
request says it in `Authorization: Bearer`: either is what that one call is
checked by, before the connection's session or a cookie.

Inside fastify the same `context` holds the request the call came with, so an
`authenticate(request)` written for your routes serves here as it is — see
[`request.user`](./adapters/fastify#request-user).

A token that needs no store — a JWT — is the function's to judge. It is handed
over as `credential` whenever no session says who the caller is: the packet's
own, or the one the connection or the HTTP request presented and the store does
not know:

```js
auth: {
  authenticate: async (context, { credential, principal }) =>
    principal ?? (credential === null ? null : verifyJwt(credential)), // { id, roles, expiresAt } or null
}
```

Such a token has no row to delete: `revoke({ token })` refuses it on the
connections that hold it, and a new connection is the function's decision — keep
them short-lived, or check a list of revoked ones there.
A procedure under `authenticate: 'connection'` runs no function, so it takes a
session and nothing else: a JWT alone is `401` `invalid` there.

### Rights {#rights}

A policy asks two questions of a caller it knows, each where it can be answered:

| | `preAuthorize` | `authorize` |
| --- | --- | --- |
| Asked | before the payload is parsed | once the args are validated, before the [queue](./router#timeouts-and-queues) and `preHandler` |
| The question | may they do this **kind** of thing: roles, plans, claims | may they do it to **this record**: ownership, membership, state |
| Is handed | `(context, principal, authz, extra)` | `(context, principal, authz, args, extra)` |
| The args | `extra.args`: parsed when they are first read, **unchecked** | `args`: as the schema left them |
| Good for | what needs no database; the same function in a [browser](./client#checking-a-right-before-calling) | what reads one |

Either may be left out, and both follow the same rules:

- **`true` allows, and nothing else does** — a function that forgot to return has
  not allowed.
- An error that says no [status](../reference/errors#throwing-from-a-handler) is a
  bug or an outage: nothing runs, and the answer is a `503` `undecided` — one a
  client's [`retry`](./client) and a queue take for another try, where a `403` is
  for good. `auth.authorize.failed` says which `stage` threw, once in ten seconds.
  A policy engine may throw where you mean a no — Kerberos does for a user
  without roles — so answer `false` for that yourself.
  One with a `code` is the function's own answer — a `404` for a record whose
  existence is nobody's business. Inside fastify a `statusCode` counts too.
- What `authorize` loads it can leave on `context.state` for the handler.
- They are asked of a call, a feed and an inbound event, on every carrier, and of
  a [cluster ask](./cluster#on-behalf-of-a-caller) that insists on its caller.
- A `403` `forbidden` is never refreshed for, and is said once as a warning in ten
  seconds, the rest at debug. A check in a `preHandler` hook has none of this: a
  hook that answers `false` lets the call run, a `403` it throws without
  `details.reason` starts a `bearerAuth` client's refresh, and it runs once —
  see [below](#what-lasts).

::: warning `extra.args` is the caller's word
It has passed no schema. An `id` that goes into a database query belongs in
`authorize`: `{ id: { $ne: null } }` is JSON as well. Args that do not parse make
the read throw a `400`, which ends the call — and so does a payload that only a
`preParsing` hook can open: a router with [sealed payloads](./hooks#recipe-sealed-payload)
asks about args in `authorize` alone. Without a schema `authorize` gets the args
parsed and no more.
:::

A list is no question of yes or no: `authorize` says whether the caller may list
at all, and the filter — `planResources` of a policy engine — belongs in the query.
So does the guard of a write against a record that changed since it was read.

#### What lasts is asked again {#what-lasts}

A feed, a `context.watch()` and a room of `context.join()` outlive the check that
let them in. At every `revalidate`, and at once after a `recheck`, both functions
are asked again **with the args of that call**: a member taken out of `o1` loses
the feed of `o1`, and the room of `o1`, and keeps those of `o2`.

- The price is a question per feed and interval: 10,000 feeds under the default 60
  seconds are about 185 queries a second. `revalidate: 0` with a `recheck({ subject })`
  where membership changes asks only then.
- Up to eight questions of one connection are out at once, past any queue.
- What a hook took before `authorize` was asked — a room joined in
  `preValidation` — ends with a call that was not given the right, as it ends with
  one whose args did not hold: nobody said yes to it.
- A room is held by the call that joined it. A call that joins many rooms is asked
  about once and leaves them together; joining a room again puts the last call in
  the place of the one before. `maxSubscriptions` (256) bounds the calls of a
  connection that hold rooms, and the next `join` is a `429`.

#### Behind a queue {#after-queue}

A call may wait in its procedure's queue after it was let in. `afterQueue` says
what it is asked again when its turn comes:

| `afterQueue` | |
| --- | --- |
| `{ recheck: true }` (default) | a session that ended meanwhile is a `401`; a `recheck` that came asks the rights again. Otherwise nothing is read |
| `{ maxAge: 5000 }` | the same, and rights given more than 5 seconds ago are asked again; `'revalidate'` takes that interval of the policy |
| `{ recheck: false, maxAge: 5000 }` | by age alone |
| `false` | nothing: a user who was revoked while the call waited still has it run |

Each field is a level's own to set. To have the queue bound the queries of
`authorize` as well, stand it in front: [`queue.before: 'authorize'`](./router#timeouts-and-queues).

### Levels

The policy has one shape at every level — server, router
(`defineRouter(units, { auth })`), unit (its reserved `auth` key) and procedure
(`procedure({ auth })`) — and each level adds only its own fields (`authz` on a
unit or a procedure; `revocation`, `challenge`, `maxCredentialBytes` on the
server). The lowest level that sets a field wins it; `true` and `false` are
the `{ enabled }` shorthands.

```js
const router = defineRouter({
  patient: {
    auth: { authz: { resource: 'patient' } },
    update: procedure({ auth: { authz: { action: 'update' } }, handler }), // authz { resource, action }
    stats: procedure({ auth: { authenticate: 'connection', authorize: false }, handler }), // no I/O; preAuthorize stays
    ping: procedure({ auth: false, handler }), // the 3.1 session check
  },
});
```

A function a level brings **replaces** the inherited one by default;
`merge: 'compose'` chains it instead — an `authenticate` receives the
principal of the one above, and every `preAuthorize` and every `authorize` must
allow. The two are lists of their own: `false` takes back one and leaves the
other. `merge` is inherited too, so `merge: 'compose'` on the server keeps its
functions in force everywhere until a level says `'replace'`. `enabled: false` on the server
describes a policy without applying it: only the levels that say `auth: true`
run it. A procedure whose own `authorize`, `preAuthorize` or `authz` nothing runs for that
reason is named once when the server is built (`auth.inactive` in the
[log](./logging)). A unit can no longer have a method named `auth` (since 4.0).

### Revocation

A logout (`context.client.finalizeSession()`) ends the session of **its own
token** on every connection of the instance — and, under the gate's
`revocation: 'broadcast'` (the default), over the cluster on every other
instance: the backplane carries the token's SHA-256, never the token. A
device that signed in on its own holds another token and keeps working.

To end more than one session, ask the server:

```js
await server.rpc.revoke({ token });                        // that session, row and all
await server.rpc.revoke({ subject: user.id });             // "sign out everywhere"
await server.rpc.revoke({ subject: user.id, except: token }); // "sign out the other devices"
```

A subject is a principal's `id` (`session.state.id` by default). The rows go
too, a subject's where the store [can delete by one](./sessions): `revoke`
answers `{ rows }`, how many went, or `null` with a warning when the store
cannot say — **a row that stays lets its holder in again** at the next HTTP
request or reconnect. Until the rows are gone no instance restores what the
revocation names. Each instance that ended something says `session.revoked`.
`revocation: 'local'` keeps every revocation on its instance; the others then
notice at their next `revalidate`.

A right that changed without a logout — a role an administrator removed or
granted — is noticed at the next `revalidate` of each connection. To have it
noticed now:

```js
await users.setRole(user.id, 'viewer');
await server.rpc.recheck({ subject: user.id }); // { checked }: identities asked about here
```

Every instance (under `revocation: 'broadcast'`) reads the rows of that
subject's sessions again — a read already on its way does not count, and a
call that was waiting for it takes the fresh one — and every feed and
[watch](#what-outlives-the-call) they admitted takes its admission at once,
`authenticate`, `preAuthorize` and `authorize` included, also under `revalidate: 0`. A right
taken away ends them with `403`; a changed role is the principal from here
on, and a watch's `onAdmitted` hears it. No session ends for it, and a store
that fails ends nothing. A principal kept in the row is re-read; one that an
`authenticate` function builds is as fresh as what the function reads. A
broker binding's deliveries (`attachConsumers` with `auth`) are asked about
too.

A look that `recheck` asked for and that says nothing — one of those functions
that threw or did not answer within five seconds, a `408`, a
`429`, a `5xx` — is asked again a second later, then two, and after the third
the feed, the watch and the rooms it holds end `403` `forbidden`: a right
nobody could confirm after it was changed is not kept (`auth.recheck.undecided`
says each one). A store that could not be asked counts no attempt. `recheck`
settles within those five seconds whatever hangs; what was late is asked
again as above.

The command travels once, like any cluster command: an instance that was not
on the backplane when it was said does not hear it, and notices at its next
`revalidate` — under `revalidate: 0` never, so send it again once that
instance is back if that matters.

### Surfaces

`auth` on the server checks the calls of its own connections — WebSocket,
HTTP and REST, SSE, WebTransport, worker ports, the fastify plugin's native
routes, and a broker's RPC binding, which is a client transport. Each other
surface keeps what it did and opts in on its own:

| Surface | Without opting in | Opting in |
| --- | --- | --- |
| Broker consumers | `identity.trust` and `tokenTtl`, as before | `attachConsumers(…, { auth })` — [per delivery](./brokers/consumers#per-call-checks) |
| Cluster asks | the asking node is trusted | `respond(name, handler, { auth: { identity: 'principal' } })` or `cluster: { identity: 'principal' }` — [on behalf of a caller](./cluster#on-behalf-of-a-caller) |
| WebRTC peers | the link's pseudo-session | `PeerHost({ auth: createAuthGate(…) })` — [per call](./webrtc#trust) |

### Feeds

A subscription the gate admitted is not checked once and forgotten: it stays
under watch while it runs, and ends — even while its generator waits for a
value — with an `end` of

- `401` `expired`, once its principal's `expiresAt` passes or its row is gone;
- `401` `revoked`, once its session is ended;
- `403` `forbidden`, or the `401` of an `authenticate` that says `null`, at the
  next `revalidate`: the feed takes the admission a call takes again, functions
  and args and all. So both rights also run on a timer — once per feed and interval,
  a little spread out — and a function that counts or audits sees those runs.
  Only a definite answer ends a feed: one that threw, a `408`, a `429` or a
  `5xx` leaves it running for the next look. Under `revalidate: 0` and
  `authenticate: 'connection'` nothing is asked again.

After a `401` the client's `refresh` renews the credential and opens the feed
again, resuming from `lastEventId` where it was tracked; a `403` is the end of
it. A token renewed on the live connection (`startSession` in the refresh, or
`restoreSession` of another token) carries its feeds along: they go on under the
new session when its state has the same `id`, and end `401` `expired` when it is
another user's. A session started on a connection that came with a token no store
knows (a JWT) takes over the same way: the JWT's feeds go on for the same `id`
and end `401` `expired` for anyone else. A packet credential renewed before the
one a feed was opened under runs out (`bearerAuth({ perCall: true })`, a JWT)
does too: once the old one expires, the feed goes on under the newest
credential of the same `id` the connection presented, after the checks a call
under it takes; a revocation of the old one still ends it. A store that fails
keeps the feed; a feed with `auth: false` runs as in 3.1.

### What outlives the call {#what-outlives-the-call}

A feed is watched because it runs. A call answers and is done — but what it
leaves behind may belong to the user it ran for: state a handler keeps for
the connection, a room it joined. `context.watch()` hands the code of a call
the end of that user:

```js
const hello = procedure({
  handler: async (context, args) => {
    const state = startSync(context.client, args);
    const { signal, release } = context.watch((principal) => state.refresh(principal));
    const stop = () => state.stop(signal.reason); // 401 or 403, or a ClosedError
    // Aborted already when the identity is over (or the connection gone): no event follows.
    if (signal.aborted) stop();
    else signal.addEventListener('abort', stop, { once: true });
    state.onStop = release;
    return state.answer();
  },
});
```

`signal` aborts with the refusal a feed would end with, once the identity the
call was admitted as is over on this connection: `401` `revoked` (a logout of
its token, `revoke()`), `401` `expired` (its `expiresAt`, its row gone, another
user's sign-in on the connection), `403` `forbidden` when a look at its
`revalidate` finds the right taken away. A credential renewed for the same `id`
does not abort it — a session renewed on the connection, a packet credential
renewed before the old one ran out. `onAdmitted(principal)` is told every look
that passed, with the roles as they are now. A `ClosedError` is the connection
going; that ends every watch, with or without `auth`.

A call the gate did not admit — `access: 'public'`, `auth: false`, a hook —
has no identity of its own, and its watch follows the connection's: the
session a public `signIn` just started, or the one `onConnect` restored
(`client.createContext().watch()` after `await client.sessionReady`). A token
the connection came with that no function has judged yet — a JWT whose first
call is public, or an `onConnect` hook's — is judged at once by the host's
`authenticate` functions: a refusal aborts the watch, and a room
`context.join` asked for is entered only once the token passed. Where the
host has no function and a router's or a unit's admitted the token, that
function is the one asked at the watch's looks. A connection whose identity is
over — its session revoked or expired — gets a watch that is aborted already,
and `context.join` answers `false`. A connection that is nobody's (nothing
presented, or signed out), and a host without `auth`, end it only at the
close. Inside such a watch no right is asked: none was.

Release what you no longer need: a connection holds `maxSubscriptions` watches
at most, and the next is refused with a `429`. So is one that would take the args
they are asked again with past [`maxHeldArgs`](./server) (1 MiB a connection);
the payload and the result of a call that is over are let go of.

Several users' credentials on one connection are checked apart, call by call
and feed by feed — what a backend that calls on behalf of many needs. A
browser that shows several accounts opens a connection per account:
[Accounts and tenants](./accounts) says why.

`introspection: { authz: true }` adds each method's effective `authz` to
introspection, for a client that checks a right before it calls; the server
checks it regardless.
