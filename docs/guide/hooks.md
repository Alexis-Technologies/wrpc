# Hooks

Cross-cutting behavior — authorization beyond `access`, tenancy, audit,
rate limits — lives in **hooks**: named lifecycle phases, in the fastify
tradition. There is deliberately no `(ctx, next)` middleware chain: a hook
runs and either returns (the pipeline continues) or throws a coded error
(the call ends with that code). "After the handler" is a **later phase**,
not code after a `next()` call — which is what keeps every hook a plain
awaited function, the order explicit, and the empty case a skipped `if`
rather than a chain of closures.

```js
const { defineRouter, WrpcError } = require('@alexify/wrpc');

const router = defineRouter(units, {
  hooks: {
    onRequest: async (context, packet) => {
      if (blocked.has(context.client.source)) throw new WrpcError('Blocked', { code: 403 });
    },
    preHandler: async (context) => {
      context.state.user = await loadUser(context.session);
    },
  },
});
```

## The pipeline

Since 4.0 a call runs fastify's lifecycle, stage for stage:

```mermaid
flowchart TD
  P["call packet<br>(routed by its method)"] --> R{"onRequest"}
  R -->|session restore + access| PP{"preParsing"}
  PP -->|parsing: a REST body| V1{"preValidation"}
  V1 -->|input validation| V2{"preHandler"}
  V2 -->|handler| V3{"preSerialization"}
  V3 -->|output validation, if on;<br>serialization| SND{"onSend"}
  SND -->|write the payload| RSP{"onResponse"}
  R -.->|throw| E
  PP -.->|throw| E
  V1 -.->|throw| E
  V2 -.->|throw| E
  V3 -.->|throw| E
  SND -.->|throw| E
  E{"onTimeout on 408,<br>then onError"} --> WE["error callback"]
```

Diamonds are hook phases; the labels on the arrows are the machinery that runs
between them. Everything on the solid path can end the call by throwing —
`onResponse` runs after the write and cannot.

The packet's envelope is read before anything else — its `method` is what
routes it — so what *parsing* means after `preParsing` is the payload: the
body of a REST call, parsed only once the session and the per-call gate let
the caller through. A packet's args came with its frame, and `preParsing`
sees them as they arrived. **Serialization** is the stage between
`preSerialization` and `onSend`: the result is written once, by the
procedure's serializer (the projection of its `schema.response` — see
[Compilers](./router#compilers)) or by `JSON.stringify`, and that payload is
what every path sends — one call, an HTTP batch, a REST body. Output
validation is off unless a level turns it on (`validation: { output: true }`),
as in fastify.

## Phases

| Phase | When | Payload | Typical use |
| --- | --- | --- | --- |
| `onRequest` | packet accepted, before session restore and access | the packet | rate limit, IP block |
| `preParsing` | after access, before the payload is parsed | the payload as it arrived: a packet's args, a REST call's `{ params, query, body }` with the raw body (return a value to replace) | decrypt, decompress, measure |
| `preValidation` | after parsing, before `input` validation | raw args | roles, tenant, ACL |
| `preHandler` | after `input` validation | validated args | load the user, open a transaction |
| `preSerialization` | after the handler, before output validation and serialization | the result | redact fields (return a value to replace) |
| `onSend` | after serialization, before the write | `(context, packet, payload)` — the packet `{ type, id }`, frozen; the payload the result's JSON text (or the attachments frame of an answer holding bytes); return a string to replace it | sign, stamp, redact, compress a body |
| `onResponse` | after the write | the packet | audit, metrics |
| `onError` | any failure | the error | reporting |
| `onTimeout` | a 408 specifically (before `onError`) | the error | timeout-specific signals |
| `onSubscribe` | after access, before a subscription starts | the packet | subscription quotas |
| `onUnsubscribe` | after a subscription ended, **whatever ended it** | the terminal packet | quota release |
| `onConnect` / `onDisconnect` | a client attached / went away (host- and router-level only) | `null` / `{ rooms }` — the pre-destroy room snapshot | per-connection state |

Rules that hold everywhere:

- **A throw ends the call.** The error's numeric `code` becomes the wire
  code, and (for 4xx or `error.expose = true`) its message travels.
- **The observational phases are contained**: a throwing
  `onResponse`/`onError`/`onTimeout`/`onUnsubscribe`/`onConnect`/`onDisconnect`
  is logged and never breaks what it observes.
- **`onConnect` is ordered against dispatch**: `client.sessionReady` is
  assigned before the hooks run (so `await client.sessionReady` inside one is
  safe), and the dispatcher waits for `client.ready` — session restore plus
  settled `onConnect` hooks — before the access check. A hook that never
  settles holds that client's dispatch; the server logs `onConnect.stalled`
  after 5 s so the hang is visible.
- **`context.state` is the hand-off**: what `onRequest` or `preHandler`
  loads is what the handler (and every later phase) reads.
- **The context knows its call**: `context.method` is the wire target
  (`'unit/name'`, `'unit.vN/name'`, or the event name for an inbound event)
  and `context.procedure` is the resolved [`Procedure`](./router#procedures)
  — so a cross-cutting logging or tracing hook reads the identity instead of
  re-deriving it from the packet. `context.procedure.meta` is the natural
  place for per-procedure hook configuration.
- **`onDisconnect` receives `{ rooms }`** — a snapshot of the client's rooms
  taken before teardown emptied the registry; by the time the hook runs,
  `client.rooms` is already empty (see [Rooms](./rooms#joining-and-leaving)).
- **`onSend` is handed the payload, and replaces it.** The packet beside it
  says which answer this is — `{ type, id }`, frozen — and holds no
  `result`: the payload is the result, already written. A hook that returns
  a string (or an attachments frame) replaces what is written; one that
  writes to the packet, or reaches for `packet.result` to redact it in
  place, throws, and the call answers 500 rather than send what the hook
  meant to change. In 3.x `onSend` ran before serialization and mutated the packet;
  the [CHANGELOG](https://github.com/Alexis-Technologies/wrpc/blob/main/CHANGELOG.md)
  has the upgrade.
- **Inbound events** run the invocation phases (`preParsing`,
  `preValidation`, `preHandler`, `onError`); there is no packet to answer,
  so `onRequest`/`onSend` do not apply.
- **Subscriptions** run `preParsing`/`preValidation`/`preHandler` around
  their setup and never per value — the value loop is the hottest path in
  the library and stays hook-free by design; a serializer, where one is
  compiled, still writes each value.
- `system/introspect` is a procedure like any other: router-level hooks
  apply to it (that is also why `introspection: 'session' | false` exists).

## Four levels, one flat pipeline {#levels}

```js
new Server({ router, hooks: { onRequest: audit } });   // every router of the server

const router = defineRouter(
  {
    billing: {
      hooks: { preHandler: requireTenant },   // this unit only
      charge: procedure({
        access: 'session',
        preHandler: requireRole('admin'),      // this procedure only
        handler: async (context, args) => { /* ... */ },
      }),
    },
  },
  { hooks: { onRequest: rateLimit } },         // every procedure
);

router.addHook('onError', reportToSentry);     // additive, after the fact
```

The levels flatten **once**, when the router is built and bound to its
server: dispatch walks one frozen array per phase — the server's hooks
first, then the router's, the unit's, the procedure's — and a phase nobody
registered costs a single length check. The server's level (`hooks` on
`RpcServer`, `Server`, the adapters, `PeerHost`) reaches the system router
(`system/introspect`) too. `merge()` carries the router's three levels with
it (router-level lists concatenate, this router's first).

Like fastify's route-level hooks, a unit or procedure hook scopes behavior
to exactly the surface that owns it; `hooks` and `on` are the two reserved
keys inside a unit definition.

## Recipe: a rate limit

The `onRequest` phase plus a token bucket is a per-connection rate limit in
a dozen lines — no core option needed:

```js
const buckets = new WeakMap();

const rateLimit = (limit = 50, windowMs = 1000) => async (context) => {
  const key = context.client;
  let bucket = buckets.get(key);
  const now = Date.now();
  if (!bucket || now - bucket.start >= windowMs) {
    bucket = { start: now, used: 0 };
    buckets.set(key, bucket);
  }
  if (++bucket.used > limit) throw new WrpcError('Rate limit exceeded', { code: 429, expose: true });
};

const router = defineRouter(units, { hooks: { onRequest: rateLimit(50) } });
```

Keyed by the `Client` (a `WeakMap`, so state dies with the connection);
key by session token or a header instead when limits should survive
reconnects. The built-in `maxCalls` cap bounds *concurrency* per
connection; this bounds *rate* — production deployments usually want both.
See [Rate limiting & throttling](./rate-limiting) for per-procedure limits
via `meta` and how this same hook covers every transport (WebSocket, HTTP,
SSE, WebTransport, WebRTC, a worker port, the broker binding and queue
consumers) uniformly.

## Recipe: subscription quotas

`onSubscribe` refuses, `onUnsubscribe` releases — and because
`onUnsubscribe` fires on every ending (completion, error, unsubscribe,
disconnect), the quota cannot leak:

```js
const held = new WeakMap();

const hooks = {
  onSubscribe: async (context) => {
    const used = held.get(context.client) ?? 0;
    if (used >= 10) throw new WrpcError('Subscription quota exceeded', { code: 429, expose: true });
    held.set(context.client, used + 1);
  },
  onUnsubscribe: async (context) => {
    held.set(context.client, (held.get(context.client) ?? 1) - 1);
  },
};
```
