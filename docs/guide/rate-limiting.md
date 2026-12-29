# Rate limiting & throttling

wRPC ships **no rate limiter** — consistent with the [zero-dependency
guarantee](./why): a token bucket is a dozen lines, and shipping one would
mean picking a policy (sliding window? fixed window? per-IP? per-session?)
every app disagrees with. What wRPC ships instead is a single seam —
[`onRequest`](./hooks) — that runs for **every** call, event and subscription
attempt on **every** transport (WebSocket, HTTP, SSE, WebTransport, WebRTC, a
worker port, the broker binding and queue consumers), before the handler and before a slow bucket check can be bypassed by picking
a different transport.

This page is the map: what is capped out of the box, how to write a limiter
once and have it apply everywhere, and — because half of wRPC's transports
never pass through a host HTTP framework at all — exactly where a package
like `@fastify/rate-limit` or `express-rate-limit` can and cannot see the
traffic.

## What is already capped (not a rate limiter)

These bound *how much state one connection can hold open*, not *how often it
may call* — see [Security → Resource limits](./security#resource-limits) for
the full table:

| Limit | Bounds |
| --- | --- |
| `maxCalls` | In-flight calls per connection (`429` past it) |
| `maxSubscriptions` | Live subscriptions per connection |
| `maxBatch` | Packets in one [batch frame](./client#batching) |
| `sse.maxChannelsPerAddress` | Open SSE channels per address (`429` past it) |

A connection that opens one call at a time, waits for the reply, and repeats
as fast as the network allows is unbounded by every one of these — that is
what an actual rate limiter is for.

## The mechanism: `onRequest`

`onRequest` runs once for every call, subscription and event, and for a call to a
method that does not exist — with the session restored, before the access check,
and before anything of the payload is parsed. It is plain code, not a policy DSL:

```js
const { WrpcError } = require('@alexify/wrpc');

const rules = {
  default: { limit: 100, windowMs: 1000 },
  units: { auth: { limit: 10, windowMs: 60_000 } }, // every method of the unit together
};
const buckets = new Map();

const rateLimit = async (context) => {
  const { client, session, procedure, method } = context;
  const unit = method.split('/')[0];
  // The procedure's own rule, its unit's, the default — each with a bucket of its own.
  const own = procedure?.meta?.rateLimit;
  const byUnit = Object.hasOwn(rules.units, unit) ? rules.units[unit] : undefined;
  const rule = own ?? byUnit ?? rules.default;
  let scope = '*';
  if (own) scope = method;
  else if (byUnit) scope = unit;
  const who = session?.state.userId ?? client.meta.remoteAddress;
  const key = `${who} ${scope}`;
  const now = Date.now();
  let bucket = buckets.get(key);
  if (!bucket || now >= bucket.end) buckets.set(key, (bucket = { end: now + rule.windowMs, used: 0 }));
  if (++bucket.used > rule.limit) throw new WrpcError('Rate limit exceeded', { code: 429, expose: true });
};

// What nobody asks for any more is let go of.
setInterval(() => {
  const now = Date.now();
  for (const [key, { end }] of buckets) if (now >= end) buckets.delete(key);
}, 60_000).unref();

const router = defineRouter(
  {
    auth: { login: procedure({ access: 'public', handler: login }) },
    search: {
      query: procedure({ meta: { rateLimit: { limit: 20, windowMs: 1000 } }, handler: search }),
    },
  },
  { hooks: defineHooks({ onRequest: rateLimit }) },
);
```

::: warning Key by the caller, not by `context.client`
On HTTP every request is a client of its own, so a bucket per `context.client`
never fills there — and a socket empties it by reconnecting. The user is the
session's; before a sign-in, the address. Behind a proxy that address is the
proxy's: read the client's from a header the proxy sets.
:::

The buckets above are one process's. For a limit across instances keep them in
Redis (`INCR` with an expiry) — the hook is async.

`false` takes the hook off a procedure ([levels](./hooks#levels)):
`procedure({ onRequest: false, handler })` — a health check, say.

### Subscription quotas

A subscription is counted by `onRequest` once, when it opens. How many a client
may hold is `onSubscribe`'s and `onUnsubscribe`'s; `onUnsubscribe` fires on **every**
ending (completion, error, unsubscribe, disconnect), so a quota cannot leak.
See [Hooks → Recipe: subscription quotas](./hooks#recipe-subscription-quotas).

## Per-transport: where a host framework's limiter can (and cannot) see traffic

`onRequest` is transport-agnostic by construction — the dispatcher does not
know or care whether the packet arrived as a WebSocket frame, an HTTP body,
an SSE POST, a WebTransport stream frame, a WebTransport datagram, a
WebRTC data-channel message or a broker message. A framework-level limiter (`@fastify/rate-limit`,
`express-rate-limit`, a custom uws hook, …) is different: it only sees what
passes through the host framework's own request/response cycle, and **that
differs sharply per transport**.

| Transport | Every message is a host-framework request? | A framework limiter sees |
| --- | --- | --- |
| HTTP (packet mode) & declarative REST | Yes — each call is its own request | Every call |
| SSE | Inbound only — each client→server call is a POST; the server→client stream is one long-lived GET | Every inbound call, none of the outbound push |
| WebSocket | Only the upgrade, once per connection | The handshake, never a message after it |
| WebTransport | No — the session lives on a separate HTTP/3 host the framework never runs | Under fastify the handshake, which the plugin runs through its hooks; elsewhere nothing |
| WebRTC (data channel) | No — peer-to-peer after signaling | Nothing |
| WebRTC signaling | Only if the signaling unit is itself served over HTTP/WS through a host framework | The signaling exchange, not the data channel it sets up |
| Worker port (`attachPort`) | No — a `MessagePort` inside one process | Nothing |
| [Broker binding](./brokers/rpc) and [queue consumers](./brokers/consumers) | No — messages come off the broker, never through the host | Nothing |

Put together, two layers see two different streams of traffic:

```mermaid
flowchart TB
  http["HTTP · REST call"] --> FL["the host framework's limiter"]
  ssep["SSE POST"] --> FL
  up["WebSocket upgrade, once"] --> FL
  FL --> OR
  FL -. "lets the connection in" .-> wsf
  wsf["WebSocket frames"] --> OR
  oth["WebTransport · WebRTC<br>worker port · broker"] --> OR
  OR["onRequest<br>every packet, on every transport"] --> PR["procedure"]
```

### HTTP and declarative REST

Both the generic RPC endpoint (`{basePath}/:unit/:method`) and procedures
with an `http` mapping are registered as **real routes** on the host
framework — [fastify's "upgrade-through-router" design](./adapters/fastify),
express's ordinary middleware chain, or your own uws/bare-`node:http`
plumbing. A framework-level limiter therefore sees every one of these calls
individually, exactly like it would for any other route.

```js
// Fastify
const fastify = Fastify();
await fastify.register(require('@fastify/rate-limit'), { max: 100, timeWindow: '1 minute' });
await fastify.register(wrpcFastify, { router });
```

```js
// Express — an ordinary middleware in front of wrpc.handler
app.use(require('express-rate-limit')({ windowMs: 60_000, max: 100 }));
app.use(wrpc.handler);
```

The route of an `http`-mapped procedure carries it in its `config`, so a
plugin's own limits can read the same `meta`:

```js
await fastify.register(require('@fastify/rate-limit'), {
  max: (request) => request.routeOptions.config.wrpc?.procedure.meta.rateLimit?.limit ?? 100,
});
```

The batteries-included [`Server`](./server) owns its whole `node:http`
listener rather than composing as middleware — multiple `'request'`
listeners on a bare `http.Server` all fire for every request with no way to
short-circuit, so a third-party HTTP limiter does not compose cleanly there.
Use the `express` or `fastify` adapter instead if you need one, or rely on
the `onRequest` hook alone (it covers `Server` just as well).

### Server-Sent Events

Each client→server call over [SSE](./sse) is a real `POST` to
`rpc.eventsPath`, registered as a host-framework route the same way as any
other HTTP call — a framework limiter applies to it. The server→client
direction is a single long-lived `GET` per channel: a framework limiter
counts that connection **once**, not once per event pushed down it, so it
cannot throttle how fast the server (or a subscription/room broadcast) emits
into an open channel — that is application logic, not a rate-limiting
concern (you control what you push). Connection-count pressure on that axis
is `sse.maxChannelsPerAddress`, not a limiter (see
[Security → SSE channels](./security#sse-channels)).

### WebSocket

Only the upgrade request touches the host framework, once per connection —
`@fastify/rate-limit` or `express-rate-limit` registered in front of it can
throttle *new connections*, never the messages sent over one already open.
Every call/event/subscribe packet on an established socket goes straight to
the dispatcher, so `onRequest` is the only layer that sees them.

### WebTransport

[WebTransport](./wt) sessions are more isolated than WebSockets, not less:
the `CONNECT` handshake is accepted by an entirely separate, injected HTTP/3
host (`Http3Server`, `quico`, …) on its own port. Under the
[fastify plugin](./adapters/fastify#handshakes) it is run through fastify's hooks all
the same, once per session; express has no visibility into it. `verify` passed to `attachSession`/`acceptSessions` is the
WebTransport analogue of `verifyClient`: a one-time admission gate at
session accept, not a rate limiter.

Once accepted, the session is attached with `RpcServer.attachSocket()` —
exactly like a WebSocket — and every message on the control stream **and**
every unreliable datagram (`sendEvent(..., { unreliable: true })`) is
emitted through the identical socket contract the dispatcher reads. So
`onRequest` covers WebTransport calls, events and inbound datagrams the same
way it covers WebSocket packets, with nothing transport-specific to write.

### WebRTC

A [WebRTC](./webrtc) data channel is peer-to-peer once connected — there is
no HTTP framework anywhere in that path for a limiter to attach to. The host
side runs on a `PeerHost`, composed from the same `src/rpc/` router and
dispatcher an `RpcServer` uses, so the same `onRequest` hook (and
`meta`-based per-procedure limits) applies unchanged.

The signaling exchange that negotiates the connection is a separate concern:
it is itself ordinary wRPC procedures (`createSignalingHooks()`, relayed
through `RpcServer.sendTo`). If your signaling server is served over
HTTP/WebSocket through a host framework, a framework-level limiter sees the
signaling traffic — offers, answers, ICE candidates — but never the data
channel traffic that results from it, which stays on `onRequest` alone.

## Combining both layers

The pattern that covers every transport: a framework-level limiter in front
of whatever HTTP surface exists (protects connection/handshake churn and
plain HTTP/REST calls cheaply, before wRPC even runs), plus one
`meta`-driven `onRequest` hook for per-message throttling that applies
uniformly regardless of which transport the client is actually using:

```js
await fastify.register(require('@fastify/rate-limit'), { max: 300, timeWindow: '1 minute' });
await fastify.register(wrpcFastify, {
  router: defineRouter(units, { hooks: defineHooks({ onRequest: rateLimit }) }),
});
```

A client that exhausts its WebSocket budget and reconnects, falls back from
`wt` to `ws`, or moves from packet-mode HTTP to REST still hits the same
`onRequest` bucket — the framework-level limiter is defense in depth for the
surfaces it can see, not the source of truth.

## See also

- [Hooks](./hooks) — the full phase pipeline and per-level registration
- [Security → Resource limits](./security#resource-limits) — the caps that
  exist without any hook
- [Server-Sent Events](./sse), [WebTransport](./wt), [WebRTC](./webrtc) —
  per-transport detail
