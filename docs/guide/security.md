# Security

wRPC's defaults are convenient for local development and deliberately loud
about what has to change before production. This page collects the whole
picture in one place: what is on by default, what you must configure, and
which attacks the library already refuses on your behalf.

::: tip Reporting a vulnerability
See [SECURITY.md](https://github.com/Alexis-Technologies/wrpc/blob/main/SECURITY.md).
:::

## Before production: the short list

| Do this | Why |
| --- | --- |
| Set `cors.origins` | Without it the WebSocket upgrade accepts **any** origin — and browsers do not apply the same-origin policy to WebSockets. |
| Set `cors.credentials: true` alongside it | A wildcard origin cannot carry the session cookie. |
| Set `sessions.cookie.secure` / `sameSite` | Defaults suit `http://localhost`, not the public internet. |
| Replace `MemorySessionStore` | It is a bounded in-process map; sessions vanish on restart and do not span instances. |
| Decide on `introspection` | `true` publishes your method list to anyone. `'session'` or `false` narrows it. |
| Lower `maxCalls` / `maxSubscriptions` / `maxBatch` / `maxStreams` / `maxOutboundStreams` / `maxStreamBuffer` / `maxHeldArgs` / `eventOrder.bytes` / `streamIdleTimeout` / `streamHoldTimeout` if a connection is untrusted | The defaults are generous. |

## The trust boundary

Everything a peer sends is untrusted input: packet fields, procedure names,
args, cookies, `Last-Event-ID`, channel ids, and — with
[trace context](./telemetry) — even `traceparent`. Everything below is about
keeping that input from becoming something else.

### Connection metadata

[Declared headers and `meta`](./metadata) are peer-controlled **labels** —
never authorization inputs. wRPC holds that line structurally: both bags are
size-capped on the encoded input (`metaMaxBytes`), plain-object-checked,
`__proto__`-stripped and frozen; the ws query path cannot spoof an observed
header (observed always wins the merge, and reserved names — `cookie`,
`host`, `origin`, the forwarding and client-ip spellings, `sec-*`,
`content-*`, `proxy-*`, `x-wrpc-*`, and the exact namespaces identity-aware
proxies set about the user they authenticated (`x-auth-request-*`,
`x-amzn-oidc-*`, `x-goog-iap-*`, `x-ms-client-principal*`, `remote-user`) —
are dropped from it outright; `declaredHeaders: [...]` allowlists the rest,
and `context.meta.declared` names what came from a declaration); and every
violation is a refusal that leaves the connection unlabelled, never an
error that leaks parsing internals. The one
rule the framework cannot enforce for you: never branch an access decision
on `client.meta` — that is the session's job.

### Access control

`access: 'session'` is the built-in gate: no [session](./sessions), `403`,
before the handler runs. It is coarse on purpose. Anything finer — roles,
tenancy, ownership — belongs in a [hook](./hooks), where a throw ends the call
with your code:

```js
const { WrpcError } = require('@alexify/wrpc');

const requireRole = (role) => async (context) => {
  if (!context.session?.state.roles?.includes(role)) throw new WrpcError('Forbidden', { code: 403 });
};
```

`system/introspect` is a procedure like any other, so router-level hooks apply
to it too — which is the third option beyond `introspection: 'session' | false`.

### The cross-site GET gate

A `SameSite=Lax` cookie rides along on cross-site **navigation**. Convenient
for web pages, dangerous for an RPC endpoint: an attacker's page could point a
browser at `{basePath}/account/deleteEverything` and the cookie would come
along.

So in [REST mode](./server#what-it-serves) a `GET`/`HEAD` only gets its
cookie-restored session when the request proves same-origin intent through
`Sec-Fetch-Site`. A cross-site one runs anonymously — public procedures only,
`403` for the rest. Packet-mode `POST`s are unaffected, and non-browser peers
that send no Fetch metadata keep their session.

### Origin, on the upgrade

CORS in a browser is a courtesy the browser extends. On the **WebSocket
upgrade** it is a real defence, because browsers do not apply the same-origin
policy to WebSockets: without an allowlist, any page anywhere can open a socket
to your server with the user's cookies attached. Configure `cors.origins` and
the default `verifyClient` refuses a mismatched `Origin` outright. See
[Server → CORS](./server#cors).

### Headers on every HTTP answer

Every HTTP answer carries `X-Content-Type-Options: nosniff` and
`Strict-Transport-Security: max-age=31536000` — HSTS for the host that
answered, and nothing wider. `includeSubDomains` commits every subdomain you
have to HTTPS, and `preload` is consent to a list compiled into browsers that
takes months to leave; both are the domain owner's to say, not a library's.
Say them with [`http.hsts`](./server#options):

```js
new Server({ router, http: { hsts: 'max-age=63072000; includeSubDomains; preload' } });
new Server({ router, http: { hsts: false } }); // a proxy in front already sends it
```

## Prototype pollution

Peer-controlled strings become object keys in three places, and each one is
defended rather than trusted:

- **Session state.** `context.session.state.x = v` goes through a proxy that
  uses `Object.defineProperty`, not assignment — so `state['__proto__'] = x`
  stores a value instead of swapping the object's prototype.
- **Unit and method names.** `assignKey` in the router applies the same rule at
  definition time.
- **Query parameters.** REST mode parses them with
  `Object.fromEntries(new URLSearchParams(...))`, which uses `CreateDataProperty` —
  so `?__proto__=x` lands as an own property. A hand-rolled `obj[key] = value`
  loop here would reintroduce the hole, which is why that allocation is
  deliberately not optimized away.
- **Declared metadata.** `JSON.parse` defines `"__proto__"` as an *own* data
  property and pollutes nothing by itself — but application code that
  spreads or `Object.assign`s [`client.meta`](./metadata) bags into a config
  would carry the key along, so wRPC drops it during sanitizing, and both
  bags are null-prototyped and frozen besides.

The same reasoning covers the dispatch tables: any table keyed on peer-controlled
input uses `Object.hasOwn` or a `null` prototype, so `TABLE['toString']` cannot
answer with an inherited function that quietly swallows a packet.

## Resource limits

Every limit below exists because the alternative is memory or CPU a peer can
spend on your behalf.

| Limit | Default | What it bounds |
| --- | --- | --- |
| `maxCalls` | `1000` | In-flight calls per connection — each holds a controller, a context and possibly a queue slot. |
| `maxSubscriptions` | `256` | Live subscriptions per connection. |
| `maxHeldArgs` | 1 MiB | Bytes of args a connection's [watches and rooms](./auth#what-lasts) keep, to be asked about their right with. The args of a live subscription are its handler's, and count nowhere: `maxSubscriptions` of them, each as large as `maxBuffer` lets a message be — lower that, and refuse what a schema does not name. |
| `eventOrder` `limit`, `bytes` | `1024`, 16 MiB | Events of a connection that wait behind the [hooks](./hooks#event-order) of the ones before them, and the bytes they came in. |
| `maxBatch` | `128` | Packets in one [batch frame](./client#batching). |
| `maxStreams` | `256` | Binary [streams](./streams#limits) a connection holds open — each is the peer's to announce. |
| `maxOutboundStreams` | `256` | Binary streams a server has open **towards** a connection — each a writable and whatever feeds it, held for as long as its receiver likes (see `streamHoldTimeout`), and a peer that calls a download in a loop decides how many. Past it `createStream()` throws, and the call is answered `429`. |
| `maxStreamBuffer` | 64 MiB | Bytes the streams of a connection may hold — a chunk counted with what it costs to hold, not by its bytes alone; the stream nobody reads yet that goes past it fails with `413`. Where the socket can be paused (the built-in engine, WebTransport) the streams being read are [held to half of it together](./streams#shared), and a connection holds the cap and one chunk per stream being read — so bound the size of a message too (`ws.maxPayload`). On a carrier that cannot pause (uWebSockets.js, a WebRTC channel, a broker session) what a reader is behind by counts too. A sender that asked is [told how far it may send](./streams#limit) there and never gets that far; the cap is for the one that did not ask, or did not wait. |
| `streamHoldTimeout` | 5 min | How long a stream this end sends may stand at one [limit](./streams#limit) of its receiver's before it is stopped with `408`: a receiver that takes no byte and keeps repeating its limit holds a handler's producer otherwise. |
| `streamIdleTimeout` | 30 s | How long a stream nobody reads keeps its bytes and its slot before it fails with `408`. Also how long a reader may leave chunks waiting while its sender is held back, and — twice it — how long a peer may hold a stream this server sends and say nothing, before the server stops it: a peer that pauses a download and goes quiet does not pin its handler for the connection's life. |
| `maxBuffer` | 100 MiB | Largest inbound WebSocket message — every message, compressed or not (the built-in engine; uWebSockets.js has one limit, `maxPayloadLength`, 16 MiB). |
| `maxPayload` | 16 MiB | Largest **inflated** message under permessage-deflate: what a few kilobytes on the wire may become. It does not bound a message sent uncompressed — `maxBuffer` does. |
| `maxBodySize` | 10 MiB | Largest HTTP body. |
| `maxBackpressure` | `maxBuffer` | Outbound buffering before a socket is dropped. |
| `queue: { concurrency, size }` | per procedure | Work admitted to one handler; overflow answers `503`. |
| `timeout` | per procedure | A handler that never returns answers `408`. |

Over-limit paths answer with a code and stay up: `429` for too many calls,
`503` for a full queue or a draining server, `408` for a timeout. They are
[errors](../reference/errors), not disconnects.

### Compression bombs

`permessage-deflate` inflates on the receive path, where a small frame can
expand into a large buffer. Decompression is therefore capped by
`maxOutputLength` — a frame that would exceed it fails instead of allocating.
Enable deflate when bandwidth is the constraint; see the
[cost on fan-out](./performance#fan-out) before turning it on everywhere.

### SSE channels

The [SSE transport](./sse) keeps server-side state per channel, so it is
bounded on three axes: `maxChannels` (10,000), `maxChannelsPerAddress` (100 —
answering `429`), and `replayBytes` (1 MiB of retained frames per channel). A
channel whose stream dropped is held only for `retention` (30 s).
Behind a load balancer the per-address axis counts the balancer's one
address — inject `sse: { clientAddress }` or disable that axis; see
[SSE](./sse).

## Channel and session binding

**The server mints the SSE channel id** and hands it out once, in the `ready`
frame. The channel is bound to the cookie identity of the GET that created it,
and every re-attach and POST must present the same one — a request naming a
live id without it is refused with `403`. So a leaked id (URLs end up in logs
and referrers) is **not** a bearer token for that channel's session. An id the
server no longer holds answers `409`, and the built-in transport reacts by
starting a fresh channel.

Session cookies are built against the RFC 6265 grammar, and a name or value
outside it throws rather than being emitted — a token from an injected
`generateToken` cannot smuggle attributes or a second cookie into the
`Set-Cookie` line.

## Error messages do not leak

A 4xx is part of the protocol conversation and travels with its message: the
peer sent something wrong and deserves to know what. A **5xx is a server
internal**, so its message is replaced with the generic status text on the wire
and the real one goes to the log — unless the error explicitly opts in with
`expose: true`.

```js
throw new WrpcError('Rate limited: 100/min', { code: 429 }); // 4xx — the message travels
```

Stack traces never travel. See the [error reference](../reference/errors) for
the full code table.

## Results leave as their schema says

A procedure with a `schema.response` and a [`serializerCompiler`](./router#compilers)
at any of its levels sends what the serializer writes — the projection of the
schema — and nothing else, on every path: one call, an HTTP batch, a REST
body, a feed's values, an `onSend` hook's payload. A field a handler returns
by mistake (`passwordHash` on a user row) does not reach the peer — nor an
`onSend` hook, on a [typed](../reference/protocol#typed-payloads) connection either. 3.x used
the serializer on a single call only, and sent the whole result on the
others. A procedure without one sends what its handler returns: redact in
`preSerialization`, or declare the response.

An **error** is held back the same way: the message and the `details` of a `5xx` stay
in your log. Under fastify that includes one whose
[`statusCode` was not meant for the caller](./adapters/fastify#error-status) — the
`403` of a cloud SDK, with the role and the bucket in its text.

## Subprotocol negotiation

The client offers the [protocol revisions](../reference/protocol#versioning)
it speaks — `wrpc.v2, wrpc.v1` — and the server selects the newest; a 1.0
peer on either end settles the connection on `wrpc.v1`, where bytes travel
as 1.0's JSON. A server can require a revision through `protocols` /
`handleProtocols` on the [engine](../reference/engine#attach-options), where
returning `false` rejects the handshake — useful when a shared listener must
tell wRPC clients apart from everything else pointed at the same port.

The same header also carries data: a browser client rides its declared
`headers`/`meta` and a Bearer credential as `wrpc.h.`, `wrpc.m.` and
`wrpc.bearer.` offers ([why](./metadata#declared-headers-the-headers-client-option)).
Those tokens are taken out of `offered` before your `handleProtocols` runs
and out of `context.meta.headers`, and an engine never echoes one — a
selector like `(offered) => offered.at(-1)` cannot reflect a credential into
the response. They remain on the raw `req.headers`, so keep that header out
of access logs the way you would `Authorization`.

## What wRPC does not do for you

- **It is not a firewall.** Rate limiting beyond the per-connection caps is an
  `onRequest` hook plus your own bucket — see
  [Rate limiting & throttling](./rate-limiting).
- **It does not authenticate.** `startSession` trusts whatever your login
  handler verified.
- **It does not check a hook of yours that reads the args too early.**
  `extra.args` in `onRequest` parses a body before the access check: see
  [the warning](./hooks#extra). And `false` at a procedure takes an inherited guard
  off it — the `hooks.disabled` line at startup lists where.
- **It does not know what a caller may do.** An `access: 'session'` procedure runs
  for every session there is. The [rights](./auth#rights) — `preAuthorize` for a kind of
  thing, `authorize` for one record — are functions of yours; asked there rather than
  in a hook, they refuse unless they say yes and are asked again while a feed or a room lasts.
- **It does not encrypt by default.** Run `protocol: 'https'`, or terminate TLS
  at a proxy and run `'http'` behind it — that comes first, always. Where TLS
  ends before the data does (a Redis backplane, a broker's log, a shared
  session store, a TLS terminator you do not run, a relay that should not
  read what it relays), [Encryption](./encryption) is the opt-in layer.
- **It does not sanitize your data.** `input`/`output` validators are yours to
  write; wRPC only runs them.
