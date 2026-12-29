# Server

There are two server objects, and the difference matters:

- **`RpcServer`** is the engine-agnostic core. It knows nothing about
  `node:http`, sockets or listening — you hand it a socket
  (`attachSocket`), a `MessagePort` (`attachPort`), an abstract HTTP call
  (`handleHttpCall`), or any persistent transport (`attach`) — which is how a
  [WebTransport](./wt) session, a [WebRTC](./webrtc) data channel and the
  [broker binding](./brokers/rpc) get in — and it does the RPC. Every
  [adapter](./adapters/fastify) is a thin shell around one.
- **`Server`** is the batteries-included shell: a `node:http(s)` listener plus a
  WebSocket engine, composed around an `RpcServer`. It is what you want unless
  you already have a framework owning the port.

```js
const { Server, defineRouter, procedure } = require('@alexify/wrpc');

const server = new Server({
  router: defineRouter({ /* ... */ }),
  host: '127.0.0.1',
  port: 8000,
  protocol: 'http',
});

await server.listen();
console.log(server.address()); // { address: '127.0.0.1', family: 'IPv4', port: 8000 }
```

`server.rpc` is the core underneath, should you need it.

## Options

Everything is one options object. The RPC half is shared with `RpcServer` and
with every adapter; the network half belongs to the shell.

### RPC options

| Option | Default | Meaning |
| --- | --- | --- |
| `router` | — | The [`Router`](./router). Required. |
| `basePath` | `'/api'` | Where both endpoints live. `''` serves from the root. |
| `sessions` | `{}` | [Session](./sessions) store, cookie and token generator. |
| `auth` | off | [Per-call checks](./auth#per-call-checks): identity (`401`, with a reason) and rights (`403`) on every call, subscribe and inbound event. `true`, or the server's level of the policy. |
| `cors` | `null` | See [CORS](#cors) below. |
| `backplane` | `null` | Carries room events between instances — see [Scaling](./scaling). |
| `instanceId` | a uuid | Identifies this instance on the backplane. |
| `generateId` | uuid v4 | Every id the server mints — `instanceId`, client ids, context uuids, stream ids, REST packet ids, SSE channel ids, the cluster epoch. Bring your own (cuid/ulid). See [Identifiers](./production#identifiers). |
| `introspection` | `true` | `system/introspect` exposure: `true` public, `'session'` gated, `false` off; or `{ access, schemas, authz, snapshots }` — `schemas: false` keeps the input schemas back, `authz: true` adds each method's [effective `authz`](./auth#feeds), `snapshots: true` the metaschema snapshots of [typed payloads](./protoarray#typed-payloads). |
| `maxBatch` | `128` | Packets accepted in one [batch frame](./client#batching). |
| `maxSubscriptions` | `256` | Concurrent [subscriptions](./subscriptions) per client. |
| `maxCalls` | `1000` | In-flight calls per client; past it a call answers `429`. |
| `maxStreams` | `256` | Binary streams a client may hold open — announced and not yet ended; past it a `stream` packet answers `429`. A peer decides how many it announces, and each holds memory until a handler reads it. |
| `maxOutboundStreams` | `256` | Binary streams this server may have open **towards** a client at once — the ones a handler opens with `createStream()`, each until its `end()`, its `terminate()`, its receiver's word or the connection's close. Past it `createStream()` throws a `WrpcError` of `429`, which is what the call is answered. `Infinity` lifts it. |
| `maxStreamBuffer` | 64 MiB | Bytes the [streams of one connection](./streams#limits) may hold — a readable holds everything until it has a reader, and the size a stream announced is the peer's word. The stream nobody reads yet whose chunk goes past it fails and its sender is answered `413`; a stream being read is paced instead — where the carrier can pause, the socket stays paused while the streams being read [hold more than half of it](./streams#shared), and a connection holds this cap and a chunk for each stream being read; on uWebSockets.js, a WebRTC channel and a broker session what a reader is behind by counts too, past its mark of 32 chunks or two megabytes, and a connection holds this cap and what is under the mark of each stream being read. A chunk counts as its bytes plus 256. `Infinity` lifts it. There a sender that asked is [told how far it may send](./streams#limit) — a share of this option — so the cap is met only by one that did not ask, or did not wait. |
| `streamIdleTimeout` | `30000` | Milliseconds a stream a peer announced may go [without a reader and without a byte](./streams#limits) before it fails with `408` and gives its bytes and its slot back — an upload whose call was refused before its handler read it. Swept on a timer of that period. `Infinity` turns it off. The same sweep ends a stream whose reader takes nothing of what waits for it while its sender is [held back](./streams#limit), and, after two of them, a stream this server sends to a receiver that holds it back and went silent — both with `408`. |
| `streamHoldTimeout` | `300000` | Milliseconds a stream this server sends may stand at **one** [limit](./streams#limit) of its receiver's before it is stopped with `408` (`Stream … was held at one limit by its receiver`). A receiver that repeats its limit is taken for alive, and one that repeats the same limit holds a handler's producer — and what it keeps open — for as long as it likes. Looked at on the sweeps of `streamIdleTimeout`; `Infinity` turns it off. |
| `observerTimeout` | `1000` | Milliseconds the [observers of a failure](./hooks.md#observer-timeout) — its `onTimeout` and `onError` hooks, together — may hold its answer up; the answer leaves then, and the hook works on. `0` waits for none, `Infinity` for as long as they take. |
| `maxHeldArgs` | 1 MiB | Bytes of the args of calls that are over which the watches and rooms they left may keep, per connection: under a policy that [asks a right](./auth#what-lasts) it is asked again with them. Past it the next `context.watch()` or `context.join()` is a `429`; `Infinity` counts nothing. |
| `eventOrder` | `'all'` | How the inbound events of one connection wait for the [hooks](./hooks.md) of the ones before them: `'all'` one queue, `'event'` one per event name, `'none'` nobody waits, a function `(name) => key` (`null`: no queue) — or `{ in, limit, bytes, drop }`, where `limit` (`1024` events) and `bytes` (`16777216`) bound what waits on a connection and `drop` (`'new'`, `'old'`) says which event goes past them. See [Event order](./hooks.md#event-order) |
| `acceptRpc` | `true` | Whether RPC is on; a function is asked per message and per request. Off: packets, `/unit/method` calls and new connections are answered `503`, a live connection is answered once more and closed (`1013`), and the [declared REST routes](./rest.md) answer as before — the way to move clients with `transport: [ClientWsTransport, ClientHttpTransport]` to them |
| `workers` | — | The [groups of threads](./workers#handlers) that run the procedures with `worker`: `createWorkers()`, or `host.workers` in a thread. |
| `queueBefore` | `'preHandler'` | Where the [queue](./router.md#timeouts-and-queues) of every procedure that does not say (`queue.before`) stands: before `'preValidation'`, `'authorize'`, `'preHandler'` or `'handler'` |
| `sse` | `{}` | [SSE](./sse) channel options, or `false` to remove the endpoint. |
| `http` | `{}` | The HTTP side's own options: `compression`, off by default — see [Compression](#compression) — and `hsts`, the `Strict-Transport-Security` value of every HTTP answer: `max-age=31536000` by default (the answering host alone), a string of your own, or `false` for none. |
| `compression` | off | Accept per-message compressed frames from a Node WebSocket client that negotiated them — see [Compression](#compression). |
| `maxMessage` | 16 MiB | The largest inflated client frame accepted on a socket. |
| `attachments` | `true` | Bytes in args, results and events travel as [binary attachments](./streams#attachments) to every peer that negotiated [revision 2](../reference/protocol#versioning); `false` makes the server speak revision 1 — JSON, to everyone, with `wrpc.v1` selected and `wrpc-version: 1` answered. |
| `logger` | `globalThis.console` | Where the server logs — a Console or a pino-shaped logger; `false` silences it. See [Logging](./logging). |
| `telemetry` | `null` | OTel traces and metrics — see [Telemetry](./telemetry). |
| `hooks` | — | The server's [hooks](./hooks#levels): in front of every router's, unit's and procedure's, `system/introspect` included. |
| `validatorCompiler` | — | The server's level of the [validator compiler](./router#compilers): fastify's `({ schema, httpPart }) => validate`, or ajv itself. A router, a unit or a procedure overrides it. |
| `serializerCompiler` | — | The server's level of the [serializer compiler](./router#compilers): fastify's `({ schema, httpStatus }) => serialize`, or fast-json-stringify behind `{ compile }`. |
| `validation` | `{ input: true, output: false }` | The server's level of [which checks run](./router#switches). |
| `serializer` | `true` | `false` turns the [serializer](./router#switches) off from the server down. |

Every shell and adapter passes these on to the `RpcServer` it builds; a
router, a unit or a procedure sets the same fields for itself, and the
nearest level wins field by field — see [Levels](./router#levels).

### Network options

| Option | Default | Meaning |
| --- | --- | --- |
| `host` / `port` | — | Passed to `listen()`. Port `0` binds a free one. |
| `protocol` | `'https'` | `'http'` uses `node:http`; anything else uses `node:https`. |
| `key` / `cert` / `SNICallback` | — | TLS material, forwarded to `https.createServer`. |
| `reusePort` | `false` | Shares the port with other listeners that say the same, and the kernel gives each connection to one of them: a server in [each of several threads](./workers#network). Linux, Node.js 22.12 or later; elsewhere listening fails. Two copies of one application started by mistake both succeed. A standalone engine does not read it |
| `nagle` | `false` | Nagle's algorithm on the listener's sockets. `true` holds a small message until the one before it is acknowledged, up to 40 ms on Linux. What one turn sends leaves in one write either way, so `true` can save packets only where small messages follow each other faster than a round trip — a feed of ticks to a distant phone — and pays for it in delay. A standalone engine and the adapters' own servers do not read it. |
| `engine` | `createNodeEngine()` | The WebSocket [engine](../reference/engine). |
| `ws` | `{}` | Forwarded to the engine's `attach()` — `path`, `protocols`, `verifyClient`, `perMessageDeflate`, … Compression is **off** until you pass `perMessageDeflate` — see [performance](./performance#compression-is-off-by-default). |
| `maxBodySize` | 10 MiB | Request-body cap in bytes for the built-in HTTP path. |
| `retry` | `3` | `EADDRINUSE` bind attempts before giving up. |
| `timeouts.bind` | `2000` | Milliseconds between those attempts. |

## What it serves

Under `basePath` (`/api` by default) the server answers three shapes of
request, plus the WebSocket upgrade:

```
WS   {basePath}          the WebSocket upgrade (bare '/' is accepted too)
POST {basePath}          packet mode: a JSON call packet as the body
ANY  {basePath}/:unit/:method   REST mode: args from the query string and body
GET  {basePath}/events   the SSE stream (see the SSE guide)
```

Every HTTP request, whichever host received it, goes through the same
`handleHttpCall` and is routed like this:

```mermaid
flowchart TD
  R["handleHttpCall(call)"] --> O{"OPTIONS?"}
  O -- "yes" --> PF["200, CORS headers"]
  O -- "no" --> C{"origin allowed?"}
  C -- "no" --> F403["403"]
  C -- "yes" --> EN["encryption, when configured:<br>key discovery · unwrap a sealed request ·<br>426 for plaintext under required"]
  EN --> P{"path and method"}
  P -- "GET {basePath}/events" --> SSE["open or re-attach<br>an SSE channel"]
  P -- "POST {basePath} with<br>x-wrpc-channel" --> CP["that channel's Client —<br>202, answer on the stream"]
  P -- "POST {basePath}" --> PK["packet mode:<br>one packet or a batch"]
  P -- "{basePath}/…" --> RT{"a declared<br>http route?"}
  RT -- "yes" --> DR["declarative REST:<br>{ params, query, body }<br>→ the plain result"]
  RT -- "no" --> CV["conventional REST:<br>/unit/method<br>→ a callback envelope"]
  P -- "anything else" --> F404["404"]
```

A packet-mode or REST request gets a short-lived `Client` of its own, so
sessions, hooks, validation and telemetry run exactly as they do on a socket.
In packet mode, one response answers a whole batch. A channel POST is the
exception: it belongs to the channel's long-lived `Client`.

**Packet mode** is the wire protocol verbatim — the same JSON object a
WebSocket frame carries, in an HTTP body. It is what the HTTP client transport
and the `wrpc types` CLI use.

**REST mode** exists so anything that speaks HTTP can call a procedure without
knowing the protocol. Query parameters and the JSON body are merged into the
args object, with the body winning:

```bash
curl 'http://localhost:8000/api/greeting/hello?name=World'
curl -X POST http://localhost:8000/api/greeting/hello -d '{"name":"World"}' \
  -H 'content-type: application/json'
```

A versioned unit keeps its version in the path segment:
`{basePath}/auth.v1/signIn`.

The response is always a `callback` packet, and the error code becomes the HTTP
status — `404` unknown method, `403` no session, `418` if that is what your
handler threw. See [the protocol reference](../reference/protocol#callback-server-client).

## CORS

With no `cors.origins` configured, responses carry
`Access-Control-Allow-Origin: *` and the WebSocket upgrade accepts any origin.
That is convenient and it is **not** what you want in production for anything
holding a session — configure an allowlist:

```js
new Server({
  router,
  cors: {
    origins: ['https://app.example'],   // or (origin) => boolean
    credentials: true,                  // needed for the session cookie
  },
});
```

| Field | Default | Meaning |
| --- | --- | --- |
| `origins` | — | An allowlist array, or a predicate. |
| `credentials` | `false` | Emits `Access-Control-Allow-Credentials`. |
| `methods` | `'POST, GET, OPTIONS'` | `Access-Control-Allow-Methods`. |
| `headers` | `'Content-Type, x-wrpc-channel, last-event-id, x-wrpc-meta'` | `Access-Control-Allow-Headers`. A string, or an array joined with `', '`. |
| `metaHeaders` | — | Meta keys allowed as per-key `x-wrpc-meta-<key>` headers. Appended to `headers`. |

Four things worth knowing:

- Once `origins` is set, every response carries `Vary: Origin` — allowed or
  not — so a shared cache can never serve one origin's grant to another.
  `credentials` is what the session cookie needs; a wildcard origin cannot
  carry credentials, which is the other reason to configure an allowlist.
- A disallowed origin is refused **403**, not merely denied the grant. The
  page could not read the answer either way — but without the refusal the
  call would still have *run*, with the cookie session restored, which is
  exactly the cross-site request an allowlist exists to stop.
- Replacing `headers` drops `x-wrpc-channel`, `last-event-id` and
  `x-wrpc-meta` unless you put them back — the first two are what the
  [SSE transport](./sse) sends, so removing them disables cross-origin SSE,
  and the third carries [connection metadata](./metadata).
- `metaHeaders` exists because CORS has **no wildcard for header names**. A
  client using [`metaFormat: 'prefixed'`](./metadata#choosing-a-spelling-metaformat)
  sends one real header per meta key, so each key must be named:
  `metaHeaders: ['userId']` grants `x-wrpc-meta-user-id` — normalized with
  the same rule the client uses, so a camelCase config still grants the name
  that actually arrives. The default `metaFormat: 'json'` needs none of
  this: it sends the one already-allowed `x-wrpc-meta` header whatever the
  keys are.
- A request with **no** `Origin` header always passes the upgrade check.
  Non-browser peers (curl, server-to-server) send none, and the header is not a
  credential in any case.

The same origin check gates the **WebSocket upgrade**, where it is a real
defence rather than a browser courtesy: browsers do not apply the same-origin
policy to WebSockets, so without an allowlist any page anywhere can open a
socket to your server with the user's cookies attached. Configure
`cors.origins` and the default `verifyClient` refuses a mismatched `Origin`
outright.

## Compression {#compression}

Off by default, like every compression knob in wRPC: a gzip per answer is
CPU spent for every peer to save bytes only some of them need. Turn it on
for the HTTP side with `http.compression`:

```js
new Server({
  router,
  http: {
    compression: {
      threshold: 1024,                            // bytes; smaller answers go plain
      filter: (call) => !call.headers['x-internal'], // per request, optional
      async: { threshold: 256 * 1024 },           // hand bodies this large to the threadpool
      encodings: ['zstd', 'br', 'gzip'],          // this server's order; the default is ['gzip']
    },
  },
});
```

`compression: true` takes the defaults — gzip alone. An answer is encoded
when the request's `Accept-Encoding` admits one of the server's codings, the
body is at or over `threshold`,
nothing upstream set a `Content-Encoding` already (a route's own
[`headers`](./rest#response-headers), a framework compression plugin), and
`filter(call)` — when given — returns `true`. The response then carries
`Content-Encoding`, `Vary: Accept-Encoding` (joined onto the CORS
`Vary: Origin`) and the encoded `Content-Length`. Packet-mode POSTs, batch
frames, REST results and errors all leave through the same funnel; a REST
route's [ETag](./rest#caching) is computed over the plain body, so a `304` is
the same validator whichever encoding was asked for, and a `204` or `304` is
never encoded.

**Which coding** is `encodings`, the server's list in **its** order of
preference: the first one on it the request accepts is used. A weight of
zero refuses a coding and `*` covers the ones not named; other weights say
*acceptable*, not *preferred* — which acceptable coding costs this server
least is not the client's to know (nginx reads the header the same way).

| `encodings` entry | Default level | On a 27 KB answer (`bench/algorithms.js`) |
| --- | --- | --- |
| `'gzip'` or `{ encoding: 'gzip', level, memLevel }` | zlib's 6 | 110 µs, 3,214 B — what every client accepts |
| `'br'` or `{ encoding: 'br', quality }` | 4 | 93 µs, 2,601 B — the smallest at gzip's cost |
| `'zstd'` or `{ encoding: 'zstd', level }` | 1 | 36 µs, 2,848 B — a third of the CPU; Node 22.15+ / 23.8+, a `TypeError` at construction before |
| `{ encoding, encode(bytes), createStream? }` | — | your own coding; `encode` may answer a promise, a failure answers the plain body |

Under ~2 KB the three are within a few bytes and microseconds of each other,
so the list earns its place on large answers. zlib's own Brotli default is
quality 11 — **33 ms** on that answer — which is why the default here is 4.
Browsers announce `br` and `zstd` over HTTPS only, so plain-HTTP development
sees gzip whatever the list says.

Nothing changes on the client: `fetch` sends `Accept-Encoding` and inflates
by itself, in browsers and in Node. The event stream has its own option,
[`sse.compression`](./sse#compression); the WebSocket has
[`perMessageDeflate`](./performance#compression-is-off-by-default).

### The Node client's frames {#node-client-frames}

`perMessageDeflate` compresses what the server sends; a **Node** client's
built-in `WebSocket` only ever inflates, so its uploads — a 4 KB call, a
stream chunk — arrive as they are. The server-level `compression` option
accepts per-message compressed frames from a Node client that asked for
them: the client sends `{ type: 'ping', enc: ['deflate-raw'] }` on open —
its codecs, in its [order of preference](./compression#list) — a server
answers with the first of them it holds as the `enc` of its `pong`, and
from then on the client sends every packet or chunk past the threshold as a binary
frame under a `0x00` marker (a stream chunk never starts with one) that
the server inflates before dispatch. Off on both ends by default; a lone
end stays plain. A packet written by the
[protoarray codec](./protoarray) is compressed in either of its forms. A
browser never needs it — it compresses both directions itself under
`perMessageDeflate`.

```js
new Server({ router, compression: true });                   // accept them
const client = await connect('wss://host/api', { compression: true }); // send them (Node)
```

What it costs — `bench/http-compression.js`, one-shot gzip of a callback:

| Answer | rate | ratio |
| --- | ---: | ---: |
| 295 B (2 rows) | 110,649/sec | 1.7× |
| 1.6 KB (12 rows) | 76,920/sec | 5.5× |
| 8.5 KB (64 rows) | 27,563/sec | 9.9× |
| 135 KB (1000 rows) | 2,056/sec | 12.0× |

The first row is the reason for the 1 KiB threshold; the last one — half a
millisecond on the event loop — is what `async` is for. Under the fastify
adapter, [declared REST routes](./adapters/fastify#declarative-rest-routes)
answer through fastify's own reply and are `@fastify/compress`'s to encode;
the packet endpoint and conventional REST paths under the plugin follow this
option like any host.

## Revisions {#revisions}

`rpc.revision` is the newest [protocol revision](../reference/protocol#versioning)
this server speaks — `2`, or `1` under `attachments: false` or a packet
codec — and `context.client.revision` the one a connection settled on. They
are the questions an upgrade from 1.0 asks: who is still on revision 1 is the
`1` series of `wrpc.server.connections` by `wrpc.revision`
([telemetry](./telemetry#metrics)), and each such connection is a
`revision.peer` debug line ([logging](./logging)).

## Lifecycle

```js
await server.listen();   // resolves with the server; retries EADDRINUSE
await server.close();    // closes clients, the engine, and the listener
```

`listen()` retries only `EADDRINUSE` (`retry` times, `timeouts.bind` apart) —
any other bind error rejects immediately.

::: warning Read the address through `server.address()`
With a [standalone engine](../reference/engine#hosted-vs-standalone)
(uWebSockets.js) there is no node http server at all and `server.httpServer` is
`null`. `server.address()` answers for both shapes.
:::

## Using the core directly

If something else owns the port, skip the shell. This is exactly what the
[express adapter](./adapters/express) does:

```js
const { RpcServer } = require('@alexify/wrpc');

const rpc = new RpcServer({ router });

rpc.attachSocket(socket, { headers, remoteAddress });   // a WrpcSocket or Connection
rpc.attachPort(port);                                   // a node:worker_threads MessagePort
rpc.attach(transport);                                  // any persistent 'packet'/'chunk' transport
await rpc.handleHttpCall({ method, url, headers, body, respond });
```

`handleHttpCall` takes an abstract call description rather than a node
`req`/`res` pair — that is the seam every framework adapter plugs into. The
shape is in [`index.d.ts`](https://github.com/Alexis-Technologies/wrpc/blob/main/index.d.ts)
as `HttpCall`; `src/adapters/common.js` has the helpers that build one from a
framework request.

## Ports

`attachPort(port)` speaks the protocol over a `MessagePort` instead of a
socket: JSON packets as strings, binary chunks as `Uint8Array`. A port has no
handshake, so the [revision](../reference/protocol#versioning) rides its first
`ping` — a wRPC client sends it by itself — and until then the port is sent
no framed message. That covers an embedded peer, or a test harness that wants a
real client against a real server with no network in between; for worker
threads there are [groups](./workers) of them. The `Server` shell wires it
to a `'port'` event, so a host can hand ports in without reaching for
`server.rpc`:

```js
server.emit('port', port);
```

This is *not* the browser Service Worker story — there, the worker holds a real
WebSocket to the server and the page reaches the worker over a `MessagePort`.
That is entirely a client-side arrangement; see
[Client](./client#workers).

`attach(transport)` is the seam under both: any persistent transport that
announces inbound text as `'packet'` and bytes as `'chunk'` events becomes a
client, whether this package knows the wire or not. The one it ships on top
of it is `attachChannel(rpc, dc, options)` from
[`@alexify/wrpc/webrtc`](./webrtc#your-own-connection) — a WebRTC data
channel the application negotiated itself, a browser reaching this server
peer to peer with `connect(url, { transport: ClientRtcTransport, channel })`. Like a
port, a channel carries no request: the client starts with no session, and
what the application observed about the peer goes in `headers` / `data`.
