<p align="center">
  <img src="https://wrpc.vercel.app/logo-mark.svg" width="104" height="104" alt="wRPC">
</p>

<h1 align="center">wRPC</h1>

[![npm](https://img.shields.io/npm/v/%40alexify%2Fwrpc)](https://www.npmjs.com/package/@alexify/wrpc)
[![CI](https://github.com/Alexis-Technologies/wrpc/actions/workflows/ci.yml/badge.svg)](https://github.com/Alexis-Technologies/wrpc/actions/workflows/ci.yml)
[![node](https://img.shields.io/node/v/%40alexify%2Fwrpc)](#installation)
[![dependencies](https://img.shields.io/badge/runtime_dependencies-0-brightgreen)](#bundle-size)
[![docs](https://img.shields.io/badge/docs-online-blue)](https://wrpc.vercel.app/)
[![license](https://img.shields.io/npm/l/%40alexify%2Fwrpc)](./LICENSE)

**wRPC** (Web RPC) is a fast, **zero-dependency** RPC protocol for Node.js and
browsers: one router of procedures, served over every transport the web has —
WebSocket, HTTP and REST, Server-Sent Events, WebTransport and WebRTC — and
between services over Redis, NATS, RabbitMQ or Kafka. Subscriptions that
resume, rooms that scale across processes, binary streams with backpressure
that reaches all the way into TCP, compression and encryption where you want
them — [under 30 KB min+gzip](#bundle-size) in a browser bundle, a budget CI
enforces, and nothing at all in your lockfile.

```javascript
const { Server, WrpcClient, defineRouter, procedure } = require('@alexify/wrpc');

const router = defineRouter({
  greeting: {
    hello: procedure({
      access: 'public',
      handler: async (context, { name }) => `Hello, ${name}`,
    }),
  },
});

const server = new Server({ router, host: '127.0.0.1', port: 8000, protocol: 'http' });
await server.listen();

const client = await WrpcClient.connect('ws://127.0.0.1:8000/api');
await client.load('greeting');
await client.api.greeting.hello({ name: 'World' }); // → 'Hello, World'
```

📖 **[Full documentation](https://wrpc.vercel.app)** · [Getting
started](https://wrpc.vercel.app/guide/getting-started) · [Wire
protocol](https://wrpc.vercel.app/reference/protocol)

### Why zero dependencies?

**Nothing extra in the process handling your RPC traffic.** `package.json` has
no `dependencies` field at all — and no `peerDependencies` or
`optionalDependencies` either, because those are dependencies with extra steps.
The WebSocket engine is written from scratch (RFC 6455 + 7692), and the handful
of utilities borrowed from elsewhere were copied in and adapted rather than
installed.

**Optional integrations are injected, not depended on.** uWebSockets.js, Redis,
fastify, express and TanStack Query all work — you `require` them and hand them
over, and wRPC duck-types the injection at the boundary. So the integrations
you do not use cost you nothing, and the ones you do use are on your version,
not ours.

**One protocol, both sides.** The browser build contains zero Node builtins, so
the client that talks to your server is the same implementation, not a
reimplementation.

### Positioning

| | **wRPC** (`@alexify/wrpc`) | **tRPC** | **Socket.IO** | **gRPC / Connect** | **wRPC** (Bytecode Alliance) | **webrpc** |
| --- | --- | --- | --- | --- | --- | --- |
| Transports | WebSocket, HTTP + REST, SSE, WebTransport, WebRTC, worker port, message broker | HTTP, SSE, WebSocket | WebSocket, long-polling, WebTransport | HTTP/2; Connect: HTTP/1.1–3 | TCP, QUIC, WebTransport, Unix sockets | HTTP POST |
| Peer to peer | WebRTC data channels | — | — | — | — | — |
| Contract / types | declared or generated, no build step | inferred from the router | hand-written generics | `.proto` + codegen | WIT + codegen | RIDL + codegen |
| Realtime | subscriptions (resume), events, rooms, acks | subscriptions (resume) | events, rooms, acks | streaming RPCs | streams and futures | server-streaming |
| Binary | bytes in any packet, streams with backpressure | binary inputs | bytes in events | protobuf bytes | `list<u8>`, `stream<u8>` | file up/download |
| Message brokers | feeds, consumers, RPC (experimental) | — | a broadcast backplane | — | NATS (0.17 release) | — |
| Encryption beyond TLS | sealed envelopes, Noise, HPKE, E2EE (experimental) | — | — | — | — | — |
| JS runtime deps | **0** | 0 | 6 | 0 + a peer (Connect) | 0 | 0 (generated) |
| Polyglot | JavaScript only | TypeScript only | many clients | many languages | Rust, Go, JS | 6 languages |

**Which wRPC?** The Bytecode Alliance's wRPC is an unrelated WIT-based RPC
framework for WebAssembly components; webrpc is schema-first code generation
over HTTP and JSON. Both are in the table because both are reasonable choices
— see [Why wRPC?](https://wrpc.vercel.app/guide/why#against-the-alternatives),
where every cell has its source.

### When NOT to use wRPC

- **You want an API wRPC does not shape.** A procedure can declare a real
  REST mapping — verb, path, status, `/vN` version paths, schemas,
  `wrpc types --openapi` — but the URL surface follows your router. If the
  HTTP contract itself is the product, design it first.
- **Your stack is polyglot.** The protocol is documented and small enough to
  reimplement, but the only implementation today is JavaScript. gRPC or
  Connect, webrpc, or — for WebAssembly components — the Bytecode Alliance's
  wRPC are built for many languages.
- **You need delivery guarantees from rooms.** Rooms are at-most-once fan-out,
  not a queue. Subscriptions with `tracked()` values and an event log let a
  client catch up, and the broker family adds at-least-once queue consumers
  and durable feeds (experimental) — exactly-once is the broker's and your
  application's to build.
- **You need audio or video.** The WebRTC layer moves data over data
  channels, not media tracks.
- **You want end-to-end type inference from server code.** tRPC's model — where
  the client's types come from the server's implementation with nothing written
  twice — is genuinely nicer if your whole stack is TypeScript. wRPC's contract
  is declared or generated, deliberately, because it must also work for
  JavaScript users and across a network boundary the compiler cannot see.

## Table of Contents

- [Installation](#installation) · [Bundle size](#bundle-size) · [Browser usage](#browser-usage)
- [Quick Start](#quick-start)
- [Features](#features)
- [Exports](#exports)
- [Documentation](#documentation)
- [Contributing](#contributing) · [Changelog](#changelog) · [Security](#security) · [License](#license)

## Installation

```bash
npm install @alexify/wrpc
```

Requires **Node.js ≥ 22** (or any modern browser through a bundler). The
package is CommonJS and ships as-is — no build step and no transpile;
`require('@alexify/wrpc')` and `import { Server } from '@alexify/wrpc'` both
work.

### Bundle size

Measured with `pnpm size` (esbuild, fully minified with identifier mangling,
then gzipped):

| Entry | min | min+gzip | over main | budget |
| ----- | ---:| --------:| ---------:| ------:|
| `@alexify/wrpc` — browser (client, streams, chunks) | 86.0 KB | **29.7 KB** | — | 30.0 KB |
| `@alexify/wrpc` — node (client + server) | 433.3 KB | 148.6 KB | — | — |
| `@alexify/wrpc/ws` (WebSocket engine) | 40.1 KB | 14.1 KB | — | — |
| `@alexify/wrpc/engine` (engine port) | 40.6 KB | 14.3 KB | — | — |
| `@alexify/wrpc/uws` (uWebSockets.js adapter) | 66.1 KB | 24.3 KB | — | — |
| `@alexify/wrpc/fastify` | 392.9 KB | 135.9 KB | — | — |
| `@alexify/wrpc/express` | 363.6 KB | 125.2 KB | — | — |
| `@alexify/wrpc/scaling` (rooms backplane) | 8.3 KB | 3.2 KB | — | — |
| `@alexify/wrpc/broker` (broker core, memory broker) | 274.7 KB | 96.1 KB | — | — |
| `@alexify/wrpc/broker/redis` | 41.7 KB | 15.7 KB | — | — |
| `@alexify/wrpc/broker/nats` | 39.7 KB | 14.9 KB | — | — |
| `@alexify/wrpc/broker/amqp` | 43.5 KB | 16.0 KB | — | — |
| `@alexify/wrpc/broker/kafka` | 36.8 KB | 13.8 KB | — | — |
| `@alexify/wrpc/worker` — browser (one connection for every tab) | 112.9 KB | **38.3 KB** | +9.0 KB | 39.0 KB |
| `@alexify/wrpc/worker` — node (worker threads) | 482.8 KB | 165.6 KB | — | — |
| `@alexify/wrpc/worker/piscina` | 81.4 KB | 29.1 KB | — | — |
| `@alexify/wrpc/worker/router` (procedures that run in a page's worker) | 164.3 KB | **56.3 KB** | +47.0 KB | 57.0 KB |
| `@alexify/wrpc/sse` — browser (client transport) | 79.4 KB | **27.5 KB** | +1.5 KB | 28.0 KB |
| `@alexify/wrpc/sse` — node | 198.2 KB | 68.7 KB | — | — |
| `@alexify/wrpc/query` (TanStack bindings) | 3.8 KB | **1.4 KB** | +0.8 KB | 2.0 KB |
| `@alexify/wrpc/auth` (token strategies) | 6.2 KB | **2.7 KB** | +1.4 KB | 3.0 KB |
| `@alexify/wrpc/hooks` (the hooks of a client) | 98.4 KB | **34.2 KB** | +8.2 KB | 35.0 KB |
| `@alexify/wrpc/telemetry` (OpenTelemetry of a client) | 5.0 KB | **2.0 KB** | +1.8 KB | 3.0 KB |
| `@alexify/wrpc/auth/gate` (the per-call auth gate, for a PeerHost) | 23.6 KB | **8.5 KB** | +7.6 KB | 9.0 KB |
| `@alexify/wrpc/deflate` (pure-JS DEFLATE codec) | 12.4 KB | **4.9 KB** | +4.1 KB | 5.0 KB |
| `@alexify/wrpc/protoarray` (the protoarray packet codec) | 88.7 KB | **22.1 KB** | +19.7 KB | 23.0 KB |
| `@alexify/wrpc/encryption` — browser (primitives, sessions, HPKE, E2EE) | 34.5 KB | **12.5 KB** | +10.9 KB | 13.0 KB |
| `@alexify/wrpc/encryption` — node | 49.1 KB | 17.8 KB | — | — |
| `@alexify/wrpc/webrtc` — browser (peer, link, mesh, assertions) | 274.0 KB | **91.5 KB** | +65.3 KB | 92.0 KB |
| `@alexify/wrpc/webrtc` — node | 288.2 KB | 96.3 KB | — | — |
| `@alexify/wrpc/wt` — browser (client transport) | 98.7 KB | **33.9 KB** | +7.7 KB | 34.0 KB |
| `@alexify/wrpc/wt` — node (client and server) | 139.5 KB | 47.9 KB | — | — |

The Node-only rows are reported for visibility into what each subpath pulls in
— they never ship to a browser, and the adapter rows include the whole core
because they bundle it. Only the browser-reachable entries carry a **budget**,
and exceeding one **fails CI**: it is a ratchet against accidental bloat, raised
deliberately in the same change that earns the bytes.

**Over main** is what a page that has the main entry pays for the entry beside it:
an entry that stands on the client core repeats it in its own number, and a page's
bundle holds one copy.

Injected packages (uWebSockets.js, ioredis, fastify, express,
`@tanstack/query-core`) are never bundled — you install what you use.

### Browser usage

The package ships a browser entry (`src/index.browser.js`), resolved
automatically by any bundler that honours the `package.json` `browser` field
and the `browser` condition in `exports` — webpack 5, Vite, esbuild
(`platform: 'browser'`), Parcel, Bun. Rollup users need
[`@rollup/plugin-node-resolve`](https://github.com/rollup/plugins/tree/master/packages/node-resolve)
with `browser: true`.

It contains the client over a WebSocket and plain requests, the stream and chunk
helpers, and **zero Node builtins** — the server half is not in it. What a page
may never use is a subpath of its own, handed to `connect()` as a value:

```js
import { connect, ClientWsTransport } from '@alexify/wrpc';
import { ClientWtTransport } from '@alexify/wrpc/wt';
import { defineHooks } from '@alexify/wrpc/hooks';
import { createTelemetry } from '@alexify/wrpc/telemetry';

const client = await connect('https://api.example.com/api', {
  transport: [ClientWtTransport, ClientWsTransport],
  hooks: defineHooks({ onError: report }),
  telemetry: createTelemetry({ api }),
});
```

The two platform-specific pairs (`chunks`, `runtime`) are swapped automatically, and `scripts/size.js`
fails the build if any browser entry ever resolves a `node:` import or a
package.

## Quick Start

A router of procedures, a server, a client:

```javascript
const { Server, WrpcClient, defineRouter, procedure, tracked } = require('@alexify/wrpc');

const router = defineRouter({
  chat: {
    // a call
    send: procedure({
      access: 'session',
      input: (args) => { if (!args?.text) throw new Error('text is required'); },
      handler: async (context, { text }) => {
        const sent = context.server.to('lobby').emit('chat/message', { text });
        return { sent };
      },
    }),
    // a subscription: many values, one connection
    onMessage: procedure.subscription({
      access: 'session',
      handler: async function* (context, args, { lastEventId, signal }) {
        for await (const message of feed({ signal })) yield tracked(message.id, message);
      },
    }),
    // an inbound, fire-and-forget event
    on: {
      typing: procedure({ handler: async (context, data) => announce(data) }),
    },
  },
  auth: {
    login: procedure({
      access: 'public',
      handler: async (context, { user }) => {
        context.client.startSession(undefined, { user });
        return { ok: true };
      },
    }),
  },
});

const server = new Server({ router, host: '127.0.0.1', port: 8000, protocol: 'http' });
await server.listen();
```

```javascript
const client = await WrpcClient.connect('ws://127.0.0.1:8000/api');
await client.load('chat', 'auth');

await client.api.auth.login({ user: 'ada' });
client.api.chat.on('message', ({ text }) => console.log(text));
client.sendEvent('chat/typing', { who: 'ada' });

for await (const message of client.api.chat.onMessage.iterate()) {
  console.log(message);
}
```

## Features

| Area | What you get |
| ---- | ------------ |
| **RPC** | [Router and procedures](https://wrpc.vercel.app/guide/router) with access control, [Standard Schema](https://standardschema.dev) validators, timeouts, concurrency queues and versioned units |
| **Realtime** | [Events both ways](https://wrpc.vercel.app/guide/rooms), [rooms](https://wrpc.vercel.app/guide/rooms), [acks](https://wrpc.vercel.app/guide/rooms#asking-a-room) (`client.ask`, `to(room).ask`), [subscriptions with resume](https://wrpc.vercel.app/guide/subscriptions), cancellation, call batching |
| **Hooks** | [Lifecycle phases](https://wrpc.vercel.app/guide/hooks) in the fastify tradition — router, unit and procedure levels flattened into one pipeline; no `(ctx, next)` middleware |
| **Streams** | [Binary upload/download](https://wrpc.vercel.app/guide/streams) interleaved on one connection, with end-to-end backpressure |
| **REST** | [Declarative endpoints](https://wrpc.vercel.app/guide/rest) on the same procedures — verb, path, status, fastify-shaped schemas, `/vN` version paths, OpenAPI via [`wrpc types --openapi`](https://wrpc.vercel.app/guide/cli) |
| **Sessions & auth** | [Cookie-backed sessions](https://wrpc.vercel.app/guide/sessions) restored on reconnect, pluggable store, CSRF-aware REST dispatch; [bearer/payload token carriers, client stores and the authenticate/refresh lifecycle](https://wrpc.vercel.app/guide/auth) |
| **Scaling** | [Rooms backplane](https://wrpc.vercel.app/guide/scaling) over any pub/sub; Redis and in-memory adapters included; [cluster layer](https://wrpc.vercel.app/guide/cluster) — replicated presence (`count` with no round-trip), `fetchClients`, cross-instance commands, node-to-node ask |
| **Worker threads** | [Groups of threads](https://wrpc.vercel.app/guide/workers) described in one place (experimental): a handler that computes runs in another thread with the rest of its call where the connection is, a server in every thread on one port, services reached by the name of their group; wRPC's own threads or your Piscina |
| **Message brokers** | [Broker-agnostic capabilities](https://wrpc.vercel.app/guide/brokers) (backplane, log, queue, direct) with adapters for [Redis](https://wrpc.vercel.app/guide/brokers/redis), [NATS](https://wrpc.vercel.app/guide/brokers/nats), [RabbitMQ](https://wrpc.vercel.app/guide/brokers/amqp) and [Kafka](https://wrpc.vercel.app/guide/brokers/kafka), every client injected: [durable feeds](https://wrpc.vercel.app/guide/brokers/feeds) that resume on any instance, [queue consumers](https://wrpc.vercel.app/guide/brokers/consumers) into procedures with retry and dead-lettering, and [RPC between services](https://wrpc.vercel.app/guide/brokers/rpc) over the broker (experimental) |
| **Transports** | WebSocket, plain HTTP, [Server-Sent Events](https://wrpc.vercel.app/guide/sse), a worker `MessagePort` (Service Worker or SharedWorker), [WebRTC data channels](https://wrpc.vercel.app/guide/webrtc) between browsers (symmetric peers, mesh, built-in or pluggable signaling, stable app-level identity, [server-signed trust assertions](https://wrpc.vercel.app/guide/webrtc-trust)); [WebTransport](https://wrpc.vercel.app/guide/wt) over HTTP/3 (experimental; WebSocket as the fallback, sessions from an injected host); [pluggable wire codec](https://wrpc.vercel.app/guide/codec) and [request metadata](https://wrpc.vercel.app/guide/metadata) (`x-wrpc-meta-<key>`); [compression](https://wrpc.vercel.app/guide/compression) on every wire, off by default — performance first; deflate, Brotli, zstd or your own codec, negotiated as a preference list |
| **Hosts** | Batteries-included [server](https://wrpc.vercel.app/guide/server), or [fastify](https://wrpc.vercel.app/guide/adapters/fastify) / [express](https://wrpc.vercel.app/guide/adapters/express) / [uWebSockets.js](https://wrpc.vercel.app/guide/adapters/uws) / bare `node:http` |
| **Client** | Exponential backoff with full jitter, app-level heartbeat, automatic re-`load()` and re-subscribe, offline/online |
| **Observability** | [Structured logging](https://wrpc.vercel.app/guide/logging) into your pino, [OpenTelemetry](https://wrpc.vercel.app/guide/telemetry) spans and metrics, W3C trace context across the wire |
| **Operations** | [Security](https://wrpc.vercel.app/guide/security) hardening, [graceful drain and shutdown](https://wrpc.vercel.app/guide/production), [benchmarks](https://wrpc.vercel.app/guide/performance) you can reproduce, [testing patterns](https://wrpc.vercel.app/guide/testing) |
| **Encryption** | Opt-in, never in place of TLS, for where TLS ends before the data does: [sealed backplane, cluster and broker messages](https://wrpc.vercel.app/guide/encryption) under a rotating keyring, a [sealed session store](https://wrpc.vercel.app/guide/sessions#sealed), [session encryption](https://wrpc.vercel.app/guide/encryption#session) — canonical Noise on WebSocket/WebTransport, HPKE per request on HTTP/SSE, the server key pinned — and [end-to-end helpers](https://wrpc.vercel.app/guide/encryption#end-to-end). Platform crypto only (AES-256-GCM, X25519, HKDF), checked against the published vectors; other ciphers, KMS keys and post-quantum KEMs by injection |
| **DX** | [Contract-first typed client](https://wrpc.vercel.app/guide/typed-client), [`wrpc types` codegen](https://wrpc.vercel.app/guide/cli), [TanStack Query bindings](https://wrpc.vercel.app/guide/query), hand-maintained `.d.ts` for every subpath |

## Observability

Both are **injected, never depended on** — the package still has no
dependencies. Your logger and your OpenTelemetry SDK are duck-typed.

```js
const pino = require('pino');
const api = require('@opentelemetry/api');
const { createTelemetry } = require('@alexify/wrpc/telemetry');

const server = new Server({ router, logger: pino(), telemetry: createTelemetry({ api }) });
```

`logger` takes a structured logger (pino, bunyan, winston), a `Console`, or
`false` to go silent. wRPC binds children for you — `component`, `peer` and a
per-call `callId` — and `context.log` inside a handler is already scoped to
that call.

`createTelemetry` takes the `@opentelemetry/api` module or your own
`{ tracer, meter }`, and what it answers goes to a server and a client alike. Spans follow the OTel `rpc.*` convention, fourteen metrics
cover calls, connections, subscriptions, broadcasts and streams, and `call`
packets carry W3C trace context so a client span parents the server's across
the network hop.

Neither can break a request: a logger that throws, a broken exporter or a meter
that dies is contained at the call site.

See [Logging](https://wrpc.vercel.app/guide/logging) and
[OpenTelemetry](https://wrpc.vercel.app/guide/telemetry).

## Exports

| Subpath | Exports | Docs |
| --- | --- | --- |
| `@alexify/wrpc` | `Server`, `RpcServer`, `WrpcClient`, `connect`, `ClientWsTransport`, `ClientHttpTransport`, `defineRouter`, `procedure`, `tracked`, `createEventLog`, `createEventStream`, `MemorySessionStore`, `WrpcReadable`, `WrpcWritable`, `WrpcError`, `chunkEncode`/`chunkDecode`, `buildDictionary`, `dictionaryCompressor`, `deflateCompressor`, `brotliCompressor`, `zstdCompressor`, `isCompressor` | [Server](https://wrpc.vercel.app/guide/server) · [Client](https://wrpc.vercel.app/guide/client) · [Compression](https://wrpc.vercel.app/guide/compression) |
| `@alexify/wrpc/ws` | `WebsocketServer`, `Connection`, `Frame`, `FrameParser`, `OPCODES`, `CLOSE_CODES` | [Wire format](https://wrpc.vercel.app/reference/wire-format) |
| `@alexify/wrpc/engine` | `createNodeEngine`, `isEngine`, the `Engine`/`WrpcSocket` contracts | [Engine port](https://wrpc.vercel.app/reference/engine) |
| `@alexify/wrpc/uws` | `createUwsEngine`, `UwsSocket` | [uWebSockets.js](https://wrpc.vercel.app/guide/adapters/uws) |
| `@alexify/wrpc/fastify` | `wrpcFastify`, `findUwsApp` | [Fastify](https://wrpc.vercel.app/guide/adapters/fastify) |
| `@alexify/wrpc/express` | `createWrpc` | [Express](https://wrpc.vercel.app/guide/adapters/express) |
| `@alexify/wrpc/scaling` | `MemoryBackplane`, `createRedisAdapter`, `isBackplane` | [Scaling](https://wrpc.vercel.app/guide/scaling) |
| `@alexify/wrpc/hooks` | `defineHooks` — for a server, a router and a client | [Hooks](https://wrpc.vercel.app/guide/hooks) |
| `@alexify/wrpc/telemetry` | `createTelemetry` — for a server and a client | [OpenTelemetry](https://wrpc.vercel.app/guide/telemetry) |
| `@alexify/wrpc/worker` | `WrpcClientProxy`, `ClientEventTransport` — [one connection for every tab](https://wrpc.vercel.app/guide/browser#workers-service-worker-and-sharedworker), all a browser gets; in Node also `createWorkers`, `serveWorker`, `ClientWorkerTransport`, `transfer` (experimental) | [Worker threads](https://wrpc.vercel.app/guide/workers) |
| `@alexify/wrpc/worker/router` | `createRouterHost`, `defineRouter`, `procedure`, `tracked`, `createEventLog` — procedures that run in a page's worker, beside the server's (experimental) | [Procedures in the worker](https://wrpc.vercel.app/guide/browser#worker-procedures) |
| `@alexify/wrpc/broker` | `MemoryBroker`, `brokerFeed`, `attachConsumers`, `createPublisher`, `attachBrokerRpc`, `ClientBrokerTransport`, `isBroker`, `TopicTails`, `encodeToken` (experimental) | [Message brokers](https://wrpc.vercel.app/guide/brokers) |
| `@alexify/wrpc/broker/{redis,nats,amqp,kafka}` | `createRedisBroker`, `createNatsBroker`, `createAmqpBroker`, `createKafkaBroker` — every client injected (experimental) | [Redis](https://wrpc.vercel.app/guide/brokers/redis) · [NATS](https://wrpc.vercel.app/guide/brokers/nats) · [RabbitMQ](https://wrpc.vercel.app/guide/brokers/amqp) · [Kafka](https://wrpc.vercel.app/guide/brokers/kafka) |
| `@alexify/wrpc/sse` | `SseChannels`, `ServerSseTransport`, `ClientSseTransport`, `SseParser` | [Server-Sent Events](https://wrpc.vercel.app/guide/sse) |
| `@alexify/wrpc/query` | `createQueryUtils` | [TanStack Query](https://wrpc.vercel.app/guide/query) |
| `@alexify/wrpc/auth` | `bearerAuth`, `memoryStore`, `webStorage`, `cookieStorage`, `bearerTransport`, `payloadTransport` | [Authentication](https://wrpc.vercel.app/guide/auth) |
| `@alexify/wrpc/auth/gate` | `createAuthGate`, `isAuthGate` | [Authentication](https://wrpc.vercel.app/guide/auth#per-call-checks) |
| `@alexify/wrpc/deflate` | `createDeflateCodec`, `inflateRaw`, `deflateRaw`, `DeflateError` — a pure-JS DEFLATE codec with a preset dictionary, for browsers and anywhere a synchronous codec is wanted | [Compression](https://wrpc.vercel.app/guide/compression#deflate) |
| `@alexify/wrpc/protoarray` | `protoarrayCodec` — the official protoarray packet codec, negotiated per connection, in a text and a binary form | [Packet codecs](https://wrpc.vercel.app/guide/protoarray) |
| `@alexify/wrpc/encryption` | `createEncryption`, `fetchServerKey`, `sealedStore`, `createIdentity`, `createSealer`, `createOpener`, `generateKey`, `normalizeKeys`, `aead`, `x25519`, `createKdf`, `createNoise`, `createHpke`, `dhKem`, `isCipher`/`isDh`/`isKem`/`isKeyProvider` (experimental) | [Encryption](https://wrpc.vercel.app/guide/encryption) |
| `@alexify/wrpc/webrtc` | `WrpcPeer`, `ClientRtcTransport`, `PeerLink`, `Mesh`, `PeerHost`, `RtcLink`, `wrpcSignaler`, `createSignalingUnit`, `createSignalingHooks`, `createAssertionIssuer`, `createAssertionVerifier`, `createW3cAdapter` | [WebRTC](https://wrpc.vercel.app/guide/webrtc), [identity and trust](https://wrpc.vercel.app/guide/webrtc-trust) |
| `@alexify/wrpc/wt` | `ClientWtTransport`, which is all a browser gets, and in Node `attachSession`, `acceptSessions`, `fromFails`, `failsRequestCallback`, `fromQuico`, `WtSocket`, `isWtSession` (experimental) | [WebTransport](https://wrpc.vercel.app/guide/wt) |
| `wrpc` (bin) | `wrpc types <url> --out api.d.ts` | [Codegen CLI](https://wrpc.vercel.app/guide/cli) |

Every subpath ships hand-maintained TypeScript declarations — no generation, no
`any` where a real type belongs.

## Documentation

- **Start here** — [getting started](https://wrpc.vercel.app/guide/getting-started),
  [why wRPC?](https://wrpc.vercel.app/guide/why).
- **Server** — [server](https://wrpc.vercel.app/guide/server),
  [router](https://wrpc.vercel.app/guide/router),
  [hooks](https://wrpc.vercel.app/guide/hooks),
  [sessions](https://wrpc.vercel.app/guide/sessions),
  [rooms](https://wrpc.vercel.app/guide/rooms),
  [subscriptions](https://wrpc.vercel.app/guide/subscriptions),
  [streams](https://wrpc.vercel.app/guide/streams),
  [scaling](https://wrpc.vercel.app/guide/scaling),
  [cluster](https://wrpc.vercel.app/guide/cluster),
  [REST](https://wrpc.vercel.app/guide/rest),
  [authentication](https://wrpc.vercel.app/guide/auth),
  [metadata](https://wrpc.vercel.app/guide/metadata).
- **Message brokers** — [overview & contracts](https://wrpc.vercel.app/guide/brokers),
  [durable feeds](https://wrpc.vercel.app/guide/brokers/feeds),
  [queue consumers & publishing](https://wrpc.vercel.app/guide/brokers/consumers),
  [RPC over a broker](https://wrpc.vercel.app/guide/brokers/rpc),
  [Redis](https://wrpc.vercel.app/guide/brokers/redis),
  [NATS](https://wrpc.vercel.app/guide/brokers/nats),
  [RabbitMQ](https://wrpc.vercel.app/guide/brokers/amqp),
  [Kafka](https://wrpc.vercel.app/guide/brokers/kafka).
- **Client** — [client](https://wrpc.vercel.app/guide/client),
  [typed client](https://wrpc.vercel.app/guide/typed-client),
  [multiple backends](https://wrpc.vercel.app/guide/multiple-backends),
  [browser & bundling](https://wrpc.vercel.app/guide/browser),
  [CLI](https://wrpc.vercel.app/guide/cli),
  [TanStack Query](https://wrpc.vercel.app/guide/query).
- **Transports & hosts** — [SSE](https://wrpc.vercel.app/guide/sse),
  [WebRTC](https://wrpc.vercel.app/guide/webrtc),
  [WebRTC identity and trust](https://wrpc.vercel.app/guide/webrtc-trust),
  [WebTransport](https://wrpc.vercel.app/guide/wt),
  [wire codec](https://wrpc.vercel.app/guide/codec),
  [uWebSockets.js](https://wrpc.vercel.app/guide/adapters/uws),
  [fastify](https://wrpc.vercel.app/guide/adapters/fastify),
  [express](https://wrpc.vercel.app/guide/adapters/express).
- **Operations** — [security](https://wrpc.vercel.app/guide/security),
  [rate limiting & throttling](https://wrpc.vercel.app/guide/rate-limiting),
  [running in production](https://wrpc.vercel.app/guide/production),
  [testing](https://wrpc.vercel.app/guide/testing),
  [performance](https://wrpc.vercel.app/guide/performance),
  [compression](https://wrpc.vercel.app/guide/compression),
  [encryption](https://wrpc.vercel.app/guide/encryption),
  [logging](https://wrpc.vercel.app/guide/logging),
  [OpenTelemetry](https://wrpc.vercel.app/guide/telemetry).
- **Reference** — [wire protocol](https://wrpc.vercel.app/reference/protocol)
  (revision 2, negotiated with a 1.0 peer; with a changes-since-1.0 table),
  [wire format](https://wrpc.vercel.app/reference/wire-format),
  [engine port](https://wrpc.vercel.app/reference/engine),
  [errors & close codes](https://wrpc.vercel.app/reference/errors),
  [stability & deprecation](https://wrpc.vercel.app/reference/stability).
- **Types** — [`index.d.ts`](./index.d.ts) is the full public surface, plus one
  `.d.ts` per subpath.

## Contributing

See [CONTRIBUTING.md](./CONTRIBUTING.md) for the development workflow, the
house rules (zero dependencies, `.d.ts` and `tsd` in the same change) and the
release checklist.

```bash
pnpm test           # node --test, recursive
pnpm test:coverage  # c8, thresholds 95/95/90/95
pnpm test:types     # tsd
pnpm lint           # oxlint
pnpm size           # bundle-size budgets
pnpm docs:dev       # the documentation site
```

## Changelog

See [CHANGELOG.md](./CHANGELOG.md).

## Security

See [SECURITY.md](./SECURITY.md) for how to report a vulnerability.

## License

MIT — see [LICENSE](./LICENSE).
