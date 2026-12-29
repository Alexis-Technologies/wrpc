# Browser & bundling

The same protocol implementation runs in Node.js and in a browser — not a
reimplementation, not a subset of the wire format. What differs is which
*files* the bundler picks, and this page is about that machinery: how the swap
happens, what lands in your bundle, and what is deliberately absent.

## Nothing to configure

```js
import { WrpcClient, connect } from '@alexify/wrpc';

const client = await connect('wss://api.example/api');
await client.load('chat');
```

Any bundler that honours the `browser` field or the `browser` export condition
resolves that import to the browser build automatically: webpack, Vite, esbuild
with `platform: 'browser'`, Rollup (`@rollup/plugin-node-resolve` with
`browser: true`), Parcel, Bun.

## What gets swapped

Two mechanisms, both declared in `package.json`:

| Node file | Browser file | Why |
| --- | --- | --- |
| `index.js` | `src/index.browser.js` | The browser barrel excludes the server half entirely. |
| `src/sse/index.js` | `src/sse/client.js` | A browser needs the [SSE](./sse) client transport, never the channel registry. |
| `src/webtransport/index.js` | `src/client/webtransport.js` | A page dials [WebTransport](./wt); accepting its sessions is a server's. |
| `src/worker/index.js` | `src/worker/browser.js` | In a browser a worker is what holds [one connection for every tab](#workers-service-worker-and-sharedworker); [threads](./workers) are a server's. |
| `src/webrtc/index.js` | `src/webrtc/browser.js` | A browser peer needs the [WebRTC](./webrtc) peer, link and signaler client, never the server-side signaling unit. |
| `src/encryption/index.js` | `src/encryption/browser.js` | The [encryption](./encryption) primitives over `crypto.subtle`, without the Node-only sealed store and replay cache. |
| `src/chunks.js` | `src/chunks.browser.js` | `Buffer` vs `TextEncoder`/`TextDecoder` for [binary framing](./streams). |
| `src/runtime/node.js` | `src/runtime/browser.js` | `node:crypto` vs `globalThis.crypto` for id generation. |

The first six are the `browser` condition of each entry in `exports` — every
subpath resolves straight to its file under `src/`, nothing at the package root
but the main entry. The legacy `browser` field carries the main entry and the
halves inside `src/` that a file requires (which `exports` cannot reach), so a
resolver gets the browser build whichever of the two it reads; the subpaths
themselves need one that reads `exports`, as every bundler named above does.

## What is in the browser entry

```js
connect, WrpcClient, ClientWsTransport, ClientHttpTransport,
WrpcReadable, WrpcWritable, chunkEncode, chunkDecode,
Emitter, EventStream, createEventStream,
isCodec, isNegotiatedCodec, isCompressor,
WrpcError, ConfigError, ArgumentError, ClosedError, ProtocolError, TransportError
```

That is the whole runtime surface — and it contains **no Node builtins**, so
nothing pulls in a polyfill for `node:http`, `node:crypto`, `node:zlib` or
`Buffer`.

## What a page adds {#what-a-page-adds}

The main entry is a client over a WebSocket or plain requests. Everything a page
may never use is a subpath of its own, handed to `connect()` as a value, so that
only the page that imports it downloads it:

```js
import { connect, ClientWsTransport } from '@alexify/wrpc';
import { ClientWtTransport } from '@alexify/wrpc/wt';
import { defineHooks } from '@alexify/wrpc/hooks';
import { createTelemetry } from '@alexify/wrpc/telemetry';

const client = await connect('https://api.example/api', {
  transport: [ClientWtTransport, ClientWsTransport],
  hooks: defineHooks({ onError: report }),
  telemetry: createTelemetry({ api }),
});
```

| Import | Brings | Over the main entry |
| --- | --- | ---: |
| `ClientSseTransport` of `/sse` | [Server-Sent Events](./sse) | 1.5 KB |
| `ClientWtTransport` of `/wt` | [WebTransport](./wt), and compression per message on it | 7.7 KB |
| `ClientEventTransport`, `WrpcClientProxy` of `/worker` | [one connection for every tab](#workers-service-worker-and-sharedworker) | 9.0 KB |
| `defineHooks` of `/hooks` | [the lifecycle of a client](./hooks#client-hooks), the [rights](./client#checking-a-right-before-calling) it asks | 8.2 KB |
| `createTelemetry` of `/telemetry` | [spans and metrics](./telemetry#in-a-browser) | 1.8 KB |

Forgetting one is an error that names it: `hooks` as a bare object, a `worker`
without its transport or a `webrtc:` URL without `ClientRtcTransport` is a
`ConfigError` with the import to add. The rule is the same in Node.js, so a test
there fails as the page would. A page that takes all five weighs 58.0 KB; in 4.2
the main entry alone was 50.

::: warning Server exports are not in the browser build
`Server`, `RpcServer`, `defineRouter`, `procedure`, `RoomRegistry`,
`MemorySessionStore`, `ServerTransport` and friends exist only in the Node
entry. Importing one in browser code is a build error, not a runtime surprise —
which is the point of splitting the barrels rather than tree-shaking one.
:::

### Types without `@types/node`

`src/index.browser.d.ts` (the `browser` types condition) re-exports
`src/client.d.ts` and nothing else, so browser consumers never inherit the
Node type dependencies that `index.d.ts` carries. That split is why a
front-end `tsconfig` with no `"types": ["node"]` type-checks cleanly
against `@alexify/wrpc`.

Note the asymmetry: the browser *types* include wire-packet interfaces and
other type-only declarations that have no runtime counterpart. Types are
erased; imports are not.

## Bundle size

Measured with `pnpm size`, which bundles each entry with esbuild and reports
min+gzip. Browser-reachable entries carry a **budget**, and exceeding one fails
the run — it is a ratchet, and it runs in CI's lint job.

| Entry | min | min+gzip | over main | budget |
| --- | ---: | ---: | ---: | ---: |
| `@alexify/wrpc` — browser | 86.0 KB | **29.7 KB** | — | 30.0 KB |
| `@alexify/wrpc/sse` — browser | 79.4 KB | **27.5 KB** | +1.5 KB | 28.0 KB |
| `@alexify/wrpc/query` | 3.8 KB | **1.4 KB** | +0.8 KB | 2.0 KB |
| `@alexify/wrpc/auth` | 6.2 KB | **2.7 KB** | +1.4 KB | 3.0 KB |
| `@alexify/wrpc/hooks` | 98.4 KB | **34.2 KB** | +8.2 KB | 35.0 KB |
| `@alexify/wrpc/telemetry` | 5.0 KB | **2.0 KB** | +1.8 KB | 3.0 KB |
| `@alexify/wrpc/auth/gate` | 23.6 KB | **8.5 KB** | +7.6 KB | 9.0 KB |
| `@alexify/wrpc/deflate` | 12.4 KB | **4.9 KB** | +4.1 KB | 5.0 KB |
| `@alexify/wrpc/protoarray` | 88.7 KB | **22.1 KB** | +19.7 KB | 23.0 KB |
| `@alexify/wrpc/encryption` — browser | 34.5 KB | **12.5 KB** | +10.9 KB | 13.0 KB |
| `@alexify/wrpc/worker` — browser | 112.9 KB | **38.3 KB** | +9.0 KB | 39.0 KB |
| `@alexify/wrpc/worker/router` | 164.3 KB | **56.3 KB** | +47.0 KB | 57.0 KB |
| `@alexify/wrpc/webrtc` — browser | 274.0 KB | **91.5 KB** | +65.3 KB | 92.0 KB |
| `@alexify/wrpc/wt` — browser | 98.7 KB | **33.9 KB** | +7.7 KB | 34.0 KB |
| `@alexify/wrpc` — node | 433.3 KB | 148.6 KB | — | — |

The Node-only entries carry no budget because their gzip size is not a shipping
cost; they are measured so a regression is *visible*, not gated.

**Over main** is what a page that has the main entry pays for the entry beside
it: `/hooks`, `/wt`, `/worker`, `/sse` and `/webrtc` stand on the client core,
which their own numbers repeat and a page's bundle holds once. `/worker/router` is a
[worker's](#worker-procedures) and no page's. [`@alexify/wrpc/deflate`](./compression#deflate)
and [`@alexify/wrpc/encryption`](./encryption) sit outside every other entry:
only a page that imports them pays for them. The [WebRTC](./webrtc) entry is a client
**and** a server (a peer serves a router), which is what its budget buys.
[`@alexify/wrpc/query`](./query) requires nothing but the error classes (that is
what keeps it under 2 KB); it takes the client and your `QueryClient` by injection.

::: tip Raising a budget
A budget is a ratchet with a documented escape hatch: if bytes are genuinely
earned, raise the number in `scripts/size.js` in the same change, with a
comment saying why.
:::

## Transports in a browser

| Transport | Use it when |
| --- | --- |
| `ws` (default) | Normal. Full duplex, binary streams, every feature a connection carries. |
| `http` | One-shot calls with no connection — no events, no subscriptions, no streams. |
| `sse` | WebSockets are blocked by a proxy or corporate network. Text only. `ClientSseTransport` of `/sse`. |
| `wt` | [WebTransport](./wt) over HTTP/3 (experimental): binary streams that do not block each other or the calls, unreliable events; `[ClientWtTransport, ClientWsTransport]` falls back where the browser has none. |
| `event` | The connection lives in a worker — a Service Worker or a SharedWorker; the page talks over a `MessagePort`. `ClientEventTransport` of `/worker`. |
| `webrtc` | Peer to peer: the other end is another browser (or a Node process), reached through a [`WrpcPeer`](./webrtc)'s `link` or a data `channel` you negotiated yourself — not a URL. |

The names are what logs, `'transport-fallback'` and hooks call them. What
`connect()` takes is the class, and a URL alone picks between the first two — see
[Client → Transports](./client#transports).

## Workers: Service Worker and SharedWorker

The `event` transport is how one socket serves every tab and survives a page
reload: the worker holds the connection, the page talks to the worker over a
private `MessagePort`. The worker side is the same `WrpcClientProxy` whichever
kind of worker it is.

```js
// in the Service Worker
import { WrpcClientProxy } from '@alexify/wrpc/worker';

const proxy = new WrpcClientProxy({ callTimeout: 7000 });
await proxy.open();

// in the page
import { connect } from '@alexify/wrpc';
import { ClientEventTransport } from '@alexify/wrpc/worker';

const client = await connect(url, {
  transport: ClientEventTransport,
  worker: navigator.serviceWorker.controller,
});
```

```js
// in the shared worker (wrpc-worker.js)
const proxy = new WrpcClientProxy({ url: 'wss://api.example.com' });
await proxy.open();

// in the page
const worker = new SharedWorker('/wrpc-worker.js', { name: 'wrpc' });
const client = await connect(url, { transport: ClientEventTransport, worker });
```

```mermaid
sequenceDiagram
  participant A as tab A
  participant B as tab B
  participant P as worker — WrpcClientProxy
  participant S as server
  A->>P: wrpc:connect, with its own MessagePort
  B->>P: wrpc:connect, with its own MessagePort
  A->>P: call { id: 1 }
  Note over P: ONE upstream WrpcClient (opened by<br>proxy.open() or this first packet),<br>shared by every tab
  P->>S: call { id: 1 }
  S-->>P: callback { id: 1 }
  P-->>A: callback { id: 1 } — to the port that asked
  S-->>P: event chat/message
  P-->>A: event
  P-->>B: event — every tab hears it
  A->>P: wrpc:close (tab closed)
  P->>S: unsubscribe / cancel what tab A had open
```

::: tip Make the proxy in the worker's first turn
A SharedWorker is told of a page by its `connect` event, and a page that arrives
while the worker is still at an `await` is told to nobody: its calls run into
their timeout, and only the second tab works. Construct `WrpcClientProxy` before
the first `await` of the script, as above — `open()` may take its time.
:::

The packets are identical on both hops, so nothing above the transport changes
— [binary attachments](./streams#attachments) included: a frame crosses the
port as bytes and is routed by the packet inside it, an answer to the tab
that asked, an event to every tab. [Binary streams](./streams) cross too,
although a chunk carries nothing but its stream id: the proxy routes it by
the stream's announcement. An upload's chunks go up only from the tab that
announced it, and a server stream's chunks go down wherever its `stream`
packet went. The receiver's word that a stream is
[no longer wanted](./streams#ended-by-the-receiver) is routed the same way:
the server's reaches the tab that announced the upload, a tab's goes up, and
the stream's end comes back to every tab that was handed it.

A server-opened stream is handed to **every tab that was open when it was
announced** — the worker cannot know which of them asked for it — so each has
a copy until it reads it or drops it. A tab that never reads its copy lets it
go by itself: after [`streamIdleTimeout`](./streams#limits), or at its
`maxStreamBuffer`, and without a word to the server — the tab that is reading
goes on. A tab that opens later is sent none of a stream it never heard
announced. And once **no** tab that held the stream is left, the worker tells
the server to stop sending it, as a tab's own reader would.

When more than one tab **reads** such a stream, the server is held to the
slowest of them: each tab says [how far it may be sent](./streams#limit), and
the worker passes on the least. A tab that froze says nothing more, and the
tab held behind it has nothing to read, so the worker keeps the time itself:
the tab whose limit holds the stream is let go of after half a minute of
silence (`proxy.limit.aged` at debug), and the others go on. That is under
the two sweeps a server gives a receiver that went silent — with the default
`streamIdleTimeout`; a server whose sweep is shorter than twenty seconds
stops the stream first. And a reading tab whose own copy ends — it failed
there, or its reader let go — is taken out of the stream alone, while
another tab reads it.

### One connection for the worker as well {#shared-connection}

A worker often has work of its own on the server: a local database that
synchronizes, a cache it warms. Hand the proxy the client that work uses, and
there is still one socket:

```js
// wrpc-worker.js
import { WrpcClient } from '@alexify/wrpc';
import { WrpcClientProxy } from '@alexify/wrpc/worker';

const client = WrpcClient.start('wss://api.example.com/api', { authenticate });
new WrpcClientProxy({ client });

client.on('open', async () => {
  await client.load('sync');
  client.api.sync.changes.subscribe({}, { onData: apply });
});
```

The server sees one client. What it says goes to whoever it is for:

| From the server | Goes to |
| --- | --- |
| an answer, a feed's value | the page — or the worker's code — that asked |
| an event | every page, and the worker's listeners |
| a [question](./client#answering-the-server) | the worker, if it has a `respond()` for it; the pages otherwise |
| a [binary stream](./streams) | whoever is told its id |

**A stream is one reader's.** The server announces a stream before it answers
the call that asked for it, and the announcement names nobody. So the worker
holds the stream until a packet that carries its id is on its way to somebody —
the answer of the call, a value of a feed, an event — and hands it over in front
of that packet. No other page is sent a byte of it. A handler that writes the
whole stream before it answers has it wait in the worker, within what the client
itself may hold: its [`maxStreamBuffer`](./client#options) for all that wait at once
(64 MiB), its `maxStreams`, and its `streamIdleTimeout` — a stream no packet named
for that long (half a minute) is given up, and its sender is told (`408`). An id
that travels some other way, a `BroadcastChannel` say, is one the worker never sees.

The id is looked for as text, anywhere in a packet. So it has to be a text that
occurs nowhere else: the default UUID is, a cuid or a ulid is, and a
[counter](./production#identifiers) on the server is not — `5` is in almost every
packet, and the stream goes to whoever is sent one first. It is also all it takes to
read the stream: a page that can make the server say an id back is handed what the id
names. The same holds for the ids of the calls: a worker and its pages that count
from one each would ask under the same id, which is refused with `400`. A proxy with a `url` goes on
sending every tab a copy, as described above.

**The connection stays the client's.** Its options — `reconnect`, `heartbeat`,
`encryption`, `authenticate`, `headers` and the rest — are the client's, and next to
`client` the proxy takes none of them: `new WrpcClientProxy({ client, heartbeat })`
is a `ConfigError`. [`proxy.close()`](#closing-the-proxy) stops what the pages had running
and leaves the client open. While the client is making a connection a page's call waits for it, past
`authenticate` too; between two attempts it is refused at once with `503`, and
[`retry`](./client#retrying) on the page's client brings it back. So it is with a
feed.

**It starts without a server.** [`WrpcClient.start()`](./client#start) is there at
once and connects when it can. `client` also takes a function, asked for a client
when a page first needs the server, and again after it failed:
`new WrpcClientProxy({ client: () => connect(url) })`. It has thirty seconds to answer;
past them the pages that waited are refused with `503`, and the next packet asks again.

One connection is one session: a page that signs in signs in the worker and every
other page. And it is one connection to the server's
[limits](./security#resource-limits): the calls, feeds and streams of all of them count
together — which is what [`pages`](#pages) gives each tab a share of.

### A share for each tab, and a tab that went silent {#pages}

`pages` is the proxy's own option, with a `url` or with a `client`. Nothing of it
applies unless it is said.

```js
new WrpcClientProxy({
  client,
  pages: { maxCalls: 100, maxSubscriptions: 32, maxStreams: 8, idleTimeout: 120_000 },
});
```

| Option | What one tab may have on the connection |
| --- | --- |
| `maxCalls` | Calls in flight. One more is refused with `429 Too many calls`, in the worker: it never reaches the server |
| `maxSubscriptions` | Open subscriptions; one more ends with `429 Too many subscriptions` |
| `maxStreams` | Uploads at once; the writer of one more is told `429 Too many open streams` |
| `idleTimeout` | Milliseconds a tab may say nothing before it is let go of. `0`, the default, never |

The server counts one connection, so without a share a tab that asks for a thousand
things leaves none for the worker's own work — its sync feed is refused by the
server's `maxCalls`. A share is counted from the moment a tab asks, not from the moment
the packet goes up: what it asks while the worker is connecting is its as well. Calls
that run in the [worker](#worker-procedures) are not the connection's, and are bounded
by their host.

**A tab that went silent** is one the worker cannot tell from one that is gone: a
page says goodbye when its client is closed, and a browser tells the worker that a
tab's port closed — but not every browser does. Such a tab kept its calls and feeds at
the server, and beside a router its client, its feeds and its rooms in the worker,
until the worker itself ended. With `idleTimeout` a tab that said nothing for that
long — no packet, no ping of its [heartbeat](./client#heartbeat) — is released as one
that left, with two differences. It is told: every call it had is answered `503`,
every feed ended with it. And it is still listened to: a tab that was only frozen
reads that when it wakes, its [`retry`](./client#retrying) asks again, and its next
packet makes it a page of the worker once more. Keep the heartbeat of the pages on (it
is, by default, every thirty seconds) and the timeout well above it: `120_000` is a
tab that missed three.

### Procedures in the worker {#worker-procedures}

A worker can answer some of the calls itself. `router` takes the host of a router
that runs beside the proxy, and a page calls its procedures as it calls the
server's — one client, one protocol, the same errors, checks, timeouts and hooks:

```js
// wrpc-worker.js
import { WrpcClient } from '@alexify/wrpc';
import { WrpcClientProxy } from '@alexify/wrpc/worker';
import { createRouterHost, defineRouter, procedure } from '@alexify/wrpc/worker/router';

const drafts = {
  save: procedure({ handler: async (context, draft) => db.put('drafts', draft) }),
  changes: procedure({ handler: async function* () { yield* db.watch('drafts') } }),
};
const host = createRouterHost(defineRouter({ drafts }), { trust: 'port' });

const client = WrpcClient.start('wss://api.example.com/api');
new WrpcClientProxy({ client, router: host });
```

```js
// a page: nothing in it says where a procedure runs
await client.load('drafts', 'chat');
await client.api.drafts.save({ text: 'hello' }); // in the worker
await client.api.chat.say({ text: 'hello' }); // at the server
```

**They need no server.** A call that runs in the worker is answered while the server
is away, before there was one, and through an outage; one that is the server's is
refused with `503`. It works under a proxy with a `url` as well.

**What the router has is the worker's.** It is decided procedure by procedure, by
the whole target and its version: with `chat/draft` in the worker, `chat/say` still
goes to the server, and where both have a procedure the worker's is the one that
runs. An event of a page goes by the same rule, to the handler in the unit's `on`. A
batch is taken apart. The worker's own calls through `client` are always the
server's.

**`load()` tells a page of both**, in one answer. When the server cannot be asked, or
refuses to say, the worker's units are answered alone — as long as they are all the
page asked for; one that is only the server's fails the `load()`. So load them apart:

```js
await client.load('drafts'); // offline too
client.load('chat').catch(showOffline);
```

A unit that is split between the two and loaded without a server has only the
worker's half, until the page loads it again.

**Binary streams run both ways.** An upload waits in the worker for the call that
names it, and goes where that call goes; what waits is held within the host's
`maxStreamBuffer`, `maxStreams` and `streamIdleTimeout`, the defaults of a server. A download of the
worker's own goes to the page that asked, no faster than the page takes it.

**The worker speaks to its pages** through the host: `host.broadcast('drafts/changed',
data)` reaches every one of them, `host.to(room)` those a procedure put in a
[room](./rooms), and `context.client.ask()` asks the page that called.

#### Who is calling

What reaches a worker is a page of its origin, or whoever such a page handed a port
to. That is not a user, and the host does not take it for one. Without `trust` there
is no session: only procedures with `access: 'public'` answer, and the default,
`access: 'session'`, is a `403`. `trust: 'port'` says that being a page of this worker
is enough, and gives each page a frozen session of its own,
`{ token, data: { page } }`. What a page declares about itself (`headers`, `meta`) is in
`context.meta`, and is its own word: every header is listed in `context.meta.declared`,
where a server lists only the ones that came beside its real request. Headers are
strings under lower-case names, and they share the `metaMaxBytes` of `meta` (16 KiB):
anything else a page puts there is dropped.

Where a procedure has to know the user, give the host the same
[per-call gate](./auth#per-call-checks) a server has: `auth: createAuthGate(policy, {
level: 'host' })` of `@alexify/wrpc/auth/gate` judges the `credential` in each packet of a
page.

The router costs a worker that has one 47 KB min+gzip on top
of its proxy: it is the server's own, with everything a procedure can declare. A worker
without one downloads none of it, which is why `router` takes
`createRouterHost(router)` and not the router: a bare `defineRouter()` there is a
`ConfigError` that names the import. The subpath is
[`@experimental`](../reference/stability).

### Closing the proxy {#closing-the-proxy}

`proxy.close()` is the end of it. Every page is told `503` for what it was waiting
for, its port is closed, and the worker is free for another proxy; a connection the
proxy dialled itself is closed, one it was handed stays open. A page dials again by
itself — at once where its browser tells a page that its port was closed, at the
heartbeat it misses where not — and finds whoever listens then. `proxy.open()` brings
the same proxy back.

A worker has one proxy at a time: `new WrpcClientProxy()` beside one that is open is a
`ConfigError`, because both would take every page and each call would run twice.

### When the worker is replaced

A Service Worker is replaced under a page that stays open — an update
installs and takes over. The client [follows it](./client#a-worker-that-is-replaced):
it closes the port as soon as the worker it dialled turns `redundant` and
dials the page's new controller; `worker` also takes a function, asked on
every open, when the worker to dial is yours to choose.

Pick the worker by what you need from it: a **Service Worker** also serves the
page offline and outlives a reload, at the price of registration and a
lifecycle the browser controls; a **SharedWorker** is only the shared socket —
no registration, alive exactly as long as a tab of the site is — and can point
at another origin through the proxy's `url`. `worker` also takes a dedicated
`Worker` or a raw `MessagePort`. See [Client → Workers](./client#workers).

::: warning Browser support
SharedWorker reaches most of the mobile web now (Chrome and Firefox for
Android, recent Safari on iOS), but Samsung Internet and Opera Mobile still
don't ship it — feature-detect (`typeof SharedWorker !== 'undefined'`) and
fall back to a direct connection rather than assuming it. The proxy releases
a closed tab's port on the page transport's goodbye (`close()` on the
client) and on the `MessagePort` `close` event; a tab that vanishes without
either, on an engine that never fires the event, keeps its entry until the
worker goes — as it always has for a Service Worker. A release cancels what
the tab was still waiting for upstream (its calls, its subscriptions), and
an answer arriving for a tab that left is dropped, never handed to the
others; events still reach every tab, and a server-opened stream every tab
that was there when it was announced.
:::

The client also listens to `online`/`offline`: going offline stops the
reconnect timer instead of burning retries, and coming back reconnects
immediately rather than waiting out the backoff.

## Frameworks

The client is framework-agnostic and has no React/Vue/Svelte bindings by
design. For data fetching, [`@alexify/wrpc/query`](./query) returns TanStack
Query **option factories** — not hooks — so one 1 KB file serves React, Solid,
Svelte and Vue Query alike.

One thing to know when wiring a framework: `client.api` does not exist until
`load()` resolves, and it is **rebuilt on every reconnect**. Resolve paths
lazily inside the query function rather than capturing `client.api.chat.list`
at module scope — which is exactly what the query bindings do.

## CommonJS in an ESM world

The package is CommonJS and ships without a build step. Every modern bundler
handles that, and `import { WrpcClient } from '@alexify/wrpc'` works through
interop. If you are running a bundler-free `<script type="module">` setup with
no build at all, bundle the package yourself — there is no prebuilt ESM
artifact, on purpose: one shipped shape means one thing to audit.
