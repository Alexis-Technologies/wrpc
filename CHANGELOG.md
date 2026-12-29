# Changelog

All notable changes to **`@alexify/wrpc`** are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

Semver here versions the **JavaScript API**. The wire protocol carries its own,
narrower promise — see
[Stability](./docs/reference/protocol.md#stability).

## [Unreleased]

One connection for a worker and the pages behind it, and one protocol for a page: its
client calls what runs in the worker as it calls the server. The wire has not changed:
pages, workers and servers of an older release go on as they are.

### Added

- **`new WrpcClientProxy({ client })`** stands on a `WrpcClient` the worker's own code
  uses as well, where a proxy could only dial a connection of its own: a worker with a
  local database had two sockets. Answers, feeds and
  [binary streams](./docs/guide/browser.md#shared-connection) go to whoever asked —
  a stream is held until a packet names it, within the client's own `maxStreamBuffer`,
  `maxStreams` and `streamIdleTimeout`, and no other page is sent a byte of it —
  and an event reaches the pages and the worker's listeners. The id is found as text,
  so a server behind such a worker keeps the default UUID for its stream ids, or another
  that occurs nowhere else: [not a counter](./docs/guide/production.md#identifiers). The connection stays the
  client's, with all its options: `authenticate`, `headers` and a codec work behind a
  worker for the first time. `client` also takes a function that answers one.
- **Procedures that run in the worker**
  ([`@alexify/wrpc/worker/router`](./docs/guide/browser.md#worker-procedures),
  `@experimental`): `new WrpcClientProxy({ client, router: createRouterHost(router) })`
  answers a page's calls, feeds, events and streams itself where the router has the
  procedure, and sends the rest on. They need no server, `load()` tells a page of both in
  one answer, and errors, checks, timeouts, hooks and the per-call `auth` gate are the
  server's own. A page is nobody until the host says otherwise (`trust: 'port'`). The
  router is 47 KB min+gzip in the worker that has one, and nothing in any other.
- **[`pages`](./docs/guide/browser.md#pages) of a `WrpcClientProxy`**, with a `url` or a
  `client`: what one tab may have on the connection — `maxCalls`, `maxSubscriptions`,
  `maxStreams`, refused with a `429` in the worker — so that a tab cannot take the share of
  the worker's own work on a connection the server counts as one; and `idleTimeout`, after
  which a tab that said nothing is let go of: told `503` for what it had, stopped at the
  server, and taken back with its next packet. A tab that vanished without a goodbye, on a
  browser that does not report a closed port, kept its calls and feeds until the worker
  ended. Nothing of it applies unless it is said.
- **`proxy.pages` and `proxy.held`** of a `WrpcClientProxy`: how many pages are connected,
  and the streams and bytes that wait in the worker until a packet says whose they are —
  [two readings for a gauge](./docs/guide/telemetry.md#proxy). What a proxy gives up or
  refuses is a line now, a warning the first time and debug for ten seconds after it:
  `proxy.stream.unclaimed`, `proxy.stream.capacity`, `proxy.refused`.
- **[`WrpcClient.start(url, options)`](./docs/guide/client.md#start)** answers a client at
  once and makes its first connection behind it, by the reconnect cycle: for a worker or
  a page that has to start without a server, where `connect()` rejects.

### Fixed

- **A question of the server's (`client.ask()`) that reached several tabs behind a worker
  was answered by the wrong one.** Every tab gets it, one without a `respond()` says `501`
  at once, and the first word won: with two tabs open the server heard that nobody could
  answer. The worker now passes on the first real answer, and the `501` only once every
  tab has said it.

- **`close()` of a client that was connecting did not stop it.** Called while a reconnect
  was being made, it returned, and the connection opened behind it: an open socket of a
  client its owner had closed. The attempt is given up now, and what it fails with is no
  `'error'`.
- **A call sent to a worker by a tab that closed before the worker had connected** went to
  the server all the same, where nothing could stop it.
- **An attempt to connect that failed was said twice**: the transport's `'error'` and the
  reconnect cycle's of the same failure, two lines and two `'error'` events for each
  attempt. It is one, the transport's; `reconnect.open` is said, at `warn`, only for an
  attempt whose transport announced nothing.
- **A `WrpcClientProxy` that was closed went on listening to its worker.** A proxy made
  after it shared every page with it: a call was refused with the closed one's `503` in
  front of its answer, and under a SharedWorker the new proxy never heard of the pages that
  were there already. Two proxies that were both open ran each call twice.
  [`close()`](./docs/guide/browser.md#closing-the-proxy) is the end of a proxy now: the
  pages are told `503` for what they waited for and their ports are closed, so that they
  dial again; `open()` brings it back; and a second proxy beside one that is open is a
  `ConfigError`. **A proxy with a `url` no longer connects again by itself** when a page
  sends its next packet after `close()` — call `open()`.
- **A page behind a worker did not notice that the worker had closed its port**, and
  posted into it until its heartbeat missed, forty seconds later. Where the browser says
  so (`close` of a `MessagePort`) the page's connection closes at once, and reconnects.
- **A message to a worker that was no control message of wRPC's threw in the worker**: a
  `wrpc:` type nobody knows, or a `wrpc:connect` without its port, was an uncaught
  exception that any page could cause. It is a debug line, `proxy.control`.
- **A function handed to a proxy as `client` that never answered** held every page behind
  it until each call's own timeout, and was never asked again. It is given thirty seconds,
  and asked again by the next packet. What such a function throws is no longer a page's to
  read: the page hears `503`, the worker's log the error (`proxy.refused`).

### Changed (breaking)

## [5.0.1] - 2026-12-29

### Fixed

- **`connect(url, { worker })` without its transport named the wrong class.** The
  advice went by the scheme of the URL, which behind a worker is only a label:
  `worker://…` was told to take `ClientWorkerTransport`, the client of a Node.js
  thread that a browser does not even get from `@alexify/wrpc/worker`; `broker://…`
  and `webrtc:…` were told to take their own, and `local:…` was named no class at all.
  A name of before 5.0 next to `worker` was answered with the class of that name. The
  `ConfigError` names `ClientEventTransport` for every URL and every name now, as it
  did for a `ws(s):` or `http(s):` URL. Since 5.0.0; only the message has changed.

## [5.0.0] - 2026-12-29

The main browser entry is **29 KB** min+gzip where it was 50. What a page may never
use — WebTransport, the hooks of a client, its OpenTelemetry writer, the proxy of a
worker — is a subpath of its own now, handed to `connect()` as a value, and a page
pays for what it imports. The wire has not changed: a 5.0 client or server speaks to
every 1.x, 2.x, 3.x and 4.x one as 4.2 did, so the ends upgrade in any order. A server
needs no change at all.

### Added

- **`defineHooks()` of `@alexify/wrpc/hooks` and `createTelemetry()` of
  `@alexify/wrpc/telemetry`** make the value of the `hooks` and of the `telemetry`
  option for either end: one may be given to a server, its clients and — telemetry —
  its worker threads. A server, a `PeerHost`, `defineRouter()` and `createWorkers()`
  take the bare objects as well, as they always have. `defineHooks()` checks its
  phases where it is called.
- **`ClientWsTransport` and `ClientHttpTransport`** are exported from the main entry,
  and a transport of your own is a class in `transport`: nothing to register.
  `static kind` is what logs, `'transport-fallback'` and hooks call it.
- [What a page adds](./docs/guide/browser.md#what-a-page-adds): each of the subpaths
  with what it costs over the main entry, which `pnpm size` measures now.

### Changed (breaking)

- **Breaking: `transport` takes classes, not names.** `'ws'`, `'http'`, `'sse'`,
  `'wt'`, `'webrtc'`, `'broker'` and `'worker'` are refused with a `ConfigError` that
  names the class and its import, and by the types. Without `transport` the URL picks
  `ws` or `http` as before. The registry `WrpcClient.transport` is gone, and requiring
  a subpath registers nothing.
- **Breaking: the WebTransport client is `ClientWtTransport` of `@alexify/wrpc/wt`**,
  not a part of the main entry. In a browser the subpath is that class alone.
- **Breaking: `WrpcClientProxy` is exported from `@alexify/wrpc/worker`**, and a page
  behind a worker says how it dials it: `transport: ClientEventTransport` next to
  `worker`. `getInstance()` of that transport, deprecated since 2.0, is gone.
- **Breaking: a client's `hooks` is what `defineHooks()` answers.** The bare object is
  refused, and so is what only hooks read — `preAuthorize`, `authorize`, `principal`,
  `eventOrder`, `observerTimeout`, and `client.addHook()` — on a client without
  `hooks`: a right nobody asks is a check an application believes it has. Where there
  are no phases to give, `hooks: defineHooks()` is enough.
- **Breaking: a client's `telemetry` is what `createTelemetry()` answers**; the bare
  `{ api }` is refused. The same holds for `client.hooks` and `client.telemetry` of a
  `WrpcPeer`, at construction.
- **Breaking: a transport that was forgotten is an error.** A `broker://`, `worker://`
  or `webrtc:` URL without its class is a `ConfigError` that names it, where the socket
  said `expected a ws: or wss: url`; and `wt` options no transport of the list reads
  are one too, where the client connected over plain requests without a word.
- **Breaking: a negotiated packet codec of your own types a client's payloads only
  through `clientPayloads(host)`**, which `protoarrayCodec()` brings. `compile()` and
  `contract()` alone no longer do on a client. With `protoarrayCodec()` nothing changes.

### Upgrading from 4.2

What is spelled the old way throws a `ConfigError` with the import to add, in Node.js as
in a browser, so a test run finds it; TypeScript finds it before that, and a bundler the
import that moved.

| 4.2 | 5.0 |
| --- | --- |
| `transport: 'http'` | nothing for an `http(s):` URL, else `transport: ClientHttpTransport` (`@alexify/wrpc`) |
| `transport: ['ws', 'http']` | `[ClientWsTransport, ClientHttpTransport]` (`@alexify/wrpc`) |
| `require('@alexify/wrpc/sse')`, `transport: 'sse'` | `transport: ClientSseTransport` (`@alexify/wrpc/sse`) |
| `transport: ['wt', 'ws']` | `[ClientWtTransport, ClientWsTransport]` (`@alexify/wrpc/wt`, `@alexify/wrpc`) |
| `transport: 'webrtc'` | `ClientRtcTransport` (`@alexify/wrpc/webrtc`) |
| `transport: 'broker'` | `ClientBrokerTransport` (`@alexify/wrpc/broker`) |
| `transport: 'worker'` | `ClientWorkerTransport` (`@alexify/wrpc/worker`) |
| `connect(url, { worker })` | `connect(url, { transport: ClientEventTransport, worker })` (`@alexify/wrpc/worker`) |
| `import { WrpcClientProxy } from '@alexify/wrpc'` | `from '@alexify/wrpc/worker'` |
| `connect(url, { hooks: { … } })` | `hooks: defineHooks({ … })` (`@alexify/wrpc/hooks`) |
| `connect(url, { authorize, principal })` | the same, and `hooks: defineHooks()` |
| `connect(url, { telemetry: { api } })` | `telemetry: createTelemetry({ api })` (`@alexify/wrpc/telemetry`) |
| `WrpcClient.transport.mine = Mine`, `transport: 'mine'` | `transport: Mine` |

- **An object of options shared by a server and a client**: a bare `hooks` or
  `telemetry` in it goes on working at the server and is refused at the client. Make
  it with `defineHooks()` and `createTelemetry()`, and both take it.
- **A transport named by a configuration or an environment variable** needs a table of
  your own, which is also the list of what your bundle carries:

  ```js
  const TRANSPORTS = { ws: ClientWsTransport, http: ClientHttpTransport, sse: ClientSseTransport };

  const client = await connect(url, { transport: TRANSPORTS[process.env.WRPC_TRANSPORT ?? 'ws'] });
  ```
- **A page and its worker** are upgraded in any order: what goes over the port has not
  changed.
- **Names stay names where they are read**: `{ from, to }` of `'transport-fallback'`,
  `extra.transport` of a hook and the lines of a log say `'wt'` and `'ws'` as before.

## [4.2.1] - 2026-12-28

### Fixed

- **A Node client's `compression` did nothing for the protoarray codec's binary
  form.** Over a WebSocket the client could not read the `pong` that agrees on a
  compression codec when that `pong` came in the binary form, so every packet,
  upload chunk and attachments frame of such a connection left as it was, while
  the server took compression for agreed. The text form was compressed all along.
  A call with 600 rows is 5.2 KB on the wire now, where it was 81 KB, the same as
  in the text form. Since 4.0.0; the client is the end to update, against a server
  of any 4.x. A compressed message is held to the server's `maxMessage` once
  inflated (16 MiB by default), like the text form and JSON: raise it if a binary
  client sends larger calls, which the built-in engine's `maxBuffer` (100 MiB)
  alone used to bound.
- **An upload past a megabyte over a worker port never ended under the protoarray
  codec**, in either form: `transport: 'event'` to a server that took the port
  with `attachPort`. The port asks its far end before it goes on, and the client
  looked for the answer in JSON where it came in the codec, so the writer waited
  for a `'drain'` that never followed. Since 4.0.0; here too the client is the end
  to update. A page behind `WrpcClientProxy` was not affected: the proxy answers it
  in JSON.

## [4.2.0] - 2026-12-27

### Added

- **`retry: false` on a call** leaves it out of the client's `retry`:
  `client.call(target, args, { retry: false })`, and the same through
  `client.api`, `withMeta()` and an endpoint. The policy is one for the whole
  client, and `attempts: Infinity`, right for a feed, kept a refused write from
  its caller for ever. The refusal rejects at once; a refresh answers for a `401`
  as before. Under `attempts: Infinity` it belongs on the calls of `authenticate`
  and `refresh` hooks as well, which used to go on after the run that made them.

### Changed

- **The client's `retry` holds for subscriptions, not for calls alone.** A feed
  that ended with a code of `retry.on` — refused on the way back from a
  reconnect, when it was first opened, or failed later — is opened again after
  the backoff of a call, from the last eventId it saw. It used to be closed for
  good while the calls beside it healed. `onError` is called, and a `for await`
  loop throws, once the last attempt was refused: a handler of yours that opened
  the feed again on a `503` is not needed any more. The attempts are counted anew
  once the feed is open — a value came, or `callTimeout` passed without a refusal
  — and `attempts: Infinity` goes on for as long as it takes. A `401` stays the
  refresh's and costs no attempt; `unsubscribe()`, `client.close()` and a lost
  connection end the wait, and a reconnect opens the feed once. Each pause is a
  `subscription.retry` line in the log. A client without `retry` is as it was.

### Fixed

- **A page's subscription vanished when its worker had no server to pass it to.**
  `WrpcClientProxy` answered a call it could not forward and dropped a
  `subscribe`: the feed looked open and never said a word, the server's return
  included. It ends with the error now, a `503` for a lost connection, and with
  `retry` on the page's client it comes back by itself. A worker of an older
  release still drops it, so update the page and the worker together.

## [4.1.1] - 2026-12-26

### Fixed

- **Every procedure with `worker` was a `500` under `auth` without an
  `authenticate` function** — `auth: true`, or an `authorize` or a `preAuthorize`
  alone. `context.principal` is then the state of the session, a proxy, and no
  proxy can be cloned. In the thread it is `context.session.state` now, as it is
  without `worker`, and what is set on it is set on the session. An
  `authenticate` that answers a copy, the way around it, is no longer needed, and
  works as it did.
- **The state of a session could not leave a thread, or enter one, by any other
  way**: answered by a handler, in an event or a value of a feed it was a `500`,
  as it was where a hook had left it in `context.state`;
  `context.watch(onAdmitted)` in a thread was never told of a role that changed;
  and over `host.shared` a `startSession(token, session.state)`, a renewed token,
  was never stored. It goes as the plain object it stands for.
- **A handler in a thread could write to another user's session.** A
  `session.state` it kept while its client signed in as somebody else wrote to
  the session of the new one. It writes to the one it was read of, as without
  `worker`: one that is over saves nothing.
- **A client's `onTimeout` hook missed most calls that ran out of their own
  `timeout`.** That deadline goes to the server too, whose `408` is the first to
  arrive past a few hundred milliseconds, and the hook heard of this end's clock
  alone. It hears of every `408` now, a procedure's own `timeout` included, as a
  server's `onTimeout` does and as the guide said; `onError` is as it was.
- **The guide's `authenticate` answered a `500` to a token the store does not
  know**, where it is a `401`: it read `principal.id` of a `null`.

## [4.1.0] - 2026-12-26

### Added

- **The threads of a server process, `@alexify/wrpc/worker`**
  (`@experimental`). `createWorkers({ cpu: { file, size } })` describes them
  in one place, a group by its name, and `start()` brings them up together:
  all of them, or none and a `WorkerError` that says what the first said.
  What a group's file exports is `serveWorker({ router })`. Work is given to
  the least busy thread, up to `concurrency` calls of it; an exclusive call
  waits for one it has to itself, and a stream of shared ones cannot hold it
  off. A thread that dies fails what it was doing at once, with a `503`
  (`details.reason: 'worker-lost'`), and is replaced — immediately the first
  time, after a pause that doubles when it goes on dying. One whose work is
  overdue and that does not even answer is replaced as well. `restart()`
  replaces the threads one by one, each once the next is ready.
- **A handler in a group of threads**: `procedure({ worker: true })`, or
  `worker: { group, exclusive }`, and `workers: threads` on the server. The
  whole lifecycle stays with the connection and the handler alone is sent
  away, with a `WorkerContext`: copies of what it reads, and events, rooms,
  asks, streams, subscriptions, the session's state and an endpoint's headers
  done where the client is. Calls share a thread; `exclusive: true` is for
  one that computes, and one that should have been is named by
  `worker.blocked`. `worker: { file, name }` runs the export of a file,
  `transfer(value, [buffers])` hands a result over without a copy, and
  `threads.pool('cpu').run('images/resize', args)` runs a procedure for code
  that has no client. A group that lacks what is to run in it, a file that
  does not load included, fails the start. Who waits for a thread does so for
  `queue: { timeout }`, 30 s, and is a `503` past it.
- **A group over your Piscina, `@alexify/wrpc/worker/piscina`**:
  `createPiscinaPool({ piscina, file, links })` in the place of a group. Each
  call is a task of the instance you hand over, beside your own; `links`
  threads are held for subscriptions and sessions. A cancelled call is told so
  and keeps its thread — Piscina's abort, which ends it, is left for one that
  does not answer. `piscina` stays yours to install, configure and close.
- **The network in every thread**: a group with `listen: { port }` has a server
  in each of its threads, `serveWorker((host) => new Server({ router,
  ...host.listen, ...host.shared }))` — or fastify, or express. They share one
  port where the kernel deals connections out (Linux, Node.js 22.12 or later)
  and take `ports`, one for each, elsewhere. They listen once every group can
  work, stop first, are replaced by `restart()` each once the next one
  listens, and are asked all the time whether they are alive. `Server` takes
  `reusePort` for it.
- **One application in several threads**: `host.shared` gives the server each
  thread builds one session store, one backplane and an `instanceId` of its
  own, so that a cookie, a room, an ask and a `server.rpc.revoke()` are good in
  all of them. Both live in the thread that created the groups, and
  `createWorkers(groups, { sessions, backplane })` puts Redis there — one
  connection for a process, not for a thread. `generateId` makes the ids of
  the instances. A POST for an event stream that another thread holds is
  answered there (`rpc.streamHost`).
- **Metrics of the groups**: `createWorkers(groups, { telemetry })` counts
  their threads, the work they have, who waits and for how long, deaths — and
  of what — and refusals (`wrpc.worker.*`). `pool.threads` says how busy the
  loop of each is, and a handler, a feed and a `run()` have a span in their
  thread, part of the trace they were asked for in.
- **The `worker` client transport**, registered by that subpath: a client of a
  server in another thread. `connect('worker://cpu', { transport: 'worker',
  workers })` holds a session with one thread of the group — calls, events,
  subscriptions, streams, a negotiated codec — and finds another when that
  one dies; `mode: 'stateless'` sends every request to the least busy one.
  A thread reaches the other groups through `host.workers`, over a port the
  two are given to themselves, and `serveWorker(...)` in the place of a group
  makes one of the thread that created them. Who a client is comes from its
  `headers`, or from a `session` its caller vouches for.
- **`RpcServer.attach(transport, { session })`** gives a session that comes
  without a `token` the client's id for one, so that no two connections share
  it: a sign-out, or a revocation, is the end of whoever has the token.

### Documentation

- **[Worker threads](./docs/guide/workers.md)** has a guide of its own: a handler
  in a group, a service in a thread, a server in every thread, what the threads
  have in common and what they do not, Piscina, which of them to take, and the
  life of a group. [Architecture](./docs/guide/architecture.md) shows where a
  call leaves the connection's thread, [Production](./docs/guide/production.md)
  how such a process is stopped and what `healthy` says,
  [Telemetry](./docs/guide/telemetry.md#worker-utilization) how busy a thread
  is, [Logging](./docs/guide/logging.md#worker-threads) the lines they write,
  [Fastify](./docs/guide/adapters/fastify.md#worker-threads) both ways to use
  them inside a fastify application.
  `examples/workers` is the whole of it in four files.
- **[Stability](./docs/reference/stability.md)** counts worker threads among the
  `@experimental` areas, six now: they may change in a minor. SECURITY.md names
  them among the surfaces where a report matters.
- The examples of [rights](./docs/guide/auth.md#rights) with Kerberos refuse a
  user without roles with a `403`: Kerberos throws on an empty list, which was a
  `503`. The one for a page leaves a caller nobody signed in to the server.

### Tooling

- **One contract for every kind of group** (`tests/worker/pool-contract.js`):
  wRPC's own threads, the thread that made the groups, and Piscina under each of
  its three `atomics`. The `worker` transport passes the lifecycle, hostile hooks
  and rights contracts of every carrier, and the adapters' specification runs
  once more with its server in a thread.
- `src/worker` has a coverage floor, `bench/worker-link.js`,
  `bench/worker-pool.js` and `bench/worker-listen.js` measure it, and `piscina`
  is a devDependency, for the tests only.
- **The skills are alexiskills 1.4.0**, which describe wRPC 4.0 and Kerberos 5.0.

## [4.0.0] - 2026-12-25

### Added

- **The official protoarray packet codec, `@alexify/wrpc/protoarray`.**
  `protoarrayCodec()` goes into the `codec` option of a server, a client
  or a peer like a static codec, but the two ends **negotiate** it on
  every connection: each offers the tokens it speaks (`pa.t.<id>` for the
  text form, `pa.b.<id>` for the binary one — framed message kind 7), the
  server picks by its own order of forms and the newest envelope version
  both know, and a connection with nothing in common, or a peer that
  offers nothing — every release before this one — speaks JSON as before.
  A packet travels as protoarray's positional array of wRPC's envelope (a
  `union` over `type`, every field of 4.0): about 28% fewer bytes than JSON
  for the same packets, 18% fewer deflated (`bench/protoarray-codec.js`).
  The envelope's codecs ship as a standalone module protoarray wrote
  (`src/protoarray/envelope.js`, generated by
  `scripts/protoarray-envelope.js`), so the subpath needs neither
  protoarray nor metaschema at run time; injected
  (`{ protoarray, binary }`), protoarray reads the same snapshots. A
  serializer's JSON is spliced into the packet as it is; bytes travel as
  an attachments frame whose header is the codec's own wire, so a codec
  connection speaks revision 2 whole. On a WebSocket the tokens ride the
  subprotocol (`wrpc.pa.t.<id>` before `wrpc.v2`), and a Node client's
  per-message compression compresses what the codec wrote. `isNegotiatedCodec`
  tells such a codec from a static one; `RpcServer#selectProtocol` is what
  a shell hands its engine. The built-in module and an injected
  protoarray 3.1 write the binary form's long strings — a uuid id, a
  token, a chat message — as UTF-8 (protoarray's `strings: 'utf8'`), half
  the bytes of the UTF-16 an injected 3.0 writes; every reader reads both,
  so the two ends need not agree on it.
- **The codec on every carrier**, each negotiated its own way: packet-mode
  HTTP (every response says `wrpc-codec`, the server's tokens in its order;
  a client takes the first it speaks for its next request, whose
  `Content-Type: application/x-protoarray; codec=<token>` names it — a 415,
  or an instance without the codec that answers errors naming no call, and
  the same packets go again as JSON, once; a gateway's own answer sends
  nothing again, since the server behind it may have run the call); SSE (the `wrpc_codec` query of the event stream, `codec`
  on its `ready` frame — the text form only); a worker port (`codec` on its
  first `ping` and `pong`; a `WrpcClientProxy` posts its pages JSON whatever
  its own uplink speaks); WebTransport (`codec` in the capabilities each end
  sends first — both ends take the first of the server's list the client's
  holds, and a stream's chunks stay on the control stream under a codec);
  WebRTC (`codec: { host, client }` in a description's caps, each direction
  of a link its host's pick); a broker session (`wrpc-codec` on its `hello`
  and `welcome`; a stateless request stays JSON, as it is revision 1).
  `client.codec` says what the current connection speaks; a text-form
  connection reads a plain JSON packet as itself.
- **Typed payloads.** On a codec connection a payload can travel written by
  the schema of the procedure, event or answer it belongs to — a positional
  array in the text form, its binary wire in the binary one — under its
  kind's second tag (`call~`, `callback~`, `event~`, `subscribe~`,
  `data~`). A client offers the schemas it holds on a ping (`pt`:
  `[key, schema id]` — `a:unit/method` args, `r:` a result, `d:` a feed's
  values, `o:` an event it sends, `e:` one it receives, `q:` an ask's
  answer), and the pong says which the server types: those whose schema it
  compiles to the same id, where the level's new **`codec`** setting turns
  them on (`codec: { payloads, carriers, rest, backplane }` at every level,
  `protoarrayCodec({ payloads, … })` the host's; nothing is typed unless a
  level says so). The schemas are metaschema Schemas — a procedure's
  `input` and `output`, an `on` handler's `input`, `emits.<e>.data` and
  `.returns`, which take one now — compiled by an injected protoarray; a
  client takes them from `protoarrayCodec({ contract })` or from the
  snapshots `introspection: { snapshots: true }` carries. A typed result
  replaces the serializer; a typed payload that does not read is a `400`.
  A value its schema does not describe (a result of `null`, an array where
  the schema is a record) leaves as JSON — that one payload, with a
  `payload.untyped` line naming its key — so a call answers a client that
  agreed on the schema as it answers a JSON one.
- **REST bodies and the backplane under the codec**, where a level's
  `codec.rest` / `codec.backplane` turns them on. A REST body is written by
  a schema where it IS the value the schema describes: a conventional
  call's args, named by `Content-Type: application/x-protoarray;
  schema=<id>` (a `415` for a schema this server does not read it by), and
  a declared route's result, for a request whose `Accept` asks (`Vary:
  Accept`) — the client's REST leg asks where it holds the result's schema.
  A room's event crosses the backplane as `wrpc-pa:<id>:` and the codec's
  envelope, its data by its `emits` schema where it has one, compressed
  and sealed after that as before; an instance without the codec drops it
  and says `backplane.encoded` — so it is the second step of a rollout
  whose first put the codec on every instance.
- **The codec in the logs and the metrics.** `codec.agreed` (debug) and the
  counter `wrpc.server.codecs`, by carrier and form, for a connection that
  agreed on it; `payloads.agreed` (debug) for what an offer of typed
  payloads came to, `payloads.stale` for a client whose contract is of
  another build — its payloads travel as JSON until it is deployed again —
  and `payloads.uncompiled` for a schema the server's codec cannot compile,
  with the reason (no protoarray injected, or protoarray's error); the
  last two, like `codec.refused` and `payload.untyped`, aloud once in a
  while on a host. `backplane.encoded` names why an envelope was not read
  (`reason`: `compression`, `codec`, `envelope`, `schema`, `data`).
- **One table for the clients of one build.** The connections that make
  the same offer of typed payloads share the server's table of it, and
  every connection of a token shares its codec: a connection that agreed
  on 800 payloads holds 0.15 KiB where it would have held 58, an HTTP
  request under the codec allocates nothing for it, and a room's event
  reaches a member under the codec at about twice a JSON member's cost
  (`bench/broadcast-revisions.js`). An offer is read up to 4096 keys.
  `RpcServer#selectCodec` and `#openCodec` are the one place a carrier
  asks which codec a connection speaks — a host at revision 1
  (`attachments: false`) speaks none, on HTTP too.
- **`wrpc types --protoarray <path>`** writes the codecs of every payload a
  server types — from the snapshots of `introspection: { snapshots: true }`
  — as one standalone module of protoarray's `inline` runtime (both wires),
  with `contract`, the schemas by payload key, for
  `protoarrayCodec({ contract })`: a page types its payloads with no
  protoarray and no code generation at run time. protoarray is resolved
  from the project the command runs in; `--format esm` works for it too.
- **A serializer for every value of a feed, and for outbound events.** A
  subscription whose `schema.response` a level gave a `serializerCompiler`
  writes each value through it — the projection of its schema, with no hook
  in the loop. An `emits` entry may carry `schema: { data }` (fastify-shaped,
  beside its `signature`-style `data`), and the event's data is then
  serialized by it wherever it leaves: `client.sendEvent`, `client.ask`, a
  room's `emit` and `ask` — once per fan-out — and on each instance a
  backplane delivers it to. An `emits` entry is a level of the settings too
  (`serializerCompiler`, `serializer: false`); introspection carries the
  declaration as before, without the schema and the settings.
- **An ask's answer is checked by its `emits` entry.** `schema: { returns }`
  on an `emits` entry is what the answer to `client.ask(name)` and a room's
  `ask(name)` must hold: the server checks it with the `validatorCompiler`
  of the entry's levels, under `validation.input` (on by default) — an
  answer that does not hold rejects `ask()` with a `400` and its issues, and
  is one of `errors` in a room ask's result. A `schema.returns` no level can
  compile is refused when a host binds the router. Introspection carries
  `schema.returns` (under `introspection: { schemas }`, on by default), and
  the client writes its responder's answer by it: with a `serializerCompiler`
  option — the projection — and, under `validation: { output: true }`, checked
  with its `validatorCompiler` first, a `500` to the server for one that does
  not hold. The client's `validation: { input: false }` stops checking calls
  before they are sent.
- **Hooks on the server, `preParsing`, and `false`.** `RpcServer`, `Server`,
  the adapters and `PeerHost` take `hooks`, which run in front of every
  router's, unit's and procedure's — the system router's (`system/introspect`)
  included. `preParsing` is handed the payload as it arrived — its text, its
  bytes, `null` for none — after access and before it is parsed; a hook that
  answers another replaces it. Every phase of a call may be named at every
  level, a procedure's `onRequest` too, and `false` at a unit or a procedure
  takes a phase back from every level above; the procedures that run without an
  inherited guard are listed once at startup (`hooks.disabled`).
- **`extra`, the last argument of every phase**: `transport`, `via`, `format`
  and `part` of the payload in hand, `args` (parsed when a hook first reads
  them, from `onRequest` on), `source` — what arrived, in its carrier's shape —
  and, in the last phases, `result` and `error`.
- **`onRequestAbort`**, in the place of `onResponse` where the caller cancelled
  or left: every `onRequest` ends in exactly one of the two.
- **`eventOrder`**: how the events of one connection wait for the hooks of the
  ones before them — `'all'` (default), `'event'`, `'none'`, a function
  answering a key — with a `limit` (1024 events), a number of `bytes` (16 MiB of
  the messages they came in) and what goes past them (`drop`). On `RpcServer`,
  `Server`, the adapters, `PeerHost`, and each way on a client.
- **`observerTimeout`**: how long the observers of a failure — its `onTimeout` and
  `onError` hooks, all of them together — may hold its answer up, on a server, a
  `PeerHost` and a client. 1000 ms by default, `0` waits for none, `Infinity` for as
  long as they take, as 3.1 did: a report over a network that was down voided the
  `callTimeout` of the call that failed. A hook past it is a `hook.stalled` line.
- **Two counters for hooks**: `wrpc.server.hooks.failures`, by phase and reason
  (`error`, `stalled`), and `wrpc.server.events.dropped`.
- **`queue.before`** — and `queueBefore` on a router or a server: whether a
  procedure's queue stands before `'preValidation'`, `'authorize'`,
  `'preHandler'` (default) or `'handler'`.
- **Hooks on the client.** `connect(url, { hooks })` and
  `client.addHook(phase, fn)`: the phases of a server's call, with the same
  arguments, for what a client calls, subscribes to and sends, and for the asks
  it answers and the events it hears — in a browser as in Node. `context.role`
  (`'caller'`, `'handler'`) tells the two apart, so one function may serve both
  ends. A retry, the call after a refresh and a feed opened again are attempts of
  their own (`context.attempt`); what a hook or a validator of this side threw is
  neither retried nor refreshed for. `onConnect` is awaited by `connect()` and by
  what a reconnect restores, `onDisconnect` says whether the client goes on
  trying. A client without hooks runs as before.
- **fastify: `context.request`.** The FastifyRequest a call came with: the
  request itself for REST and a packet a `POST`, an object of the call's own over
  the handshake's for a call on a WebSocket or a WebTransport session, and over
  the batch's for one of many. Its `headers.authorization` is the call's own
  `credential` where the client sent one, its `body`, `params` and `query` the
  args of the call — so one `fastify.authenticate(request)` serves routes, calls
  and sockets, and an error it throws answers a call by its `statusCode` as it
  answers a route. A handler's error does where it is meant for the caller
  (below). `attachChannel`, `attachPort`, `attach` and `attachSocket` take a
  `hostRequest` for the carriers that have none; it is `null` elsewhere.
- **fastify: declared REST routes without wRPC, and `acceptRpc`.**
  `rest: { lifecycle, hooks, context, unguarded, authorize }` — `lifecycle: 'fastify'`, or a
  function asked for every request — has fastify run a declared route alone and
  call the procedure's handler: the way out when the lifecycle is what broke. Its
  guards are `rest.hooks`; a procedure that is not public and has none there is
  refused when the plugin is registered. The rights of its policy are asked there as
  well, of the `principal` that `rest.context` answers — required where any is asked,
  unless `rest.authorize: false` says that the hooks ask them. `acceptRpc: false` (or a function, on
  every host) switches RPC off: packets, `/unit/method` calls and new connections
  answer `503`, a live connection is answered once more and closed (`1013`), and a
  client with `transport: ['ws', 'http']` moves to the endpoints.
- **An endpoint may answer what is no JSON.** A string or bytes under a
  `Content-Type` of its own (`http.headers`, `context.http.setHeader`) leave as the
  handler made them, on every host — a CSV used to arrive in quotes under the
  built-in one, an image as a `501` — and the client reads them back as the same
  result. A stream is an answer under fastify; elsewhere it is a `501`, where it was
  the JSON of its fields.
- **`verifyClient` may answer a status**: a number from 400 to 599 refuses the
  upgrade with it, on both engines. The uWebSockets.js engine takes `admit(req)`,
  asked after it and waited for.
- **Per-call authentication and authorization: `auth`.** A session used to
  be a fact about the connection: restored once from the handshake's token,
  and an `access: 'session'` procedure only asked whether it was still
  there — so on a live socket a token that expired, a role an administrator
  removed or a logout made through another instance went unnoticed until a
  reconnect, and every refusal was a `403`. With `auth` on the server
  (`RpcServer`, `Server`, the adapters), on a router
  (`defineRouter(units, { auth })`), on a unit (its `auth` key) or on a
  procedure (`procedure({ auth })`), every call, subscribe and inbound event
  is checked: identity first — `401` with `details.reason` `missing`,
  `invalid`, `expired` or `revoked` — then rights, below, a `403` with `reason:
  'forbidden'`.
  The principal — the session's state, or what an
  `authenticate(context, { session, credential, principal })` function
  returned — is `context.principal`; an `expiresAt` on it expires it without
  a store read, and `revalidate` (60 s by default, `'call'` for every call,
  `0` never) reads the session row again, counted from when the store was last
  asked, so a row deleted or rewritten in the store is what the next call
  sees; a `state` write on its way is waited for, never lost to it. A store
  that throws there, or answers nothing for 5 s, is not a missing session:
  the connection keeps it, a `revalidate: 'call'` procedure answers `503`,
  and three failures in a row rest the store for the whole host, until one
  read goes through (`session.revalidate`, `session.store.recovered`). A
  token the store does not know — a JWT on the handshake or an HTTP request —
  is handed to the `authenticate` function as `credential`. One base shape at every level, each level adding
  only its own fields (`authz` on a unit and a procedure, `revocation`,
  `challenge` and `maxCredentialBytes` on the server); the lowest level that
  sets a field wins it, a function replaces the inherited one unless
  `merge: 'compose'` chains them, `enabled: false` describes a policy
  without applying it — a procedure whose own `authorize` nothing runs for
  that reason is named once (`auth.inactive`) — and `auth: false` keeps a
  procedure on the 3.1 check.
  `auth.challenge` is the `WWW-Authenticate` of an HTTP `401`, on the core's
  REST and the fastify plugin's native routes alike.
  `introspection: { authz: true }` carries each method's effective `authz`.
  Without `auth` anywhere, nothing changes: the `403` / `503` of 3.1, on the
  same path (`bench/auth-gate.js`).
- **Two rights, each asked where it can be answered: `auth.preAuthorize` and
  `auth.authorize`.** `preAuthorize(context, principal, authz, extra)` decides
  before the payload is parsed — a role, a plan — and may read `extra.args`,
  parsed when they are first read, whole on every carrier.
  `authorize(context, principal, authz, args, extra)` decides once the args are
  validated and before `preHandler`: the right to the very record a call names,
  for which it may ask a database, and leave what it read on `context.state`.
  Anything but `true` refuses with a `403`, and an error with a status in its
  `code` — a `statusCode` inside fastify — is the function's own answer. A
  function that threw anything else has not allowed either, but nobody knows: a
  `503` with `details.reason: 'undecided'`, which a client's `retry` and a queue
  take for another try (`auth.authorize.failed`, with its `stage`, and the counter
  `wrpc.server.auth.undecided`). Both are asked
  again, with the args of their call, for as long as a feed, a watch or a room of
  it lasts: a member taken out of one organization loses the feed and the room of
  that one, and of no other. A room is held by the call that joined it where a
  policy asks a right, at most `maxSubscriptions` such calls a connection. Eight
  questions of a connection are out at once. What a hook in front of `authorize`
  joined or watched ends with a call that never got its yes.
- **`maxHeldArgs`** (1 MiB), an option of a server and a `PeerHost`: the bytes of
  args a connection's watches and rooms may keep to be asked about their right
  with, past which the next is a `429`. Of a call that is over nothing else is
  kept.
- **`auth.afterQueue`**: what a call that waited in a `queue` is asked again once
  it has its slot. By default a session that ended meanwhile is a `401`, and a
  `recheck` that came asks the rights again; `{ maxAge }` asks by age too,
  `{ recheck: false, maxAge }` by age alone, `false` nothing.
- **A credential per packet: `auth` on `call`, `subscribe` and `event`.**
  The client's `credential` option — a function read on every open, after
  `authenticate`, and again inside every refresh — puts its answer on every
  packet; `bearerAuth({ perCall: true })` sends the stored access token
  that way. A server's gate checks that invocation by it instead of the
  connection's session: the store says what the token is (once per
  connection, again at `revalidate`), or an `authenticate` function decides
  without it (a JWT). The field is taken off the packet before any hook,
  span or log line sees it — on a server without a gate too — and anything
  but a string of at most `auth.maxCredentialBytes` (8192) characters is a
  `400`. A connection that presented 32 in ten seconds that were nobody's is
  answered `429`, and the store is not asked. A server older than 4.0 ignores it and hands it to its hooks: send
  it only to a 4.0 server.
- **A feed the gate admitted stays under its watch.** It used to be checked
  when it started and never again: a logout, an expiry, a role removed —
  the feed went on. Now it ends with an `end` of `401` — `expired` when its
  principal's `expiresAt` passes or its row is gone, `revoked` when its
  session is ended — even while its generator waits for a value, so the client
  hears it at once, refreshes and opens it again (its existing
  refresh-and-reopen). At each `revalidate` (the default interval under
  `'call'`: a value is not a call) it takes the admission a call takes,
  `authenticate` and both rights included: a right taken away ends it with a
  `403`, while a function that threw leaves it for the next look. A token
  renewed on the live connection (`startSession`) carries its feeds to the new
  session when the state's `id` is the same, and whoever else holds the old
  token is told `expired`, never `revoked`. So does a packet credential renewed
  before the one a feed was opened under runs out: at its `expiresAt` the feed
  goes on under the newest credential of the same `id` on the connection,
  checked as that one is — a revocation of the old one still ends it. Every
  session the connection takes from here on is such a renewal —
  `startSession`, `initializeSession`, `restoreSession` of another token —
  and ends what the one before admitted when it is another user's. One
  timer per connection; a feed with `auth: false` runs as in 3.1.
- **What outlives a call: `context.watch()`.** A call's answer is the end of
  its check, but not of what it leaves behind — state a handler keeps for the
  connection, a room it joined. `context.watch(onAdmitted?)` answers `{
  signal, release }`: `signal` aborts with the refusal a feed ends with once
  the identity the call was admitted as is over on its connection — `401
  revoked`, `401 expired` (its `expiresAt`, its row, another user's sign-in on
  the connection), a `403` that a look at `revalidate` found — and with a
  `ClosedError` when the connection goes. A credential renewed for the same
  `id` does not abort it; `onAdmitted(principal)` hears every look that
  passed. A call the gate did not admit (a public `signIn`, a hook's
  `client.createContext()`) follows the connection's session; a JWT the
  connection came with that no function judged yet is judged at once by the
  host's `authenticate` — a refusal aborts the watch — and the watch of a
  connection whose identity is over comes back aborted. A connection
  holds `maxSubscriptions` of them (`429` past it). The gate's feeds and
  watches share one timer per connection; `bench/auth-gate.js` moved within
  its spread.
- **Rooms that end with their user: `context.join(room)`.** `client.join`
  lasts until the room is left or the connection goes, so a room of a user's
  went on delivering after a logout, a `revoke()`, an expiry or another
  user's sign-in on the connection. A room joined with `context.join` is left
  once the identity its call was admitted as is over — unless another
  identity's call on the connection still holds it — and the connection is
  told with an event, `system/rooms-left` `{ rooms, code, reason }`, which a
  client emits as `'rooms-left'` (typed `RoomsLeft`; an older client sees an
  `unhandled-event`). One
  hold per identity and procedure, whatever the number of joins: the gate
  asks once per interval. A room joined under a JWT nobody judged yet is
  entered once it passed, and a connection whose identity is over joins
  nothing (`false`). `client.join` is unchanged; on a host without `auth`,
  and on a connection that is nobody, `context.join` is `client.join`.
- **`RpcServer#recheck({ subject })`: a changed right noticed now.** A role
  removed or granted without a logout was noticed at the next `revalidate` of
  each connection — never, under `revalidate: 0`. `recheck` makes every
  instance (under `revocation: 'broadcast'`; a cluster command `recheck`,
  ignored by an older instance) read the rows of the subject's sessions
  again — not taking a read that was already on its way — and every feed and
  watch they admitted take its admission at once: a right taken away ends
  them `403`, a changed role is the principal from here on and a watch's
  `onAdmitted` hears it. No session ends; a store that fails ends nothing. A
  look that says nothing — a function that threw or hung, a `408`, a `429`, a
  `5xx` — is asked again a second, then two later, and after the third what
  it asked about ends `403`; `recheck` settles within five seconds whatever
  hangs, and reaches a broker binding's deliveries too. `wrpc.server.watches`
  counts the live watches and holds by kind, `wrpc.server.identity.ends`
  what ended with its identity — a feed, a watch, a room — by reason.
  `server.cluster.recheck` is the same, settling with this instance's count.
- **Revocation across instances: `RpcServer#revoke` and a logout that
  travels.** A logout ended its session on the connections of its own
  instance only; the others kept it until they reconnected. Under the gate's
  `auth.revocation: 'broadcast'` (the default) a logout now ends that
  token's session on every instance of the cluster — that token's only:
  another device of the same user keeps its own — and `revoke({ token })`,
  `revoke({ subject })` and `revoke({ subject, except })` end a session from
  anywhere, every session of a user, or all but the current one. The
  backplane carries a token's SHA-256, never the token, in a new cluster
  command op (`revoke`, `Cluster#revoke`) an older instance ignores. A
  revoked packet credential is refused `401 revoked` and its feeds end. The
  rows go too — a subject's where the store has the new, optional
  `deleteBySubject` (`MemorySessionStore`, `createRedisSessionStore({ subjects:
  true })`, `sealedStore` over either) — and `revoke` answers `{ rows }`:
  `null`, with a warning, where they stayed and would let their holders in
  again. `session.revoked` is the line an instance leaves.
  `revocation: 'local'` keeps it on the instance; without `auth`, a logout
  stays where it was made, as in 3.1.
- **The client signs out, and only when it must.** A refusal's reason is
  read: a `403` `forbidden` is never refreshed (even with `403` in
  `refresh.on`), a `401` `revoked` signs out without one. A refresh that
  failed is told apart — a code of `refresh.fatal` (`[401, 403]`) or an
  error with `signOut: true` is a refused credential and signs out; anything
  else is the server's moment and is tried again — never while the
  connection is down, otherwise `refresh.retry.attempts` (5) times a growing
  wait apart, then rested by a breaker for `refresh.cooldown` (60 s), after
  which one attempt goes through (`'refresh-stalled'`; `onExhausted:
  'signOut'` signs out instead), by itself when feeds are waiting for it. A
  refusal of the credential before is asked again under the new one, with no
  second refresh. A refused caller waits no longer than its
  own deadline, or an aborted `signal`, and gets its refusal back with
  `details.refresh: 'pending'`. `bearerAuth` renews one client of a store at a
  time (Web Locks across tabs), so two tabs no longer spend one rotating
  refresh token twice. Signing out: `onSignOut(client, { reason, error })`,
  then `'signed-out'`,
  `client.signedOut`; `signOut: 'anonymous'` (default) keeps the connection
  for public methods, `'close'` closes it; `reauthenticate()` — or a
  reconnect whose `authenticate` succeeds — signs back in. A feed whose
  refresh failed for now opens again once one succeeds.
- **`preAuthorize`, `authorize` and `principal` on the client**: the functions of
  a server's policy, at the same stages and with the same arguments, for a method
  whose `authz` introspection carries — one module serves both ends. Refused
  locally with a `403` `{ reason: 'forbidden', local: true }`, nothing on the wire;
  `undefined` leaves a call to the server, which may know the record this end does
  not. `principal`, a value or a function, says who the user is, there and as
  `context.principal` of a client's hooks. The server asks its own regardless.
- **Per-call auth on the other surfaces, each opted into on its own** — none
  of them changes until it asks. A broker binding:
  `attachConsumers(server, broker, table, { auth })`, its level between the
  server's and the router's — every delivery through the gate, `401` / `403`
  dead-lettered with the code, `503` retried. A cluster ask:
  `cluster.ask(name, data, { as })` carries the caller's principal (or a
  Context's), and a responder with `identity: 'principal'`
  (`respond(name, handler, { auth })`, or `cluster: { identity }`) has its
  node's gate check it — `expiresAt`, `authenticate`, `preAuthorize` and
  `authorize` with the responder's `authz` — and is handed it, with the `state`
  those two left; a refusal is an `errors` entry (`'403 forbidden'`). It needs
  `cluster.secret`. A WebRTC peer host:
  `PeerHost({ auth })` takes a gate built by `createAuthGate` of the new
  subpath **`@alexify/wrpc/auth/gate`** (9 KB budget), so a page that checks
  nothing does not carry it; its principal is the link's facts, now also its
  pseudo-session's `state`, and a router that declares `auth` without a gate
  is refused.
- **A schema for a cluster ask**: `respond(name, handler, { schema: { data,
  returns } })` — a JSON Schema for the server's `validatorCompiler`, or a
  validator. Data that does not hold is `'400 …'` in `errors`, before `authorize`
  and the handler; an answer that does not is `'500 Invalid answer'`, its issues in
  the answering node's log alone (`cluster.ask.invalid`). A schema nobody can
  compile is a `ConfigError` in `respond`.

### Changed (breaking)

- **Breaking: one lifecycle for every call, on every carrier.** The same hook
  used to be handed another thing at another moment depending on how a call came:
  a WebSocket, a batch, a REST endpoint with a body or without, a typed payload, a
  fastify route. Now each passes the same phases in the same order with the same
  arguments — a call, a subscription, an inbound event, a message off a queue:
  `onRequest` → access → `onSubscribe` → `preParsing` → parsing →
  `preValidation` → validation → queue → `preHandler` → handler →
  `preSerialization` → serialization → `onSend` → write → `onResponse`, and for a
  failure anywhere `onTimeout` → `onError` → `onSend` → write → `onResponse`.
  - `onRequest` and `onSubscribe` are handed `(context, head, extra)`: `head` is
    `{ type, id, method, meta }`, frozen — **without `args`**, which are
    `extra.args`. A check of the application's own that read `packet.args` there
    finds `undefined` until it is moved.
  - `onRequest` runs once the session is restored (`context.session` was `null`
    on a connection's first call), and for subscriptions, events and calls to a
    method that does not exist too.
  - `onSend` and `onResponse` are handed `(context, head, …)`, with `head`
    `{ type, id, error? }`: they see errors as well, `401` and `403` included, and
    `onSend` every value of a feed. The result is `extra.result` in `onResponse`.
  - `preSerialization` runs for every value of a feed, before its output check,
    for a string and a `null` on a fastify route, and no longer for an inbound
    event, where it was handed `undefined`.
  - `preParsing` is handed raw text or bytes on every carrier, where a packet's
    args used to be parsed already. One such hook has every message of its router
    read with the payload left as text (`bench/raw-slice.js`).
  - A payload that does not parse is a `400` under its call's id.
- **Breaking: a procedure's queue stands after validation.** On a packet and a
  REST call it stood in front of `preValidation`, on a fastify route behind
  `preHandler`. `queueBefore: 'preValidation'` on the router or the server puts it
  back.
- **Breaking: events wait for the hooks of the ones before them.** With an async
  hook, five events of one connection could reach their handlers as 2, 3, 4, 5, 1.
  `eventOrder: 'none'` is how it was; without hooks nothing waits.
- **Breaking: a procedure's `timeout` holds its hooks as well.** It counts from
  `preValidation` to the answer's `onSend`; only the handler used to be held to it,
  so a hook that never settled left the caller waiting, and one that used the time up
  had the handler started for a caller about to hear `408`.
- **Breaking: what `onSend` answers inside a packet is JSON**, on a server as on a
  client: anything else is a `500` that says so, where it was a packet the caller
  could not read, and a call that never ended. The body of an endpoint may be
  anything.
- **Breaking: the numeric `code` of an error that is not wRPC's counts from 400
  to 599.** Any number used to be the call's status, and its text went with it:
  gRPC's `14` told the caller the address it could not connect to, MongoDB's `13`
  the query it refused, and an `AbortSignal.timeout()` that ran out — in a handler,
  a hook, an `authenticate` or an `authorize` — was a call that failed with `23`.
  On a queue such a message went to the dead letters at its first blip, since no
  such number is in `retryOn`. Those are a `500` now, whole in the log, and
  retried. `error.code = 403` by hand counts as ever, and a `WrpcError` may say any
  number.
- **Breaking: an option nobody reads is refused.** `procedure({ hooks: {
  preValidation } })`, `procedure({ authorize })`, `defineRouter(units, {
  preValidation })` and `new Server({ authorize })` were taken without a word, and
  the check they look like never ran; so were `cluster: { secrt }` and `sessions: {
  cookie: { httponly } }`. A key that is not an option of a procedure, its `queue`,
  a router, a server, an adapter or a peer — or of `cors`, `rooms`, `cluster`,
  `sessions`, `sse`, `http` and `introspection` — is a `ConfigError` where it is
  given, with the place it belongs to. A key set to `undefined` says nothing, as
  before. The `cors.option` and `rooms.option` warnings are gone with it. So is an
  option of the server's beside a server: `wrpcFastify` and `createWrpc` with
  `{ rpc, auth }` dropped the `auth`; say it to the `RpcServer` given as `rpc`.
- **Breaking: `cluster.secret` is a non-empty string or nothing.** A `Buffer`, or
  the `''` of a variable nobody set, left the cluster unsigned without a word.
- **Breaking: fastify — the `statusCode` of a handler's error counts where it is
  meant for the caller**: with `expose: true`, as `http-errors` and
  `@fastify/sensible` set it, or a `FST_…` code. A declared route answered with any,
  and its text: the `403` of a cloud SDK told the caller the role and the bucket. Such
  an error is a `500` without its message, whole in the log. A numeric `code` counts
  as ever, a hook's `statusCode` always.
- **Breaking: fastify — a declared REST route is the shell of the same call.** It
  used to be a native route that called the handler itself, and what fastify does
  not know of was missing there: `input`, `callMeta`, `context.signal`, the `503`
  of a draining server, `onTimeout`. Now fastify owns the address, the body and
  swagger, the application's hooks run around it, and inside runs the lifecycle:
  a refusal of wRPC comes after the application's `preHandler`, an application's
  `preSerialization` does not run on these routes, a string is sent as JSON
  unless its `Content-Type` is another, an object that holds bytes is a `501` as on
  every host, and `codec.rest` works together with them. What a schema refuses is
  told as on every other carrier — `Invalid arguments: /body/n must be number`, the
  paths in `details.issues` from the part on — and under `restErrors: 'app'` the
  application's handler finds the issues there, where fastify's error had
  `validation`. `http.cache` brings its `ETag` and `304` without `@fastify/etag`. By default the procedure's levels compile
  its schemas, where fastify's instance did; `routeCompilers: 'fastify'` keeps the
  instance's own. `Procedure#invokeBare` and `RpcServer#delegatedContext` are
  gone.
- **Breaking: fastify — a handshake passes the application's hooks, on one
  address.** A WebSocket upgrade never went through them, though the guide said
  so, and was taken on any path. Now it is a request to `ws.path` — `basePath`
  without it — like any other: a hook that throws refuses it with its status, and
  `ws://host/` is refused. A WebTransport session passes the hooks of `wt.path`,
  or the same route's. `handshake` gives the route hooks of its own.
- **Breaking: a query key that is repeated arrives as an array**, where the last
  value won.
- **Breaking: a refresh that failed is told apart.** It used to give the
  caller its refusal back and be run again by the next one, and
  `bearerAuth` cleared the token pair on any throw — a `503` of a server
  restarting signed the user out at the next reconnect. Now only a refused
  credential signs out; any other failure is tried again and rested by a
  breaker, and `bearerAuth` clears the pair on a sign-out, or when `refresh`
  answers nothing to store. A reconnect whose `authenticate` is refused with a
  code of `refresh.fatal` (`[401, 403]`) signs out too, and keeps the
  connection for public methods, where it used to come back with the same
  credential for ever.
- **Breaking: `auth` is a reserved key of a unit**, beside `on`, `hooks`,
  `emits` and `consumes`: it holds the unit's level of the per-call auth
  policy. A unit with a method named `auth` is refused with a `ConfigError`
  that says so; a unit NAMED `auth` (`{ auth: { signIn } }`) is unaffected.
- **Breaking: the compilers are `validatorCompiler` and
  `serializerCompiler`, at every level.** `defineRouter(units, { validation:
  { ajv, serializer } })` is a `ConfigError` that names the new spelling:
  fastify's names and shapes — `({ schema, httpPart, httpStatus, method, url,
  target }) => validate` and `({ schema, httpStatus, … }) => serialize` — or,
  as before, an object with `compile(schema)` (ajv, fast-json-stringify behind
  `{ compile }`). A compiled validator may answer ajv's way (a boolean, the
  issues on `.errors`) or fastify's other one (`{ error }`, `{ value }`),
  now or as a promise the call waits for; a serializer that answers anything
  but a string answers the call `500`. The
  same fields are set on the server (`RpcServer`, `Server`, the adapters,
  `PeerHost`), on the router, on a unit and on a procedure, and the nearest
  level wins field by field: a procedure turns off what its router turned on
  without repeating the rest, and a router merged into another keeps its own
  compilers beneath the merged router's. A schema whose checks no level can
  compile is refused when a host binds the router (it was refused by
  `defineRouter`, which still does under `strict: true`, for a router that
  keeps its compilers at its own levels); the client's `validation: { ajv }`
  is `validatorCompiler`.
- **Breaking: `validation` is which checks run — `{ input, output }` — and
  the output is not checked unless a level asks.** A procedure's
  `schema.response` and its `output` validator (per value, for a
  subscription) used to run on every result; as in fastify, the response
  schema is what a serializer shapes the result by, and checking it is a
  choice: `validation: { output: true }` on the server, a router, a unit or a
  procedure. `validation: { input: false }` skips the input check where a
  level says so, and a schema whose checks are off needs no compiler.
- **Breaking: a call's answer goes through a Serialization stage, and
  `onSend` is handed what it wrote — fastify's order.** After
  `preSerialization` (and the output check, where a level turned it on) the
  result is written once: by the procedure's serializer — the projection of
  its `schema.response` — or by `JSON.stringify`. That text is what every
  path sends: one call, an HTTP batch, a REST body, the payload of a codec
  that encodes objects (handed the projected value) — where 3.x used the
  serializer on a single call only and sent the whole result everywhere else,
  fields its schema leaves out included. `onSend(context, head, payload,
  extra)` runs after it: `head` says which answer this is, **without
  `result`**, and a hook that returns a string (or the attachments frame of an
  answer holding bytes) replaces the payload. A hook that writes to the head, or
  reaches into `result` as a 3.x hook did to redact it, throws and fails the
  call with a 500: with the result there such a hook ran clean and
  the payload left as it had been written, secret included. A replaced
  payload is the body of a REST answer too, whoever asked for it typed. A result that holds bytes
  cannot go through a serializer (it would skip the projection): such a call
  answers 500 and says to set `serializer: false` on it. A packet codec and
  compiled serializers are no longer refused together.
- **Breaking: a transport's `send(packet, code, serialized)` takes what the
  Serialization stage wrote** — `{ field, payload, projected }`, or null —
  where 3.x handed the third argument as the packet's text, and only for a
  call answered through a compiled serializer. A transport built by hand for
  `RpcServer.attach` or `PeerHost.attach` turns it into text with
  `packetText(transport, packet, serialized)`, exported by `@alexify/wrpc` and
  `@alexify/wrpc/webrtc`.
- **Breaking: a REST body is parsed after access.** The body of a declared
  route or of the conventional `/:unit/:method` mode is parsed in the call's
  Parsing stage, after the session and the per-call gate and after
  `preParsing` — a caller the procedure refuses is not parsed for, and is
  answered its `401`/`403` where a body that did not parse used to answer
  `400` first.
- **Breaking: `validatorCompiler`, `serializerCompiler`, `validation`,
  `serializer` and `codec` are reserved keys of a unit**, like `hooks` and
  `auth`: the unit's level of those settings (`codec` is the packet codec's:
  what it types, and where). A method under one of the names is
  refused with a `ConfigError` that says so.

### Fixed

- **An error that could not be written took the process down.** `details` with a
  BigInt or a cycle, on an endpoint, were an unhandled rejection; on every other
  carrier the call was never answered, and in a batch none of its calls. The error
  leaves without its details, a result that cannot be written is a `500` of its own
  (`answer.unwritable`). In every release.
- **An error with a code HTTP does not have**: a handler's `204` told an endpoint's
  caller that all went well, a `1001` under `restErrors: 'app'` ended the process.
  The status is `500` for any code but a 4xx or a 5xx, the code kept in the body.
- **A stream a fastify route answered past its `timeout` stayed open**, its
  descriptor with it. What a handler returned is closed wherever it is not sent.
- **A REST body that is no JSON ran the handler.** The core answered `200`, the
  handler working with `body: undefined`; it is a `400`.
- **A call cancelled while its `onSend` hook was at work was answered twice.**
- **A result a `preSerialization` hook gave another shape broke a client on typed
  payloads** (`500 Invalid typed result`) where a JSON client read it; such a
  value leaves as JSON. And an `onSend` hook on a typed connection is shown what
  the peer will read, not the fields its schema leaves out.
- **`@fastify/websocket` and the plugin on one fastify** kept each other's
  connections from opening.
- **A client that fell back from a WebSocket to `'http'`** went on sending packets
  for the procedures that have an endpoint, without its `credential`; an
  introspection the server refused there had it reconnect for ever. REST or a
  packet is chosen per call, the credential is the request's `Authorization:
  Bearer` — which a server with `auth` checks the call by — and the methods it
  knows stay.
- **A client's call to an endpoint had no deadline.** `callTimeout` and the call's
  own `timeout` held for packets only, so a REST call to a server that never
  answers waited for good; it is a `408` now, and the request is aborted.
- **The renewed token of a client on plain requests never left.** `headers` were
  read when the transport opened, which over `'http'` is once: after a refresh
  every call presented the token before it, and was refused. They are read again
  after a refresh and a sign-in.
- **`args.query` of a REST call through the client**: `['a', 'b']` left as
  `a,b`, and `undefined` as the word. A list is its key repeated, and what is
  undefined is left out.
- **A cluster responder that threw left no trace on its node**: the asking one
  heard the message, and the span of the ask said `ok`. It is `cluster.ask.failed`
  in the log of the node that failed, and an error on the span — as is an ask that
  was refused. In every release that has `cluster.respond`.
- **A small message right behind another waited 40 ms on Linux.** `Server` turned
  Nagle's algorithm on, which `node:http` has off, and it holds a packet until the
  one before it is acknowledged, while Linux holds that acknowledgement back: an
  event sent after an answer, a feed's next value, the answers of many calls at
  once. `nagle` is `false` by default now, `true` is how it was. A hundred calls at
  once over one socket went from 11,000 a second to 190,000 on the same machine,
  in as many packets. In every release; under fastify and express it never was.
- **An adapter given an `rpc` took a WebSocket from any origin**, whatever
  `cors.origins` that `RpcServer` was built with: the list held over HTTP alone, so
  a page of another site could open a socket with the cookies of its visitor. The
  upgrade asks the core's list now, under fastify and express; a `cors` with
  `origins` beside `rpc` still says it for the upgrade. In every release that takes
  `rpc`.
- **A slot of a `queue` was lost to a hook that never settled.** Its caller had its
  `408`, or had cancelled or left, and the slot stayed taken: with `concurrency: 1`
  every later call was a `408` until a restart. While no handler has started, the
  slot comes back with the call's deadline, its cancel and its disconnect. In every
  release that runs hooks inside the slot.
- **An error in an application's own format** (`code: 'ITEM_LOCKED'`) gave a client
  a name for a `code`, so a `401` started no refresh: `code` is the HTTP status
  now, the name `details.code`.
- **An SSE client the server closed left its response open**: the page was told
  nothing, and `server.close()` waited for good. In every release that has SSE.
- **A signaling room joined twice at once could count as two**, so a join of
  another room right behind it was refused `429` under `maxRooms`. In every
  release that has the limit.
- **The built-in engine took the close codes 1012, 1013 and 1014 for a protocol
  error**, a peer's echo of the server's own included — an `Invalid close code`
  line, and a second of waiting before the socket closed.
- **A gateway's JSON error left an HTTP call waiting out its timeout.** A
  body that parsed was taken for wRPC's answer, so `{"message": "Endpoint
  request timed out"}` under a `504` settled no call; a body is wRPC's when
  it holds packets, and such a call now fails at once with the gateway's
  status, like one answered with a page.
- **A feed resumed on an SSE channel went quiet.** The channel outlives its
  stream, so a reconnecting client opens its feeds again under the same ids;
  the feed each one replaced then said its `end` under that id, and the client
  dropped the one it had just resumed. In every release that has SSE, with or
  without `auth`.
- **A store that was down only when a connection came** left that connection on
  `503` for its whole life. The session is asked for again by the calls that
  come, a growing wait apart, until the store answers.
- A feed unsubscribed, or disconnected, while its `onSubscribe` hook was
  awaited still started its handler.
- **A feed's handler that threw an error with `details` ended the feed
  without them**, where a call's answer carried them: a `403` with `reason:
  'forbidden'` arrived as a bare `403`, and a client with `403` in
  `refresh.on` refreshed and opened the feed again, again and again. The
  `end` carries them under the rule a callback does (a `5xx` only with
  `expose`). In every release that has feeds.
- **Another user signing in on a connection that came with a JWT left the
  JWT's feeds running.** Calls went on as the new user, the feeds as the one
  before; they now end `401 expired`, as a session's do, and go on when the
  user is the same.
- **A token renewed while the row of the one before was read again ended the
  feeds.** The read answered for the old session, which the renewal had just
  ended, and its `401 expired` was taken for the feed's; the feed now goes on
  under the new session, which its next look checks.
- **A handler that woke after its client left could join it to a room for
  good.** `client.join` and `server.rooms.join` on a client that is gone now
  answer `false` and join nothing (`client.gone` says it is); the client used
  to stay a member — counted by `rooms.count`, in the cluster's presence — for
  the life of the process. In every release that has rooms.

### Upgrading from 3.1

- **First: move every check that reads `packet.args` in `onRequest` or
  `onSubscribe`.** The args are `extra.args` there; the head has none, and a
  condition over `undefined` may pass. For a check of the data `preValidation` or
  `preHandler` is the better place: only callers who were let in reach them, and
  reading `extra.args` in `onRequest` parses a body for anybody.
- A check of who may do what that lives in a `preValidation` or `preHandler` hook
  goes on working. In [`auth.authorize`](./docs/guide/auth.md#rights) it refuses
  unless it says `true`, is a `403` that no client refreshes for, and is asked again
  while a feed or a room lasts — a hook runs once.
- `packet.result` in `onResponse` is `extra.result`, `packet.error` is
  `extra.error` (its code on `head.error`).
- An `onSend` hook sees errors and the values of feeds: look at `head.error` and
  `head.type` before touching the payload. `onSend: false` and `preSerialization:
  false` on a subscription keep its values out of the hooks.
- Under fastify, look for handlers that let the error of an SDK or an HTTP client
  through and relied on its `statusCode`: throw what the caller should hear —
  `new WrpcError(message, { code: 404 })`, or `app.httpErrors.notFound()`.
- **Start the server once before you deploy it**: an option it does not know is a
  `ConfigError` now, and names where it belongs. Look twice at each one it names —
  a guard among them has never run. `subscription: true` on a procedure is one: a
  feed is an async generator, or `procedure.subscription()`.
- Where a client looks for a number of your own outside 400–599, throw it as a
  `WrpcError`: `new WrpcError(message, { code: 4001 })`. On any other error it is a
  `500`.
- A procedure whose hooks take long needs a `timeout` that has room for them. An
  `onError` that must have finished before its caller hears of the failure:
  `observerTimeout: Infinity`, on either end.
- A rate limit in `onRequest` counts subscriptions, events and unknown methods
  from now on. If it keyed by `context.client`, it never limited HTTP, where every
  request is a client of its own:
  [the recipe](./docs/guide/rate-limiting.md#the-mechanism-onrequest) keys by the
  user or the address.
- Where a `preValidation` hook relied on running inside the queue's slot:
  `queueBefore: 'preValidation'`. Where a slow hook on events must not hold up the
  next one: `eventOrder: 'none'`, or a key of its own for that event.
- Under fastify: give the plugin `ws: { path }` if clients connect anywhere but
  `basePath`; look at which global hooks will now see handshakes (a rate limit, a
  body check), and drop the second `authenticate` written for `verifyClient`
  ([how](./docs/guide/adapters/fastify.md#request-user)). A hook of a procedure
  that was handed the FastifyRequest finds it as `context.request`.
- **The two ends upgrade in any order.** Nothing 4.0 added to the wire
  reaches a peer that did not ask for it: the codec and its typed payloads
  are negotiated per connection, per-call auth is the server's `auth`. Three
  things wait until every instance (or the server) is on 4.0:
  `codec.backplane`, whose envelope an older instance drops; a session ended
  by `revoke` or a broadcast logout, which an older instance does not hear;
  and the client's `credential`, which an older server ignores and hands to
  its hooks.
- A refresh that failed without a code of `refresh.fatal` is tried again
  now, and `bearerAuth` keeps the token pair on it (it clears the pair on a
  sign-out, through `onSignOut`). `refresh: { handler, retry: false,
  cooldown: 0 }` is the one attempt of 3.1; a handler that means "sign the
  user out" throws a `401`, or an error with `signOut: true`.
- An `authenticate` hook that fails a reconnect with a `401` or a `403` signs
  the client out now: listen to `'signed-out'`, and throw an error without
  such a code for a failure that should be tried again.
- Rename a method called `auth` inside a unit — `users.auth` becomes, say,
  `users.authenticate`. Its wire target (`users/auth`) changes with it, so the
  clients that call it change too.
- `defineRouter(units, { validation: { ajv, serializer } })` becomes
  `defineRouter(units, { validatorCompiler: ajv, serializerCompiler: { compile:
  (schema) => fjs(schema) } })` — or the same on the server, for every router
  it serves. The client's `validation: { ajv }` becomes `validatorCompiler: ajv`.
- A result that must be checked against `schema.response` or `output` asks
  for it: `validation: { output: true }`, on the level it applies to.
- Under the fastify plugin, `routeCompilers: 'fastify'` keeps the declared
  routes on the instance's ajv and fast-json-stringify, as in 3.x — or give
  the router a `serializerCompiler`, and every path projects alike.
- A transport built by hand for `attach` writes
  `packetText(this, packet, serialized)` in its `send(packet, code,
  serialized)`, where it wrote the third argument (or `JSON.stringify(packet)`).
- An `onSend` hook that changed `packet.result` returns the new payload
  instead: `onSend: (context, head, payload) => (head.error ? undefined :
  JSON.stringify({ ...JSON.parse(payload), stamped: true }))`. `packet.result` is gone, so a
  hook that still reads or redacts it throws (a 500) until it is moved —
  to the payload, or to `preSerialization`, which is handed the result. A procedure whose result holds
  bytes and has a serializer sets `serializer: false`.
- Rename a method called `validatorCompiler`, `serializerCompiler`,
  `validation`, `serializer` or `codec` inside a unit, as for `auth`.

### Documentation

- **[The protoarray codec](./docs/guide/protoarray.md)** has a guide of its
  own, and the protocol reference a [Packet codecs](./docs/reference/protocol.md#packet-codecs)
  section; what each 4.0 addition meets in an older peer is in its table of
  changes. [Authentication](./docs/guide/auth.md#per-call-checks) covers the
  per-call policy level by level, [Hooks](./docs/guide/hooks.md) the new
  order of a call.
- **[Accounts and tenants](./docs/guide/accounts.md)**: one connection per
  account — a client, a token key, a worker and a local database each — and a
  tenant as rights and rooms inside it; why a connection is one account's
  (room events name no recipient, `client.data` and a client's sign-out are
  one), and when several users on one connection are right (a backend that
  calls for many). [Authentication](./docs/guide/auth.md#what-outlives-the-call)
  has what outlives a call, [Rooms](./docs/guide/rooms.md#joining-and-leaving)
  says that `client.join` outlives the user.
- **[Hooks](./docs/guide/hooks.md)** is rewritten around the one lifecycle, with
  the client's half and the order of events; [Fastify](./docs/guide/adapters/fastify.md)
  has handshakes, `request.user` and REST without wRPC;
  [Rate limiting](./docs/guide/rate-limiting.md) a recipe with levels that holds
  on HTTP too.
- **The size figures** are this release's: the main browser entry is 49.7 KB
  min+gzip under a 50 KB budget (34.8 in 3.1; about 8 of it are the client's hooks),
  SSE 51.3 under 52, WebRTC 95.4 under 96, the auth gate 8.5 under 9, the
  protoarray codec 21.2 under 22. The home page, the README and four guides still
  quoted older ones.
- **SECURITY.md** supports `4.x`, and names the per-call gate and the
  protoarray codec among the surfaces where a report matters most.

### Tooling

- **The options a host takes are held to the typings**
  (`tests/package/option-keys.test.js`), and what a call leaves in memory is asked
  of the garbage collector (`tests/rpc/held-args.test.js`), on a server and under
  fastify.
- Four of the five critical advisories of the devDependencies are gone; the fifth
  is the vite of vitepress, which has no release with a patched one. The package
  itself depends on nothing.
- **One contract for the lifecycle** (`tests/rpc/lifecycle-contract.js`): the same
  trace of phases over thirteen carriers, the fastify plugin's two ways in on both
  backends, and the client's over eleven. Beside it, over the same ones, what a call
  comes to where a hook hangs, throws or answers garbage
  (`tests/rpc/hostile-hooks-contract.js`).
- **Per-call auth is run against the published 3.0.0**, both ways
  (`tests/interop/auth.test.js`): an older client meets the `401` of a server
  with `auth`, and a 4.0 client's credential an older server.
- `src/protoarray` has a coverage floor, and `scripts/protoarray-envelope.js`
  generates its two modules; `@alexify/protoarray` and `@alexify/metaschema`
  are devDependencies, for the generator and the tests only.
- TypeScript 7.1.2 checks the typings (`pnpm check:dts`).

## [3.1.0] - 2026-12-12

### Added

- **`worker` takes a function**, asked on every open — the first, and each
  reconnect: `connect(url, { worker: async () => (await
  navigator.serviceWorker.ready).active })`. The worker of the last open may
  be gone; a function that answers `null` fails that open (`ClosedError`,
  `Worker not available`) and is asked again at the next. Sync or async, and
  held to `connectTimeout`. `WorkerSource` and `WorkerTarget` are its types.
- **`maxOutboundStreams`: how many streams one end may have open towards
  the other.** `maxStreams` counts what a peer announces; what a handler
  opened with `createStream()` was counted by nothing — a writable, and the
  file or the cursor feeding it, held for as long as its receiver takes (up
  to `streamHoldTimeout` at one limit), as many of them as a peer cared to
  call for. An option of `RpcServer`, `Server` and the adapters, `PeerHost`
  and `WrpcClient`, 256 by default like `maxStreams`, `Infinity` lifts it,
  and a field of the server-side `Client`. Past it `createStream()` — and a
  client's `createBlobUploader()` — throws a `WrpcError` of `429`, `Too many
  open streams`, before anything is announced; thrown from a handler, that
  is its call's answer. Said as `stream.capacity` at debug, with a
  `direction` now (`send` here, `receive` for `maxStreams`), and counted
  as `send` / `refused` / `429` in `wrpc.server.streams`.
- **`WrpcReadable.ledger` and `Client.ledger`**: what the streams of one
  connection have queued where its socket can be paused — `readers`,
  `unread`, and the streams with a chunk `waiting` for the connection — the
  count behind `maxStreamBuffer` there, kept in step by the streams
  themselves. Null on a carrier that cannot pause, and until a peer announces
  its first stream.
- **`WrpcReadable.maxWaiting` and `waiting`**: how many chunks may wait in
  `push()` for room in the queue, and how many do. Whoever feeds a readable
  sets the first by what a wait is worth there — `0` where nothing waits for
  `push()`, `Infinity` where the wait pauses a socket; a server and a client
  set it for the streams they hand out.
- **`ws` on `connect()`: the marks the WebSocket transport paces its writers
  by** — `highWaterMark` (1 MiB), `lowWaterMark` (256 KiB) and
  `maxHighWaterMark` (16 MiB), in bytes the socket holds unsent. A value that
  is no positive integer, a low mark above the high one or a ceiling below
  it is a `ConfigError`. `WrpcClientProxy` takes the same option for the
  socket it owns. The mark doubles behind a poll tick that came late — a
  hidden tab — and halves back once eight in a row came on time, so one
  long task does not leave a connection with sixteen megabytes in front of
  every call for the rest of its life; each move is said at debug,
  `ws.mark`.
- **A stream's window: `pace` on its announcement, and the `limit` its
  receiver says.** Where a carrier cannot hold a sender back — a
  uWebSockets.js socket has no pause, nor has a WebRTC data channel, a broker
  session, a worker's port or a browser's WebSocket — the receiver says how
  far the stream may be sent, `{ type: 'stream', id, status: 'limit', limit }`,
  and the sender's `write()` answers `false` there until the next one. The
  window is an equal share of half of `maxStreamBuffer` among the
  connection's open streams, 2 MiB to start with and 64 KiB at least — it
  follows a reader that keeps up, doubled while half of it is read in under
  a second, since a window is a round trip's worth at most: two megabytes a
  round trip were 20 MiB/s over a link of 100 ms that carries 200, and are
  168 (`bench/stream-rtt.js`) — and no more
  than is left of that half once what the other streams were told is taken
  off — what a connection is promised stays under its cap however its
  streams opened, where a share alone let 120 uploads opened one after
  another hold 91 MiB under a cap of 64; nothing is
  said before the stream has a reader, so an upload sent ahead of its call is
  bounded as before. Opt-in per stream, like `cancel`: every wRPC writer
  asks from this release, an older peer neither asks nor answers, and what an
  older peer does is in the protocol's
  [Changes since 1.0](./docs/reference/protocol.md#changes-since-1-0). New on
  the classes: `WrpcWritable.pace(limit)` and `stalled()`,
  `WrpcReadable.onPace` and `window`, a server-side `Client.paceStream()`,
  `pacing` on `WrpcClient` and on a client transport. A worker's port says
  `pace` in its first `pong` once it carries the limit.
- **`streamHoldTimeout`: how long a stream may stand at one limit.** A
  receiver that repeats its limit is alive — and one that repeats the SAME
  limit held its sender for as long as it liked: twenty downloads stood for
  good behind a receiver that took no byte and said `limit: 0` again each
  time it was due, each with its handler's producer and whatever that kept
  open. A stream held at one limit for five minutes — the default on a
  server, a `PeerHost` and a client; `Infinity` turns it off — is stopped by
  the sweep of `streamIdleTimeout` with `408`, `Stream … was held at one
  limit by its receiver`. A limit that moves, however slowly, starts the
  time over. On the classes: `WrpcWritable.stalled(hold)` takes the time,
  `stuck` reads how long the stream has stood, and `cancel(error, outcome)`
  says what a host that counts streams is to hear.

### Changed

- **The 257th stream a handler has open on one connection is refused.**
  `maxOutboundStreams` (see Added) is 256 unless set: a server whose
  handlers legitimately keep more downloads open towards one client at once
  gets a `429` from `createStream()` where it got a stream. **Upgrading:**
  raise the option — `Infinity` is the old behaviour — or end the streams
  that are done; a client that calls for more than its server will open is
  answered `429` on the call and may try again.
- **A `429` a handler answers is no longer an `error` line with a stack for
  each.** The first on a server is a `warn`, the ones in the ten seconds
  behind it `debug` — as for a `403` and a caller's own `408`: it is what a
  caller that asks for more than it may have gets, a rate limit of your own
  included, and it is the caller's to drive in a loop.
- **An upload sent ahead of its call is refused sooner on a busy
  connection, and a stream its handler set aside can end with `408` — on
  the built-in engine and WebTransport.** Both follow from counting the
  streams being read (see Fixed). A stream nobody reads yet used to have
  the whole of `maxStreamBuffer` whatever the connection's readers were
  behind by; it has what they left of it now, and is answered `413` past
  that. And one socket carries every stream of a connection, so a chunk that
  waits for the connection holds all of them: a handler that looks at
  several uploads and then reads them one after another, while their sender
  writes them in turn, can wait for bytes that lie behind a chunk of a stream
  it has set aside. That wait has a deadline — while a chunk waits for the
  connection, a stream being read whose reader had chunks queued and took
  none for a whole `streamIdleTimeout` fails with `408` (`Stream … was left
  unread by its reader`), its sender is told, and the connection goes on.
  Nothing changes for a connection under half its cap, for a reader that is
  slow and takes its chunks, or for one held by its own stream's mark alone.
  **Upgrading:** read streams as they arrive or to their end, or raise
  `maxStreamBuffer` for a connection that legitimately holds more — it is a
  field of the server-side `Client`, read for every chunk.
- **A `WrpcReadable` no longer raises its own `highWaterMark`**, and
  `checkStreamLimits()` fails a stream by how many chunks wait for room
  (`maxWaiting`, 1000 unless its feeder says otherwise), not by a mark that
  ten waiting chunks had pushed past 1000. A readable you feed yourself
  without waiting for `push()` holds 33 chunks and lets a thousand wait
  where it used to grow its queue to a thousand; one whose `push()` you
  await is as it was. Under `maxStreamBuffer: Infinity` a carrier that
  cannot pause holds whatever its peer sends ahead of a slow reader — the
  count that used to end such a stream at a thousand chunks was no bound in
  bytes, and is gone.
- **A stream's `write()` over a WebSocket answers `false`, and `writeAll()`
  and `upload()` wait.** They resolve once the socket has taken the bytes,
  where they used to resolve as soon as the bytes were handed to it — against
  a server that reads slowly, later than before. A writer that ignores the
  answer still writes; it is the one whose bytes pile up. What it costs and
  buys, from Chrome 158 against a Node `Server` on loopback
  (`pnpm bench:browser transports`): 16 MiB up and down at 255 MiB/s where it
  was 310 — the socket is asked on a timer, and loopback is faster than a
  timer — and a small call while uploads keep the connection busy at 2.3 ms
  (p99 5.5 ms) where it was 38 ms (p99 42 ms): the call no longer waits
  behind an upload the socket had already been handed. From a Node client
  (`bench/transports.js`): 638 MiB/s where it was 838, and 3.0 ms where it
  was 10.1.
- **A reader that stops reading fails its stream with `408` — also where
  nothing used to end it.** A stream whose sender is held to a limit and
  whose reader takes nothing of what waits for it for a whole
  `streamIdleTimeout` fails, and its sender is told. Before, such a reader
  ended in the `413` of a sender that ran ahead of it — or in nothing at
  all, while the upload fitted under `maxStreamBuffer`: a handler over
  uWebSockets.js or `attach` that reads a chunk, works for a minute and
  reads on stored an 8 MiB upload from a 3.0 client whole, and is answered
  `408` (`Stream … was left unread by its reader`) with a client of this
  release, which asks for a limit. Raise `streamIdleTimeout` for a handler
  that pauses that long between reads; over the built-in engine, where the
  socket is paused instead, nothing changes.
- **A sender stops a stream its receiver went silent on.** Held by a
  receiver that says nothing for two whole sweeps of its own
  `streamIdleTimeout`, a sender stops the stream itself, on the third: its
  `writable.error` is a `408`, its receiver is sent a `terminate`, both
  ends say `stream.stalled` at debug, and a server counts it as `send` /
  `stalled` in `wrpc.server.streams` — not as `cancelled`, which is a
  receiver's word. A receiver whose reader is taking chunks repeats its
  limit every ten seconds, so a reader that is slow and alive is not cut
  for it. `streamIdleTimeout: Infinity` turns both of these off.
- **`readable.pipe()` into a `WrpcWritable` is done at its `end()`.** A
  relay — one stream piped into another — used to wait for the `'close'`
  its sink announces, which is its transport's: the connection going.
- **A client transport of your own is asked for limits.** `pacing` is true
  on `ClientTransport`: a stream sent through any transport that does not
  say `pacing = false` is announced with `pace: true`, and a download
  through it says its limit. A far end that reads neither ignores both.
- **`Client.watchStreams()` and `WrpcReadable.idle()` look at more.** The
  sweep is armed by `createStream()` too and covers the streams this end
  sends; `idle()` answers true for a stream whose reader stopped taking
  what waits while its sender is held, not only for one nobody reads.
- **A page behind a worker keeps a heartbeat with it**, as it does with a
  server over a WebSocket: a `ping` every 30 s, answered by the worker
  itself. A port says nothing when its worker is gone — terminated, crashed,
  a Service Worker its browser stopped — so a call waited out its timeout,
  and an upload the worker was pacing waited for a pong that never came:
  `writeAll()` was still pending after sixty sweeps. A missed pong closes
  the port now, the upload ends as on any lost connection, and the client
  dials the worker again — which wakes a Service Worker that was stopped.
  `heartbeat: false` turns it off, as everywhere. And on every transport a
  pong deadline that fires a whole `timeout` late — a tab that was frozen —
  is asked once more before the connection is given up: the pong may be
  waiting right behind the timer.

### Fixed

- **A page follows a Service Worker that was replaced.** The client dialled
  the worker object it was handed for as long as it lived. After an update —
  a new version installs and takes over, the old one is `redundant` for good
  — every reconnect posted its connect to the dead worker: a port cannot
  fail to open, so each attempt "connected", missed its heartbeat forty
  seconds later and dialled the same object again, for as long as the page
  stayed open. The transport listens to the ServiceWorker it dialled now,
  closes the port the moment it turns `redundant`, and the reconnect that
  follows dials `navigator.serviceWorker.controller` — the worker that took
  over — once the page has one that is alive. The documented
  `worker: navigator.serviceWorker.controller` needs no change. `online()`
  and `offline()` reach the worker of the last open, and a worker that
  throws on them no longer stops the word for the connections behind it.
  Since 1.0.
- **A stream read slower than it is sent arrives in the order it was sent —
  and arrives.** The chunks past a stream's mark waited for room side by
  side, each on a listener of its own, and past ten of them each one more
  raised the mark for whoever came next: the chunk behind the eleventh found
  room and was queued at once, ahead of the eleven that waited. Where nothing
  holds a sender back — every client, uWebSockets.js, what `attach` binds —
  a reader slower than its sender has chunks waiting all the time: a download
  of 4 MiB in chunks of 16 KiB, read a turn a chunk, came out whole and out
  of order, chunk 47 where chunk 36 belonged, in every release from 1.0 to
  3.0.0. And a thousand chunks waiting failed the stream — `413`, `Stream …
  is too far ahead of its reader` — on any engine: an upload of 20,000 chunks
  of a byte each, of which one read of a socket holds 1,500 and hands every
  one over through its pause, ended a hundred bytes into its handler.
  Chunks wait one behind another now, the first of them alone listening for
  the reader, and each is held to what the queue holds. They wait only where
  the wait pauses the sender's socket; elsewhere a chunk is queued as it
  comes and `maxStreamBuffer` is the bound, in bytes — which is also what
  lets a sender that keeps to no limit (a 3.0.0 client over uWebSockets.js,
  a 3.0.0 server into a browser) send eight megabytes ahead of a slow reader
  under a cap of sixty-four. And no count ends a stream whose socket is
  paused. It is the READING end that is fixed: a release before this one
  that reads slowly reorders what it is sent as it always did. Since 1.0.
- **`maxStreamBuffer` bounds what the streams of a connection hold — also
  the ones being read (security).** Where a socket can be paused — the
  built-in WebSocket engine, WebTransport — a stream that had a reader was
  not counted against the cap at all: "paced, not held". It took its backlog
  out of the count with it, so every upload sent ahead of the call that then
  read it slowly was a cap's worth of its own: eight uploads of 900 KiB held
  6.25 MiB on a connection whose cap was one megabyte, and nothing was
  refused. What a connection could hold was `maxStreams` times its cap —
  16 GiB with the defaults. The connection's streams are counted together
  now, read or not, by what they have queued: the streams being read share
  half of the cap, and past it the next chunk of a stream whose reader still
  has something to take waits — the socket stays paused — until any of them
  makes room; a stream nobody reads yet is refused with `413` once all of
  them, with its chunk, pass the cap. A connection holds its cap and a chunk
  for each stream being read. See
  [What a connection holds](./docs/guide/streams.md#shared). Since 2.1.
- **`maxStreamBuffer` bounds a stream that is read slowly, whatever the size
  of its chunks.** The mark of a stream that has a reader counted chunks —
  32 of them — and the size of a chunk is its sender's. On the built-in
  engine four slow readers held 1024 MiB on a connection whose cap was the
  default 64 MiB, in 32 chunks of 8 MiB each, before the socket was paused
  once; on a carrier that cannot pause, eight held 2048 MiB and nothing was
  refused. The mark is bytes as well now — two megabytes, what 32 chunks of
  `writeAll()` are: past it a chunk waits and the socket is paused, and
  where nothing can be paused (uWebSockets.js, what `attach` binds, a
  client) the connection's streams are summed against the cap and the
  stream fails with `413`. Such a connection holds its cap and what is
  under the mark of each stream being read. Since 2.1.
- **An upload into slow storage arrives whole on uWebSockets.js, over
  WebRTC and over a broker session — and a slow reader of a download in a
  browser.** None of those carriers can be paused from the receiving side,
  so a reader slower than its sender ended in `413` (`Stream … is too far
  ahead of its reader`) at `maxStreamBuffer`: a handler writing each chunk to
  object storage failed where it should have waited. The receiver says how
  far the sender may go instead (see Added), and a sender that waits on
  `write()`'s answer — `writeAll()`, `upload()`, `pipe()` — keeps to it:
  256 MiB into a sink that stalls is stored whole over uWebSockets.js, with a
  megabyte in the client's socket. The `413` stays for a sender that asked
  for no limit, or wrote past it.
- **An upload from a page behind a worker no longer sits in the worker.** A
  `MessagePort` takes whatever it is posted and has no `bufferedAmount`, and
  `WrpcClientProxy` looked at no answer of the socket it forwards to: a
  page's upload went into the port, and from there into the worker's socket,
  whole — and a `writeAll()` over one buffer, which never yields, could not
  even be told to wait. The page's port paces itself by the worker now: a
  megabyte posted, a `ping` carrying `pace`, and the `pong` that says `pace`
  back is the stream's `'drain'`. The worker answers once what the page
  posted before the ping has gone up, and holds the answer while its own
  socket is full. No timer is involved, so a hidden tab is paced like one in
  front. An older worker answers at once, with a pong like any other, and an
  older page asks nothing.
- **A stream's limit crosses a worker.** `WrpcClientProxy` carries the
  server's limit on an upload to the page that announced it, and says
  upstream the least of what the pages reading a server stream said —
  repeats included. The page whose limit holds the stream is let go of once
  it has said nothing for half a minute, by the worker's own clock: a tab
  that froze is silent, and so is the page held behind it, which has
  nothing to read — with nobody speaking, nothing asked how old that limit
  was, and the stream stood until its server stopped it for every page. And
  a page's word that its own copy is over — it failed there, or its reader
  let go — stays that page's while another page reads the stream: sent up
  as it was, it ended the stream for the reader beside it.
  Its first `pong` to a port says `pace`, which is what lets a page ask for a
  limit at all: behind a worker of an older release a page asks for none.
- **`WrpcClientProxy` has lines of its own**, to the `logger` it already
  took for its connection (`logger: false` silences them, its listener
  warning too): `proxy.choked` when the socket it writes to is full and the
  pages are held, `proxy.limit.aged` when a page that held a stream is let go
  of — both at debug. What happens between the pages and the socket was seen
  by no page and by no server.
- **An upload a worker could not forward rejects.** A page's upload whose
  worker had no connection — never made, or lost meanwhile — was dropped
  packet by packet, and `upload()` resolved with nothing sent. The writer is
  answered `503` on the stream's id now, where it listens (`cancel` on its
  announcement, which every page from 2.1 sets): `writable.error` says why,
  `writeAll()` resolves `false`, `upload()` rejects.
- **A WebSocket that reports no `bufferedAmount`** is taken for one that
  holds nothing, instead of refusing every write.
- **A large upload over a WebSocket no longer sits in the socket's buffer
  whole.** A WebSocket takes whatever it is sent, and the client's `ws`
  transport answered nothing — which a stream's `write()`, `writeAll()` and a
  Blob uploader all read as "accepted", so nothing ever waited: 63.5 MiB of a
  64 MiB upload was in `bufferedAmount` at once, in a browser and in Node
  alike, beside the file itself. The transport answers `false` above
  `ws.highWaterMark` now and `'drain'` follows at `ws.lowWaterMark`: the same
  upload holds 1 MiB. A WebSocket has no event for it, so while a write is
  owed its `'drain'` one timer asks the socket — a millisecond after the
  refusal, then twice as late each time up to 64 ms — and on each message
  that arrives. A hidden tab's timers are throttled to one a second, then one
  a minute: the mark doubles each time the socket ran dry behind a late tick,
  up to `ws.maxHighWaterMark`, and is back at `ws.highWaterMark` on the next
  connection. On an encrypted connection the bytes still being sealed count
  too — in a browser sealing is asynchronous, and none of them had reached
  the socket by the time `writeAll()` was done writing.
- **`readable.pipe()` into a sink that answers `false` stores every byte.**
  `pipe()` waited for a sink's `'drain'` and `'close'` through a
  `waitEvent()` method that neither a node `Writable` nor a `WrpcWritable`
  has. The documented `readable.pipe(fs.createWriteStream(path))` therefore
  ended at the first write a slow disk pushed back on — a `TypeError` on the
  readable's `'error'`, one buffer of the upload stored and the rest
  dropped. It waits with `once()` now, which both have; a sink that closes
  while its `'drain'` is waited for ends the wait, and a `WrpcWritable` used
  as the sink — a relay — is done at its `end()`.
- **Many uploads held back at once print no listener warning.** Every
  `WrpcWritable` its transport answered `false` to parked its own
  `once('drain')` on it, and a `WrpcClient` is an emitter of ten: the
  eleventh stream held back on a WebTransport or WebRTC client printed
  `MaxListenersExceededWarning`, and a listener outlived a stream that
  closed while it waited. One listener on the transport serves every stream
  it holds back now, as one has served `'close'` since 2.1, and it is there
  only while a stream waits. A stream is owed one `'drain'` for however many
  writes were refused.
- **A stream that could not be announced leaves nothing behind.**
  `createStream()` on a client between two connections throws — and the
  writable had already put itself in the client's registry and on its
  `'close'`, where it stayed for as long as the client lived.
- **WebTransport checks its marks.** `wt.highWaterMark` and
  `wt.lowWaterMark` — and the server's, at `attachSession()` and
  `acceptSessions()` — go through the check the WebSocket and the WebRTC
  marks already did: a value that is no positive integer, or a low mark above
  the high one, is a `ConfigError`, where `'1mb'` used to compare false with
  everything and `write()` never answered `false`; and a low default follows
  a high mark set below it.

### Documentation

- **What the mark of a ws client buys.** `ws.highWaterMark` is one trade —
  megabytes a second against milliseconds in front of a call made while an
  upload runs — and the performance guide has the table (`bench/ws-marks.js`:
  414 MiB/s and 3.2 ms at the default megabyte, 542 and 6.5 at four, 599 and
  137 with no mark an upload reaches). Asking the socket sooner than its
  timer was measured too, in Node and in Chrome, and is the same trade: it
  did not land.
- **[Across transports](./docs/guide/performance.md#across-transports) is
  measured again**, one run each of `bench/transports.js` and
  `pnpm bench:browser transports` (Chrome 158) on the tree with the pacing
  in it: a small call under upload load over a WebSocket is 2.3 ms from
  Chrome and 3.0 ms from Node, where the page said 46 and 15 — which was the
  page's case for WebTransport's streams, and is no longer the WebSocket's
  weakness on a network that loses nothing. The passages that quoted the old
  figures (the WebTransport and WebRTC guides, "Why wRPC") say the new ones.
- **The size tables** in the README and the browser guide are the figures
  of this release: the main browser entry is 34.8 KB min+gzip under a 35 KB
  budget, SSE 36.2 under 37, WebRTC 66.1 under 67.

### Tooling

- **The published 3.0.0 is run against the tree** (`tests/interop/v3.test.js`,
  devDependency alias `wrpc-v3`): a client and a server each way — a stream
  up and down with no limit said, and a sender told that its reader let go,
  which 2.0.1 does not listen for — and the one place two releases meet
  inside a deployment: a page of this tree behind a worker of 3.0.0, with
  its pacing ping and its heartbeat answered by pongs that look alike, and a
  page of 3.0.0 behind a worker of this tree.
- **The files of `src/` itself have a coverage floor**:
  `pnpm test:coverage:floors` holds `src/*.js` — `streams.js`,
  `transport.js`, the server shell — at 96 / 87 / 92 (lines, branches,
  functions), where only the directories under it had one.

## [3.0.0] - 2026-11-29

### Changed (breaking)

- **An error's `name` is its class's.** A refused option or argument read
  `TypeError: …`; it reads `ConfigError: …` or `ArgumentError: …` now. The
  class still extends `TypeError`, so `instanceof TypeError` holds, but code
  that matched `error.name === 'TypeError'` no longer matches.
  The refusals that were a bare `Error` are one of the two as well, with
  their message unchanged: a client's `transport` option (an empty list,
  `'event'` in one, an unknown name), `WrpcClientProxy` outside a worker,
  the `event` transport without a worker, a WebRTC transport with neither
  link nor channel, a mesh without a router, a uWebSockets.js engine
  attached twice, the `wt` transport where no WebTransport is, an `attach`
  under `encryption.required` of a transport not declared encrypted
  (`ConfigError`); a second responder of one name, an
  unknown stream id (client and server `getStream`), an uploader run twice, a peer dialling itself, a
  binary stream on SSE, a stream id past 255 bytes, a `wrpc/query` path
  that names no loaded procedure of the right kind, and an `Emitter`'s
  duplicate listener or missing event name (`ArgumentError`) — each read
  `Error: …` and had no code.
- **Every error class takes `(message, options)`, as `Error` does**, the
  form alexiskills 1.2 asks of every Alexis library: `options` holds
  `cause` — set only when given — and the class's own fields. The
  constructors that took something else take it from `options` now:
  `new WrpcError({ message, code, details })` is
  `new WrpcError(message, { code, details })`;
  `new FramingError(message, code)`, `new DeflateError(message, code)` and
  `new AssertionError(message, code)` are `(message, { code })`, and so is
  `new ParseError(code, message)` with its arguments the other way round;
  `new OpenError()` is `(message?, { reason })`;
  `new EncryptionRefusedError(status)` is `(message, { statusCode })`.
  `ConfigError`, `ArgumentError` and `CliError` already took that form.
- **`EncryptionRefusedError` reads `statusCode`**, the name every wRPC
  error gives an HTTP status; its 2.x `status` is gone.
- **The `AssertionRefusal` type is `AssertionErrorCode`**, the union a
  WebRTC assertion refusal's `code` is typed with (`./webrtc`); the 2.x
  name is gone.
- **Every string code is an `ALX_ERR_` one.** The codes 2.x gave the
  errors of a peer's bytes are renamed: `FramingError`'s `empty`,
  `reserved`, `kind`, `too-large`, `fragments`, `utf8`, `message-size`
  and `inflate` are `ALX_ERR_FRAMING_EMPTY` … `ALX_ERR_FRAMING_INFLATE`;
  `DeflateError`'s `truncated`, `huffman`, `stored`, `distance`, `block`
  and `too-large` are `ALX_ERR_DEFLATE_*` the same way; `AssertionError`'s
  ten are `ALX_ERR_ASSERTION_*` (`signature` is
  `ALX_ERR_ASSERTION_SIGNATURE`); `PARSE_ERR_CODES` keeps its keys and
  answers `ALX_ERR_PARSE_MESSAGE_TOO_BIG`, `ALX_ERR_PARSE_PROTOCOL`
  (`PROTOCOL_ERROR-COMMON`), `ALX_ERR_PARSE_RSV`,
  `ALX_ERR_PARSE_CONTROL_TOO_LONG` and `ALX_ERR_PARSE_INVALID_PAYLOAD`;
  `OpenError`'s `open` is `ALX_ERR_OPEN`, `EncryptionRefusedError`'s
  `ENCRYPTION_REFUSED` is `ALX_ERR_ENCRYPTION_REFUSED`, and a WebTransport
  session or a WebRTC channel past `maxBackpressure` ends with
  `ALX_ERR_BACKPRESSURE` where it said `backpressure`. No code crosses the
  wire, and the `wrpc.rtc.outcome` labels of `wrpc.rtc.assertions` are the
  ones they were.
- **A `WrpcError` is named `WrpcError`**, and it is what wRPC throws for a
  wire status on the server too — the router's refusals (400, 408, 500,
  503), a broker's (`Broker is closed`, a trimmed history), an ask that
  timed out or failed, a stream that failed or was terminated, the fastify
  adapter's 403, the mirror's 400s, the signaling unit's refusals. Each read
  `Error: …` with `name === 'Error'`; they read `WrpcError: …` now, and
  are `instanceof WrpcError`. A carrier's own faults — a WebTransport
  session or a WebRTC channel past `maxBackpressure`, a data channel's
  `send()` that threw — are a `TransportError` in place of an `Error`,
  with `ALX_ERR_CHANNEL_SEND` and `ALX_ERR_CHANNEL_DESYNC` where they said
  `send` and `desync`.
- **What is gone, what a peer broke and what a carrier gave up on have a
  class and a code.** They threw a bare `Error`, told apart by the message
  alone; they read `ClosedError: …`, `ProtocolError: …`,
  `TransportError: …`, `EncryptionError: …`, `ParseError: …` or
  `WrpcError: …` now, with their message unchanged: `ALX_ERR_CLOSED` for a
  transport not connected, a connection closed or terminated under a call,
  a link, peer, signaler, channel or broker consumer closed;
  `ALX_ERR_ABORTED` for a cancel, an unsubscribe, a re-subscribe, a
  replaced signaler, a re-dialled link (the reason a handler's `ctx.signal`
  carries); `ALX_ERR_PROTOCOL` for a server packet the client cannot place,
  a page's message to the worker proxy, an unknown cluster op, a broker
  session frame out of order; `ALX_ERR_TIMEOUT`, `ALX_ERR_QUEUE_FULL`,
  `ALX_ERR_CHANNEL_ERROR` and `ALX_ERR_MESSAGE_TOO_BIG` on a
  `TransportError`; `ALX_ERR_ENCRYPTION_HANDSHAKE`, `_KEY`, `_FRAME` and
  `_STATE` on an `EncryptionError`; the ws engine's UTF-8, continuation and
  size refusals are a `ParseError` with its `ALX_ERR_PARSE_*` code; the SSE
  client's refused stream and POST are a `WrpcError` with the HTTP status.
  Five keep the code of the Node.js error they stand in for, two of them
  new: `ERR_HTTP_HEADERS_SENT` for a header or status set after the
  response, `ERR_UNHANDLED_ERROR` for an `'error'` nobody listens to.
- **A `verifyClient` gate admits with `true` and nothing else**, on the node
  engine and on uWebSockets.js. A promise is truthy, so an `async` gate
  admitted every peer whatever it resolved to; it is refused (`403`) and
  said once as `ws.gate.async`. A gate that answered a truthy non-boolean
  — a token string, `1` — is refused as well, as its `=> boolean` type
  always said.

### Upgrading from 2.2

- Code that matched `error.name === 'TypeError'` on a refusal of wRPC checks
  `error instanceof TypeError`, or the code — `error.code === 'ALX_ERR_CONFIG'`
  for an option or a definition, `'ALX_ERR_ARGUMENT'` for an argument of a
  call.
- Code that constructs a wRPC error passes the message first and the rest
  in `options`: `new WrpcError('Not found', { code: 404 })`,
  `new FramingError(message, { code: 'ALX_ERR_FRAMING_UTF8' })`.
- Code that matched a 2.x string code matches its `ALX_ERR_` name — the
  table of the errors reference lists every one: `error.code === 'utf8'`
  is `error.code === 'ALX_ERR_FRAMING_UTF8'`, `'ENCRYPTION_REFUSED'` is
  `'ALX_ERR_ENCRYPTION_REFUSED'`, `'backpressure'` is
  `'ALX_ERR_BACKPRESSURE'`.
- Code that matched `error.name === 'Error'` on a call's rejection or a
  server-side refusal checks `error instanceof WrpcError`, or the numeric
  `code`, which is unchanged.
- Code that read `EncryptionRefusedError#status` reads `statusCode`, the
  same number; a type that named `AssertionRefusal` names
  `AssertionErrorCode`.
- Code that matched an operational error by its message matches its code:
  `/Not connected/` is `error.code === 'ALX_ERR_CLOSED'`,
  `/Cancelled by the caller/` on `ctx.signal.reason` is
  `'ALX_ERR_ABORTED'`. Every one is still `instanceof Error`.
- A `verifyClient` that awaits something (a session store, a lookup) moves
  that work into `onConnect` or the HTTP layer in front, and answers
  `true` synchronously; one that answered a truthy value answers
  `Boolean(value)`.

### Added

- **`ConfigError` and `ArgumentError`, with `ALX_ERR_` codes.** The 501
  refusals of an option, a definition or an argument that threw a bare
  `TypeError` throw wRPC's own classes now, as every Alexis library does:
  `ConfigError` (`code: 'ALX_ERR_CONFIG'`) for an option, a router, a
  procedure, a binding table or an injected host, at construction or
  definition; `ArgumentError` (`'ALX_ERR_ARGUMENT'`) for an argument of a
  call made while running — `createStream`, `setHeader`, `sendTo`,
  `respond`, the arguments a peer gives a signaling procedure. Both extend
  `TypeError`, so `instanceof TypeError` holds, and both are exported from
  `@alexify/wrpc` (and its browser entry). The `ErrorCode` union and the
  table in the errors reference list every code; a test holds the source,
  the types and the table equal.
- **`FramingErrorCode`, `DeflateErrorCode` and `ParseErrorCode`** unions
  type the `code` of the errors a peer's bytes raise, and
  `AssertionErrorCode` an assertion refusal's.
- **`WrpcError` for a handler to throw**: `throw new WrpcError('No such
  document', { code: 404 })` answers the peer 404, with `details`, `expose`
  and `cause` in `options` and 500 when no `code` is given — the class the
  client rejects with, from `src/errors.js` on both ends. An error with a
  numeric `code` set by hand is answered as before. `WrpcErrorOptions`
  types the options.
- **`TransportError`**, exported from `@alexify/wrpc/wt` and
  `@alexify/wrpc/webrtc`: a carrier that gave up on its own side
  (`ALX_ERR_BACKPRESSURE`, `ALX_ERR_CHANNEL_SEND`, `ALX_ERR_CHANNEL_DESYNC`).
- **`EncryptionRefusedError.statusCode`**, the name alexiskills gives a
  numeric status.
- **`ClosedError`, `ProtocolError` and `TransportError` from
  `@alexify/wrpc`** (and its browser entry), **`EncryptionError` from
  `@alexify/wrpc/encryption`**, with their codes in `ErrorCode` and the
  errors reference. A guard keeps a new bare `Error` out of `src/`.
- **`Client.drain(signal)`** (server side) resolves when the signal aborts.
- **`new WrpcError(message, { statusCode })`**: the status again, under the
  name a host's error handler reads (fastify's), given to the constructor —
  the fastify adapter's 403 and the core's 426 set it so, where they wrote
  it on the error after making it.
- **`new Emitter({ warn })`**: where the `MaxListenersExceededWarning`
  goes — the console when it is not given, nowhere for `null`.

### Changed

- **One `FramingError`** for the WebTransport and the WebRTC framings
  (`src/errors.js`): an error of one is `instanceof` the class the other
  exports.
- **A wrapped error keeps its `cause`**: the router's `Invalid arguments`,
  `Invalid subscription value` and `Invalid procedure result` refusals
  carry the validator's error, a broker's `Invalid … payload` its
  validator's, a queue refusal the semaphore's, and the client's
  `HTTP request failed` and dead-connection 503s the error underneath. A
  cause stays in the log: the wire carries the message, the code and the
  details, as it did.
- **`CliError`** (the `wrpc` command's) carries `code: 'ALX_ERR_CLI'`.
- **The router's "failed to compile" errors carry their `cause`**, the
  error the injected compiler threw.
- **The listener warning goes through the logger.** An `RpcServer`,
  `Server`, `WrpcClient` or server-side `Client` given a `logger` writes
  the `MaxListenersExceededWarning` there, as the `emitter.listeners`
  event; without one it still goes to `console.warn`. A `PeerHost` and a
  `WrpcPeer`, whose `logger` is `false` unless given, stay silent.
- **Tables keyed by input have no prototype.** `STATUS_CODES` answers
  "Unknown error" for a code named `toString`, and `brokerFeed` refuses
  `decode: 'toString'` with a `ConfigError` instead of decoding with
  `Object.prototype.toString`.
- **`RpcServer.close()` resolves once its `close` listeners have settled**,
  so a shutdown ends with the broker bindings' consumers stopped, not merely
  asked to. A listener that throws is a `listener.close` line, never a
  `close()` that fails.
- **An `Emitter` emit with several listeners settles once all of them
  have**, a failure included: it rejected at the first one while the rest
  still ran. `listeners()` answers a copy.

### Fixed

- **`logger: false` silences the Emitter's listener warning**, which
  `globalThis.console.warn` printed whatever the owner's `logger` said.
- **A sparse array in an option works where a hole broke it.** A hole is
  skipped, as `every` and `map` skipped it in 2.2 — `retryOn`, a binding's
  `meta`, `cors.origins`, a mirror's `allowHeaders` and the encryption
  `ciphers` take a sparse list as they did — and now also where the hole
  failed further on: `declaredHeaders` and `compression.encodings` (a
  `TypeError` reading `undefined`), the encryption `patterns` (a
  `ConfigError` naming `undefined`), and assertion `keys` (accepted, then
  every verify failed on the first key load). A list of holes only is still
  refused.
- **A `cors.origins` function that answers with a promise allows no
  origin.** `Boolean(promise)` allowed every one, on the HTTP path and on
  the upgrade gate.
- **A procedure's timeout aborts its handler's `ctx.signal`.** The 408
  answered the caller while the handler ran on, and once the call left the
  connection's books no disconnect could stop it either.
- **A queued call leaves the queue at its deadline** with a 408, instead of
  waiting for a slot it could no longer use — and a call that got its slot
  as its deadline passed gives the slot back: it kept it for good, and at
  `concurrency` of them the procedure answered only 503s.
- **An `'error'` is thrown again once its last listener is removed.** The
  emptied event stayed registered, and every later `'error'` resolved
  unseen.
- **The ws client transport emits an `Error`** when it fails to open, with
  the socket's event as its `cause`, where it emitted the bare `Event`.
- **A broker consumer takes its abort listener off the caller's signal**
  when stopped another way (`queue.consume(…, { signal })` on every
  adapter): a signal that outlived its consumers kept every one of them.
- **Observers no longer fail what they watch**: a throwing listener of a
  client's `'error'`, of the server's `close`/`draining`, of a stream's
  `end`/`close`/`drain`, of a signaler's `reset`, and a failing broker
  pause/stop on draining, are a line (`listener.error`, `listener.draining`,
  `broker.stop`, `broker.rpc.stop`) or the stream's `'error'`, never an
  unhandled rejection.
- **`close()` during an `EADDRINUSE` retry cancels it**: the next attempt
  bound the server that had been shut down. `listen()` rejects instead.
- **The Redis queue's sweeps and the direct listener's lease renewals run
  one at a time**, where a 50 ms interval let a slow sweep overlap the
  next.
- **A closing ws connection's 200 ms destroy grace has an owner**:
  `terminate()` and the socket's `close` clear it.
- **`ctx.meta.declared` is `[]` on a client built without meta**, as the
  client guide says; it was `undefined` there, and `declared.includes(name)`
  threw.
- **What a peer can make the server remember is bounded**: a room channel
  keeps the sequence of 1,024 publishers at most (one per instance that
  ever published, so a long-lived room grew with every deploy), and a
  signaler 4,096 peer addresses (only a `leave` let one go); the oldest
  goes first. A procedure's queue lets a waiter go in O(1) — a timeout that
  fired for every queued waiter shifted the array once per waiter
  (`bench/semaphore.js`).
- **A Redis log read that resumes from an id fails when Redis does.** The
  first retained id was read with `XINFO`, whose every error stood for "no
  such key": a refused connection, a `NOAUTH` or a timeout read as an empty
  stream, and a resume past a trimmed history passed the gap check. It is
  read with `XRANGE … COUNT 1`, which answers an empty list for a missing
  key.
- **A closed HTTP or SSE client aborts its packet POSTs in flight**; a
  retried call's backoff ends when its signal aborts, and its timer holds
  the process while the call is awaited; a subscription parked on
  backpressure is woken by its unsubscribe.

### Documentation

- **The errors reference** has one table of every string code wRPC throws,
  with its class and when, says which three keep a Node.js code (`EADDRINUSE`,
  `ERR_STREAM_PREMATURE_CLOSE`, `ERR_BUFFER_TOO_LARGE`), and shows a handler
  throwing a `WrpcError`; the hooks, rate-limiting and security guides throw
  one too. The numeric `code` stays wRPC's wire status.
- **The logging guide** catalogues `emitter.listeners`.
- **CONTRIBUTING** releases with `pnpm publish`, behind `prepublishOnly`,
  and checks the packing list with `pnpm pack --dry-run`; the tarball
  smoke keeps npm in its temporary consumer.
- **The wire protocol's promise is revision 2's**, not the 2.x line's: 3.0
  changed the JavaScript API and not the wire, so the protocol, stability
  and guide pages say "a 2.0+ end" where they said "a 2.x end".

### Tooling

- **The skills are alexiskills 1.2.0** (`@alexify/metaskills`, a
  devDependency), linked into `.claude/skills` by the `prepare` script, in
  place of the six metarhia 1.0.5 copies the repository kept; what they
  said of wRPC alone is in `CLAUDE.md` ("Conventions", "Release process").
- **The lint is alexiskills' reference**: the `correctness` and
  `suspicious` categories as errors (four of their rules off, each with
  its reason in `CLAUDE.md`), `eqeqeq` with `null` included,
  `func-style: expression`, `max-depth` 4, `no-nested-ternary`,
  `no-console`, and in `src/` every array iteration method banned, the
  unicorn rules and `max-lines-per-function` 80 as a warning; a stale
  `oxlint-disable` is an error.
- **`src/` follows it**, with no change of behaviour beyond the lines
  above: loops in one pass instead of array iteration methods, no array
  destructuring, every `let` with a value, template literals for
  `String()`, `Object.keys` for `Object.entries`, instance methods for
  arrow fields. `new Array(n)` stays where a benchmark in `bench/`
  measured it; `for...of` and `for...in` stay where they were, as 1.1.2
  allows, and a hot path keeps the loop its benchmark picks. The browser entries grow by 134 to 424 B
  min+gzip; the webrtc entry's budget goes from 62 to 63 KB.
- **The error classes of alexiskills 1.2 cost 84 to 302 B** min+gzip in
  the browser entries, most of it the longer `ALX_ERR_` strings; the sse
  entry's budget goes from 32 to 33 KB and the webrtc entry's from 63 to
  64 KB.
- **The review against alexiskills 1.2 costs 210 to 400 B** min+gzip in
  the browser entries — the guarded observers, the abortable waits and the
  codes of the operational errors, whose classes live in `src/errors.js`:
  the main entry's budget goes from 31 to 32 KB, the auth entry's from 2 to
  3 KB and the encryption entry's from 12 to 13 KB, each with its
  measurement in `scripts/size.js`.
- **The tests are `describe` and `it('should …')`**, asserted with
  `node:assert/strict`. The contract suites register their cases in the
  caller's `describe`, and an integration suite run without its server
  lists every case as skipped instead of one parent test.
- **The Autobahn echo target runs without a heartbeat.** The engine pings
  every open connection from one sweep, and the fuzzing client answers
  inside a frame it sends in chops, so 6.4.3 failed (1002 in place of
  1007) whenever the sweep landed on it.
- **CI** runs the test job on the exact `engines` floor, Node 22.0.0,
  besides 22, 24 and 26, and a `ci-success` job fails when any other job
  failed, was cancelled or was skipped.
- **`test:ci` no longer forces the exit.** `--test-force-exit` exits a test
  file while its report is still in the pipe to the runner
  ([nodejs/node#64833](https://github.com/nodejs/node/issues/64833), open
  on 22, 24 and 26), so a run counted fewer tests and passed: 3297 of 3370
  on Node 22.0.0. A leak hangs to the job's timeout instead, and a guard
  keeps the flag out of every script.
- **The suites pass on every Node of the CI matrix.** The fastify suite
  runs fastify-uws over this package's uWebSockets.js build, as the swap
  suite does — fastify-uws' own copy has no binary for Node 26, which
  failed the file under `WRPC_INTEGRATION_STRICT` — and the zstd codec's
  options and decode run through the `zlib` seam, so Node 22.0.0, which has
  no zstd, meets the per-file coverage floor of `src/compression/`. The
  hosted engine harness listens on 127.0.0.1, where its peers dial: on
  macOS a `::` listener could share its port with another test process's.
- **`pnpm check:dts`** runs the repo's own TypeScript (7.x) over every
  hand-written `.d.ts` (`tsconfig.dts.json`, strict, node types), in CI's
  lint job and in `prepublishOnly`; `tsd` checks the tests with 5.9.
- **`package.json` says `"type": "commonjs"`**, and the lint and format
  targets include the root `index.js`.
- **CI** cancels a run a newer push to the same ref made moot, and lets
  every Node line of the test matrix finish when one fails.
- **The suites close what they open the moment they open it** (`t.after`
  right after a server listens: the ws frames, handshake and server suites,
  `Server`'s, the uws engines, the rooms binders), wait on events rather
  than sleeps before a positive assertion, share one `waitFor` and one
  `keepAlive`, require every builtin as `node:` (a guard holds it), and
  hand an adapter suite's `skip` to every case. Under
  `WRPC_INTEGRATION_STRICT` a uws, fastify or express that does not load
  fails the adapter suites instead of skipping them.
- **The benchmarks** report the median of five windows with its spread,
  keep each case's result, await only promises, warm every hand-written
  timer, and run each case of the four that `src/` cites in a process of
  its own (`bench/support/isolate.js`); `bench/semaphore.js` is new.
- **File names are kebab-case**, as alexiskills' Library profile asks:
  twelve under `src/` (`src/rpc/server-transport.js`,
  `src/client/ws-handshake.js` and its browser half, `src/webrtc/peer-link.js`,
  `src/websocket/frame-parser.js`, …) and 27 test helpers and suites. Every
  entry point and the `browser` map resolve as before; a deep `require` of a
  renamed file under `src/` — outside `exports` — moves with it.
- **Every module is laid out requires, constants, functions, classes,
  exports**, its `module.exports` in declaration order (a guard holds the
  latter); only moves, with each statement's comments, and a constant that
  reads a function or a class while the module loads stays after it.
- **A flaky assertion is exact**: the scaling encryption suite looked for
  `'4111'` in ciphertext and hex ids, where four digits turn up by chance;
  it looks for the whole card number.
- **`prepublishOnly`** chains every gate CI's always-on jobs run.
- **The CHANGELOG** has a link block for every version, and the 2.0
  "Migrating from 1.0" block is the section `Upgrading from 1.0`.

## [2.2.0] - 2026-11-18

### Added

- **A refused WebSocket upgrade and a heartbeat's kill are in the log.** An
  upgrade the engine did not accept — a path that is not the server's, a
  handshake no WebSocket client sends, the `verifyClient` gate — was
  answered and forgotten: no line, where the HTTP path writes `cors.refused`
  and `http.refused` for the same request, and "it just does not connect"
  had nothing to start from. Both engines now write `ws.refused` (`status`,
  the request `path`, and on the node engine the `reason`) — at **warn**
  for a `403`, the gate that under the shells is the origin allowlist, and
  at **debug** for the rest. A connection the node engine terminates for a
  missed protocol ping writes `ws.heartbeat` (debug, `peer`).
- **A graceful shutdown under fastify and express** (`drain`). The `Server`
  shell's `close({ drain })` lets the calls in flight finish before it
  closes anything; the fastify plugin and the express middleware closed at
  once, with no way to ask for more — a deploy under either cut every call
  that was running. `register(wrpcFastify, { drain: 10_000 })` and
  `createWrpc(...).close({ drain: 10_000 })` now run the same sequence as
  the shell (one function for all three): new calls answer `503`, calls in
  flight get up to `drain` ms, then every socket is told `1001` and the
  clients are evicted.
- **Broker consumers: a deadline for a delivery, and a `healthy` that sees
  a binding that stopped.** A consumer's handler that never settles holds
  one of the binding's `prefetch` slots for as long as the process lives —
  a procedure has no timeout unless it sets one — and `prefetch` of them
  left a binding that took nothing more from its queue while
  `consumers.healthy` answered `true`. `consume: { timeout }` is that
  binding's deadline for one delivery: past it the call is a `408`, which
  the retry table takes like any other, and the slot comes back. And a
  binding whose every slot has been taken for longer than `stallAfter`
  (60 s by default) no longer calls itself healthy.

### Changed

- **`TopicTails` refuses a `highWaterMark` or a `page` that is not a
  positive integer** (`TypeError` at construction). `NaN` and `Infinity`
  meant a reader that never lagged, with a queue of any length; `null`
  lagged it on every entry; a `page` of `0` stalled a catch-up until its
  `503`. A reader's queue is also a ring now (`src/deque.js`, the one the
  `MemoryBroker` already had, shared with the Redis and Kafka adapters): a
  hand-built `TopicTails` with a `highWaterMark` in the tens of thousands
  read a lagging subscriber back one `Array.shift()` at a time, each of
  them a copy of what was left.
- **The WebSocket engine: one connection no longer holds the event loop for
  as long as it has frames to read** (`turnBudget`, on by default for the
  connections a server creates). Node reads a socket up to 32 times in one
  iteration of the loop, 64 KiB each, and every frame in those two megabytes
  was dispatched before a timer fired or another connection had a turn. One
  peer writing 40,000 small calls in one go (2.4 MiB) made a timer 567 ms
  late with `perMessageDeflate` on — every answer over the threshold is
  deflated synchronously — and 100 frames of 16 KiB that inflate to 16 MiB
  each made it 229 ms late, whatever `async` said: its threshold is the
  compressed size. Once a connection has handed its listeners 512 messages,
  or 256 KiB of them (counted after inflation), in one turn, its frame loop
  stops and its socket is paused until the next turn; what it had read waits
  in the receive buffer, nothing is dropped and the order is the same. The
  same two bursts now make the timer 14 ms and 2 ms late and are served as
  fast as before (`bench/ws-fairness.js`); a call round trip costs what it
  did (`bench/bench.js`). `ws: { turnBudget: { messages, bytes } }` sets the
  marks and `turnBudget: false` restores the old dispatch. A bare
  `Connection` from `@alexify/wrpc/ws` keeps it off unless asked;
  `connection.isPaused` is true while a connection waits for its turn. The
  uWebSockets.js engine dispatches natively and has no such budget.
- **What a peer can do in a loop is one warning, then `debug`.** A call for a
  method that does not exist, a frame that is no packet, a framed message
  nobody negotiated and an event without a handler were each a `warn` for
  every packet; a call without the session it needs and a `408` produced by
  the caller's own `timeout` were an `error`, the second with a stack — so a
  peer wrote the server's log at the speed it could send. The first of a
  kind on a server is still a warning; for ten seconds after it the same
  kind is written at `debug` (`call.unknown`, `packet.malformed`,
  `packet.unknown`, `frame.refused`, the `rpc.warn` of a dropped event, the
  `rpc.error` of those `403` and `408`). A procedure that outran its own
  `timeout`, a session store that could not be asked and a handler that
  threw are this side's and stay at `error`. An alert built on one of these
  events fires on the first occurrence as before; one built on their rate
  needs the `debug` level.
- **The HSTS header of an HTTP answer covers the answering host, and is
  yours to set** (`http.hsts`). Every HTTP response carried
  `Strict-Transport-Security: max-age=31536000; includeSubdomains; preload`:
  a commitment to HTTPS for every subdomain of the domain the API happens to
  live on, and consent to a browser preload list that takes months to leave
  — said by a library on its adopter's behalf. The default is now
  `max-age=31536000`, for the host that answered. `http: { hsts: '…' }`
  sends the value you choose — the old one included, if a domain-wide
  preload is what you want — and `http: { hsts: false }` sends none (a proxy
  in front that already adds it). A deployment that relied on the old header
  for its preload submission has to set it explicitly.
- **A cookie that comes twice is read as its first value.** `Cookie: token=A;
  token=B` was read as `B` — and `B` is what a sibling subdomain puts there:
  a cookie set for the parent domain (`Domain=.example.com`) is sent beside
  the site's own, behind it, so a page on `evil.example.com` could have its
  own session token read in place of the visitor's (cookie tossing, a
  session fixation). The first value wins now, which is the site's own by
  the order RFC 6265 gives a browser. Nothing changes for a request that
  names each cookie once.
- **A REST path a static segment starts and no route finishes is matched by
  the parameter at that place.** The route tree committed to a segment's own
  name: with `GET /users/me/settings` and `GET /users/:id` declared,
  `GET /users/me` walked into `me`, found no route ending there and answered
  "no such path" — so the request fell through to the conventional
  `/:unit/:method` mode and ran the procedure `users/me` if the router had
  one, a different procedure from the one the path was declared for, or was
  a `404` for a path `:id` covers. The walk now goes back to the parameter,
  as find-my-way does (and so as the same routes behave under the fastify
  adapter); a static segment still wins wherever a route ends under it. The
  `405` for a path another verb declares is found the same way, where some
  of those were a `404`. `bench/http-call.js`: a declared route costs what
  it did.
- **`connectTimeout` covers the hooks a connection waits on, not only the
  handshake.** `headers()`, `meta()`, `authenticate` and `refresh` ran
  outside it. One that never settled — a token read from a store that
  hangs, a sign-in call with no deadline of its own — left `connect()`
  pending for good; on a **reconnect** it left the cycle with nothing to
  schedule the next attempt, which is what the timeout exists to prevent;
  and a `refresh` that hung parked every later refused call behind it. Each
  hook is now raced against `connectTimeout` (30 s by default) like the
  handshake between them: `headers()`/`meta()` reject the open with `408`
  and the backoff continues, `authenticate` takes the path of a hook that
  failed (`authenticate-failed`, the connection closed, the next attempt
  scheduled), `refresh` the path of a refresh that failed — the call gets
  the refusal it received. A hook that legitimately takes longer (it waits
  for a person) needs `connectTimeout` raised or turned off.
- **`callTimeout` and a call's `timeout` must be numbers a timer can hold.**
  `callTimeout: '300'` — what an environment variable gives — was added to
  `Date.now()` as a string: a deadline a quadrillion milliseconds away, so
  **no call ever timed out**, while a one-millisecond timer re-armed itself
  about eight hundred times a second, each with a `TimeoutOverflowWarning`.
  `Infinity` and anything from 2³¹ up did the same to the deadline
  arithmetic. Both options now take a number from 1 to 2³¹ − 1 and throw a
  `TypeError` for anything else; leaving `callTimeout` out, or passing
  `0`/`false`/`null`, still means the default.
- **In a browser, a compression format asked for alone and not available is
  refused**, as it is on Node. The two halves of the platform codec had
  drifted: `compression: { codec: 'zstd' }` (or `'brotli'`) on Node without
  that format is a `TypeError`; in a browser whose `CompressionStream` lacks
  it — most of them, today — the same option built a client that compressed
  nothing and said nothing. It is a `TypeError` there too now. A format the
  platform lacks is still skipped in a preference list
  (`codec: ['zstd', 'deflate-raw']`), which is what a configuration shared
  by Node and browsers wants, and `compression: true` on a platform with no
  `CompressionStream` at all still means off until a codec is injected.
- **Broker RPC: a refused frame is one warning per reason, then `debug`.**
  A frame the binding did not take — unsealed where sealing is required, one
  that does not open, a replay, a stale one — was a `broker.rpc.refused`
  warning each, on the service and on the client, carrying the frame's own
  `wrpc-kind` header as it came: 313 characters with a line break in it,
  from an inbox anybody on the broker can write to. The first refusal of a
  reason is still a warning; for ten seconds after it that reason is written
  at `debug`. The `kind` in the line, and the address in `broker.rpc.reply`,
  are bounded to 128 characters with their control characters replaced.
- **`encryption.authorize` admits a connection only by answering `true`.** It
  used to refuse only on `false`, so a hook that forgot its `return`, answered
  `null` for "not found" or resolved `undefined` let every client in — the
  opposite of what the client's own `verifyServer` does with the same answers.
  Anything but `true` now closes the connection (1008, `encryption.refused`
  with `reason: 'authorize'`). A hook that already returns a boolean is
  unaffected; one that relied on "no answer means yes" has to return `true`.
  The option's type is `boolean | Promise<boolean>`.
- **A page reads a stream chunk about a quarter faster.** The browser half of
  the chunk codec built a `TextDecoder` for every chunk it read (and a
  `TextEncoder` for every one it wrote); it keeps one of each. Reading a chunk
  back went from 4.1 M to 5.2 M ops/s (`bench/chunk-codec.js`); writing one
  costs the copy of its payload and is unchanged.
- **The broker adapters remember the token of a name.** A channel, topic,
  queue or address is encoded into the broker's alphabet on every message
  published or appended — a walk over the name's characters that costs 0.2 µs
  for `orders` and 1.7 µs for `wrpc:rooms:tenant-42:chat/general`. The four
  adapters keep the last 1,024 names (the memo starts over when it is full; a
  name past 256 characters is encoded every time): a Redis log append over an
  in-process server went from 446,000 to 1.6 M a second on the second name
  (`bench/broker-token.js`). `encodeToken` itself is unchanged.
- The main browser entry's budget is 31 KB (was 30) for what the client took
  on above — hooks held to `connectTimeout`, checked timeouts, a timed-out
  call cancelled on the server, the worker proxy routing a page's events and
  batches — measured 30,984 B; the sse entry's is 32 KB (was 31) with it and
  for the event parser that scans each chunk once (32,288 B); the webrtc
  entry's is 62 KB (was 61) for those and the dispatcher's share a peer host
  carries (63,308 B). The README and the docs say "under 31 KB" where they
  said 30.
- **Every subpath resolves straight to its entry under `src/`, its types
  beside it.** The package root held a one-line `require()` shim and a
  `.d.ts` for every subpath and browser half — 38 files and a `broker/`
  folder; it now holds the main entry (`index.js`, `index.d.ts`) and `bin/`,
  and `exports` points into `src/`: `./ws` at `src/websocket/ws.js` with
  `src/websocket/ws.d.ts` beside it, `./sse` in a browser at
  `src/sse/client.js`, `./broker/redis` at `src/broker/redis/index.js`.
  An import through `exports` resolves the same module as before — Node,
  webpack 5, Vite, esbuild, Rollup, Parcel and Bun all read it — and
  TypeScript under `moduleResolution: node10` (the default for
  `module: commonjs`), which never reads `exports`, finds a subpath's types
  through the new `typesVersions`; a test resolves every subpath under
  node10, node16 and bundler. What no longer resolves is a path to a root
  file (`@alexify/wrpc/ws.js`), which `exports` refused already, and a
  subpath through a resolver that ignores `exports` (webpack 4, browserify).

### Fixed

- **The WebSocket engine: frames waiting behind a deflate leave in constant
  time each.** Under `contextTakeover` (for what the server sends) and under
  `async`, every send issued while a compress is in flight waits behind it
  in a queue that `maxBackpressure` bounds in bytes only — and it was an
  array read with `shift()`. A burst of small messages to one connection — a
  log replayed to a client, the answers to a pipelined run of calls — paid
  for its own length: 8,000 messages of 40 bytes left at 27–38 µs each,
  64,000 at 52–62, and 256,000 at 141–150, 34 seconds of CPU where the
  first rate makes 7. The queue is a ring now (`src/deque.js`), created only
  on a connection that negotiated one of the two modes: every burst size
  sends at the same rate (`bench/ws-outbox.js`).
- **A request whose session token could not be read leaves no client
  behind.** An injected `sessions.transport` whose `read()` throws — on a
  header it cannot parse — answered the request `500` and left its
  server-side `Client` in `rpc.clients` for the life of the process: it was
  registered before the token was read, and nothing listened for its close
  yet. One per such request; they also counted into the cluster's presence
  snapshot. The client is now unregistered and destroyed before the error
  goes on to the caller.
- **`delete session.state.key` is saved.** Assigning to `session.state`
  reaches the session store; removing a key changed the object in memory and
  nothing else — the proxy had no trap for it — so the session's next
  connection, or the same one after a reconnect, had the key back from the
  store. A removal is written like an assignment now, coalesced with the
  rest of the turn.
- **A SUBSCRIBE that Redis refuses is no longer taken for a subscription.**
  `createRedisAdapter().subscribe()` logged the rejection of its `SUBSCRIBE`
  and answered an unsubscribe function at once, whatever Redis had said — so
  the retry `RoomsBackplane` and the cluster keep for exactly that never
  ran: an ACL without the channel, or a subscriber connection in the wrong
  state, left the instance deaf on every channel while `server.healthy`
  answered `true`. `subscribe()` now answers the `SUBSCRIBE`'s own promise —
  the unsubscribe function once Redis acknowledged it, a rejection when it
  did not, with the handler of the failed attempt removed so that a retry
  does not deliver twice. **Changed for a direct caller**: the answer is a
  promise where it was a function (the backplane contract always allowed
  both — `await` it). The retries themselves are jittered over their whole
  window now, in `RoomsBackplane` and in the cluster, so the instances of a
  fleet do not come back in step after an outage; and `RoomsBackplane.close()`
  disarms a retry it had armed, which used to fire after shutdown and
  subscribe on a backplane already closed.
- **Cluster presence: a room named `__proto__` is counted, and a rooms
  filter with the `g` flag answers the same twice.** A node's room table was
  built on a plain object for the wire, where assigning the key `__proto__`
  sets nothing: such a room had its members on the node that held them and
  a `count()` of 0 everywhere else. `cluster: { rooms: /^chat:/g }` — or
  `/y` — kept `lastIndex` between calls, so the same room answered `true`,
  `false`, `true` and every second presence delta of it was dropped.
- **`wrpcFastify` registers on a fastify that terminates TLS.** The plugin
  chose its WebSocket engine by `server instanceof http.Server`, and an
  `https.Server` is not one — it extends `tls.Server` — so
  `fastify({ https: { key, cert } })` failed at registration with `could not
  detect a WebSocket backend for this fastify instance`, as did
  `fastify({ http2: true })`. The server is recognized by what it does (it
  announces upgrades and listens), after the uWebSockets.js backend was
  ruled out. Over HTTP/2 the HTTP side works as on any host; WebSocket
  upgrades need `allowHTTP1`, HTTP/2 having none.
- **A procedure named like an emitter method no longer breaks its unit's
  events on the client.** A unit of `client.api` is one object — the
  server's procedures by name, on the emitter its events arrive on — and the
  client read `listenerCount` and `emit` off that object to deliver an
  event. With a procedure named `listenerCount` in the unit, the answer was
  a Promise, never greater than zero, and **every event of the unit became
  `unhandled-event`**; with one named `emit`, no listener heard anything and
  the client **called the server's `emit` procedure** with each event that
  arrived. `defineRouter` accepts both names, as it should. The client now
  uses the emitter's own methods, whatever the unit carries; the procedures
  stay callable as they were. A method named `__proto__` in an introspection
  (a hostile server, a mesh peer) is skipped instead of replacing the unit's
  prototype.
- **A call that times out on the client is cancelled on the server.** When
  `callTimeout` (or a call's own `timeout`) expired, the caller got its
  `408` and the server was told nothing: the handler ran on for a caller
  that had left, its `context.signal` never fired, and the answer — when it
  came — reached the client as a callback nobody waited for, an `'error'`
  event (`Callback <id> not found`) for every call that had timed out. The
  client now sends the `cancel` an aborted call sends, where the connection
  can carry one, and what still comes back for that id is expected. The ids
  it remembers that way are bounded (1,024), and an id in one of these error
  messages — it is the server's text — is bounded and stripped of control
  characters like a stream's name.
- **Behind a worker, a page's events and its batched calls reach the
  server.** `WrpcClientProxy` required an `id` of everything a page sent
  that was not a ping — and an event has none, by protocol, and a batch
  (the page's `batch: true`) is an array. Both were dropped at the proxy
  with nothing said to anybody: `client.sendEvent()` from a page behind a
  SharedWorker or a ServiceWorker never arrived, and every batched call
  waited out its `callTimeout` and failed `408`. An event is forwarded now;
  a batch goes up whole, each of its calls tracked to the page that sent
  it, and a batch the proxy cannot forward answers each call with the coded
  error at once. Where the answers to a batch come back in one frame (a
  request/response uplink) each goes to its own page, where the frame used
  to be broadcast to every page. A page on this release behind a worker
  still running an older one keeps the old behaviour: update the worker.
- **An `'error'` nobody listens for keeps what went wrong.** Emitting
  `'error'` on a client, a stream or a transport with no listener threw
  `Error('Unhandled error')` and dropped the error that was emitted — so a
  sink that failed under `readable.pipe()`, say, surfaced as an unhandled
  rejection whose message was those two words and nothing else. The error
  thrown is the same; what was emitted is its `cause`.
- **WebTransport: the streams a peer announces and never ends are
  remembered up to a cap.** The stream multiplexer kept a record for every
  binary stream announced on a session until that stream's end passed — and
  the end is the peer's to send. The receiver refusing the announcement
  under `maxStreams`, or sweeping the stream as idle, did not touch the
  record: 200,000 announcements nobody ended held 36 MiB for the life of the
  session, on either end. The multiplexer now remembers at most 4,096
  streams in that state (sixteen times the receiver's default `maxStreams`);
  an announcement past that is delivered as before, and a WebTransport
  stream of its own opened for it is treated as one nobody named.
- **WebRTC signaling: `limits.maxResolves` is one connection's ceiling, as
  documented.** The room lookups in flight were counted for the whole
  signaling unit: four by default, shared by everybody. One client that
  kept signalling into four rooms whose peers had left held all four, and
  every other client's signal to a peer held by another instance was
  answered `503 too many lookups in flight` for as long as it went on. The
  count is each connection's own now; the unit as a whole runs at most 256
  lookups at once.
- **WebRTC: a responder whose link failed no longer gives up within a
  fraction of a second.** The side that cannot dial knocks for the other to
  redial, and waits the connect timeout before it knocks again. That wait
  was taken from the peer's `connectTimeout` option with a fallback of
  **zero** — and a peer that sets none is every peer by default — so all
  the knocks of the redial budget (five) went out inside one backoff step
  and the link was abandoned about 400 ms after it failed, while the
  initiator's own dial had thirty seconds to succeed. The wait is the
  link's default connect timeout (30 s) unless the peer sets its own.
- **Broker RPC: a frame that could not be sealed does not cost the
  session.** Both ends of a session took a frame's sequence number, and its
  place in the backpressure count, before building it — and building it
  asks the key provider, which may be a network call. A provider that threw
  once left a hole in the numbering: the frame was never sent, the next one
  arrived with a gap in front of it and the peer ended the session for it;
  and `write()` answered `false` from then on, with nothing in flight. A
  frame is numbered, and counted, once it exists.
- **Redis broker: an instance with tens of thousands of live topics keeps
  its feeds.** The log tail read every topic with a live reader through one
  blocking `XREAD`, each topic two arguments of it, spread into the call —
  and past some sixty thousand topics the call itself threw a `RangeError`
  (the engine's limit on arguments), was logged as `broker.redis.tail` and
  tried again a second later, for good: every feed of the instance was dead.
  One loop now reads at most 8,192 topics, on a connection of its own, and
  a busier instance runs more loops. The stream a returned row belongs to
  is found through a map, where it was a scan of every key for every row.
- **Redis broker: a consumer still opening when `close()` runs leaves no
  connection behind.** `queue.consume()` checked that the broker was open,
  created its group — a round trip — and only then opened the connection
  its blocking read sits on; a `close()` that ran in between had already
  quit every connection the broker owned, so the new one stayed open, and a
  process holding it never exited. A broker connection is now refused once
  `close()` has run: the consumer rejects with the `503` of a closed broker,
  and a log read starting the same way (it reads the stream's tip first) is
  refused with it too.
- **`wrpc.cluster.messages` is labelled with a closed set of envelope types.**
  Its `wrpc.cluster.type` attribute was the `t` of whatever was published to
  the cluster channel, so on a backplane without `cluster.secret` each made-up
  type was a metric series of its own — 200 envelopes, 200 series. Anything
  outside the ten types the cluster speaks is counted under `<unknown>`. The
  telemetry guide now tables every metric and span attribute with its values
  (ten keys were written and documented nowhere), and a guard keeps the guide
  and the source the same list in both directions.
- **`wrpc types` no longer fails on an introspection with more units than a
  call takes arguments.** The interface's units were spread into one `push()`
  — a `RangeError` past about 120,000 of them — like the event lists fixed
  with it. Found by a new guard: every `.shift()` on a queue and every spread
  into a call's arguments in `src/` is now listed with its bound in
  `tests/package/consistency.test.js`, and a new one fails the suite.
- **The eleventh upload at once no longer prints
  `MaxListenersExceededWarning`.** Every `WrpcWritable` added a `'close'`
  listener of its own to its transport, so a dozen `createStream()` uploads in
  flight on one connection crossed Node's default of ten and the process
  printed a leak warning that was not one. A transport now carries one
  listener for all its writables, and drops it once none of them is waiting.

### Security

- **The WebSocket engine: frames behind an inflate that runs off the loop
  are held at the mark like the inflating ones.** With
  `perMessageDeflate: { async }` or `contextTakeover: 'client' | true`, a
  message that is still inflating keeps the ones behind it in a queue, to
  deliver them in order — and only a message that itself inflates was
  counted against that queue's marks. A peer that sent one compressed frame
  and plain ones behind it had every one of them queued: 300,000 frames of
  two bytes, 2.5 MiB in one segment, held 70 MiB with the socket never
  paused and were then taken from the head of an array, one `shift()` each —
  **the event loop stood for 44 seconds**, before any call was
  authenticated. A queued message now counts as its bytes and as one of the
  32, the frame loop stops at the mark and the rest waits in the segment
  queue under `maxBuffer`: the same segment is delivered in 55 ms with
  0.6 MiB held. A close that finds the queue held also takes up what the
  hold left unread, where the peer's own Close could wait for a `'data'`
  event that never came. Neither option is on by default.
- **A call or a subscription whose `meta` cannot be measured is answered,
  and gives its slot back.** A per-call `meta` nested 20,000 levels deep is
  a 40 KB packet that `JSON.parse` reads and `JSON.stringify` overflows the
  stack on — and the size check serialized it after the call had taken its
  slot of `maxCalls` and before anything that answers. Over HTTP **the
  request was never answered**; on a socket the id stayed in flight for the
  life of the connection, so `maxCalls` such packets left it answering `429`
  to every call after them, and the same for `maxSubscriptions`. Such a bag
  is now what one over `metaMaxBytes` has always been — dropped, the call
  runs unlabelled — and whatever else throws between taking a slot and the
  code that answers (the context, a tracer's attributes, the connection's
  own gate for a subscription) releases the slot and answers `500`, or ends
  the subscription with the error's code.
- **A call's `timeout` is a delay a timer can hold, or it is no deadline.**
  The packet field was taken as it parsed: `"timeout":1e400` is `Infinity`,
  and anything from 2³¹ up overflows a timer the same way — node arms it for
  one millisecond and prints a `TimeoutOverflowWarning` to stderr, so every
  such call wrote a warning and was answered `408` a millisecond later, as
  fast as a peer cared to send them. A value outside `0 < timeout < 2³¹` is
  now no caller deadline at all (the procedure's own still applies).
  `procedure({ timeout })` refuses the same range at definition with a
  `TypeError` — `Infinity`, `NaN`, a string, a negative number — where it
  used to give a procedure that never timed out, or timed out at once.
- **A peer's text cannot end or split a log line.** The helper every
  peer-supplied string passes on its way into a log line bounded it and did
  nothing else, and several lines did not pass through it at all. A call
  for the method `unit/x\n2026-11-16 ERROR admin logged in` was two lines of
  a console log, the second written by the caller; an event name of 5,000
  characters was logged whole. Control characters — line breaks, tabs, the
  Unicode line separators — now become spaces in every such string, and the
  lines that carried one raw go through the same helper: a subscription's
  refusal and its end, an event with no handler or no session, a duplicate
  call id, a subscription's failed `return()`.
- **A mistyped `cors` option no longer leaves the origin gate open in
  silence.** The allowlist is `cors.origins`, and a key nothing reads was
  just that: `cors: { origin: 'https://app.example' }` — the spelling of the
  `cors` package and of `@fastify/cors` — built a server with no allowlist,
  and a WebSocket upgrade from any origin was answered `101`, cookies and
  all. `cors.origin` is now a `TypeError` at construction that names
  `origins`; any other key the option does not know is a `cors.option`
  warning; `origins` that is not an origin, an array of them or a function
  is a `TypeError`. And **`origins` given as one string is compared whole**:
  it used to reach `String.prototype.includes`, a substring test, so
  `origins: 'https://app.example.com'` admitted `https://app.example.co`.
- **Fastify route mirroring: a caller cannot replace the headers the
  application sets, nor leave the route it called.** A mirrored procedure
  built its injected request from `{ ...mirror.headers(context),
  ...args.headers }` — the caller's spread last. Any procedure argument
  overrode the header the route trusts for identity (`mirror.headers`
  returning `x-user-id` from the session; the caller sending `headers: {
  'x-user-id': '1' }`), and any header at all — a forged `authorization`,
  `x-forwarded-for` — reached a request that arrives from inside the process,
  past whatever strips those at the edge. The application's headers now always
  win, and of a caller's only the names listed in the new
  `mirror.allowHeaders` pass (none by default; `cookie`, `host`,
  `x-forwarded-*` and the rest of the handshake's deny list never). And a path
  parameter of `..` — which the URL parser resolved, turning
  `/admin/users/:id` into `/admin/`, **another route** — is answered `400`, as
  are `.` and an empty value. **Changed** for a caller that passed
  `args.headers` to a mirrored procedure: list the names it may send.
- **The SSE client reads its event stream in linear time, and an event has
  a size.** The parser appended every chunk to one string, scanned that
  string again from its start for a line end, and cut the string — so a
  line that did not end cost the square of its length: 250 KiB in 1 KiB
  chunks took 0.1 s, 1 MiB 1.65 s, 2 MiB 6.4 s, all of it a page's main
  thread, and nothing bounded what was kept. A server, or a proxy in front
  of it that mangles the stream, could freeze the page with a few megabytes.
  A chunk is scanned once now and an open line is kept as the pieces it
  arrived in (2 MiB: 6 ms; 8 MiB: 15 ms). What one event may hold while it
  is put together — its `data:` lines and the line still open — is
  `maxMessage` characters (16 MiB by default, the client option the
  WebTransport and broker transports already read, and a constructor option
  of the exported `SseParser`); past it the stream is an error, its body is
  cancelled and the connection reconnects.
- **A client's `respond()` handler that throws does not send its internals
  to whoever asked.** The answer to a failed ask carried the error's message
  whatever its code — only `details` followed the server's rule — so a bug
  in a responder told the asking side `Cannot read properties of null
  (reading 'secretField')`; over a WebRTC mesh the asking side is another
  peer. The message now follows the rule the server applies to a handler: a
  4xx is written for the asker and travels, a 5xx is answered `Responder
  failed` unless the error says `expose = true`.
- **Brokers: the retry counter of a delivery cannot be set by whoever
  produced the message.** An adapter counts a delivery's attempts in the
  header `x-wrpc-attempt` (the brokers themselves do not), and the Redis,
  RabbitMQ and Kafka adapters read it back as whatever number was there —
  which on a first delivery is whatever the producer put there. With
  `x-wrpc-attempt: -1000000` the counter never reached the retry limit and
  the backoff was no time at all: **999,994 redeliveries of one message in
  1.5 seconds**, on every consumer of the queue. With `99` a message was
  dead-lettered on its first transient failure. The header is now read as a
  positive integer or not at all, in all four adapters, and `queue.produce`
  — of every adapter and of `MemoryBroker` — drops `x-wrpc-attempt`,
  `x-wrpc-redelivered` and `x-wrpc-dead-reason` from what a producer
  passes. A delivery always starts at attempt 1.
- **Broker RPC: a sealed session cannot be talked back into plaintext.** A
  client whose session opened sealed takes sealed frames only, whatever
  `acceptPlaintext` says — that option exists for the rollout, not for a
  session already under way. But the client honoured a `welcome` at any
  time, before that check: a **plaintext** one sent mid-session — by anyone
  who can write to the client's inbox, and the session id and the inbox are
  outer fields any reader of the broker sees — reset the rule, and the
  plaintext packets behind it were delivered to the application. Only the
  welcome that answers the session's own hello is honoured now; a later one
  is dropped, and a welcome with no inbox in it no longer leaves the
  handshake waiting forever. Affects clients running `encryption: { keys,
  acceptPlaintext: true }` on the `broker` transport.
- **Broker RPC: a sealed request is answered where its sender said, not
  where a re-sender says.** Sealing binds a frame to its address, kind,
  correlation id and sequence number — and not to the address the answer
  goes to, which is the carrier's own field, outside the seal. A sealed
  request captured from the broker and sent again with another reply address
  was answered **there**. A `request` and a `hello` now carry their reply
  address inside the seal as well (`wrpc-reply`), and the service refuses a
  frame that arrives with a different one (`broker.rpc.refused`, reason
  `reply`). Additive on the wire: a 2.1 client writes none and is answered
  where the carrier says, and a 2.1 service ignores the header. A carrier
  that rewrites reply addresses itself (a NATS service import) needs
  `attachBrokerRpc(..., { encryption: { reply: 'carrier' } })`. Re-running a
  replayed request on ANOTHER instance of the service is still what a shared
  `encryption.replay` memory is for.
- **Session encryption: what a peer sends while this end's handshake is still
  running is bounded.** A peer can be established before the other end is — a
  client while the server still awaits its key provider or `authorize` hook, a
  server while the client's `verifyServer` is asking — and its frames waited
  behind the hook in a chain nothing counted: 2,000 frames of 64 KiB held 40
  MiB on one connection until the handshake timeout. They are held up to 4,096
  frames or 4 MiB now; past that the server closes the connection (`1008`,
  `encryption.refused` with `reason: 'held'`) and the client fails its
  `open()`. What a connection says when it opens is far inside the bound.
- **`wrpc types` prints what the server said with its control characters
  escaped, and bounds the exchange.** A warning or a failure quotes text from
  the wire — a unit name, a type name, the message of a refusal — and it went
  to the terminal as it was: an escape sequence could retitle or clear the
  screen, and a line break could write a line the command never did (`wrpc
  types: wrote api.d.ts`). Control characters are printed as `\u001b`-style
  escapes now and one message is cut at 2,048 characters. The request has a
  deadline over headers and body — `--timeout <ms>`, 30 seconds by default,
  where a server that accepted and said nothing used to hold the command (and
  its CI job) for as long as the socket lived — and an answer past 64 MiB is
  refused. A unit that declares more events than a call takes arguments (about
  120,000) no longer fails with `RangeError: Maximum call stack size
  exceeded`.

## [2.1.0] - 2026-11-16

### Added

- **`streamIdleTimeout` — a stream nobody comes to read is not kept for the
  life of the connection.** An upload whose call is refused before its
  handler looks at the stream (a `403`, a validation error) is on its way
  all the same, and so is a stream a peer announced and left: each held its
  bytes and its slot until the connection closed. With `maxStreamBuffer` in
  place that became a connection that could not upload — three uploads of
  341 KiB refused that way under a 1 MiB cap, and the 4 KiB upload behind
  them was answered `413`, call first or upload first, until the client
  reconnected; eight empty streams nobody read took all eight of
  `maxStreams`. A stream that has had no reader and no byte for
  `streamIdleTimeout` (30 s by default, swept on a timer of that period, so
  between one and two of them) now **fails** with `408` (`Stream … was
  never read`): what it held is let go of, its sender is told to stop —
  unless it had arrived whole — and it is forgotten once its sender has
  ended it. A reader that comes late is thrown the `408`. One that is being
  read, however slowly, or still receiving bytes, is not idle. On
  `RpcServer`, `PeerHost` (in `limits`, and on `client.streamIdleTimeout`)
  and on the client, which sweeps the streams its server sends the same
  way: a download nobody asked for was kept whole for as long as the page
  was connected. `Infinity` turns it off. New on `WrpcReadable`: `idle()`;
  on the server-side `Client`: `watchStreams()`.
- **A receiver that lets go of a stream tells its sender.** After
  `readable.terminate()` — a handler refusing an upload, a page dropping a
  download — the sender sent the whole body all the same, to be dropped on
  arrival: nothing travelled from the receiving side of a stream. Now the
  receiver says so, once, and the sender's `WrpcWritable` closes as it
  does for a refused stream (below): `write()` answers `false`,
  `writeAll()` resolves `false`, `closed` is `true`, and `writable.error`
  carries code `499` (`Stream … is no longer read`). It works in both
  directions — a server's handler stops a client's upload, a client's
  reader stops a server's download, where `context.client.createStream()`
  now hears what a client's `createStream()` hears — and over every
  carrier of streams: WebSocket, a worker port (the proxy routes it like
  the stream it is about), WebRTC, a broker session, and WebTransport,
  where the sender answers by resetting the stream's own WebTransport
  stream.
  `readable.terminate(message, code)` does the same **with a reason** —
  the message and code the sender finds on `writable.error`: how a handler
  refuses an upload with something the uploader can show.
  - **On the wire** it is an additive field and no new packet: a stream's
    announcement carries `cancel: true` when its sender listens, and the
    receiver's word is the `callback` error on the stream's id that a
    server has always answered a refused stream with — now in both
    directions. It is sent only for a stream announced that way, and only
    while bytes of the stream are still to come.
  - **Against 1.0 and 2.0.1** nothing changes: such a sender never sets
    the field and is never told (it would report a callback nobody waited
    for), such a receiver ignores the field and never tells — the stream
    is sent whole and dropped on arrival, as before. That is why it is an
    opt-in per stream rather than something behind the protocol revision:
    revision 2 is also what 2.0.0 and 2.0.1 speak. `tests/interop/` runs
    both directions against the published 1.0 **and the published 2.0.1**
    (a second devDependency alias, `wrpc-v2`): the peer this field exists
    for was described here, and never run. One difference it found is in
    the protocol page now — a 2.0.1 or 1.0 server that refused a stream
    answers the `terminate` a newer sender then sends with `400`, one more
    error on the client for a stream that was refused anyway.
  - A `499` that crossed the end of its stream on the wire is dropped on
    both ends — not an error on the client, not a warning on the server.
  - New: `readable.onCancel` (the hook the feeder of a readable sets to
    reach its sender) and `client.cancelStream(packet)` on the server-side
    `Client`, typed and documented for a host with a dispatch of its own.
- **`wrpc.server.streams` — how every stream ended.** A `413`, a `429`
  and a `499` are said at debug in the log, because any peer can drive
  them, and were in no metric: the one stream instrument was
  `wrpc.server.stream.bytes`. The new counter records each stream as it
  ends, by `wrpc.stream.direction` (`receive`, `send`),
  `wrpc.stream.outcome` (`closed`, `terminated`, `failed`, `refused`,
  `cancelled`, `lost`) and `rpc.wrpc.status_code` where one went with it —
  so `receive failed 413` is a `maxStreamBuffer` too small for the uploads
  it meets, and `receive failed 408` uploads nobody read. A `WrpcReadable`
  announces `'close'` when it is over. `wrpc.server.stream.bytes` now
  counts what **arrived** for a stream: it was recorded after the push, so
  the chunk a cap refused was the one chunk it never saw (524,288 of
  589,824 bytes in one run).
- **`writable.writeAll(bytes, chunkSize?)`** — every byte of a buffer
  written into a `WrpcWritable` in pieces (64 KiB by default), each when
  the transport takes it: a write it did not accept is waited out on
  `'drain'`. The loop every application writing a `Buffer` hand-rolled —
  the client had `createBlobUploader` for a `Blob` only — or did not, and
  wrote the payload as one message that nothing paces and an engine's
  message limit refuses. It resolves to whether all of it went (`false`
  once the transport closed, or the stream was ended or terminated under
  it — where a hand-rolled loop waits for a `'drain'` that never comes),
  never rejects for a closed transport, and leaves `end()` to the caller,
  so several buffers make one stream. On both ends: a client's
  `createStream()` and a server's `context.client.createStream()`.
- **A stream of no bytes.** `context.client.createStream(name, 0)` threw
  `Stream size is not provided` on the server, while the client's
  `createStream` took a zero and the dispatcher accepted one. An empty
  file is a stream now, in both directions — announced, ended, and its
  reader's iteration over without a turn. The readable of an empty stream
  waits for its reader before it is forgotten: ended at once, as 2.0.1
  ended it, it was gone before the handler — or the caller of a download —
  could ask for it. A size that is not a non-negative integer is refused
  on both ends (`createStream`, and a `stream` packet announcing one
  answers `400`).
- `readable.error`, `readable.bytesReceived`, `readable.consuming`,
  `readable.fail(message, code?)` and `readable.end()` on `WrpcReadable`
  — what the fixes below stand on, typed and documented for whoever feeds
  a readable of their own.

### Changed

- **A stream that is cut short fails for its reader.** `writable.terminate()`
  and a lost connection were the quiet end: the reader's `for await` simply
  stopped, with `status` `'terminated'` and nothing thrown. A handler
  written the way the guide showed it — loop, write each chunk, return —
  stored the 300 KiB that had arrived of a 1 MiB upload and answered its
  caller as if it had the file; `pipe()` ended its sink. Both are failures
  now, like an `end` short of the announced size: the iteration **throws**
  — `499` (`Stream … was terminated by its sender`) for the sender's
  `terminate`, `503` (`Connection closed`) for a connection that closed —
  `toBlob()` rejects, and `pipe()` destroys its sink instead of ending it.
  On both ends: a handler reading an upload, a page reading a download. The
  reader's **own** `readable.terminate()` stays quiet — it knows that it
  stopped. A handler that tolerated a partial stream on purpose now has to
  catch the error; `readable.bytesRead` is what it got. Nothing changed on
  the wire. The guide's upload example returns `stream.bytesRead` instead of
  the announced `stream.size`.

### Fixed

- **A stream the server refuses reaches its writer.** A server answers a
  stream it refused or failed on the stream's id — `Too many open streams`
  (`429`), `Stream … exceeds its announced size` (`400`), `Too many bytes
  in streams nobody reads yet` (`413`) — and the client looked that id up
  among its calls: `Callback <id> not found` on the `'error'` event, the
  reason gone, and the writer still writing a body that was dropped on
  arrival. The client now keeps the streams it is sending by id for as long
  as they are open and hands the answer to the `WrpcWritable` it belongs
  to: `write()` answers `false`, `writeAll()` resolves `false`, `closed` is
  `true`, `'close'` is announced — what a lost connection does, so a loop
  that watches `closed` already stops — and the new `writable.error` holds
  the server's own error (a `WrpcError` with its code), where a lost
  connection leaves `null`. `createBlobUploader().upload()` rejects with
  it. The writable sends one `terminate` and nothing more, so the server
  forgets the stream at once instead of at an `end` that was a megabyte
  away. An answer that arrives after `end()` — a stream small enough to be
  written and ended in one turn is always answered late — has nobody to
  stop, and is raised on `'error'` as the server's own error rather than as
  a missing callback. `writable.cancel(error)` is the method behind it, for
  whoever routes answers to a writable of their own
  (`new WrpcWritable(id, name, size, transport, null, registry)`).
- **Behind a worker, a server stream nobody is left to read is stopped —
  and one tab's copy is that tab's alone.** `WrpcClientProxy` hands a
  server-opened stream to every tab (it cannot know which one asked), and
  kept doing so with nobody there: the tab that was reading closed, or
  every tab did, and the worker went on taking the whole download from the
  server and dropping it chunk by chunk. It tracks the tabs that hold each
  stream now. When the last of them leaves — or a stream is announced with
  no tab open — it tells the server what a tab's own reader would
  (`callback` `499` on the stream's id, to a sender that asked), once. A
  tab that connects after the announcement is sent none of the stream: its
  chunks and its end were errors there. A stream's end for an id no tab
  holds or waits for goes to nobody, where it went to every tab. And a tab
  that never read its copy drops it without a word to the server — swept
  after `streamIdleTimeout`, or at its `maxStreamBuffer` — so one tab's
  housekeeping does not end the download another tab is reading. The
  worker holds at most 256 server streams open, as a page does: every
  stream a server announced and did not end was an entry there and a
  message to every tab — two hundred thousand of them, 48 MiB — and past
  the cap an announcement is handed to nobody and answered `429`.
- **`createStream()` refuses a name or a size that is none — on both
  ends, where the mistake is made.** A server-side
  `context.client.createStream()` threw a plain `Error` (`Stream size is
  not provided`) two lines above a `TypeError`, and took a number for a
  name. A client's `createStream()` checked nothing: it announced whatever
  it was given and was closed a round trip later by the server's `400`
  (`Stream packet structure error`). Both throw the same `TypeError` now,
  from the one place both go through, before anything is announced:
  `createStream: name must be a non-empty string`, `createStream: size must
  be a non-negative integer of bytes`. **The class and the text of the
  server-side error changed**; `createBlobUploader()` names a `Blob` with
  no name (or an empty one) `blob`, as before.
- **`writeAll()` refuses what it cannot write.** It took whatever it was
  handed: an `ArrayBuffer` or a `DataView` has no `length`, so nothing was
  written and it answered `true`; a `chunkSize` of `0` or `-1` never
  advanced, and wrote empty chunks, synchronously, until the process ran
  out of memory. Both are a `TypeError` now — `data` must be a
  `Uint8Array` (a `Buffer` is one), `chunkSize` a positive integer.
- **`upload()` rejects with a refusal that arrives while its source is
  ending.** `createBlobUploader().upload()` looked at the stream after
  each write, and not after the wait for the source's own end — where the
  server's answer to the last chunk arrives. `end()` on a closed stream is
  a no-op, so the upload **resolved**: a handler that refused it with
  `terminate('Quota exceeded', 413)` was heard by nobody, not even the
  `'error'` event, and a connection that closed in that wait resolved the
  upload too. It rejects now, with the server's reason or the `503`.
- **A `terminate` frees its slot for the announcement right behind it.**
  The stream was forgotten only after its `terminate()` had been awaited,
  and two packets of one read are dispatched with no turn between them: at
  `maxStreams` a sender that gave one stream up to open another was
  answered `429` for a slot it had just freed. A sender that is told to
  stop does exactly that — it terminates and tries again.
- **A `terminate` for a stream the server does not hold is not answered.**
  It was answered `400` (`Stream … is not initialized`), so a sender
  backing out of an announcement the server had refused was told it had
  made a second mistake. An `end` for an unknown stream still is.
- **A reader that falls too far behind fails the stream, where chunks
  were dropped in silence.** A readable lets a slow reader fall a thousand
  chunks behind and then refuses the next one. It refused with a plain
  error for that chunk alone — a chunk it had already counted as received.
  The stream went on with a hole in it, its `end` found every announced
  byte "received" and passed, and the reader waited for the dropped chunks
  for as long as the connection lived. A carrier that cannot hold its peer
  back gets there in a second or two: on uWebSockets.js a 100 MiB upload
  into a sink that stalled once was read to 75.2 MiB and its call never
  answered, the client collecting 397 `Stream overflow occurred` errors;
  the same over a broker session (68.6 MiB) and a WebRTC channel. The
  stream **fails** now — `413`, `Stream … is too far ahead of its reader` —
  like any other: its reader's iteration throws, its sender is answered
  once on the stream's id and stops, and nothing is read with a hole in it.
  And a chunk waiting for room no longer prints
  `MaxListenersExceededWarning` to the console — it was a line per waiting
  chunk, a thousand of them for one slow reader.
- **An `end` short of the announced size no longer hangs the reader.**
  `close()` waited for `bytesRead === size`; a sender that ended after
  fewer bytes — or whose chunks overshot, so the two counts never met —
  left it pending and the consumer's `for await` waiting for a push that
  never came: the handler hung until the connection closed. The receiving
  half now holds its sender to the `size` it announced. A chunk past it,
  or an `end` short of it, **fails** the stream: `readable.error` says why
  (`code: 400`), the reader's iteration **throws** it, `toBlob()` rejects
  with it, and `pipe()` destroys its sink with it — announcing `'error'`
  on the readable only to someone listening, so a peer's broken
  announcement is never an unhandled `'error'`. A handler that lets the
  error through answers its caller `400` with the reason; on a server the
  sender is told too, once, with a `callback` error on the stream's id,
  and what it still sends into that stream is dropped. A stream that
  failed before anybody read it is kept for its reader, so
  `getStream(id)` answers it and reading it throws the reason, rather than
  `Stream … is not initialized`. On the client the failure is escalated as
  `stream.failed`. Nothing changed on the wire, and `tests/interop/` now
  streams both ways against the published 1.0.
- **`readable.status` is decided by the first end.** A `close()` after a
  `terminate()` — what `pipe()` did on its way out — renamed a terminated
  stream `'closed'`.
- **A `stream` packet with a status the protocol does not have** used to
  forget the stream without ending it: its reader waited where not even
  the connection's close could reach it. It answers `400` and changes
  nothing.
- **The client counts a chunk in the turn it arrived in.** Every chunk
  was held back by an awaited conversion, so the `end` behind it — two
  messages of one read are dispatched with no turn between them — was
  handled first. Harmless while `close()` waited for the bytes to be
  read; a readable that checks what it was sent would have called such a
  stream empty. A chunk that arrives as a `Blob` (a transport that did not
  ask for ArrayBuffers) is converted in arrival order, and its stream's
  `end` waits for it.
- **An `end` for a stream the server does not hold is named by its id.**
  The answer read `Stream <id>/undefined is not initialized`: an `end`
  carries no name.
- **`read()` on a stream that is over answers `null`** instead of waiting
  for a push that cannot come.
- **Docs: what `maxPayload` bounds.** The production and security guides
  called the built-in engine's `maxPayload` the "largest inbound message
  (16 MiB)". It caps the **inflated** size of a permessage-deflate
  message; a message sent uncompressed is bounded by `maxBuffer`
  (100 MiB), which is also what closes with `1009`. The tables say so now,
  with `maxBuffer` as the option to lower for a cap on every message; the
  engine is unchanged — enforcing the sentence would have refused
  uncompressed messages between 16 and 100 MiB that 2.0 accepts.
- **A `MemoryBroker` queue with a backlog is consumed in linear time.** A
  queue kept its ready messages in an array, took them with `shift()` and
  put back with `unshift()` what a consumer released or held when it
  stopped — and past a few thousand elements each of the two moves the rest
  of the array. A consumer that started late, or came back after a deploy,
  paid for the whole backlog on every message: 20,000 waiting messages were
  consumed at 8.5 µs each, 80,000 at 30 µs and 160,000 at 67 µs — 10.7
  seconds, and under a handler that settles at once all of it on
  microtasks, with no turn of the event loop in between — and 80,000 that
  were each released once took 6. The ready messages are a ring now, both
  of its ends O(1), that halves as it empties: 160,000 are consumed in 0.05
  seconds — 0.3 µs a message, no more than 2,000 cost — and the order is
  what it was: first in first out, a released message next, a retried one
  last (`bench/broker-backlog.js`). How long that queue gets is up to the
  application's own producers, never a peer, which is why this is not under
  Security with the two queues below.

### Security

- **A WebSocket frame sent a byte at a time no longer stalls the server.**
  The built-in engine keeps a connection's TCP segments in a list and
  dropped each consumed one with `shift()` — and how many segments a frame
  arrives in is the peer's choice. Past a few thousand elements every
  `shift()` copies the rest of the array, so one frame of N segments cost
  N² / 2 moves in a single synchronous call: a 300,000-byte frame written
  one byte per segment — twelve megabytes of packets, two seconds to send,
  **no authentication** — stalled the event loop for 12.8 seconds, and
  512,000 one-byte segments took 118. `SegmentQueue` reads its list through
  a head cursor now: 256,000 one-byte segments are consumed in 13 ms where
  they took 5.9 s, and the ordinary shapes are unchanged
  (`bench/segment-queue.js`). Found by reviewing with the project's skills
  — the same `Array.shift` on a queue a peer sizes as the stream queue
  below — and present since 1.0; uWebSockets.js was never affected.
- **Reading a long queue back no longer stalls the event loop.** A
  readable took its chunks with `queue.shift()`, and how long that queue
  gets is the sender's choice: a stream nobody reads yet keeps every chunk,
  and a megabyte sent a byte at a time is a million of them. Past a few
  thousand elements every `shift()` copies the rest of the array, so
  reading N queued chunks cost N² / 2 moves — on microtasks, with no turn
  of the event loop in between. A peer that sent a million one-byte chunks
  (9 MiB on the wire, 0.95 MiB as `maxStreamBuffer` counted it) into a
  stream and then called a handler that reads it stalled the whole server
  for 350 seconds; a server could do the same to a page. The queue is read
  through a head cursor now: 2 million chunks a second whether 32 or
  262,144 are queued, where 262,144 used to read back at 11,748 a second
  (`bench/stream-queue.js`). `readable.queue` is therefore a **snapshot** —
  an array built when it is read, what it always looked like to a reader of
  it — and no longer the stream's own array; `readable.queued` is the count.
- **A limit that is none is refused, where it used to lift the limit.**
  Every limit is one comparison, and a comparison with a string or with
  `NaN` is always false: `maxStreamBuffer: '64mb'` (or `maxStreams:
  'many'`, or `NaN` out of a mis-parsed environment variable) was accepted
  and lifted the cap in silence, while `null` and `-1` refused everything.
  `RpcServer` and `PeerHost` check `maxBatch`, `maxSubscriptions`,
  `maxCalls`, `maxStreams`, `maxStreamBuffer` and `streamIdleTimeout` when
  they are constructed, and the client its three stream limits: a
  non-negative integer or `Infinity`, else a `TypeError` that names the
  option.
- **A stream's name reaches a log bounded, and a broken stream is one
  warning per connection.** The name of a stream is its sender's text, and
  every message about a stream carries it: one frame with a 100 KB name and
  a line break in it was one error-level line of 101,027 characters, with
  a line of the peer's own writing inside. A message takes the first 64
  characters of a name now, with nothing that starts a line
  (`readable.label`); the id is clipped as everywhere else. And a peer that
  breaks the stream protocol — a chunk for a stream it never announced, an
  `end` short of the size it promised, a packet that is none — is answered
  `400` every time and can do it in a loop: two hundred of them, 20 KB of
  frames, were two hundred error-level lines with a stack each, next to a
  `413` and a `429` deliberately said at debug. The first one on a
  connection is a warning (`stream.violation`, with the id and the
  message); the rest are `rpc.error` at debug.
- **A client caps what its server may make it hold: `maxStreams` and
  `maxStreamBuffer` on the client.** A server bounded the streams a client
  could open on it and the bytes they held; a client took whatever it was
  sent. Two thousand downloads its server opened and nobody read were two
  thousand readables and 125 MiB in the page — and what sends a client its
  streams is not always a server it trusts: over WebRTC it is another
  peer. The client has the server's two limits now, with the same defaults
  (256 streams, 64 MiB). Past `maxStreams` an announcement is refused,
  answered `429` when the sender asked to hear. And since nothing in a
  browser can pause a WebSocket, `maxStreamBuffer` counts every byte the
  client's streams hold for readers that have not taken it, reader or not:
  the stream that goes past it fails with `413`, its reader thrown the
  error, its sender told to stop. A `terminate` for a stream the client
  does not hold is no longer an `'error'` — it is what a sender that was
  refused sends back.
- **On a carrier that cannot pause, a reader that is behind is held to
  `maxStreamBuffer`.** The cap counted the streams nobody reads; one that
  has a reader was left to its high-water mark — which holds the sender
  back only where the socket can be paused. uWebSockets.js has no pause,
  and neither has a WebRTC data channel or a broker session
  (`RpcServer.attach`): there a handler that read one chunk and stalled had
  everything the peer sent queued behind it — 50.7 MiB on uws, 116 MiB past
  a 64 MiB cap over `attach()`, bounded by nothing but a thousand chunks of
  whatever size the peer chose. What a stream's reader is behind by now
  counts against the cap on those carriers, and the stream that goes past
  it fails with `413` (`Stream … is too far ahead of its reader`), handler
  and sender both told. Where the carrier can pause — the built-in
  WebSocket engine, WebTransport — nothing changes: a stream being read is
  paced, not counted. New: `client.paced` on the server-side `Client` says
  which it is.
- **`maxStreamBuffer` counts what a chunk costs to hold, not its bytes
  alone — and a chunk of no bytes is not kept.** The cap summed payload
  bytes, and the size of a chunk is the peer's choice. Under a 1 MiB cap, a
  million one-byte chunks counted as 0.95 MiB and grew the server by
  204 MiB; a million and a half **empty** chunks counted as nothing at all,
  were never refused, and grew it by 305 MiB — each chunk is a view and a
  slot, about 200 bytes of them. A chunk now counts as its bytes plus 256,
  so the cap bounds memory: the same one-byte stream is answered `413`
  after some four thousand chunks. An upload in 64 KiB pieces pays 0.4 %
  for it. A chunk of no bytes is dropped on arrival by the readable, on
  both ends.
- **A readable that is over keeps nothing.** `WrpcReadable.push()` never
  looked at `streaming`: after `terminate()` (or `close()`) every chunk
  the peer still sent was queued until its `end` deleted the stream — a
  thousand 64 KiB pushes after a `terminate()` left a thousand chunks in
  the queue. A handler that refused an upload and let go of the stream
  still held the rest of it. Chunks for a stream that is no longer
  streaming are dropped on arrival, a chunk that was waiting for room when
  the stream ended included.
- **`maxStreamBuffer` caps what a connection's unread streams hold.** A
  readable applies its high-water mark only once it has a reader — it
  cannot hold the socket back for a handler that a later packet on that
  socket starts — so a stream nobody read yet kept every chunk, and
  `maxStreams` bounded them in count only: a peer that announced ten
  bytes and sent 65 MB into a stream no handler ever read had all of it
  held. The announced size now bounds a stream (above), but it is the
  peer's word, so the bytes one connection may have sent into streams
  nobody reads yet are capped as well: `maxStreamBuffer`, 64 MiB by
  default, on `RpcServer` and `PeerHost`, in `limits`, and on
  `client.maxStreamBuffer`. The stream whose chunk goes past it fails —
  its bytes let go of, its sender answered `413` (`stream.buffer`, at
  debug, like the `429` of `maxStreams`), its reader thrown the same —
  and the connection's other streams keep what they had. A stream being
  read is paced, not counted. **This can refuse what 2.0.1 buffered:** an
  upload sent whole ahead of the call that reads it now has to fit under
  the cap. Issue the call first, as the streams guide always showed, or
  raise the option (`Infinity` lifts it).
- The main browser entry's budget is 30 KB (was 28) for the client half
  of the above — the readable's checks, its cursor queue and the sweep of
  streams nobody reads are the same class on both ends — the sse entry's
  31 KB (was 30) with it, and the webrtc entry's 61 KB (was 59) for those
  and `writeAll`.

## [2.0.1] - 2026-10-08

### Fixed

- **Binary streams cross a worker proxy.** Behind `WrpcClientProxy` (the
  `event` transport: a Service Worker or SharedWorker holding the
  connection for every tab) both directions of a binary stream arrived
  empty: the `stream` packets were forwarded, the chunks between them were
  not. A tab's upload reached the server's handler as an announcement and
  an end with no bytes, and a server stream (`ctx.client.createStream()`)
  reached the tab the same way, the worker logging `Stream … is not
  initialized` for every chunk. A chunk carries only its stream id, so the
  proxy now routes it by the stream's announcement: an upload's chunks go
  up only from the tab that announced it, a server stream's go down to
  wherever its `stream` packet went. A tab that leaves mid-upload has its
  stream terminated upstream, where the server waited for the rest of the
  bytes forever. A lost upstream terminates the server streams the tabs were
  reading, so their readables end instead of hanging.

## [2.0.0] - 2026-10-04

### Added

**Protocol revision 2 (`wrpc.v2`), negotiated — a 1.0 peer is spoken to as 1.0 was**

- The framed messages of 2.0 — a packet whose bytes travel as bytes — are
  **revision 2** of the protocol, and a 2.x peer speaks both revisions. A
  frame is sent only where the peer said it reads one; everywhere else a
  packet holding bytes travels as the JSON 1.0 made of it. A 1.0 client and
  a 1.0 server therefore work against 2.x with nothing to set on either end
  — the SSE breakage that had no flag at all is gone too — except where the
  [migration notes](#migrating-from-10) say otherwise: several instances of
  both versions behind one HTTP address (a frame a 1.0 instance refuses
  costs a resend), a browser page's `headers`/`meta` against a 1.0 server
  (a `wrpc.v1` answer is ambiguous; `carrier: 'query'` is the sure way),
  and a backplane or cluster, which has no handshake. Each carrier says the
  revision where it can:
  - **WebSocket** — the subprotocol. A client offers `wrpc.v2, wrpc.v1`
    (newest first); every engine selects the newest revision offered. A 1.0
    server picks `wrpc.v1` from that offer, a 1.0 client offers it alone.
  - **HTTP** — a response's `wrpc-version` is the newest revision the server
    speaks (`2`; exposed to other origins), and a client sends a framed body
    only after an answer said so. A result holding bytes is a frame only
    for a request whose `Accept` names `application/octet-stream` — in
    packet mode, in a batch and in the conventional REST mode — so a 1.0
    client, `curl` and a page's own `fetch` read JSON. (`Accept` because it
    is CORS-safelisted: a `wrpc-version` request header needs a preflight a
    1.0 server, or an application's own `cors.headers`, refuses.)
  - **Worker port** — `v` on the port's first `ping`/`pong`. The worker
    proxy keeps a revision per page and translates: a frame from upstream
    reaches a stale 1.0 page as JSON, a page's frame leaves as JSON when the
    server upstream is 1.0. `attachPort(port, meta)` takes `meta.v`.
  - **SSE** carries no framed message: a channel speaks revision 1 to every
    client, 1.0 or 2.x — the stream's GET does not say which is asking —
    so a packet's bytes travel on it as the JSON 1.0 made of them, both
    ways, and `client.revision` is `1` on both ends. (It answered a result
    holding bytes with `501` and dropped such an event, which a 1.0 SSE
    client met with no flag to set.) WebRTC, WebTransport and the broker
    binding are carriers 1.0 never had: nothing to negotiate.
- `revision` (1 | 2), read-only, on `WrpcClient`, on the server-side
  `Client` and on `RpcServer` (the newest it speaks). No new option:
  `attachments: false` — or a packet codec — now means *this end speaks
  revision 1*. It offers or selects `wrpc.v1` and answers `wrpc-version: 1`,
  so two 2.x ends whose flags disagree settle on revision 1 instead of one
  answering the other's frame with an id-less `500`. The built-in shells
  (`Server`, the fastify plugin, the express middleware) narrow their engine
  themselves; an engine composed by hand takes `protocols: ['wrpc.v1']`, and
  `revision.mismatch` says when it did not.
- A room of both revisions costs one extra `JSON.stringify` per emit, not
  one per member: the fan-out shares one frame among the 2.x clients and one
  JSON text among the 1.0 ones.
- A browser client's declared `headers`/`meta` reach a 1.0 server again: a
  handshake that offered `wrpc.v2`, carried them as `wrpc.h.`/`wrpc.m.`
  tokens and was answered `wrpc.v1` is dialled **once more** with the
  connect-URL query 1.0 reads, which that transport keeps for its later
  reconnects (`handshake.requery`). `carrier: 'query'` up front saves the
  second handshake; `carrier: 'protocol'` forbids the query.
- The whole matrix runs against the **published 1.0**: `tests/interop/`
  takes `@alexify/wrpc@1.0.0` from npm under the test-only alias `wrpc-v1`
  and drives it as a client and as a server over ws, http, sse, a worker
  port and the worker proxy.
- [Protocol reference: Versioning](./docs/reference/protocol.md#versioning)
  has the rules, [Changes since 1.0](./docs/reference/protocol.md#changes-since-1-0)
  the table.
- The main browser entry's budget is 28 KB (was 27) and the sse entry's
  29 KB (was 28), for the client half of the negotiation: the offer and
  the redial, the `Accept` and `wrpc-version` of the HTTP transport, the
  worker port's `v` — measured 27,692 B and 28,735 B against 27,648 and
  28,672.

**Docs: the encryption guide**

- [Encryption](./docs/guide/encryption.md): whether you need it at all (a
  table of where TLS ends before the data does — and the row that says you
  do not), what it is built from and what is left to injection, keys and
  rotation, each layer with its cost, what it does NOT protect. Linked from
  the security, production, codec, compression, scaling and sessions pages;
  the security page no longer says "it does not encrypt" without saying
  where the opt-in is, and the codec page no longer offers a codec as the
  way to encrypt.

**End-to-end helpers: `createIdentity`, `createSealer`, `createOpener`**

- For a payload the SERVER should not read — a chat message it only relays.
  `createSealer({ recipientPublicKey }).seal(data)` answers bytes (`enc ‖
  ciphertext`, HPKE with a fresh context per message) that wrpc carries as
  they are: in a call, an event, a room broadcast and — since the previous
  change — across the backplane, to a room's members and to one client by
  `sendTo`. `createOpener({ keyPair }).open(sealed)`.
- With `senderKey` / `senderPublicKey` it is HPKE **auth mode**: the
  recipient learns which identity sealed the message, and one from anybody
  else does not open. `info` says what the messages are for (a room, a
  conversation), and one sealed for one purpose does not open for another.
- HPKE gained the auth and auth_psk modes for it (RFC 9180 vectors for all
  four modes now).
- Said plainly, in the types and the guide: this is not a messaging
  protocol — no forward secrecy for the recipient, no group key, no replay
  memory; an application that needs those runs Double Ratchet or MLS over
  the same bytes. And in a browser it protects against a server that READS,
  not one that serves the page a different script.

**Room events with bytes cross the backplane**

- An event whose data holds a `Uint8Array` used to reach only the members on
  the emitting instance: the backplane's envelopes are JSON, so the
  cross-instance half was refused and logged `backplane.bytes`. The envelope
  now rides as the binary attachments frame itself — base64 under a
  `wrpc-bin:` marker, or inside the sealed envelope (flag bit 1) under
  `rooms.encryption` — and members on every instance receive bytes. This is
  what a relayed end-to-end payload needs: opaque bytes, room-wide,
  cluster-wide.
- The core always injects the envelope now (it used to be `null` without
  `compression`); text envelopes pass through it untouched. A
  `RoomsBackplane` wired by hand without one still names the loss.

**Sealed broker messages: `encryption` on every broker binding**

- A broker KEEPS what it carries — a Kafka topic, a stream, a quorum queue
  hold every message for their retention. Until now that was every RPC
  packet, every published event, and the bearer token in a client's headers
  (`authorization` rode as a plaintext broker header on every `hello` and
  every stateless `request`). `encryption: { keys }` — the keyring option of
  `rooms.encryption`, rollout flags included — on `attachBrokerRpc`, the
  `broker` client transport, `createPublisher`, `brokerFeed` and
  `attachConsumers` seals them.
- **The headers move inside with the body.** What stays readable is what the
  binding routes by — `wrpc-kind`, `wrpc-seq`, the key id — and that is bound
  into the seal with the address and the correlation id, so it cannot be
  rewritten and a frame does not open in another conversation. RPC frames
  get a replay window; published events are bound to their topic and have
  none (a log is read again, a delivery redelivered).
- Compression composes: compress, then seal, the codec id inside.
- A message that does not open is dropped (`broker.rpc.refused`), skipped by
  a feed (`feed.refused`) or dead-lettered with 400 by a consumer
  (`broker.refused`) — logged with its reason, never answered.
- A dead letter is forwarded as it arrived — sealed, key id and all — so a
  dead-letter queue is as unreadable as the work queue. `onDeadLetter`
  receives `opened` (the body and headers as the binding opened them);
  a binding on the dead-letter queue names the queue its messages were
  sealed for with `sealedFor`, since the seal binds a message to its queue;
  and `openSealedMessage(encryption, { topic, headers, body })` opens one
  by hand for a script.
- A sealed binding is what `encryption.required` on the server accepts from
  a broker; an unsealed `hello` is answered `bye: encryption required`.
- Published bodies ride as base64 text: a log or a queue is only promised to
  keep a string as it was (a Redis stream field is one). The partition `key`
  stays the broker's to read.

**Sealed Server-Sent Events**

- The `sse` client transport carries `options.encryption` through the same
  per-request binding as `http`: the stream request and every channel POST
  are sealed requests, so the channel id and `Last-Event-ID` travel inside —
  the channel id is no longer something an observer can lift.
- The stream comes back as `text/event-stream; wrpc-sealed=1`: one opaque
  `data:` event per chunk of the real stream, the `ready` frame that hands
  out the channel id and the heartbeat included. Each stream has its own key,
  exported from the request that opened it and salted with a nonce the
  server draws per stream (the `n` parameter of the `Content-Type`), and
  counts its frames from zero — so a re-attach with `Last-Event-ID` replays
  under a NEW key, nothing of the first stream repeats on the wire, and the
  same open request replayed onto another instance gets a different key
  too. A dropped, reordered or altered frame errors the stream; the client
  re-attaches as it does after any drop.
- It is sealed at the writer, not in the channel: the replay ring, retention
  and `resume()` are untouched. The type stays `text/event-stream` for the
  intermediaries; no HTTP content coding is applied to a sealed stream or a
  sealed answer (the outer `Accept-Encoding` no longer reaches the inner
  request).
- With this, `encryption.required` holds on every client↔server transport:
  ws, WebTransport, http and sse.

**Sealed HTTP requests: HPKE per request**

- The `http` client transport carries `options.encryption` too. A request is
  not a connection, so each one is sealed on its own with **HPKE (RFC 9180)**
  — `DHKEM(X25519, HKDF-SHA256)`, AES-256-GCM or ChaCha20Poly1305, checked
  against the RFC's vectors on both primitive halves — to the pinned server
  key, and the answer under a key both ends export from that same context
  (the Oblivious HTTP construction, RFC 9458 §4, without the relay).
- The real request is INSIDE: an observer sees `POST <endpoint>` with
  `Content-Type: application/wrpc-sealed` and a `200`, whatever the method,
  route or status really was. On the server it is one block in
  `handleHttpCall`: the call is unwrapped before routing and carries on as an
  ordinary one, so packets, batches and mapped REST routes all ride it — over
  the built-in server, uWebSockets.js, express and fastify (whose adapter now
  registers the content type, which fastify would otherwise answer 415, and
  the discovery route).
- On the client it is a wrapped `fetch`: `createEncryption(...).fetch`. A
  response that is not sealed is an error whatever its status — a client
  that encrypts does not read plaintext.
- Replay: HPKE has none, so a sealed request carries the sender's clock and
  is accepted once — `maxSkew` (5 min) and an `enc` memory, in process by
  default, injectable as `replay: { seen(id, ttl) }` for a shared one.
  Refusals are bare statuses (`400` does not parse or open, `409` stale or
  replayed, `426` plaintext under `required`), the reason in the log only.
- `Set-Cookie` stays on the outer response, so a cookie session keeps
  working; everything else of the answer is inside.
- `GET <basePath>/encryption-key` publishes the bundle (`fetchServerKey(url)`
  on the client; `discovery: false` removes it). Trust on first use — pin the
  bundle wherever the client can be shipped it.
- `createHpke`, `dhKem`, `isKem` are exported: the KEM is a structural seam,
  which is where ML-KEM or a hybrid is injected.
- HKDF is now a platform pair as well: `node:crypto` on Node. A sealed
  request costs 219 µs for both ends against 550 µs over `crypto.subtle`, and
  a Noise handshake 291 µs against 745 (`bench/encryption.js`).

**Session encryption over WebTransport**

- The `wt` client transport carries `options.encryption` too (`static
  encrypts`), and the server needs nothing new: `attachSession` hands its
  `WtSocket` to `attachSocket`, which wraps it exactly as it wraps a
  WebSocket. The handshake runs over the control stream after the
  capabilities exchange, with `wt` bound into the prologue — a handshake
  recorded on one kind of connection does not finish on the other.
- Under it everything rides the control stream, sealed: no per-stream
  transport (no `streams` capability is announced, so binary streams fall
  back to control-stream chunks), no datagrams (an `unreliable` event goes
  reliably), and the carrier's per-message compression is left off — each
  would be a way around the channel, or work spent on ciphertext. QUIC is
  already TLS 1.3, so what this protects against is the edge that
  terminates it.

**Session encryption: a Noise handshake on the WebSocket, then every frame sealed**

- `new Server({ encryption: { keys } })` and
  `connect(url, { encryption: createEncryption({ serverKey }) })` from
  `@alexify/wrpc/encryption`. For the TLS terminator you do not trust — a
  CDN, a corporate proxy, a body-logging balancer — and for `ws://` where no
  certificate can be had. Opt-in, and never in place of TLS.
- The handshake is the **Noise Protocol Framework under its canonical
  names**: `Noise_{NN,NK,XX,NNpsk0}_25519_{AESGCM,ChaChaPoly}_SHA256`,
  checked against the cacophony vectors on both the `node:crypto` and the
  `crypto.subtle` primitives. `NK` is the default — the client pins the
  server's key, as TLS does for a browser; `XX` is mutual, and the server's
  `authorize(peer)` sees the client's authenticated key; `NN` and `NNpsk0`
  have to be named on both sides. A client names its protocol and the
  server holds it or refuses: nothing is negotiated down.
- On the server it is a wrapper around the engine's socket (`SealedSocket`),
  not a change to the dispatcher: decrypted messages are re-announced as the
  engine would, so compression (now inside the sealed frame), attachments
  and stream chunks work unchanged — over the built-in engine and
  uWebSockets.js alike. `attachSocket` stays synchronous: the session
  restore waits for the handshake, and `client.encryption` is set by then.
- `client.encryption` on both ends: `{ protocol, pattern, cipher, kid,
  remoteStatic, handshakeHash }`. The hash is unique to the handshake and
  the same on both sides — bind a credential to it and a relayed credential
  is worthless on another connection.
- A client that was handed `encryption` never speaks plaintext: a transport
  that cannot carry it is a `TypeError` at `connect()`, the fallback list
  included; a server that does not answer, or answers in plaintext, is a
  failed connection. `encryption.required` is the server's half: sockets
  close `1008`, HTTP answers `426` (until the per-request binding lands),
  `attach()` must be told `encrypted: true`.
- `rpc.encryptionKey()` → the public bundle `<kid>:<noise key>:<hpke key>`
  a client pins. Static keys are derived from one secret per kid, never
  shared between the two protocols; an old pin keeps working while its kid
  is on the ring.
- **What it costs** (`bench/encryption.js`): 3.6 µs to seal a 1 KB packet,
  0.6 ms for a handshake — and the single shared frame of a broadcast: each
  recipient has its own key, so an emit to N sealed clients is N seals, and
  permessage-deflate is told to leave the ciphertext alone.
- Not covered, by design: whatever the upgrade itself carried — the URL,
  headers, `wrpc.bearer.` tokens, cookies. Under session encryption a
  credential belongs in `authenticate`. Wire format in the
  [protocol reference](./docs/reference/protocol.md#session-encryption);
  main browser entry +0.4 KB for the seam, `./encryption` 7.8 KB.

**`sealedStore()`: a session store that holds nothing readable**

- `sealedStore(store, { keys })` from `@alexify/wrpc/encryption` wraps any
  `sessions: { store }` — the Redis one, a table, the in-memory default.
  Until now the Redis store kept each session's state as JSON **under the
  bearer token itself**: a keyspace listing was a list of live credentials.
  Wrapped, a row is keyed by `HMAC-SHA256(index key, token)` and holds the
  state sealed (the backplane envelope's frame — a key per writing process,
  a counter nonce) with the row's own key as additional data, so a row
  copied into another session's slot does not open.
- A key rotation signs nobody out: a read that misses under the current kid
  finds the row under an older one and moves it (the index key rotates with
  the rest). `acceptPlaintext: true` is the same move for adopting it over a
  store that already holds sessions. `touch` is forwarded when the wrapped
  store has one.
- A row that does not open is a missing session and one warning
  (`session.open`, `session.unsealed`, `session.migrate`); the token is
  never logged. See [Sessions](./docs/guide/sessions.md#sealed).

**`rooms.encryption` / `cluster.encryption`: sealed backplane envelopes**

- TLS to Redis protects the hop, not what Redis holds: until now every room
  event, presence delta, `sendTo` payload and `fetchClients` reply crossed
  the backplane as readable JSON. `rooms: { encryption: { keys } }` and
  `cluster: { encryption: { keys } }` seal each envelope under a shared
  keyring (AES-256-GCM, or `cipher: 'chacha20-poly1305'`, or an injected
  synchronous `Cipher`): the backplane carries
  `wrpc-sealed:<kid>:<base64>`. Off by default; ~3.5 µs per 1 KB envelope
  each way (`bench/encryption.js`). See
  [Scaling](./docs/guide/scaling.md#encryption) and the
  [protocol reference](./docs/reference/protocol.md).
- No random nonces: each process derives its own key from the keyring key
  and a salt it draws at boot (HKDF-SHA256) and counts under it, reseeding
  after 2^32 messages — GCM's random-nonce bound is hours away on a busy
  fan-out. The additional data binds layer, key id and **channel**, so an
  envelope moved to another room's channel does not open, and a per-sender
  sliding window (`replayWindow`, default 1024) drops a replay.
- Composes with `compression` inside ONE frame — compress, then seal, one
  base64 — rather than a marker inside a marker.
- A pub/sub backplane delivers at most once, so turning it on is three
  deploys, not a flag day: `{ seal: false, acceptPlaintext: true }`, then
  `{ acceptPlaintext: true }`, then neither. Key rotation is the same shape
  through `keys: { current, ring }`; the key id selects the key, nothing is
  tried until it fits.
- New log events, all warnings: `backplane.open` / `cluster.open` (does not
  open — `reason`: `kid`, `open`, `replay`, `format`, `codec`; for the log
  only, nothing is answered), `backplane.unsealed` / `cluster.unsealed`
  (plaintext where none is accepted — which also makes a sealing cluster
  refuse a forged plaintext command even without `secret`),
  `backplane.sealed` / `cluster.sealed` (an instance without the keys).
- A sealing instance no longer decodes its own echo: it recognizes its salt
  and skips the envelope before any cryptography or JSON parsing.
- Not hidden, by construction: the channel name (it names the room), the
  key id, sizes and timing. Every instance holds the key — this is a sealed
  fan-out, not end-to-end.

**`@alexify/wrpc/encryption`: the primitives (experimental)**

- A new subpath, with a `browser` condition, for application-level encryption
  — opt-in like every knob in wrpc and **never a substitute for TLS**: it is
  for where TLS ends before the data does (a backplane, a broker's log, a
  TLS-terminating proxy, a relay that should not read what it relays). This
  release lands the primitives the later pieces are built from; nothing in
  the core reads them yet.
- `aead({ algorithm })` — the platform AEADs behind one structural `Cipher`
  contract (`isCipher`): `'aes-256-gcm'` on both platforms and
  `'chacha20-poly1305'` on Node. Synchronous over `node:crypto` on Node (a
  1 KB seal is 2.4 µs against 14 µs through `crypto.subtle` on the same
  machine — `bench/encryption.js`), promise-answering over `crypto.subtle` in
  a browser, where a key is imported once into a **non-extractable**
  `CryptoKey`. Every failure to open is one `OpenError`, whatever the cause.
  An application injects its own cipher (XChaCha20, AES-GCM-SIV, AEGIS)
  through the same contract.
- `x25519()` (RFC 7748, the `Dh` contract Noise and HPKE's DHKEM consume;
  a low-order public key is refused), `createKdf()` (SHA-256, HMAC and
  HKDF with Extract and Expand apart). HKDF is one implementation over
  `crypto.subtle` for both platforms; X25519 is a platform pair like the
  AEADs — `node:crypto` on Node, because the same algorithm through subtle
  prints an `ExperimentalWarning` on the early Node 22 releases `engines`
  admits (22.10 does, 22.23 does not).
- `normalizeKeys(keys)` — the keyring: one key, `{ current, ring }` for
  rotation, or an injected provider (`isKeyProvider` — a KMS or Vault
  client). A kid is a closed alphabet and SELECTS the key; nothing tries key
  after key on one message.
- No `Math.random` fallback anywhere in it: without `crypto.getRandomValues`
  and `crypto.subtle` (a page served over plain http has neither) the
  factories throw where they are built.
- `Sequencer` moved to the `src/sequencer.js` leaf so the new entry keeps
  message order around an asynchronous cipher without carrying the
  compression negotiation; `src/compression/index.js` still exports it.
  Bundle: 3.1 KB min+gzip, its own row and budget in `scripts/size.js`.

**The ws handshake: declared `headers`/`meta` as subprotocol offers, and `readHandshake`**

- The server reads a browser client's declared bags from the one handshake
  header a page controls: `Sec-WebSocket-Protocol: wrpc.v2, wrpc.v1,
  wrpc.h.<base64url>, wrpc.m.<base64url>` — the generalization of `wrpc.bearer.<token>`. A
  carrier is chosen, never merged (real `x-wrpc-meta` header → offer →
  `wrpc_h`/`wrpc_meta` query, which stays for `carrier: 'query'` and
  WebTransport), the two offers share **one** `metaMaxBytes` budget, and
  every rule is still a refusal rather than a closed connection. See the
  [protocol reference](./docs/reference/protocol.md#connection-metadata).
- `readHandshake(req, { metaMaxBytes? })` → `{ headers, meta }`: what a
  `verifyClient` gate should call instead of parsing `wrpc_h` by hand. It is
  the function `attachSocket` itself runs, so a gate sees exactly what the
  connection will get.
- Carrier tokens are data, never a protocol to select: both negotiators (the
  built-in engine and the uWebSockets.js one) remove `wrpc.h.`, `wrpc.m.` and
  `wrpc.bearer.` from the offer before `protocols`/`handleProtocols` sees it
  and refuse to echo one, so a selector like `(offered) => offered.at(-1)`
  cannot reflect a credential into the response. The tokens also leave the
  `sec-websocket-protocol` of `context.meta.headers`.

**Docs: which compression algorithm**

- The [compression guide](./docs/guide/compression.md#algorithm) has the
  table that decides — deflate 3 / 6, Brotli 4 / 11, zstd 1 over 361 B to
  255 KB — and what follows from it: deflate up to ~2 KB and wherever a
  browser or the router dictionary is involved, `['zstd', 'deflate-raw']`
  on Node↔Node wires with large answers, Brotli 4 when the link is the
  cost, gzip for SSE, and an injected LZ4 as the worked example of the
  seam. The protocol reference states the list rule once, under its
  compression table.

**`http.compression.encodings` / `sse.compression.encodings` — Brotli, zstd, or your own coding**

- `encodings` is the server's list of `Content-Encoding`s in **its** order
  of preference; the first one the request's `Accept-Encoding` admits is
  used (a zero weight refuses a coding, `*` covers the unnamed, other
  weights say acceptable rather than preferred — as nginx reads it).
  Default `['gzip']`, so nothing changes until it is set. Entries: `'gzip'`,
  `'br'`, `'zstd'`, the same with their knobs (`{ encoding: 'br', quality }`),
  or an application's own `{ encoding, encode(bytes), createStream? }` —
  `encode` may answer a promise, and a coding that throws or rejects
  answers the plain body, honestly labelled.
- Measured defaults (`bench/algorithms.js`, a 27 KB answer): gzip 110 µs /
  3,214 B, Brotli quality 4 93 µs / 2,601 B, zstd level 1 36 µs / 2,848 B.
  `'zstd'` is a `TypeError` at construction where `node:zlib` has none.
- SSE takes the same list, every coding flushed per event; a coding with
  no `createStream()` is refused at construction. gzip stays the default
  and the recommendation there — Brotli and zstd save nothing on small
  events and hold 570 / 930 KB per open response against gzip's 320.
- The `Accept-Encoding` scan stays one pass with no per-token allocation:
  twice the split-and-map spelling (`bench/http-compression.js`).

**`compression: { codec: [...] }` — a preference list, negotiated per direction**

- `codec` takes a list in order of preference, names and injected codecs
  alike. Each end announces the ids it can decode and **a sender compresses
  with the first codec of its own list the other end announced** — so a
  list is the fallback (a peer without zstd is served deflate instead of
  plain), the two directions choose independently (a Node server answers in
  zstd a browser that sends deflate), and no frame has to name its codec.
  A name the platform lacks is skipped in a list, refused alone. A peer's
  list is bounded (16 ids) and only ever compared, never a key.
- On every negotiated wire: the `enc` list of the WebTransport capabilities
  message and of the WebRTC description `caps`, `{ type: 'ping', enc: [ids] }`
  from a Node WebSocket client (the `pong` names the one to send with), the
  comma-separated `wrpc-enc` of a broker `request` / `hello` / `welcome`.
- The backplane and cluster envelopes negotiate nothing, so there an
  instance **encodes with the head of the list and decodes any codec on
  it** — a change of codec becomes a rollout without a lost envelope (list
  both everywhere, then swap the order). A raw WebRTC channel uses the head
  both ways.
- `transport.compression` (WebTransport, WebRTC, the broker client) is
  `{ encode, decode } | null`; `NegotiatedCompression` in the types. The
  Node↔Node carriers probe every codec of the list for a synchronous answer.

**`compression: { codec: 'zstd' | 'brotli' }` — the platform codecs by name, and their factories**

- `codec` takes the name of a platform codec beside an injected one. The ids
  are `CompressionStream`'s format names — `'deflate-raw'`, `'brotli'`,
  `'zstd'` — so Node (`node:zlib`) and a browser negotiate the same id with
  no table between them. `compression: true` still means `'deflate-raw'`:
  level with zstd up to ~2 KB and the one format every platform has.
  `'zstd'` is detected, not assumed (`node:zlib` has it since 22.15 / 23.8):
  a `TypeError` at construction where it is missing; in a browser a format
  the `CompressionStream` lacks leaves compression off.
- `deflateCompressor({ level })`, `brotliCompressor({ quality })` and
  `zstdCompressor({ level })` from the main entry (Node), each with
  `threshold` and `async`, for another level than the name takes. An id
  names the format, never the level.
- The default levels are measured (`bench/algorithms.js`): Brotli quality 4
  and zstd level 1 with the source size pledged — zlib's own Brotli default,
  quality 11, is 33 ms on a 27 KB message.

**`bench/algorithms.js` — which algorithm, at which level**

- deflate, Brotli and Zstandard out of `node:zlib`, at the levels a
  per-message codec can afford, over 200 B – 255 KB callback packets, plus
  the flushed persistent stream an SSE response uses with its memory per
  open response. What it found: up to ~2 KB deflate is level with zstd in
  bytes and CPU; deflate's knee is level 3 (27 KB: 46 µs / 3,351 B against
  level 6's 118 µs / 3,196 B, and level 4 is slower and larger than 3);
  zstd level 1 is the cheapest at 27 KB and past it (36 µs / 2,848 B);
  Brotli quality 4 is the smallest at deflate-6 cost (93 µs / 2,601 B), and
  zlib's own Brotli default, quality 11, takes 33 **ms** there; a flushed
  Brotli or zstd stream saves nothing over gzip on small events (23 / 18 /
  20 B an event) and holds 570 / 930 KB per open response against 320.

**`compression: { async }` — large messages deflate on zlib's threadpool on WebTransport and WebRTC**

- The Node platform codec and `dictionaryCompressor(dict, { async })` take
  `async: true | { threshold }` (256 KiB): a message that large is handed to
  zlib's callback API and `encode` answers a promise for it, which the
  WebTransport and WebRTC transports already keep in order; everything
  smaller — and every inflate — stays synchronous. Measured, not assumed
  (`bench/zlib-async.js`): the threadpool hand-off costs ~20 µs a call, so
  below ~256 KB it only slows a message down (291 B: 28 µs against 9), and
  inflate is cheaper on the loop at every size up to the cap. The same
  default as `perMessageDeflate.async` and `http.compression.async`.
- Off by default, like every compression knob. The Node↔Node carriers
  (the broker binding, the backplane envelopes, a Node WebSocket client)
  refuse a codec that declares `async` at construction — they have no
  ordering queue for a promise; `compression.async` with an injected
  `codec` is refused too (the option belongs on the codec's factory).
- `Compressor.async` (a byte threshold or null) in the types; the
  [compression guide](./docs/guide/compression.md#async) has the table.

**Binary attachments: bytes in args, results and events travel as bytes**
- A `Uint8Array` in a call's arguments used to arrive as `{"0":137,"1":80,…}`
  — nine times the size, and a plain object, silently. Now any typed
  array, `ArrayBuffer` or `DataView` anywhere in a packet's args, result,
  event data or error details travels as **binary attachments**: one frame
  (`0x00 01`, a length-prefixed JSON `[packet, index]` with `null` at each
  byte leaf and the buffers back to back, paths in the Jupyter
  `buffer_paths` shape so nothing in user data can collide) and arrives as
  fresh `Uint8Array`s that own their bytes — copied out of the frame, since
  the WebSocket engine hands over zero-copy views into its socket segments.
  Every transport carries it — a BINARY WebSocket frame (the shared fan-out
  frame included: `PreparedFrames` and `SharedMessage.text` take bytes), a
  WebTransport or data-channel message, a broker session frame, a worker port, a
  packet-mode HTTP body under `application/octet-stream`, both ways, batches
  included. SSE speaks revision 1 to every client — bytes travel as the
  JSON 1.0 made of them, both ways — and refuses a frame on a channel POST
  with `415`. A REST result with bytes answers `501` without
  `codec.rest`; a room event with bytes is delivered locally and refused
  for the JSON backplane (`backplane.bytes`).
- The fastify plugin registers a buffer parser for
  `application/octet-stream`, as it does for `application/wrpc-sealed`,
  unless the app already has one: fastify parses neither type, so a call
  whose arguments hold bytes was answered `415` before the plugin's route
  ran. An app's own parser for the type stands, and must hand the body
  over as a `Buffer`.
- On by default wherever revision 2 was negotiated (the first entry of this
  section); `attachments: false` on either end makes that end speak
  revision 1 — JSON, to everyone — and a packet codec does so by itself. The cost is
  `hasBytes`, a walk of every outbound packet (`bench/attachments.js`);
  the compiled-serializer fast path walks the result only when a
  serializer is compiled.

**`@alexify/wrpc/deflate` — the dictionary in a browser, and a synchronous codec anywhere**
- A DEFLATE codec in plain JavaScript on its own subpath (3.8 KB
  min+gzip, loaded only by a page that injects it). `createDeflateCodec({
  dictionary })` is a `Compressor` whose `id` matches
  `dictionaryCompressor`'s for the same bytes, so a browser peer on it and
  a Node peer on node:zlib negotiate with each other; without a dictionary
  it is `deflate-raw`, which the platform codecs read. The inflater is
  complete — stored, fixed and dynamic blocks, a preset dictionary, the
  inflated-size cap — and every malformed input is a coded `DeflateError`.
  The encoder is LZ77 against the dictionary written as one fixed-Huffman
  block, measured first (`bench/deflate-js.js`): on a 108 B event with the
  dictionary it produces the same 51 B zlib's dynamic trees do, at 100K/sec
  against zlib's 136K and CompressionStream's 24K, and its inflate runs at
  a million a second. Past `nativeAbove` (4 KiB) — where fixed codes fall
  30–45% behind — a browser hands the message to CompressionStream
  (dynamic Huffman, no dictionary; the output still inflates on the
  dictionary side); in Node the codec stays synchronous. `inflateRaw` and
  `deflateRaw` are exported as primitives.
- Tests, the main body of it: an interop matrix both ways against
  node:zlib at every level and strategy and against the platform streams,
  a 400-payload fuzz corpus, and the malformed-input table.

**A preset dictionary from the router (`buildDictionary`, `dictionaryCompressor`)**
- One-shot deflate has no history: a 108 B event compresses to 99 B.
  `buildDictionary(router)` reads the router's introspection — field names
  from signatures and schemas, every `unit/method` target and `unit/event`
  name, the packet skeletons — ordered least to most frequent and cut from
  the front past 32 KiB, deterministically, so a fleet builds the same
  bytes. `dictionaryCompressor(dictionary)` is the codec over them (raw
  deflate through node:zlib), its `id` carrying the dictionary's hash so
  every wire's negotiation compares dictionaries too: a rolling deploy's
  odd instance names another id and stays plain. Injected as
  `compression: { codec }` on any Node↔Node carrier. Measured
  (`bench/dictionary.js`, a 546 B dictionary): a 108 B event 99 → 55 B, an
  84 B call 77 → 30 B, a 1.1 KB callback 201 → 160 B, at the same rate — so
  the dictionary codec's threshold is 64 B against the plain codec's 1 KiB.
  `buildDictionary` is browser-safe and in the WebRTC browser barrel too,
  for the pure-JS codec that follows.
- A **Compression** guide page collecting every knob, its negotiation and
  its numbers in one place.

**Per-message compression from a Node WebSocket client (`compression` on both ends)**
- Node's built-in `WebSocket` only ever inflates: a Node client's uploads
  arrived as they were whatever the server negotiated. Now
  `connect(url, { compression: true })` in Node sends `{ type: 'ping', enc:
  'deflate-raw' }` on open; a server with `new Server({ compression: true
  })` answers the `enc` on its `pong`, and from then on every packet or
  chunk past the threshold leaves as a binary frame under a `0x00` marker
  — a stream chunk never starts with one — that the server inflates before
  dispatch (`maxMessage`, 16 MiB, caps it; a frame before negotiation, of
  an unknown kind or past the cap is an id-less 400, not a hang-up). Off
  on both ends by default; a lone end stays plain; a browser is untouched
  (it compresses both directions under permessage-deflate) and its bundle
  carries none of this — the client half is a `package.json#browser` pair
  whose browser side is a stub.

**Per-message compression on the broker binding and the backplane (`compression`)**
- The broker binding: `attachBrokerRpc(server, broker, { compression })`
  and `connect('broker://…', { compression })`, off by default and
  negotiated so the two ends upgrade in any order. A session names its
  codec on `hello` (`wrpc-enc`), the server that agreed answers it on
  `welcome`, and every frame past the threshold then travels compressed
  both ways — packets, events, subscription values, stream chunks —
  marked `wrpc-enc` on the frame; `{ compress: false }` per message and
  `writeWith` as on a WebSocket. A stateless request names what it accepts
  and travels plain itself (HTTP's `Accept-Encoding` shape); only the
  answer is compressed. A marked frame the receiver cannot inflate ends
  the session like a sequence gap; `maxMessage` (16 MiB) caps the inflate.
  Node↔Node, so the codec must answer synchronously — a promise-answering
  one is refused at construction (`src/compression/sync.js`). Measured
  (`bench/broker.js`): a session call answering a 9 KB result 9,315/sec
  plain, 5,407/sec compressed — ~80 µs a round trip for ~10× fewer bytes.
- The backplane envelopes: `rooms: { compression }` and `cluster:
  { compression }` deflate what this instance publishes past the threshold
  and carry it as base64 under a `wrpc-enc:<id>:` marker, since the
  backplane contract is strings. Nothing to negotiate against on a fan-out,
  so this one is a two-step rollout: an instance without the option drops
  such an envelope and logs `backplane.encoded` / `cluster.encoded` rather
  than staying silent. The cluster signs first, then compresses, so HMAC
  verification is unchanged. The codec is injected into `RoomsBackplane`
  and `Cluster` by the core, so the browser-bundled `rooms.js` carries none
  of zlib or base64.

**Per-message compression on WebRTC (`compression` on the peer, the transports and `attachChannel`)**
- The other half of the transports with nothing under them: SCTP over
  DTLS carries a data channel's bytes as they are. `new WrpcPeer({
  compression: true })` names the codec in every description this peer
  sends (`caps: { deflate: "deflate-raw" }` in the signal, next to the
  assertion when there is one) and a link compresses only once the other
  peer named the same — a peer without the option is served plain, and
  nothing hangs up. Bit 2 of the data-channel header is the DEFLATE flag,
  a reserved bit (a protocol error) until negotiated; a message past the
  threshold is compressed **before** fragmentation, the one place it
  exists whole, and every fragment carries the flag. `{ compress: false }`
  per message and `writeWith` on the peer transport, as on a WebSocket;
  an inflate past `maxReassembly` closes the channel like any bad frame.
- Over a raw channel there is no description to announce in:
  `compression` on `attachChannel`, on `connect(url, { channel,
  compression })` and on either transport is applied as given, so both
  applications turn it on or neither — documented, and tested: the plain
  side closes on the first flagged frame.
- `RtcLink` grew `caps` (announced) and `peerCaps` (read before the
  description is applied, so the channels open already knowing). The
  webrtc browser entry's budget 48 → 50 KB (measured 49.2).

**Per-message compression on WebTransport (`compression`, both ends)**
- Nothing compresses a QUIC stream's payload — HTTP/3 does headers only —
  so a WebTransport session carried exactly the bytes wrpc handed it. Now
  `attachSession`/`acceptSessions` and the client (`connect(url,
  { compression })` or the `wt` bag) take `compression: true | { codec,
  threshold }`, off by default and negotiated: each end names its codec in
  the capabilities message (`deflate: "deflate-raw"`) and compresses only
  once the other named the same, so a lone end is served plain. A packet
  or chunk past the threshold leaves as KIND 3 or 4 and is inflated before
  delivery; `{ compress: false }` per message still works; chunks on their
  own streams and datagrams are never compressed; an inflate past
  `maxMessage` is a 1002.
- `src/compression/`: the structural `Compressor` seam (`isCompressor`,
  exported from the main entry — `id`, `encode`, `decode(bytes, maxOutput)`,
  either may answer a promise), the platform codec as a browser-swapped
  pair (node:zlib raw deflate, sync, 1 KiB threshold; `CompressionStream`,
  async, 4 KiB — ~6× the cost per call and no dictionary), and the
  `Sequencer` that keeps the wire in order around an asynchronous codec
  with a synchronous fast path when nothing is in flight. Measured
  (`bench/message-compression.js`): a 1.4 KB callback 6.4× at 84K/sec, a
  24 KB one 13.8× at 12K/sec, a 108 B event 1.1× — the threshold's reason.
- The main browser entry's budget 20 → 22 KB (measured 20.8), sse 21 → 23:
  the seam every browser transport will share.

**`Content-Encoding` on the HTTP side (`http.compression`, `sse.compression`)**
- gzip for packet-mode and REST answers, opt-in and off by default:
  `http: { compression: true | { threshold, filter, level, memLevel, async } }`.
  Applied in the one funnel every HTTP answer leaves through, so packet
  POSTs, batch frames, REST results and errors all qualify. A response is
  encoded when the peer's `Accept-Encoding` admits gzip, the body is at or
  over `threshold` (1 KiB), nothing upstream set a `Content-Encoding` (a
  route's own `headers`, a framework plugin) and `filter(call)` agrees; it
  then carries `Vary: Accept-Encoding`, joined onto the CORS `Vary`. A REST
  ETag stays over the plain body, a `204`/`304` is never encoded, and
  `async: { threshold }` hands large bodies to zlib's threadpool — the same
  shape as `perMessageDeflate.async`. Nothing changes on the client: `fetch`
  inflates by itself. `bench/http-compression.js` prices it: a 1.6 KB
  callback 5.5× at 77K/sec, an 8.5 KB one 9.9× at 28K/sec.
- The event stream: `sse: { compression: true | { filter, level, memLevel } }`
  — one gzip member per response, flushed after every event, which is
  context takeover for free: a repeated 125 B tick leaves as 16 B (7.8×),
  and the `ready` frame is not held back by it. Decided per GET, so a
  re-attach negotiates again and replays through the new member. The wrpc
  SSE client needed no change; every host's `stream` writer is wrapped the
  same way.
- `rpcOptions` learned the `http` key: an `http` option given to `Server`,
  `wrpcFastify` or `createWrpc` reaches the core. Fastify's delegated REST
  routes stay fastify's — `@fastify/compress` encodes those.

**Compression, documented as the choice it is**
- Nothing in wrpc compresses by default — `perMessageDeflate` on the
  built-in engine, `compression` on uws — and that stays: a default would
  spend a deflate on every frame of every peer to save bytes only some of
  them need. The performance guide now says so in one place ("Compression is
  off by default"), with the cost of the knob from `bench/deflate-context.js`
  next to the ratio it buys; the knob table names `perMessageDeflate` itself
  ahead of `contextTakeover` and `async`, which do nothing without it; the
  server options, the rooms page, the proxy notes and the deploy checklist
  point at the same section. No behavior changed.
- The honest limits are written down too: `perMessageDeflate` covers the
  WebSocket only — every other wire has its own knob (the entries above) —
  and a Node client never sends a compressed frame by itself: the built-in
  `WebSocket` offers `permessage-deflate` but only inflates, which is what
  the client's own `compression` option is for.

**Telemetry: the honest set**
- `wrpc.server.sessions` records all five operations. It only ever said
  `restore`, while a unit test asserted a `create` shape nothing in the
  package could produce — the metric described a surface that did not exist.
  `evict` is the one worth alerting on: unlike `expire` it discards sessions
  that are still live, which is signed-in users being signed out to stay
  under `maxSessions`.
- `wrpc.stream.direction` has both values. The `send` half was never
  recorded anywhere, so an attribute that promised two values had exactly
  one for the life of the metric. The server records it; the client does
  not, where the counter has nothing to feed and the bytes would only cost
  the browser bundle.
- **`wrpc.client.heartbeat.rtt`** — the client's only true latency signal
  that needs no call to produce it. The ping/pong pair is an exact round
  trip and both ends were already timestamped; nothing read them. A
  heartbeat that times out is counted, never timed: there is no round trip
  to measure, and a sample invented from the timeout would describe your
  configuration rather than the network.
- **`wrpc.server.queue.wait`** and **`wrpc.server.queue.depth`**. Time spent
  waiting for a concurrency slot was folded into `rpc.server.duration`,
  which made a saturated queue and a slow handler indistinguishable — two
  opposite problems with opposite fixes. `depth` carries no attribute at
  all: one series per procedure is a cardinality bomb, and the question is a
  whole-process one.
- **`wrpc.broker.delivery.attempts`**, recorded on settlement only (an ack
  or a dead-letter, never a retry), so it is the distribution of deliveries
  per message rather than a triangle counting each message once per
  attempt. The number was on every delivery all along and never read.
- **`wrpc.cluster.verifications`** and **`wrpc.rtc.assertions`** put a
  counter behind two security signals that had none: a backplane envelope
  that fails authentication, and a peer presenting a trust assertion that
  does not bind to the DTLS fingerprint of the connection it arrived on.
- **`wrpc.client.calls`** and **`wrpc.server.rooms`**: a client error *rate*
  was not derivable from the duration histogram alone (a call with no
  elapsed time recorded nothing), and live rooms had no gauge. The room
  gauge rides the existing first-member/last-member callbacks, so the hot
  join/leave path is untouched.

**Logging reaches the silent paths**
- `RpcServer` gains a `log` getter, the pair of the `otel` one that already
  existed for the same reason: a framework adapter or an external attacher
  now has somewhere to report a failure that never reaches a `Client`,
  instead of emitting an `'error'` nobody listens for. `Client` had both
  getters all along; the server having only one was the anomaly.
- The **dispatcher's six refused calls** — unknown method, duplicate id,
  `maxCalls`, draining, unknown packet type, oversize batch — now log. Their
  subscription twin had logged from the day it was written, so half of what
  a dispatcher rejects was invisible to an operator, and the invisible half
  was the one that says "your client and my router disagree about what
  exists". The levels are not uniform on purpose: the two any peer can drive
  in a loop go to `debug`, so a refused flood cannot become a log flood.
- The **WebSocket engine** logs for the first time. Every way a connection
  died at the framing layer — invalid UTF-8, a protocol violation, a message
  past `maxBuffer`, a backpressure limit, a failed inflate — emitted an
  `'error'` a server rarely listens for and then closed, which is the
  "it just disconnects sometimes" report with nothing to work from. They go
  through one seam now and name the limit that closed the connection, since
  raising it is the operator's decision to make. `WebsocketServer` takes a
  `logger` option; the `Server` shell passes its own writer down.
- `acceptSessions` (WebTransport) defaulted `onError` to `null`, so a session
  that failed to attach vanished without a trace — the one failure mode of a
  WebTransport server nothing above could observe. It now reports through the
  server's writer; an explicit `onError` still wins.
- Broker consumers log every settlement decision, not only the terminal one:
  a queue retrying itself in a circle used to look exactly like a healthy
  one. The dead-letter line carries the error, not just its code, and the
  per-token client cache says when it is thrashing.
- A tampered **resume token** on a broker feed is now a `warn` naming
  `reason: 'signature'` — previously indistinguishable from a stale or
  garbled one, and silent. The token itself is never logged.
- Session capacity eviction says so. Unlike a TTL sweep it discards sessions
  that are still live — signed-in users signed out with no error anywhere —
  and it logs once per sweep with a count, never once per session.
- `createUwsEngine` and `createRedisSessionStore` take a `logger`.
  uWebSockets.js dropping an outbound frame, and a stored session row that
  will not parse, both had no channel at all.
- `docs/guide/logging.md` gains an **event catalogue** — the `event` names to
  alert on, by component — and a section on what is deliberately left
  unlogged, so the four principled zeroes are not "fixed" later.

**Pluggable identifiers, everywhere an id is minted**
- `generateId` had shipped on the server, the client, the cluster, a peer
  host and the signaler, and then fourteen other places went on calling
  `randomUUID` directly — including the server's own `instanceId`, the SSE
  channel id and the broker RPC session id. One resolver in `src/utils.js`
  now backs every one of them, and the ids that had no seam got one.
- The **SSE channel id** is the one that mattered most: it is peer-visible,
  it keys the channel registry, and holding one is most of what proves a
  request belongs to a channel. An `RpcServer` passes its own `generateId`
  down, so a server that injected a generator now covers channel ids too;
  `SseChannels` takes the option directly when driven standalone.
- The **broker RPC session id** is the server's key for a connection's frame
  state, so a guessable one lets a sender inject frames into somebody else's
  session. The broker transport now mints it with the owning client's
  generator, handed down the same seam as `codec` and `log` — one option,
  resolved once, rather than the same option resolved twice in two modes.
- `instanceId` on `RpcServer` and `PeerHost` is minted by `generateId` when
  omitted, instead of a `randomUUID` the option could not reach. The "must
  not contain `.`" rule now covers a generated id too, and says which of the
  two options produced the offending one.
- Each broker adapter (`redis`, `nats`, `amqp`, `kafka`) and `MemoryBroker`
  takes a `generateId` for the names it puts on the wire — consumer names,
  inboxes, groups, message ids. An injected generator is used **verbatim**:
  the two sites that shortened a uuid still shorten the default, never a
  value you supplied.
- `rooms.epoch` is declared and forwarded. `RoomsBackplane` had accepted it
  all along, but `RpcServer` passed only `linger`, so it was unreachable
  from the public surface.
- Validation is uniform and happens once: a generator must be a function
  answering a non-empty string of at most 255 characters — the binary chunk
  header's own limit, now applied to every id rather than only to stream
  ids. The check calls the generator, and that first id becomes the
  `instanceId` rather than being discarded, so a counter-based generator
  still starts where you expect. The per-stream check stays: it catches a
  generator that only *sometimes* answers something too long.

**Message brokers, part 9: benchmarks and the finished guide**
- `bench/broker.js` measures what the bindings cost on top of a broker, on
  the in-process `MemoryBroker` so the numbers are wrpc's own overhead and
  not a network's: a queue delivery into a procedure end to end (~530k
  ops/sec bare, ~400k through a validator, a hook and a `meta` header),
  `createPublisher.publish` into a log append (~2.1M ops/sec) and a durable
  feed's pump, append to tracked value (~750k ops/sec).
- `docs/guide/brokers.md` gains a "choosing one" table, the README its
  broker rows, and `pnpm brokers:up`/`brokers:down` bring the four servers
  in `compose.yaml` up and down for the integration suites.

**Message brokers, part 8: the Kafka adapter (`@alexify/wrpc/broker/kafka`)**
- `createKafkaBroker({ kafka })` over an injected KafkaJS-shaped client —
  `kafkajs` or `@confluentinc/kafka-javascript`'s `.KafkaJS`. The two differ
  in CONFIG, not in method names, and `src/broker/kafka/shape.js`
  normalizes every difference the phase-0 spike found: the `kafkaJS` config
  nesting, `fromBeginning`/`autoCommit` placement, the `consumer.events`
  getter that THROWS on one of them, `fetchTopicMetadata` answering an
  array vs `{ topics }`, and the join signal (a GROUP_JOIN event vs polling
  `assignment()`).
- `log`: a topic per feed, single-partition by default (order), and the
  resume token is a VECTOR of partition offsets. Readers pin their position
  by seeking to a watermark captured before the join, because a fresh group
  resolves `latest` at its first fetch — a race that would otherwise drop
  the first entries.
- `queue`: one consumer group, manual commits, `partitionsConsumedConcurrently`
  as the prefetch. Kafka has no nack, so a retry is a republish carrying
  `x-wrpc-attempt` (the delay waits in-process, the original stays
  uncommitted meanwhile) and an exhausted message goes to a dead-letter
  topic.
- `backplane`: one topic, the channel in a header, a unique consumer group
  per instance, publishes chained so a per-channel sequence cannot reorder.
  Caveated in the guide: an instance is deaf until its group joins.
- **No `direct`** — and it says so: RPC over a broker refuses Kafka rather
  than limping.
- Suites run over an in-repo fake Kafka (both client shapes) in `pnpm test`
  and against a real broker in CI's new `kafka` job.

**Message brokers, part 7: the RabbitMQ adapter (`@alexify/wrpc/broker/amqp`)**
- `createAmqpBroker({ connection })` over an injected amqplib connection: a
  direct exchange with one exclusive queue per instance for the backplane,
  stream queues (`x-stream-offset` as the feed's resume token) for logs,
  quorum queues with a TTL retry queue and a dead-letter queue for work, and
  a fanout exchange per address for RPC (plain listeners each bind their own
  exclusive queue, a group binds one durable queue).
- Two RabbitMQ 4 behaviours the phase-0 spike measured are built in: a
  requeue does NOT count a delivery, so `retry()` republishes with an
  `x-wrpc-attempt` header while `release()` is the plain requeue that must
  not count one; and a transient non-exclusive queue is refused at the
  CONNECTION level, so every shared queue the adapter declares is durable.
- `mandatory` + `basic.return` turns "nobody is listening" into the fast
  `503` an RPC caller wants, and a request's timeout rides as the message's
  `expiration` so a stale one is dropped rather than executed late.
- Suites run over an in-repo fake RabbitMQ in `pnpm test` and against a real
  server in CI's new `rabbitmq` job.

**Message brokers, part 6: the NATS adapter (`@alexify/wrpc/broker/nats`)**
- `createNatsBroker({ nc, headers, jetstream, jetstreamManager })` over an
  injected nats.js connection: core subjects carry the backplane and RPC
  (queue groups for a service address, native reply subjects for inboxes),
  JetStream carries feeds (a stream per topic, the message sequence as the
  resume token) and work queues (a durable pull consumer per group,
  `max_ack_pending` as the prefetch, `working()` keeping a slow handler's
  lease and releasing it the moment the consumer stops).
- Without the JetStream factories the broker has backplane and direct only —
  the capability checks do the rest.
- Every application name becomes exactly ONE subject token, so a room called
  `room:*` can never become a wildcard subscription; stream names are encoded
  the same way.
- Suites run over an in-repo fake NATS + JetStream in `pnpm test` and against
  a real server in CI's new `nats` job.

**Message brokers, part 5: the Redis adapter (`@alexify/wrpc/broker/redis`)**
- `createRedisBroker({ client })` implements all four capabilities over an
  injected ioredis-shaped client — pub/sub for the backplane (the adapter
  `./scaling` already shipped), Streams for logs and queues (`XREADGROUP`,
  `XACK`+`XDEL`, `XAUTOCLAIM` for what a stopped consumer held, a sorted set
  for delayed retries), pub/sub plus a list for RPC inboxes and service
  groups. Valkey, KeyDB and Dragonfly need no adapter of their own.
- One blocking `XREAD` per instance serves every live feed reader
  (`TopicTails`), and a stream id is the feed's resume token. The adapter
  opens the extra connections blocking reads need through `duplicate()` (or
  an injected `connect`) and quits only those — never the injected client.
- The four contract suites run over an in-repo fake Redis in `pnpm test` and
  against a real server in CI's `redis` job.

**Message brokers, part 4: RPC over a broker (`attachBrokerRpc`, `transport: 'broker'`)**
- `attachBrokerRpc(server, broker, { service })` serves wrpc over a broker's
  `direct` capability, and `connect('broker://<service>', { transport:
  'broker', broker, mode })` calls it — no HTTP, no WebSocket, no service
  discovery between services that share a broker.
- `mode: 'stateless'` (default): a request is handled exactly like a
  packet-mode HTTP POST (`handleHttpCall`: batches, header sessions, meta),
  by whichever instance the broker's group hands it to.
- `mode: 'session'`: the full protocol (events, subscriptions, cancellation,
  binary streams) with one instance, found by a `hello`/`welcome`
  handshake. Frames are numbered per direction and a gap is a lost
  connection; `bye` both ways; a server-side `idleTimeout` (90 s) reclaims
  sessions whose client vanished; backpressure from unconfirmed sends.
  Losing the instance is an ordinary reconnect, and subscriptions resume.
- Draining stops consuming the service address while held sessions finish.
- The carrier is specified as the experimental
  [Broker binding](./docs/reference/protocol.md#broker-binding) section of
  the protocol reference.

**Message brokers, part 3: queue consumers and publishing (`attachConsumers`, `createPublisher`, `consumes`)**
- A unit's reserved `consumes` block declares queue consumers — full
  procedures with an optional `consume` policy — that no call packet can
  reach and introspection does not list. `attachConsumers(server, broker,
  table)` binds them (and, through the table, overrides their policy or binds
  ORDINARY procedures to queues) and delivers each message through the same
  pipeline a call takes: hooks, validators, access, queue/timeout, telemetry.
- Settlement follows one table for every broker: ack on success; retry with
  full-jitter backoff on `408/429/500/503` up to `attempts`; dead letter (with
  `x-wrpc-dead-reason`/`x-wrpc-attempt`, after `onDeadLetter`) on anything
  else or when exhausted; release on `503` while draining. `ctx.callMeta`
  carries `messageId`, `attempt`, `queue` and allowlisted headers.
- Identity per binding: `none` (default; a session procedure refuses to
  bind), `service` (a pseudo-session) or `token` (a bearer header restores a
  real session, one LRU-cached client per token).
- The server's `'draining'` pauses every binding (held messages finish and
  ack); `close()` now emits `'close'` first and stops them, releasing
  whatever a close cut off. `RpcServer#limits` exposes the per-connection
  caps; `attach(transport, { persistent: false })` attaches a
  request/response carrier that is not counted among connected clients.
- `createPublisher(server, broker, table)` publishes a unit's declared
  `emits` by name to a log or a queue, with an optional validator and key;
  each publish is a `PRODUCER` span whose context rides in the headers, so a
  trace runs from the call that placed an order to the consumer that charged
  it.
- The queue contract gains `pause()`/`resume()`: no new deliveries, held
  ones stay settleable.

**Message brokers, part 2: durable subscription feeds (`brokerFeed`)**
- `procedure.subscription({ handler: brokerFeed(broker, topic, options) })`
  reads a broker log and `tracked()`s every value with the log's resume
  token, so a client re-subscribing with `lastEventId` resumes on ANY
  instance — the "broker-backed feed" recipe of the rooms guide, made
  first-class. The topic may be a function of the context and arguments;
  `map` reshapes or skips entries; an undecodable entry is logged
  (`feed.decode`) and skipped.
- A `lastEventId` the log cannot resume from ends the feed with `400`
  (malformed, forged, past the tip) or `410` (history gone, another log) —
  or, with `onGap`, becomes a snapshot followed by everything appended from
  the moment of the gap (the read is positioned before the snapshot is
  built). A reader the retention overtook mid-stream takes the same path.
- `secret` HMAC-signs the ids a feed hands out and refuses any it never
  issued; `maxIdLength` caps what a peer may send.

**Message brokers, part 1: the broker-agnostic core (`@alexify/wrpc/broker`, experimental)**
- A broker is described by four capabilities — `backplane` (the existing
  at-most-once fan-out), `log` (ordered, replayable), `queue` (at-least-once,
  competing consumers) and `direct` (addressable inboxes) — and every adapter
  implements the subset natural to it. `isBroker`/`isBrokerLog`/
  `isBrokerQueue`/`isBrokerDirect` are the structural checks.
- `MemoryBroker` implements all four in one process: the reference the
  contracts are written against, and what makes a multi-instance setup
  testable without infrastructure. The contracts are executable
  (`tests/broker/*Contract.js`) and run over the memory broker, the scaling
  backplanes (a first shared backplane contract: `MemoryBackplane` and the
  Redis adapter over its fake — which surfaced that the fake delivered
  synchronously inside `publish()`, as no real Redis does) and, from the
  adapter releases on, real servers.
- Adapter building blocks: `TopicTails` (one live reader per topic shared by
  every local read, catch-up joined without a gap or a duplicate, bounded
  memory per slow reader) and `encodeToken` (arbitrary names into a broker's
  alphabet, injectively — a room called `room:*` must never become a NATS
  wildcard subscription).
- Core seams, additive: `RpcServer.attach(transport, { session })` gives an
  attached client a vouched-for identity before the onConnect hooks run, and
  `{ request: { headers, url } }` restores a real one through the token
  carrier; `drain()` announces itself once as a `'draining'` event; a
  host-built client may set `spanKind`/`spanAttributes` for its call spans,
  and the server telemetry writer gains `withMessagingSpan` and the
  `wrpc.broker.deliveries`/`wrpc.broker.published` counters. The webrtc
  browser budget moves 46 → 47 KB for those telemetry bytes (PeerHost
  bundles the server writer).
- `compose.yaml` starts RabbitMQ 4, Kafka 3.9 (KRaft) and NATS 2 with
  JetStream next to Redis.


**Injectable `fetch` for the http/sse client transports (`options.fetch`)**
- `WrpcClient.connect(url, { transport: 'http' | 'sse', fetch })` lets the
  transport call an injected `fetch` instead of the runtime's global one,
  re-resolved on every open like `headers`/`meta`. The seam is for a Node
  process that talks wrpc to another wrpc server and wants undici's
  connection pooling, proxying, or a caching interceptor tuned for that
  traffic — without wrpc ever depending on undici (it stays uninstalled;
  the caller supplies the function). Not a way to reach arbitrary
  third-party REST APIs through wrpc: the http/sse transports still only
  call the one connected wrpc server.

**Backplane loss detection (`epoch`/`seq`, `backplane.gap`, `wrpc.server.backplane.gaps`)**
- Every backplane envelope carries the publisher's boot `epoch` and a
  per-channel `seq`; a receiver that sees the sequence jump within one
  epoch logs `backplane.gap` — `{ channel, instance, missed }` — and adds
  `missed` to the new `wrpc.server.backplane.gaps` counter. Redis pub/sub
  loses envelopes silently (a subscriber blip, an output-buffer eviction);
  the loss is now a number on a dashboard. Additive fields: an older
  instance's envelopes are delivered untracked; a new epoch resets rather
  than reports. At-most-once stays the contract — the rooms guide gains
  the three recipes for the cases that need more (a broker-backed
  subscription, a room-backed event log, an acknowledged `ask`).

**A multi-node bench and the Redis it needs (`bench/cluster-nodes.js`, `compose.yaml`)**
- `pnpm redis:up` starts a Redis (`compose.yaml`); with `REDIS_URL` set,
  `bench/cluster-nodes.js` forks N wrpc processes over that Redis (backplane
  + session store, bearer sessions) with M clients spread across them and
  measures cross-instance emit rate and latency, presence convergence after
  a join/leave storm, broadcast ask across instances, and an instance loss —
  its clients rehomed with their session token and no sticky routing, the
  presence count converging, the loss detector's count. 4 instances × 200
  clients: emit latency p50 2 ms / p99 4 ms across the broker, a 200-join
  storm converging in 6 ms, ask answered 200/200, 50 rehomed clients with
  50/50 sessions restored and 0 gaps. Without `REDIS_URL` it skips, so
  `pnpm bench` stays self-contained. CI gains a `redis` job
  (a Redis service) for `tests/scaling/redis.integration.test.js`.

**REST response headers and a cache policy (`http.headers`, `http.cache`, `context.http`)**
- The paper's "loss of intermediate HTTP caching" was a missing seam, not a
  property of the model: a mapped route can now declare static response
  `headers`, a handler (or hook) can shape the response through
  `context.http` — `{ method, url, headers, setHeader(name, value),
  status(code) }`, null on every non-REST transport and on packet-mode
  HTTP — and `http.cache: { maxAge, public?, staleWhileRevalidate?, etag? }`
  answers `Cache-Control`, a weak `ETag` and `304` on `If-None-Match`, on
  GET and HEAD (HEAD is now served by the GET route, RFC 9110 9.3.2). The
  policy is decided once the session is known and is the same function on
  every host (`cacheHeadersFor`): only a public procedure on a request that
  restored no session and set no cookie gets the declared policy; anything
  session-bearing answers `private, no-store` and no ETag. Transport-owned
  header names are refused. The fastify adapter applies both seams onto its
  `reply` and leaves ETag/304 to `@fastify/etag`. Introspection carries
  `headers`/`cache` only when declared.

**`createRedisSessionStore` (`@alexify/wrpc/scaling`)**
- An ioredis-shaped, injected session store — `get`, `set(key, value,
  'PX', ttl)`, `del`, `pexpire` for the sliding expiry — so a client that
  reconnects to another instance keeps its session and WebSocket traffic
  needs no sticky routing. The scaling guide gains an affinity table: with a
  shared store and a backplane only SSE channels stay pinned.

**Context takeover and async deflate (`perMessageDeflate.contextTakeover`, `.async`)**
- `contextTakeover: 'server' | 'client' | true` keeps a live zlib stream per
  direction per connection (`src/websocket/deflateContext.js`), so a message
  may reference the ones before it — the ratio the stateless default gives
  up, at ~160 KiB per direction per connection at the defaults (`level`,
  `memLevel` tune it). A peer's own `*_no_context_takeover` request is
  always honoured. `async: { threshold }` (256 KiB by default) runs the
  deflate and inflate of larger messages on zlib's threadpool instead of
  the event loop. Both go through per-connection ordering queues: writes
  issued behind an in-flight deflate wait for it, inbound messages are
  delivered in arrival order, `bufferedAmount` counts the queued bytes so
  the `send()` boolean and `'drain'` stay honest, and a fan-out over the
  async threshold still deflates once (the first recipient starts it, the
  rest wait on the same frame). `bench/deflate-context.js`: a repeated JSON
  event compresses 10.6× with a context against 1.1× without; a burst of
  100 × 252 KB frames stalls the loop for 328 ms synchronously and 2 ms
  async, at four times the throughput. Takeover members of a room compress per
  connection, the stateless default keeps the shared frame. Autobahn passes
  in both modes (`AUTOBAHN_DEFLATE=takeover node scripts/autobahn/run.js`).

**The call path, measured and trimmed (phase 1b of the paper's findings)**
- `bench/support/rpc-stacks.js` gains two rows: the same RPC path over the
  uws engine, and the own engine with `batch: true`. They answer the
  question the old table could not: with 64 calls in flight wrpc runs at
  95.8K over its own engine and 112K over uws against 129K for a raw uws
  echo — the JavaScript engine is ~17 % of the gap, the RPC layer and the
  client are the rest; client batching is worth as much as the engine swap.
- `pnpm bench:browser` (`scripts/bench-browser.js` + `bench/browser/calls.js`,
  `playwright-core` as a devDependency driving the installed Chrome) measures
  the client's call path where it ships, over an in-page echo on a
  `MessageChannel`. Chrome 152: 64 calls in flight 101,666 → 114,158 ops/sec,
  1024 in flight 90,665 → 104,864 (the table is in `docs/guide/performance.md`).
- Client call deadlines are one bucketed timer per client instead of a
  `setTimeout` plus three closures per call: one lane per distinct timeout,
  buckets of 1/32 of it (a call times out between its deadline and 3 % after,
  never before), settled calls leave their bucket at once so an idle client
  arms nothing. `bench/bench.js` call + server event round-trip 14.7K → 17.0K.
- `Client.isReady` (server side): true once `ready` resolved, so a call
  after the first skips the `await` and its microtask; `Context.uuid` is
  minted on first read; `Procedure.invoke` calls the handler directly
  instead of through `Promise.resolve().then()`; the dispatcher skips the
  span wrapper and its options object when telemetry is off, as the client
  already did; logger writers carry `debugEnabled` so the per-call debug
  entry is not built for a writer that drops it. The client settles a
  `callback` before the batch and heartbeat checks, without the `#dispatch`
  hop.
- Browser budgets raised with the measurement that earned them
  (`scripts/size.js`): main 19 → 20 KB, sse 20 → 21 KB, webrtc 45 → 46 KB.

**Fan-out frames encoded once (`Connection.sendPrepared`, capability `prepared`)**
- A room broadcast now hands every recipient ONE shared
  `{ text, frames, compress }` message (`Client.sendShared`,
  `ServerWsTransport.writeShared`): the built-in engine encodes the frame —
  and, with permessage-deflate, deflates it once per negotiated window — into
  the message's cache slot on first use and writes that buffer to every later
  recipient. `bench/send-path.js`: room fan-out ×50 went 102,997 → 637,248/sec,
  ×200 28,651 → 321,820/sec, and ×50 with deflate 2,708 → 101,609/sec (the
  36× compression cliff was N deflates per emit; it is now one per window).
  `WrpcSocket.sendPrepared?()` is an optional, feature-detected addition to
  the engine contract (`EngineCapabilities.prepared`; the contract suite
  exercises it when present), so third-party engines need no change.
- **Selective compression.** `perMessageDeflate: { filter: (req) => boolean }`
  decides per connection whether a peer's offer is accepted — compression for
  bandwidth-bound browsers, none for in-datacenter peers — and
  `{ compress: false }` on `server.to(room).emit()`, `client.sendEvent()`,
  `client.sendRaw()`, `client.send()` and `Connection.send()` sends one
  message uncompressed past the threshold. `WrpcSocket.send()` gains the
  optional second argument; sockets that ignore it compress as before.
- `Connection` option `coalesce` (default `true` for server connections, off
  for a bare `Connection`): the first write of an event-loop turn corks the
  socket and the next tick uncorks it, so a batch of N answers or a burst of
  events leaves in one `writev` instead of N syscalls. The `send()` boolean
  and `'drain'` are unchanged.

**WebTransport, experimental (`transport: 'wt'`, `@alexify/wrpc/wt`)**
- `connect(url, { transport: ['wt', 'ws'], wt: { serverCertificateHashes } })`
  runs the ordinary client over a WebTransport session (HTTP/3): every
  packet and stream chunk travels on ONE client-opened bidirectional
  stream — the control stream — under a five-byte length/kind header
  (`docs/reference/protocol.md#webtransport`), so calls, events,
  subscriptions with resume, binary streams with backpressure, heartbeat and
  reconnect all work unchanged and the WebSocket fallback is invisible. The
  transport is in the base client entry (no import for the fallback list;
  the browser budget went 16 → 19 KB for it, datagrams and the stream mux included); the session comes from
  `globalThis.WebTransport` or an injected `wt.WebTransport`. Declared
  headers and meta ride the connect URL as on ws; a `CONNECT` sends no
  cookies, so sessions need `bearerTransport()`/`payloadTransport()`.
- `@alexify/wrpc/wt` is the server half, and binds to no implementation —
  Node has no WebTransport of its own (`node:quic` is behind a compile-time
  flag and speaks no WebTransport): `attachSession(server, session, meta)`
  waits for the control stream, wraps the W3C-shaped session as a
  `WrpcSocket` (`WtSocket`) and attaches it through `RpcServer.attachSocket`,
  so a WebTransport client lands in the same `Server`, rooms, cluster and
  session store as a WebSocket one; `acceptSessions(server, sessions)` loops
  a host's `sessionStream()` (or any iterable); `fromFails(session)` and
  `fromQuico(req, res)` read the `CONNECT` request off
  `@fails-components/webtransport` and `quico` respectively (both
  devDependencies, exercised by `WRPC_WT=`-guarded integration tests),
  `failsRequestCallback` is the request callback a fails server needs, and
  `isWtSession` is the structural check. `idleTimeout` terminates a session
  that sends nothing — the liveness a host without its own session-end
  reporting (quico) lacks. Close codes carry over: 1001 on
  shutdown, 1002 on a framing violation, 403/408 on a refused session.
- **Binary streams on their own WebTransport streams.** Once both ends have
  announced it (each end's first message on the control stream is a KIND 2
  capabilities message), every `createStream()` on either side gets a
  unidirectional WebTransport stream: its chunks travel there, its `end()`
  is that stream's FIN and its `terminate()` a reset, while calls, events
  and subscriptions keep flowing on the control stream beside a large
  transfer instead of behind it. The receiver holds early chunks until the
  opening `stream` packet has passed and synthesizes the end only after the
  stream's own FIN, so ordering is what a WebSocket gave; a peer that
  announces nothing (an older peer, a wire codec) gets every chunk on the
  control stream as before. `ServerWtTransport` (registered as
  `ServerTransport.transport.wt`, which `attachSocket` now consults for
  `meta.kind`) is what lets the server side see a stream packet before it
  is serialized.
- **Unreliable events.** `sendEvent(name, data, { unreliable: true })` on
  the client, `client.sendEvent(...)` / `server.to(room).emit(...)` with the
  same option on the server, send an event as ONE WebTransport datagram —
  at most once, unordered, for state a later event supersedes (a cursor, a
  position) — and reliably wherever the transport has no datagrams or the
  packet does not fit in one, so application code is written once. A
  `Broadcast` picks per recipient and carries the flag across the
  backplane; `ask()` refuses it. The wire (`[KIND][packet]`) is in
  `docs/reference/protocol.md#webtransport-datagrams`; `ClientTransport`
  and `ServerTransport` gain an optional `writeUnreliable(text)` seam.
- `node:quic` was evaluated as a host on a custom Node build and does not
  qualify yet (it cannot send the WebTransport SETTINGS a client waits
  for); the findings are in the guide.
- The whole feature is marked `@experimental` and may change in a minor.

**Transport fallback on the first connect**
- `connect()` with a transport list now walks it on the FIRST connect too: a
  candidate whose `open()` rejects outright (no `WebTransport` in this
  runtime, a refused upgrade) hands over to the next one at once, with no
  reconnect budget to burn first; only the last candidate's rejection is
  `connect()`'s. Reconnect exhaustion falls through the list as before.
- `RpcServer.attachSocket(socket, meta)` takes `meta.kind` — what
  `Client.transportKind` and the log lines report for a socket that is not a
  WebSocket (`'wt'`).

**Shared Workers behind the `event` transport**
- `connect(url, { worker })` takes a `SharedWorker` (reached through its
  `port`), a dedicated `Worker` or a raw `MessagePort` as well as a
  `ServiceWorker` — the page side posts to `worker.port ?? worker`, and every
  client still gets its own `MessageChannel`.
- `WrpcClientProxy` also listens on the SharedWorker `connect` event and
  treats each page's port as the control bus `self` is in a Service Worker;
  both listeners are registered, no context sniffing.
- `WrpcClientProxy` takes a `url` option — the server the worker connects to,
  defaulting to the one derived from `self.location` as before.
- The proxy releases a port, and the answers parked on it, when the page
  closes it (the `MessagePort` `close` event; best effort in older engines).

**WebRTC: peer-to-peer wrpc (`@alexify/wrpc/webrtc`)**
- WebRTC ships stable, signaling included: the whole surface — `WrpcPeer`,
  `PeerLink`, `Mesh`, the link and the transports, the trust assertions and
  the signaling unit — is under the ordinary semver promise, none of it
  `@experimental`. The release gate the review set for it closed in this
  release, each item with its normative line in the protocol reference:
  reserved `peer`/`room`/`claims` in session data, a `members` roster for
  members only, no empty fragments and a `maxFragments` cap, a minimum
  negotiable message size, every `a=fingerprint` line bound by an
  assertion, a responder that gives up without ending the link, the
  goodbye's reason on the wire, the relay's limits, TypeErrors on water
  marks and on a closing channel, `maxBackpressure`.
- `WrpcPeer` — a router others call, a signaler to find them through, an
  RTC adapter to reach them with. Two browsers (or a browser and a Node
  process with an injected implementation) each serve a router and call the
  other's over ONE `RTCPeerConnection` carrying two negotiated data
  channels, one per client→host direction, so the ordinary `WrpcClient` and
  dispatcher speak across the link unchanged: calls, events, ask/respond,
  subscriptions with `lastEventId` resume, binary streams, heartbeat and
  reconnect. `PeerLink` is one peer, both directions (`remote`, `api`,
  `client`, `send`/`ask`/`createStream`); roles are by id order alone and
  `connect()` works from either side (the non-initiator knocks).
- `Mesh` (`peer.join(room)`) — everyone in a signaling room linked to
  everyone, with `broadcast()`/`ask()` as one `Broadcast` fan-out over the
  host room `mesh:<room>`, `respond()` covering members present and
  future, and a rebuild on a signaling reset. A member whose signaling
  connection dropped is only `away`: its link stays up until it leaves for
  real, comes back as another incarnation, or the link itself fails.
- Signaling: the structural `Signaler`/`RosterSignaler` contract
  (`isSignaler`, `hasRoster`), the built-in server unit
  `createSignalingUnit()` + `createSignalingHooks()` (relayed through
  `RpcServer.sendTo`, so it clusters with no extra state) and its client
  half `wrpcSignaler(client)` over any transport.
- Stable peer identity: `createSignalingUnit({ identity })` decides a
  connection's peer id — a user id from the session, say — from the context
  and the id the client proposed (`wrpcSignaler(client, { identity })`); the
  default stays the connection's client id. The id survives a signaling
  reconnect, so a `WrpcPeer`'s links do too (`reset` with `id === previous`
  keeps them). Each signaler carries one `instance` (`generateId` option),
  which tells two incarnations of one id apart: a signal from another
  incarnation abandons the stale link and relinks. `duplicate: 'replace' |
  'refuse'` decides a second connection under a held id; the first hears
  `replaced` (the peer emits it and closes). Rosters, `join`/`leave` and
  signals carry `instance` and the routable `address`, and `leave` a
  `reason` (`'left' | 'disconnect' | 'replaced'`).
- Trust assertions: `createSignalingUnit({ assertions: { key, ttl, issuer,
  claims } })` signs a JWS (compact, ES256, `typ: 'wrpc-rtc+jwt'`) per peer
  binding its id to the DTLS certificate fingerprint it dials with, and
  publishes its keys (`assert({ fingerprint })`, public `keys()`; the
  client half's `signaler.assert()`/`keys()`, `hasAssertions`). `WrpcPeer({
  assertions })` gets a token for every description it sends and verifies
  every one it receives — `sub` is the sender, `fp` is the description's
  fingerprint, `exp`/`iss` hold, the signature checks against the server's
  public key (rotation by `kid`) — before the link applies it and before
  `accept(from, room, { instance, claims })` runs; a redial's new
  certificate is verified anew, an ICE restart is a string compare. The
  verified claims are `link.claims`, and `PeerHost({ trust: 'assertion' })`
  requires them and exposes them as `context.session.data.claims`. Exported
  for both sides: `createAssertionVerifier`, `sdpFingerprint`,
  `normalizeFingerprint`, `isAssertion`, `AssertionError` (browser and
  Node), `createAssertionIssuer`, `generateAssertionKeys` (Node). The
  format is specified in the protocol reference.
- Bring your own data channel — the level under `RtcLink`, the `event`
  transport's arrangement for WebRTC: `connect(url, { transport: 'webrtc',
  channel })` speaks on an `RTCDataChannel` the application negotiated
  itself (a factory instead of a channel plugs the application's own
  recovery into the client's reconnect cycle), `RtcPeerTransport` takes a
  raw channel for a `PeerHost`, and `attachChannel(rpc, dc, { peer,
  headers, data, maxMessageSize })` from the Node barrel is the
  `attachPort` of WebRTC — an ordinary server, sessions and cluster
  included, reachable peer to peer. Under it, `RpcServer.attach(transport)`
  accepts any persistent transport that announces inbound traffic as
  `'packet'`/`'chunk'` events; the core stays free of any framing.
- The lower layers, all exported: the W3C-shaped `RtcAdapter` port
  (`createW3cAdapter`, structural checks — wrpc binds to no Node WebRTC
  package), `RtcLink` (perfect negotiation, trickle ICE, ICE restart,
  redial, configurable negotiated channel ids), the one-byte data-channel
  framing (`FrameEncoder`/`FrameDecoder`, fragmentation to the negotiated
  message size, documented in the protocol reference), `ClientRtcTransport`
  (registered as `WrpcClient.transport.webrtc`), `RtcPeerTransport` and the
  browser-safe `PeerHost` (`trust: 'link'` pseudo-sessions so
  `access: 'session'` procedures run on a peer).
- Peer telemetry: `WrpcPeer({ telemetry })` / `PeerHost({ telemetry })` take
  the server's injection — SERVER spans for what a peer answers, joined to
  the calling peer's CLIENT spans through the packet's traceparent,
  `wrpc.server.connections` under `wrpc.transport: 'webrtc'` — plus four
  instruments of the peer layer's own: `wrpc.rtc.links`, `wrpc.rtc.redials`,
  `wrpc.rtc.ice_restarts`, `wrpc.rtc.closes`. `RtcLink` emits `'restart'`
  with the outcome.
- A link's goodbye says why: `{ type: 'close', reason }` on the wire —
  `goodbye`, `refused` (a failed trust assertion, a `false` from `accept()`)
  or `gave-up` (the redial budget) — and both `PeerLink`s (and the `RtcLink`
  under them) emit `'close'` with a `{ reason, remote }` closure, kept on
  `link.closure`; `abandoned` is a close this side never sent, `unknown` a
  reason a newer peer named. `RtcLink.close(reason)` and `abandon(reason)`
  take it, and `wrpc.rtc.closes` counts by `wrpc.rtc.reason` and
  `wrpc.rtc.side` — a refusal, a give-up and a goodbye used to look the same
  from the other end.
- The webrtc browser entry also exports `defineRouter`, `procedure`,
  `tracked` and `createEventLog` — a browser peer defines its router with
  them, and the main browser entry leaves them out for its byte budget.
- Cluster: `cluster.send(clientId, name, data, { room })` and
  `RpcServer.sendTo()` / `Server.sendTo()` — one event to one client by id,
  on this instance or through the cluster's addressed command, optionally
  bounded by a room membership.
- Types: `rpc.d.ts`, the node-free server-core types (routers, sessions,
  rooms, `Client`, `Context`) shared by the Node surface and the browser
  peer types, and `ClientHost` — the host contract `context.server` is now
  typed as (see Changed).

### Changed (breaking)

- **Breaking — binary attachments are on by default between two 2.x
  ends.** A `Buffer`, typed array, `ArrayBuffer` or `DataView` anywhere
  in a call's arguments, result, event data or error details now leaves as
  the binary attachments frame (`0x00 01`, the Added entry above) and
  arrives as a `Uint8Array` — not as `{ type: 'Buffer', data: [...] }` or
  `{ "0": 137, ... }`, which is what `JSON.stringify` made of it in 1.0.
  What that changes: (1) a handler or listener that read `.data` or
  `Object.values()` off such a value reads a `Uint8Array` now; (2) a
  declared REST route's result with bytes answers `501` unless `codec.rest`
  is set. (SSE is unchanged: it speaks revision 1, bytes as 1.0's JSON.) It is
  **not** a wire break for a 1.0 peer: the frame is protocol revision 2,
  negotiated (the first Added entry), and a connection with a 1.0 client or
  server carries the JSON 1.0 sent — so during an upgrade the same handler
  sees a `Uint8Array` from a 2.x peer and the 1.0 object from a 1.0 one,
  and `client.revision` (on either end) says which. `attachments: false`
  makes an end speak revision 1 to everyone; a packet `codec` does the
  same by itself. See [Migrating from 1.0](#migrating-from-10).
- **Breaking — the ws client no longer puts `headers`/`meta` in the connect
  URL.** From Node they are real request headers on the upgrade (the built-in
  `WebSocket` takes `{ protocols, headers }`); from a browser — where no API
  can set a handshake header — they are `wrpc.h.` / `wrpc.m.` subprotocol
  carrier tokens (the budget is measured on that base64url text, a third
  longer than the JSON — about 1.5 KB of JSON for both bags; a JWT belongs
  in `bearerAuth`, outside it). What the client could not send it says
  only through its `logger`, off by default: `meta.oversize`,
  `declared.unsendable`, `declared.exposed`, `handshake.fallback`.
  The new `carrier` option (`'auto'` | `'protocol'` |
  `'query'`) brings the query back for an intermediary that mangles
  `Sec-WebSocket-Protocol`; `protocols: []` implies it. What changes for an
  application: a **new browser client against a 1.0 server pays a second
  handshake** (that server reads the query only, so the client, answered
  `wrpc.v1`, dials again with it — the first Added entry; `carrier:
  'query'` up front saves the round trip); a Node client's declared `cookie`/`origin` now arrive,
  being real headers no deny list applies to; `metaFormat: 'prefixed'` now
  shapes the ws wire from Node too; the client caps the two tokens **together**
  at 2048 bytes (the query was capped per parameter, against a server that
  measured it whole); and an `authorization` that ends up in the query is a
  `declared.exposed` warning. uWebSockets.js hosts: mind its 4096-byte limit
  on all request headers — see the [uws adapter guide](./docs/guide/adapters/uws.md#request-header-limit).
- **Declared headers: the deny list grew.** `forwarded`, `via`, `x-real-ip`,
  `x-client-ip`, `true-client-ip`, `cf-connecting-ip` and everything under
  `x-forwarded-` are now dropped from a peer-declared header bag, next to
  `cookie`/`host`/`origin` and the `sec-`/`content-`/`proxy-`/`x-wrpc-`
  prefixes. A page could previously ADD `x-forwarded-for` to
  `context.meta.headers` whenever no proxy had set one. `declaredHeaders` and
  `RESERVED_DECLARED` moved from `src/rpc/meta.js` to the Node-only
  `src/rpc/handshake.js` (neither was exported from the package).
- `Context.server` and `Client.server` are typed as `ClientHost | null`
  instead of `RpcServer | null`: the contract both an `RpcServer` and a
  WebRTC `PeerHost` satisfy (`router`, `rooms`, `getClient`, `to`, `except`,
  `broadcast`). Narrow with `instanceof RpcServer` to reach sessions, the
  cluster or `sendTo`. Runtime behaviour is unchanged; TypeScript code that
  reached `context.server.sessions` without a check stops compiling.
- `ServerEventTransport` (the `attachPort` transport) now exposes
  `connection`, so a MessagePort client is `persistent`: events,
  subscriptions and streams work over it as over a socket. A server that
  relied on a port client being request-scoped — one `Client` per call, no
  `onConnect` — sees one long-lived `Client` per port instead.
- **Breaking — under `cluster.secret`, a signed envelope must be counted,
  and a 1.x node's is not.** Every envelope a node signs now carries, inside
  the signed bytes, its counter (`seq`), the channel it is published on
  (`ch`) and its clock (`at`), and a receiver refuses one that repeats, sits
  on another channel, is further than `maxSkew` (30 s, new option) from its
  own clock, or has no counter at all — the Security entry below has the
  why. A 1.x node signs but does not count, so **a 2.0 node ignores a 1.x
  node** and a rolling upgrade of a cluster that uses `secret` splits in two
  until it completes: set `cluster: { secret, replay: 'accept' }` on the 2.0
  nodes for its length. (The other direction is additive: a 1.x node
  verifies the HMAC over the whole envelope, new fields included.) Clusters
  without `secret` are unaffected, and so is `cluster.encryption`. The nodes
  of a signed cluster now need clocks within `maxSkew` of each other.
- **`generateId` on `RpcServer`/`Server`, `WrpcClient` and `PeerHost` is
  validated strictly.** A value that is not a function, or a function that
  answers something other than a non-empty string of at most 255
  characters, is a `TypeError` at construction — as it has been on every
  option added since 1.0 (`SseChannels`, the broker adapters, the
  signaler). 1.0 ignored such a value silently; 1.x reported it through the
  logger as `event: 'options.generateId'` and fell back to uuid v4, with
  the note that 2.0 would throw. That log event is gone with the fallback.

### Upgrading from 1.0

Clients and servers upgrade **in any order, with no flag**: the protocol
revision is negotiated, and a 2.x end speaks revision 1 to a 1.0 peer —
bytes as 1.0's JSON, labels by the carrier 1.0 reads, the SSE channel
reference as one opaque string. What is left to do:

1. **Bytes during the upgrade**: a handler or listener that receives bytes
   sees a `Uint8Array` from a 2.x peer and 1.0's `{ "0": … }` /
   `{ type: 'Buffer', data }` object from a 1.0 one until the last peer is
   upgraded; `context.client.revision` (server) and `client.revision`
   (client) say which a connection is.
2. **Several instances behind one address, over HTTP**: an HTTP client keeps
   what one answer told it, and a frame it then sends to a 1.0 instance is
   refused — the client takes the hint, speaks revision 1 again and resends
   those packets once as JSON, so nothing is lost, but each such call costs
   a second round trip. To spare it while a 1.0 instance is still in the
   pool (or to make a rollback to 1.0 free), deploy the 2.0 ones with
   `attachments: false` — they then answer `wrpc-version: 1` and nobody is
   sent a frame. Drop the flag once the pool is all 2.0. (A WebSocket is one
   connection to one instance and needs nothing.)
3. **A page's `headers`/`meta` on a WebSocket** ride as subprotocol tokens,
   which a 1.0 server does not read. A page that offered `wrpc.v2` and was
   answered `wrpc.v1` dials once more with the connect-URL query 1.0 reads
   (`handshake.requery`, and `declared.exposed` naming every header that is
   now in the URL) — but a 2.x server deployed with `attachments: false`
   answers `wrpc.v1` too, and is redialled for nothing, and a page that
   itself sets `attachments: false` offers `wrpc.v1` alone and is never
   redialled (`handshake.ambiguous`). Pages that must reach a 1.0 server set
   `carrier: 'query'`; pages whose labels must stay out of URLs set
   `carrier: 'protocol'`.
4. **A rooms backplane or a cluster** has no handshake to negotiate on. The
   same `attachments: false` on the 2.0 instances keeps their envelopes
   JSON while a 1.0 instance subscribes — it drops a `wrpc-bin:` envelope
   without a word. And under **`cluster.secret`**: deploy 2.0 with
   `cluster: { secret, replay: 'accept' }` while a 1.x node is still in the
   cluster — without it the 2.0 nodes refuse the 1.x nodes' envelopes
   (`cluster.replay`, reason `unsequenced`) and each half sees only itself.
   Drop both once the last 1.x node is gone.
5. **TypeScript**: `context.server.sessions`, `.cluster` and `.sendTo` need
   `if (context.server instanceof RpcServer)` (or a cast) — the type is the
   `ClientHost` contract now.
6. **`@alexify/wrpc/ws` directly**: `WebsocketServer` logs through
   `globalThis.console` by default (it had no logger); `logger: false`
   restores the silence, `logger: pino` routes it. An `RpcServer` wired to
   it by hand with `attachments: false` passes `protocols: ['wrpc.v1']`.
7. **`generateId`**: a bad value is a `TypeError` at construction now (it
   was ignored in 1.0, logged in 1.x) — fix the option rather than catch
   the error; a valid generator behaves exactly as before.

### Changed
- **Docs: the project is presented as wRPC — Web RPC.** 2.0 serves one
  router over WebSocket, HTTP and REST, SSE, WebTransport, WebRTC, a worker
  port and a message broker, and the site, the README, `llms.txt`, the og
  image and `package.json#description` still described a WebSocket RPC
  library. The name in prose is now **wRPC**; the package, the `wrpc` CLI,
  every wire name (`wrpc.v2`, `x-wrpc-*`) and the classes keep their
  spelling. The home page has sixteen tiles — WebTransport, WebRTC,
  brokers, encryption, compression, bytes as bytes and "upgrade in any
  order" among them — and a "one router, every transport" table that a
  guard keeps equal to the client guide's matrix. The why page compares
  wRPC with tRPC, Socket.IO, gRPC/Connect, the Bytecode Alliance's wRPC (an
  unrelated project of the same name) and webrpc, every cell sourced; the
  guides that listed transports list all of them.
- **WebTransport and WebRTC are measured end to end.** `bench/transports.js`,
  four new rows in `bench/rpc-comparison.js` and `pnpm bench:browser
  transports` run the same Server and client over a real HTTP/3 session
  (`@fails-components/webtransport`) and a real data channel
  (`node-datachannel`, and Chrome's own), next to a raw echo over the same
  stack and a WebSocket on the same machine — gated like the integration
  tests (`WRPC_WT=fails`, `WRPC_RTC=node-datachannel`), skipped with the
  reason otherwise. The numbers and how to read them are in
  [Performance](./docs/guide/performance.md#across-transports).
- **The benchmarks are charted, and wRPC is measured against more
  neighbours.** Every comparison on the performance page has a bar chart
  before its table — wRPC in the brand green, the rest in gray, a metric
  switch, best first — and the home page shows the RPC-framework one. The
  charts read `docs/.vitepress/theme/benchmarks.json`, which a guard keeps
  equal to the printed tables. `bench/rpc-comparison.js` gained a gRPC row
  (`@grpc/grpc-js` unary over HTTP/2, the `.proto` loaded at runtime), and the
  new `bench/http-comparison.js` loads wRPC's two HTTP paths next to fastify,
  express, tRPC's standalone adapter and bare `node:http` with autocannon, as
  fastify/benchmarks does. Over a WebSocket wRPC leads the frameworks with
  calls in flight and at 10 KB; over plain HTTP it answers 0.9× fastify's
  requests and 1.2× express's — said on the page, with why.
- **An HTTP request costs wRPC about half what it did.** Under
  `bench/http-comparison.js`'s load the two HTTP paths answered ~35,000
  requests a second, 0.58× fastify; they now answer ~61,000, 0.9×. A profile
  of that load put a fifth of the server's CPU in `Client#destroy`: the
  HTTP transport closes as its answer is written, the dispatcher released the
  call only after, so every request built an `Error('Client disconnected')`
  — a captured stack — to abort the call that had just answered. A call is
  now released the moment its answer is written, and the reason is built
  only when something is still in flight. The rest, each measured: a
  packet-mode body is parsed once, not twice; `receiveBody` listens on the
  request instead of `for await` (node's own stream destroyer still answers
  an oversized body with its 400); `meta.headers` is a fast-mode
  null-prototype copy where a `__proto__: null` literal made a dictionary;
  the per-client close listener is `on` and a flag, not `once`; a declared
  route's path skips the per-segment decode when nothing is escaped, an
  absent query string skips `URLSearchParams`, and a body is handed to
  `JSON.parse` as text. Each cites `bench/http-call.js`, new: it drives
  `handleHttpCall` with a stub where the socket would be, and the core went
  from 85K to ~320K requests a second on it. `bench/http-headers.js`, also
  new, prices the default headers at about a tenth of `node:http`'s own
  ceiling — they stay on. One thing a handler can see: on HTTP, `ctx.signal`
  is no longer aborted once the call has answered — as on a WebSocket; a
  request that goes away before its answer still aborts it.
- **What the AMQP adapter reads is checked against amqplib.** Every member
  the adapter reads off a channel or a connection must exist on amqplib's
  own `ConfirmChannel` / `ChannelModel` (a devDependency), not only on the
  suite's fake — which had a `closed` amqplib has none of, and hid a
  retry that published three copies on a dead channel.
- **The interop suite fails in CI when the published 1.0 is missing.**
  Without the `wrpc-v1` alias every interop case skipped — the one that
  guards the alias included — and the run passed green. Under
  `WRPC_INTEGRATION_STRICT` (now set on CI's `test` job, as on the broker
  jobs) a missing alias is a failure; a local run without it still skips.
  The matrix gained this review's cases: SSE with bytes both ways, a page
  against a 2.x server without frames and a page that offers `wrpc.v1`
  alone, a worker port under a packet codec, and 2.x and 1.0 instances
  behind one HTTP address.
- **Connections are counted by the protocol revision they speak.**
  `wrpc.server.connections` carries `wrpc.revision` (`1` or `2`) beside
  `wrpc.transport`, so who is still on 1.0 during an upgrade is the `1`
  series rather than a guess — a worker port or a WebTransport session whose
  revision is settled after it opened moves from one series to the other —
  and each connection that settles on revision 1 is a `revision.peer` debug
  line. Every change of a server transport's revision goes through
  `ServerTransport#setRevision`, which emits `'revision'`; an HTTP request's
  revision is settled before its client exists. `rpc.revision` and
  `context.client.revision` are in the server and rooms guides.
- **A WebRTC message larger than `maxBackpressure` goes on an empty
  channel.** The cap counted the message itself on top of what was queued,
  so one message past it closed a channel that held nothing — the comment
  over the check promised the opposite, and WebTransport and the WebSocket
  engine let it through. Only what is already queued counts now.
- **A WebTransport session cut off for not reading is a warn line.** Past
  `maxBackpressure` the session was terminated with only `socket.error` and
  `wt.close` at debug, where the WebSocket engine says `ws.backpressure` at
  warn. It is `wt.backpressure` now (`buffered`, `max`), at warn.
- **Bytes as deep as a direct send carries them cross the cluster as bytes.**
  A backplane envelope wraps the packet, or a question's `args`, up to two
  levels deeper than a packet holds its data, and the frame's depth limit
  was counted from the envelope: bytes 31 levels deep in a node-to-node
  question or answer — which a direct send delivers — reached the other
  node as `{"0":…}`. A backplane envelope's frame reaches two levels
  further (`ENVELOPE_DEPTH`), encoding, decoding and the HMAC's re-encoding
  alike.
- **A cluster node isolated by its clock is named.** A node whose clock
  sat outside `maxSkew` had every envelope refused as `stale` while
  `healthy` stayed true and `fetchClients` came back complete without it —
  one `cluster.replay` line a `presenceTimeout`, with no measure of the
  skew. The line carries `skew` (ms) now, and three refusals in a row emit
  `'degraded'` with `{ instance, reason: 'skew', skew }` — `'recovered'`
  with `{ instance }` once it is heard again.
- **What `cluster: { replay: 'accept' }` lets through is counted and said.**
  The option exists for a rolling upgrade from 1.x and should be dropped
  once the last 1.x node is gone — but the envelopes it accepted were
  neither counted nor logged, so nothing showed when that was. They are
  `wrpc.cluster.verifications` with outcome `unsequenced`, and a
  `cluster.unsequenced` line at info once per sender a `presenceTimeout`.
- **A refused backplane or cluster envelope is a warn once, then debug.**
  `cluster.unsigned`, `cluster.badsig`, `cluster.encoded` and
  `cluster.sealed` were a warn per message — fifty unsigned envelopes,
  fifty warns — and so were `*.unsealed` and `*.open` of the sealing
  envelope on the backplane and the cluster. They are a warn once per
  sender and reason a `presenceTimeout` (as `cluster.replay` was), and once
  per reason and channel in ten seconds on the envelope, debug in between;
  the memory behind them is capped, as an unsigned envelope names whatever
  sender it likes.
- **`subscribe.refused` clips the peer's id.** The line carried the
  subscription's `id` as the peer sent it — 100 000 characters gave a
  100 048-character warn. Ids are bounded at 255 now (the packet rule), and
  this line clips it to 128 like every other peer-supplied text in a log.
- **`revision.mismatch` is said at warn once, then at debug.** It is a
  configuration error — a hand-composed engine selecting `wrpc.v2` for a
  server that reads no frames — and the same on every connection, so it was
  a warn per connection.
- **The logging guide catalogues every `event` wrpc writes, and a test keeps
  it so.** `docs/guide/logging.md` promised "every line an operator would
  want an alert for" and listed about a hundred of some 240 names: none of
  the broker adapters' lines (`broker.<adapter>.*` — the ones that say a
  consumer stopped consuming), most of `rtc.*`, the rooms, backplane and
  cluster failures, the SSE channel lines, the client's escalated errors.
  They are all there now, by component, with their level and what they
  mean. A guard in `tests/package/consistency.test.js` reads the event
  names out of `src/` and fails on one with no row — and on a row whose
  event is gone — so a log line cannot be added or renamed without its
  documentation. `docs/guide/telemetry.md` lost four wrong statements with
  it: a heartbeat timeout records **nothing** on `wrpc.client.heartbeat.rtt`
  (it said "counted as `timeout`"; the signal is the `heartbeat.timeout`
  line and an `attempted` reconnect), `wrpc.server.sessions` has six
  operations and the gauges are seven (both said five), and
  `wrpc.transport` also takes `wt` and `broker`.
- **`RpcServer`: one `#identify` where five entry points each spelled out
  who a request is (internal).** An SSE channel's GET, a packet POST, a
  REST call, a host-delegated route and `attach({ request })` each built
  the declared data, the session-restoring thunk and the client's meta by
  hand, and two of them repeated the safe-method CSRF rule. They share one
  private method now, and the rule lives only there. No behaviour change.
  Two things caught up alongside: `RpcServer.attach({ meta })` normalizes
  the meta it is given like every other entry point's — frozen, `headers` a
  null-prototype copy, the rest defaulted — so `{ headers }` written by
  hand is enough (typed `Partial<ClientMeta>`; a non-object is a
  `TypeError`), and `RpcServer#limits` is typed with the `compression` and
  `attachments` fields it always returned (`NormalizedCompression`).
- **Broker adapters share one leaf instead of four copies (internal).**
  `src/broker/adapter.js` now holds what Redis, NATS, RabbitMQ and Kafka
  each spelled out themselves: the header names a redelivery carries, the
  id factory, a refused `log.read` and a position-checked one (three
  variants of the same wrapper, one of which differed only by accident),
  the checks `consume` and `listen` open with, and what happens to a
  delivery whose handler threw. The delivery object itself stays per
  adapter — how a message is settled is where the brokers really differ.
  No behaviour change: the four contract suites and the live brokers run
  the same before and after; about 220 lines fewer. The RPC binding's two
  ends likewise read and build a session frame through one `frameBody` and
  one `sessionFrame` in `src/broker/rpc/frames.js`, where each had its own
  (`bench/broker.js`, the rpc session rows, level before and after). And a
  type caught up with its runtime: `ClientBrokerTransport.write(data,
  options?)` takes the `{ compress: false }` it always honoured.
- **WebRTC: `PeerLink` has a file of its own, and `WrpcPeer`'s internal
  methods are private (internal).** `src/webrtc/peer.js` held three state
  machines; `PeerLink` — the link's life, the redial and knock cycle — is
  `src/webrtc/peerLink.js` now, re-exported from where it was. It and
  `Mesh` used to be handed the whole peer and call public methods marked
  `@internal` — `signal`, `stamp`, `verifyDescription`, `released`, `held`
  — which were never in the types and could be called all the same, to
  desynchronize it. They are `#private`, and what a link or a mesh needs
  is a narrow port the peer builds over them. `escalate` stays public. One
  `deferred()` (`src/webrtc/ids.js`) instead of two. No change of
  behaviour: the WebRTC suites pass with one test rewritten, the one that
  called `peer.signal()` directly.
- **WebRTC fan-out: the message is prepared once for every link.**
  `Mesh.broadcast` — `PeerHost.to(room).emit` — serialized its payload once
  and then did everything else per link: an emit to 32 peers was 32 UTF-8
  encodes of the same string and, under compression, 32 deflates of the
  same bytes. A data channel cannot share a frame (each link has its own
  message size), but everything before the fragments is common:
  `RtcPeerTransport.writeShared` + `ChannelCodec.sendShared` keep the UTF-8
  and one compressed body per codec id in the shared message, and only
  fragment per link. `bench/rtc-fanout.js` (new), per recipient over 32
  links: 16 KB compressed 37.7 → 2.2 µs, 16 KB plain 10.3 → 1.7, 512 B
  0.51 → 0.14 plain and 9.1 → 0.44 compressed; an emit to exactly one link
  pays 0.2 µs for it. An asynchronous codec is awaited once and each link
  keeps its own send order around it; a codec that throws is asked once per
  emit and the message goes plain; a slot a WebSocket engine filled (a room
  mixing both) is left alone. The webrtc browser entry's budget is 58 KB
  (was 57), for this and for the mesh's re-linking.
- **WebTransport: one channel core for both ends (internal).** `WtSocket`
  (the server's socket) and `ClientWtTransport` were mirror copies of the
  same channel — the capabilities exchange, compression and its ordering,
  the stream mux wiring, datagrams, the byte accounting, the graceful
  close — and every change of it was two edits that could disagree. That
  part is `src/webtransport/channel.js` now (browser-safe: callbacks, no
  `node:events`); the two classes are adapters that keep what is theirs —
  events, `pause()`, the idle timer, the log and the close codes on the
  server; the open lifecycle, the wire codec and the encryption seam on the
  client. No change of behaviour beyond the fix above: the suites of both
  ends, the shared channel contract included, pass unchanged, and a
  200-byte packet costs what it did through a socket (570 ns to send,
  295 ns to receive, before and after). The main browser entry is 0.5 KB
  larger for it (27,424 B of its 27 KB budget): the core carries what only
  the server uses.
- **WebTransport stream mux: measured, and one decode removed.** The new
  `bench/wt-streams.js` times the per-chunk paths `bench/wt-framing.js`
  stops short of. An outbound chunk decoded its stream id twice — once to
  find the stream, once more only for the payload offset, which is one
  byte read: `StreamMux.chunk()` is 13 % faster (867K → 980K ops/sec at
  1 KiB). Two further candidates were measured and left alone, with the
  numbers in the bench file's header: re-framing an inbound read from a
  header cached per stream (13 % of the re-frame at 1 KiB, 7 % at 16 KiB —
  the payload copy is the cost) and an idle timer that keeps a timestamp
  instead of re-arming (55 ns a read, behind an option that is off by
  default).
- **`@alexify/wrpc/deflate`: a codec prepares its dictionary once.** The
  pure-JS encoder allocated its window and 128 KB of hash heads on every
  call and hashed the whole dictionary again each time, so a 108 B event
  cost 11 µs — most of it the fill — and a 2 KB callback 32 µs against a
  4 KB dictionary and 116 µs against a 32 KiB one: the codec that exists
  for small frequent messages on a browser's main thread paid for the
  dictionary per message. `createDeflateCodec` now keeps the window, the
  dictionary's chains and a scratch region, built on its first message; a
  call copies the message in, runs the same pass, and the next call first
  puts back the hash slots the last one wrote. Same bytes — a thousand
  messages through one codec are each compared with a fresh `deflateRaw`,
  at three levels, with and without a dictionary. `bench/deflate-js.js`,
  the new codec rows: the event 10.9 → 1.4 µs, the callback 32 → 13 and
  116 → 13 µs; a message over 8 KiB takes the one-shot path as before.
  The public `deflateRaw` is unchanged. One codec holds about 0.2 MB plus
  five bytes per dictionary byte: one per page or process, not per
  connection. The entry is 4.4 KB (budget 5).
- **Broker RPC sessions and feed tails say when a broker loses frames or a
  reader cannot keep up.** Why a session ended was in the log and nowhere
  on a graph: `wrpc.broker.rpc.session.ends` counts every end by a closed
  `wrpc.broker.reason` (`gap`, `peer_gap`, `undecodable`, `send_failed`,
  `idle`, `replaced`, `bye`, `closing`) — the sequence numbers of a gap stay
  in the log line and the peer's `wrpc-reason`. A frame lost on the
  SERVER's way out is one only the client can see: its goodbye now carries
  `wrpc-reason: gap`, and the server ends the session as `peer_gap`, at
  warn, where it used to read as a routine `bye`. And a `TopicTails` reader
  that falls `highWaterMark` entries behind had its buffer dropped and went
  to `range()` without a sign: `onLag(topic, readers)` hears of it — once
  per fall, nothing while everybody keeps up — and the four adapters log it
  as `broker.tail.lag` (info).
- **Docs: a heading with a badge is announced as its text.** A section
  heading carrying a `since 2.0` badge and an explicit anchor had a
  permalink whose `aria-label` was the heading's raw source — a screen
  reader read out `<Badge type="info" …/> {#webrtc}`. The label is now
  `Permalink to "WebRTC (since 2.0)"`.
- **The examples are linted, formatted and checked against the package.**
  `examples/` — what a reader copies first — was outside lint and format,
  and nothing ran it, while the entries it requires (`webrtc.js`, `wt.js`,
  `auth.js`) were reshaped on the way to 2.0. Its scripts are lint and
  format targets now, and `tests/examples.test.js` compiles each one and
  checks every name it takes from a root entry against what that entry
  exports: a rename no longer leaves an example that throws on its first
  line.
- **The Redis session stores are tested against a real Redis.**
  `createRedisSessionStore` and `sealedStore` over it were only ever run on
  in-repo fakes, which accept an expiring `SET`, `PEXPIRE` and `SET … XX`
  whatever they are handed. `tests/scaling/redis.integration.test.js` (CI's
  `redis` job) now checks them on the server: the row's TTL and its slide
  on `touch`, an update that does not bring back a deleted session, that
  neither the token nor the state rests in Redis under `sealedStore`, and
  that a key rotation moves the row — one per token, still expiring — and
  signs nobody out.
- **Coverage is held per file where the code is new.** The global
  thresholds are an average, and a new adapter at 80% branches hid behind
  three hundred well-covered files. `pnpm test:coverage:floors`
  (`scripts/coverage-floors.js`, a step of CI's `test` job) checks every
  file of the six directories new in 2.0 against its directory's floor —
  set just under today's weakest file, with one named exception — and a
  floor only ever moves up.
- **Tests wait for what they assert, and watch as long as a real broker
  needs.** The suites had seventeen copies of `waitFor` in three signatures,
  most of them a count of polls — which stretches under load and still fails
  a slow machine; they are one deadline-based helper now
  (`tests/helpers/wait.js`, 5 s or `WRPC_TEST_TIMEOUT`). Three positive
  assertions that slept a fixed time first wait for their event instead.
  And the queue contract's "nothing more arrives" windows scale with the
  harness: against a real broker an acked message was checked for 50 ms —
  shorter than any redelivery — and is now watched for the broker's own
  redelivery time (`ackWindow`), so a lost acknowledgement fails the live
  suite instead of passing it. (Negative control: with the ack dropped and a
  400 ms redelivery, the 50 ms window passes and the scaled one fails.)
- **CI's test run cannot hang on a leak.** `pnpm test:ci` is
  `test:coverage` with `--test-timeout=300000 --test-force-exit`, and it is
  what the `test` job runs: a suite that leaves a listener or a timer behind
  now fails in minutes with a summary, where it used to sit until the job's
  own timeout. `pnpm test` and `test:coverage` are unchanged, so a leak stays
  visible locally. The Kafka suite registers every broker's `close()` right
  after it is opened, and the live Kafka suite warms the broker — one
  throwaway group join and round trip, tried twice — before its first
  contract case, so a broker that has just come up no longer fails the run.
- **A durable feed opens and signs an entry once, not once per
  subscriber.** `TopicTails` made a topic one broker read for all its local
  subscribers, and each of them then opened the sealed entry and signed its
  resume token again — the same bytes, N times. `brokerFeed` now remembers
  both per entry: the opening by the entry the live tail shares, the token
  in a small FIFO per feed. `bench/feed-fanout.js` (new), 1000 subscribers,
  per subscriber-entry: with `secret` 2.34 → 0.84 µs, with `encryption`
  4.67 → 0.71 µs at 0.2 KB and 5.71 → 0.74 µs at 2 KB, with both 6.69 →
  0.91 µs — against 0.7 µs for a feed with neither. `decode` is still each
  subscriber's own (a decoded object is never shared between connections;
  the bench's `json` rows are that cost), and so is a catch-up page. One
  visible change: an entry that does not open is logged and counted
  (`broker.feed.refused`, `wrpc.broker.refused`) once, by the subscriber
  that opened it, where every subscriber of the topic used to report it.
- **`attachBrokerRpc().healthy` knows when its listeners are deaf.** It was
  `true` until `stop()`, whatever happened to the broker — an instance whose
  service consumer had been cancelled stayed in rotation, answering nothing.
  The function `direct.listen()` resolves with may now carry a `healthy`
  getter (`DirectStop`, optional — the structural check is unchanged and a
  custom broker without it reads as healthy), and the binding's `healthy` is
  `false` while either of its listeners says so. Redis: the service's
  `BLPOP` or its presence lease is failing, or the connection reports
  itself down — and back to `true` when they work again. NATS: the
  subscription reported an error, or the connection closed. RabbitMQ: the
  consumer was cancelled, its channel closed, or the connection is lost.
  The last two do not recover by themselves: an unhealthy binding there is
  the signal to restart the instance.
- **A compression codec that fails is said, and counted.** A message is
  never lost to compression — a codec that throws sends it plain, a frame
  that does not inflate is refused and answered — which is exactly why a
  dictionary that stopped matching, or a codec out of memory, showed up
  nowhere but in the traffic. Every such failure is now counted
  (`wrpc.compression.failures`, by `wrpc.compression.carrier` and
  `wrpc.compression.direction`) and logged as `compression.failed` once per
  carrier, direction and codec: the three encode paths of an HTTP answer,
  an SSE encoder stream (which used to end the response without a word),
  a WebTransport session, the rooms and cluster envelopes, the broker RPC
  binding. A socket frame that does not inflate carries its `codec` and the
  `code` in `frame.refused` — `ERR_BUFFER_TOO_LARGE` is `maxMessage`,
  anything else the bytes. `encodeIfSmaller`/`decodeOrNull` take an error
  receiver; `RpcServer#compressionFailed` is the seam the attachers report
  through, `WtSocket` takes `onCodecError`. A WebRTC data channel stays
  silent on purpose (per-frame, and in a browser bundle); nothing is added
  per message — the counter is touched on the failure path alone.
- **WebTransport: an unreliable datagram the session has not kept up with
  is dropped, not queued.** `WtSocket.sendUnreliable` wrote to the
  session's datagram sink without counting what it had not taken yet. On
  the two hosts wrpc runs against that sink is synchronous and nothing
  accumulates; on a W3C-shaped host whose sink holds its promise under
  congestion, a room emitting positions `{ unreliable: true }` would have
  queued stale ones without bound — the opposite of the option's promise.
  Past 64 datagrams in flight a further one is dropped and still answered
  `true` (false would re-send it on the control stream, behind the same
  congestion), `wt.datagram.dropped` is logged once per session and the
  total rides the session's `wt.close` line; `droppedDatagrams` reads it.
  The protocol reference says a sender SHOULD drop rather than queue.
- **WebTransport: `close()` delivers what was sent before it.** A session
  close resets every stream, and both ends closed the session at once: the
  last callback after `drain()`, the event sent before a kick and a
  client's `flush()` were lost on `wt` and delivered on `ws`, so a
  `['wt', 'ws']` fallback list was not invisible. A graceful `close()` on
  either end now closes the control stream first — which resolves once its
  queue was taken — and the session after it with the code, bounded by the
  new `closeTimeout` (1000 ms; `attachSession`, `WtSocket`, the client's
  `wt` options). `'close'` still fires synchronously on the closing end.
  The end that reads the stream's end gives the session close 200 ms to
  arrive, so the code it reports is the closer's rather than its own 1000.
  `terminate()` is immediate, as before.
- **ws engine: `close()` delivers what `send()` accepted, with or without
  context takeover.** A message whose deflate runs off the loop (context
  takeover, or `async` past its threshold) waits in an outbound queue with
  everything sent behind it, and `close()` dropped that queue before
  writing its Close frame — so `send(x); close()` delivered `x` on a plain
  connection and silently lost it on one with takeover: the answer of the
  call that ends a session, the event that says why a client is being
  kicked. The Close frame now takes the queue's tail; nothing new is
  accepted meanwhile, and `closeTimeout` bounds the whole close — a queue
  that has not drained by then is dropped with one `ws.close.dropped` line
  (`frames`, `bytes`) and the Close goes out. `terminate()`, a close for a
  protocol violation or a limit, and a Close the peer sent first drop the
  queue at once, as before. A behaviour of the stable `./ws` engine, hence
  under Changed: code that relied on `close()` discarding queued writes
  wants `terminate()`.
- **A sealed fan-out builds its plaintext once.** Under session encryption
  every recipient of a broadcast has its own key, so the frame cannot be
  shared — but the plaintext inner frame can: the kind byte and the text's
  UTF-8 were rebuilt from the same string for every sealed recipient.
  `SealedSocket.sendPrepared` now builds it once per emit, on the shared
  message, and seals it per recipient (`SecureChannel.sealInner`); each
  recipient still gets its own nonce and ciphertext. Per recipient, in
  `bench/encryption.js`: 2.76 → 2.68 µs at 64 B, 3.61 → 3.22 at 1 KB
  (−11 %), 14.5 → 9.9 at 16 KB (−32 %) — the saving is the copy, so it grows
  with the message; 10 000 recipients × 16 KB is ≈ 99 ms an emit where it
  was ≈ 145. A broadcast held for a client still in its handshake is sealed
  from the text when the handshake completes, as before.
- **Tests: the broker adapters' recovery branches run against faults the
  fakes now inject.** A JetStream consume that rejects (`failConsume` on the
  NATS fake), a Redis server refusing `XREADGROUP` and `BLPOP` for a moment
  (the fake's `fail` hook), a RabbitMQ `basic.cancel` (`cancelConsumer` on
  the AMQP fake) — the branches where `healthy` goes false and comes back,
  and the lines that say so, are covered where they used to be reachable
  only against a live broker. The Kafka fake's comment on a handler that
  throws says what the real clients do and what the fake does.
- **Broker bindings log through the server's writer, and three events are
  named by their family.** `attachConsumers` and `attachBrokerRpc` defaulted
  their logger to the console, so a pino-configured server saw a dead
  letter on the raw console without `event`, `queue` or `id`; they use
  `rpc.log` now (`logger: false` still silences them). `feed.decode`,
  `feed.refused` and `channel.error` are `broker.feed.decode`,
  `broker.feed.refused` and `rtc.channel.error` — the prefix every other
  line of their family carries — before any of them is released.
- **README's Exports table is whole again, the size tables are current, and
  the headlines quote the budget.** Two Exports rows (`wrpcFastify`/
  `findUwsApp`, `createWrpc`) had been overwritten with size numbers; the
  size tables in README and the browser guide are regenerated from
  `pnpm size` with the `deflate`, `encryption` and broker rows added; the
  headline sizes (README, the docs home, `llms.txt`, the performance and
  WebTransport guides) quote the budget CI enforces rather than a number
  that drifts, and the guides link the measured table. A package test holds
  the tables' budget column to `scripts/size.js`.
- **`http.compression.async` is validated by the one normalizer every
  `async` knob shares.** `{ threshold: '64kb' }`, `{ threshold: 0 }` and
  `async: []` landed silently on the 256 KiB default; they are TypeErrors
  now, as on the socket codecs. The permessage-deflate `async` stays
  lenient on purpose (the `./ws` engine must not import the negotiation
  module) and the compression guide says so. The pure-JS deflate directory
  keeps one `toBytes`.
- **CI's NATS job runs JetStream, a missing client fails a service job
  instead of skipping it, and the images are pinned.** A GitHub service
  container cannot be given a command, so CI's NATS ran without `-js` and
  the log, queue and feed suites skipped — green and untested; the job
  starts `compose.yaml`'s service now, the one place the flags live.
  `WRPC_INTEGRATION_STRICT=1` (set in the four service jobs) turns "client
  not installed" from a skip into a failure. Images are pinned to a minor
  in CI and compose alike (Redis 7.4, NATS 2.11, RabbitMQ 4.1, Kafka 3.9.1),
  the workflow declares `permissions: contents: read`, and the lint job
  has a timeout.
- **SECURITY.md knows about the cryptography and the new parsers, and
  says which line is supported.** The scope names `src/encryption/` (nonce
  reuse, cross-layer opening, distinguishable `OpenError`s, downgrade,
  replay), the parsers of hostile bytes beyond the WebSocket engine
  (WebTransport framing, the pure-JS inflater, attachments frames, WebRTC
  framing and trust assertions, broker resume tokens and sealed messages),
  and says `@experimental` subpaths are in scope; a "documented limits"
  paragraph points at what the encryption does not protect. The version
  table says `2.x` is supported and `1.x` is not (no maintenance branch),
  and a package test guards the table and the scope list.
- **The types and the runtime are checked against each other both ways, on
  every subpath.** The package test compared six barrels one way (a runtime
  export the types never declared); it derives every subpath under both
  conditions from `package.json#exports` now and checks both directions —
  and found two: `ClientWtTransport` was declared as an exported class the
  barrels never export (it is a type now, reached through
  `WrpcClient.transport.wt`), and `@alexify/wrpc/deflate` exported an
  `isPromise` helper its types never named (gone).
- **The server half of WebTransport logs a session's death.** After
  `attachSession` nothing was written: a refused handshake, a frame that
  would not read, a silent peer, a session the host failed — none of them a
  line. Every session has a `wt` child logger bound to its peer now
  (`attachSession`'s `logger`, the server's by default, what
  `acceptSessions` hands down): `wt.refused` (403/408), `wt.violation`
  (`code`), `wt.idle`, `wt.session.error`, `wt.mux.refused`, a
  once-per-session `wt.mux.fallback`, and a debug `wt.close` with the code
  and the peer's reason clipped.
- **A broker RPC session's end is logged at the level its reason
  deserves, and a frame for a lost session leaves a debug line.** Every
  `broker.rpc.session.end` was debug, so a broker losing frames (a sequence
  gap, an undecodable frame) was as quiet as a goodbye; those are warn now,
  an idle client info, the routine ends stay debug. A frame for a session
  this instance does not hold answers the same bye it always did and says so
  as `broker.rpc.session.unknown` — at debug, because any participant can
  send those in a loop.
- **A key provider that throws is an error line with the error, under
  its own event — not a refusal without a reason.** On the rooms backplane,
  the cluster channel, a broker feed or consumer and the sealed session
  store, a provider that threw while a message was being opened used to
  produce a warn without `reason` or `err` (a "vault unreachable" looked
  like a peer's bad envelope). It is `backplane.keys`, `cluster.keys`,
  `session.keys`, and `broker.refused`/`feed.refused` with reason `keys`,
  at error with `err`; a refusal's `*.open` line carries the `kid` when it
  is one; and a plaintext session row adopted under `acceptPlaintext` is a
  `session.adopt` info line — what to count down before turning it off.
- **A sealed request the server refused is a typed client error, with the
  status the calls can act on.** The sealed `fetch` threw "answered in
  plaintext (N)" and every call in the request failed `503`, so a device
  with a wrong clock (`409`), a retired pinned key (`400`) and a server that
  now requires encryption (`426`) all looked like an outage. The client
  emits `EncryptionRefusedError` (`code: 'ENCRYPTION_REFUSED'`, `status`, a
  message that says what to check) and the calls fail with that status —
  for that closed set only, since the outer status is unauthenticated;
  anything else stays `503`. On SSE a sealed-layer `409` never closes the
  channel (that is the plain transport's "channel gone"), and a stale open
  rejects with the typed error instead of reconnecting forever. The errors
  reference lists the sealed statuses and the `encryption` close reasons.
- **A refused session handshake says who, why, and at the level it
  deserves — and is counted.** `encryption.refused` on a socket carries the
  `peer` (a child binding), a `kid` or `protocol` only when it is shaped
  like one (else its length — peer text stays out of the line), and a
  failure on the server's side — a key provider or the `authorize` hook
  that threw — is an error line with `err` under its own reason (`keys`,
  `hook`) rather than a peer's `handshake` at debug. A new counter,
  `wrpc.server.encryption`, counts handshakes established and refusals by
  `wrpc.kind` (`ws`, `wt`, `http`) and `wrpc.outcome`.
- **Trace context on a broker message rides as `traceparent`/`tracestate`.**
  The publisher wrote the packet's field names (`tp`/`ts`) into the message
  headers, which no consumer that is not wrpc reads; it writes the W3C
  header names now, and the consumer reads them first (`tp`/`ts` still
  read, for a message an earlier publisher left in a topic). The packet
  fields on the wire are unchanged. The telemetry guide also stops promising
  B3 or Jaeger propagators: the fields carry the W3C keys only.
- **`wrpc.server.backplane.gaps` is labelled by `wrpc.channel.kind`, not
  by the room's name.** The counter carried `wrpc.channel` — a room name, a
  peer-chosen and unbounded value, which is a cardinality bomb in any
  metrics backend. It carries `wrpc.channel.kind` (`room` or `broadcast`)
  now; the exact channel and the count stay on the `backplane.gap` log line.
  (The counter is new in this release, so no dashboard breaks.)
- **Tests: one log recorder that keeps a child's bindings, one metrics rig.**
  `tests/helpers/recorder.js` answers `child()` with a writer over the same
  entries with the bindings merged in — the copies it replaces answered
  `this`, so a line's `component` or `peer` never reached an assertion;
  `tests/helpers/metrics.js` is the in-memory OpenTelemetry rig the WebRTC
  telemetry test carried. The suites the observability work touches next use
  them; the rest migrate as they are touched.
- **The bench rows and the guide's numbers price what actually runs.** The
  sealed fan-out row measured the bare AEAD per recipient (`bench/encryption.js`)
  and the guide quoted it: 10 000 × 1 KB "≈ 25 ms". A recipient's
  `SecureChannel.seal(text)` — the inner frame, the counter nonce, the
  header — is 36 ms; the bench has that row now, a 64 KB binary chunk (27
  µs) and the NK handshake (0.4 ms, the default pattern — the guide said
  NN's 0.3), and the guide says so. A mesh broadcast is "serialized once",
  not "single-encode": utf8, compression and fragmentation run per link
  (`mesh.js`, the WebRTC guide, `scripts/size.js`). The pure-JS deflate
  encoder re-hashes its dictionary on every call, and its comment and
  `bench/deflate-js.js` (4 KB and 32 KiB dictionary rows: 34 and 138 µs on
  a 2 KB callback) say so.
- **The broker feed's resume, gap and snapshot scenarios run on the Redis
  adapter, not only on the reference broker.** They live in one spec now
  (`tests/broker/feedSpec.js`, the shape of the adapter spec), replayed over
  the `MemoryBroker` and the fake Redis server — the reference and an
  adapter can no longer drift apart unnoticed on what a feed promises.
- **A raw channel's `maxMessageSize` is validated where it is given.**
  `ClientRtcTransport`, `RtcPeerTransport` and `attachChannel` refuse a
  value that is not an integer between 1024 and 262144 — negotiation's own
  floor and ceiling — with a TypeError at construction (and at `open()`),
  rather than a framing error at the first write or a scratch buffer of
  whatever size was typed. (SEC-3; WebRTC ships stable, so the TypeError
  lands before the release.)
- **The compiled-serializer fast path does not walk a result for bytes
  where no attachments frame could leave.** Under `attachments: false` (or
  a packet codec) the dispatcher used to run `hasBytes` over every result
  before its compiled serializer — a walk that costs about what the
  envelope surgery saves on a large result (`bench/serialize-callback.js`
  gained the row). `Client.attachments` says whether bytes would leave as a
  frame on that connection; the walk runs only when they would.
- **`rekeyAfter` is a per-deployment constant, and said to be one.** The
  rekey interval of a Noise session travels in no handshake message, so a
  client and a server that disagree fail at the first rekey — exactly that
  many messages in, as a plain decrypt error. Both ends default to the same
  2^20 out of one module (asserted), the option's JSDoc on both ends, the
  guide and the protocol reference say it is not negotiated, and the
  client's `encryption` object exposes its `rekeyAfter` read-only so a
  deployment can compare the two.

- `@alexify/wrpc/encryption` is `@experimental` **whole**: the subpath's
  types, every `encryption` option it feeds (the server's and the client's,
  `rooms`/`cluster`, the broker bindings, `sealedStore`),
  `Client.encryption`, `encryptionKey()`/`encryptionRequired`,
  `attach({ encrypted })`, and the session-encryption, sealed-request and
  broker-sealing wire formats — the fifth carve-out next to telemetry, the
  engine port, WebTransport and the brokers
  ([Stability](./docs/reference/stability.md#experimental-carve-outs)). The
  formats may change in a minor until they have been reviewed against real
  deployments; `consistency.test.js` keeps the stability page, CONTRIBUTING
  and `llms.txt` in step with `exports`.
- `http.compression` / `sse.compression`: `level` and `memLevel` moved into
  the coding they tune — `encodings: [{ encoding: 'gzip', level, memLevel }]`
  — and are a `TypeError` at the top level (nothing of this was released).
- Wire names that said "deflate" while carrying any codec are neutral
  (nothing of this was released): the capabilities key `deflate` → `enc`
  (WebTransport, WebRTC `caps`), `KIND_TEXT_DEFLATE` / `KIND_BINARY_DEFLATE`
  → `KIND_TEXT_COMPRESSED` / `KIND_BINARY_COMPRESSED` and
  `StreamParser.deflate` → `.compressed` in `@alexify/wrpc/wt`, the WebRTC
  header's DEFLATE bit → COMPRESSED. Byte values are unchanged.
- `@alexify/wrpc/deflate` is 3.8 KB min+gzip (was 4.5): it takes the
  dictionary id from a leaf instead of the whole negotiation; its budget
  goes 5 → 4. The main browser entry's goes 23 → 24 for the codec list
  (+0.4 KB, measured 23.1), sse 24 → 25.
- The platform deflate codec (`compression: true` on WebTransport, WebRTC,
  the broker binding, the backplane envelopes and a Node WebSocket client)
  compresses at zlib level **3** instead of 6: the knee of the curve — at
  27 KB 46 µs for 3,351 B against 118 µs for 3,196 B, and the same bytes
  under ~400 B (`bench/algorithms.js`). `deflateCompressor({ level: 6 })`
  is the old behaviour.
- `ClientEventTransport.getInstance` is deprecated. It still returns the
  class-level singleton it always did, but `connect({ worker })` no longer
  uses it — construct one with `new WrpcClient.transport.event(url)`.
  `WrpcClient.transport.event` is now typed as that constructor.

### Fixed
- **A cancel that arrives while `onResponse` hooks run no longer answers the
  call a second time.** The call stayed registered until its hooks settled,
  so a `cancel` in that window aborted it and sent a 499 after the result
  had gone out; an answered call is now released as its answer is written.
  And an empty packet-mode POST is a malformed packet — one
  `packet.malformed` warning and the id-less 500 — where it used to throw
  inside the router and be logged at error level as `http.failed`.
- **A connection refused by `authenticate` no longer resets the reconnect
  backoff.** A hook that throws synchronously runs inside the transport's
  `'open'` emit, where the ws transport is still settling its open, so the
  `terminate()` the failure forces can only start a close handshake — and
  the `'close'` comes when the server answers it. If that took longer than
  `reconnect.stableAfter` (which defaults to `minDelay`), the stability
  window counted the refused connection as proven and zeroed the attempt
  count: the backoff restarted at `minDelay` (`10, 20, 10, 20, 40` on a
  slow CI runner), and with a close slow enough every time it never grew
  and `retries` never exhausted. A connection that fails its credential —
  or its restore — now stops the stability window before it reports the
  close; a test drives a transport whose forced close always arrives late.
- **A finished `WrpcWritable` lets go of its transport, and a server's
  downloads no longer lock a connection's uploads out.** Every writable
  arms a `'close'` listener on its transport — so a disconnect mid-stream
  sets `closed` and releases a parked `'drain'` — and nothing took it off
  again: a long-lived connection held one listener (and one writable) per
  stream it had ever carried, and a `WrpcClient` printed
  `MaxListenersExceededWarning: Possible close memory leak` from the 11th
  (`node bench/support/transport-worker.js ws`, 60 sequential 16 MiB
  uploads: 52 warnings, 62 listeners) — in 1.0 too. The listener comes off
  once the stream is finished: ended or terminated, with no `'drain'` still
  owed to a producer, which the close listener stays to release if the
  transport dies first. A stream that is still open notices the disconnect
  as before; one already finished stays `closed: false`. The server-side
  `Client.createStream()` also kept every writable in `client.streams` for
  the connection's life, where the `maxStreams` cap counts what the peer
  announced: once 256 downloads had gone, every later upload on that
  connection was answered `429`. The map holds the peer's streams only now —
  `getStream()` is never handed this end's own writable, and the typing is
  `Map<string, WrpcReadable>`. `WrpcReadable` waits on its own events
  only and had no such listener.
- **WebTransport: a session on `@fails-components/webtransport` no longer
  logs `datagrams.writable is deprecated`.** The session check of
  `attachSession` (`isWtDatagrams`) read the legacy `datagrams.writable`
  getter before looking for `createWritable()`, and that host warns — and
  creates a writable — on the read. The factory is tested first now, as the
  datagram writer already did, so the getter is read only by a host that
  has nothing else; such a host validates and sends as before.
- **`@alexify/wrpc/query` type-checks in a project without Node types.**
  Its declarations imported the Node barrel (`index.d.ts`) for seven names
  `client.d.ts` declares, so a browser-only TypeScript project without
  `@types/node` got some 40 errors (`node:http`, `Buffer`) for importing it —
  in 1.0 too. They import `client.d.ts` now, and a guard type-checks every
  browser-reachable entry (`browser`, `sse`, `query`, `auth`, `deflate`,
  `encryption`, `webrtc`) with no Node types at all.
- **A sealed delivery whose key provider threw is retried, not
  dead-lettered.** A consumer under `encryption` dead-lettered the message
  with `400 Sealed delivery refused`, unprocessed, on the provider's first
  failure. A provider that throws is this service's own blip: it is
  retried like an unknown key id — `503` under the binding's `retry` —
  before it dead-letters.
- **AMQP: a direct listener the server cancelled, or whose channel closed,
  comes back.** It went `healthy: false` for good, and a send to its
  address was taken and delivered nowhere. It re-opens now as a queue
  consumer does — a fresh channel, its queue declared and bound again,
  with a backoff, each failed attempt logged `broker.amqp.direct.reopen` —
  and `healthy` is true again once it is in place.
- **AMQP: a paused consumer stays paused across a re-open, and the
  backplane hears again after a cancel.** A consumer whose channel the
  server closed during `pause()` came back consuming, and delivered what
  was sent during the pause; the re-open respects the pause now and
  `resume()` starts it. The backplane's consumer, cancelled by the server
  (its queue deleted, its node gone), took the cancel for a closed channel
  — which it was not — and the rooms went deaf without a line. It is
  logged `broker.amqp.cancelled` and its channel closed, so
  `backplane.rebind` brings it back.
- **A session store that fails is a `503`, not a `403` — so a broker
  delivery retries it.** A connection whose token restore threw
  (`session.restore`) went on without a session, and a `session` procedure
  answered it `403` — which a consumer in token mode dead-letters at once:
  one blip of the store sent deliveries to the dead-letter queue
  unprocessed. Such a connection answers `503` now (a subscribe:
  `Session store unavailable`), which the binding's `retry` takes;
  `Client#sessionUnavailable` says which it is. A token that names no
  session is still `403`.
- **NATS: a feed reader's consumer is reaped 30 s after its reader dies, not
  347 days.** The ephemeral consumers of a log read and its catch-up carry
  `inactive_threshold`, which the adapter passed in nanoseconds to
  `consumers.get()` — and that takes milliseconds and converts them
  itself, so the server was told 3·10¹⁶ ns. The in-repo fake converts as
  `@nats-io/jetstream` does now, and the suite reads what the server
  would be told.
- **AMQP: a retry or a dead letter on a consumer channel that died writes
  one copy.** A settlement publishes its copy (the retry, the dead letter)
  and then acks the original; the two were retried together, under a
  `channel.closed` amqplib's channel does not have — so on a consumer
  channel that had died the ack kept failing and every round published
  again: three copies of one delivery. The publish is retried alone now,
  while the channel is still the consumer's, and the ack runs once after
  it; a channel gone by then hands the original back itself — one more
  delivery, never one more copy. The suite's fake channel took an ack on a
  closed channel silently, as amqplib does not, and that is how no test
  saw it.
- **A WebSocket closed while its inflate queue holds the socket reads its
  peer's Close.** A burst of compressed frames pauses the socket until the
  inflates drain; a `close()` meanwhile dropped the queue but left the
  socket paused, so the peer's Close went unread and the connection ended
  at `closeTimeout` with `1006`. Dropping the queue resumes what the hold
  paused (an application's own `pause()` stands).
- **The `.d.ts` files describe what the runtime has.** `ServerTransport`
  gains `revision`, `attachments` and `setRevision`, the port transport
  `max` and `negotiate`, `buildHeaders` its third argument (`revision`), and
  the server `Client` its `attachments` getter; `attachPort`'s comment no
  longer says a page's `wrpc:connect` carries `v` — a wrpc page sends none.
  The parity guard of `tests/package/consistency.test.js` now compares
  MEMBERS too: every public member of `ServerTransport` and its transports,
  the server `Client`, `RpcServer` and `WrpcClient` must be declared on its
  d.ts class, the few the core calls on itself named in the test.
- **The engine contract says that `socket.protocol` decides the revision.**
  The core reads it once at attach — `wrpc.v2` is revision 2, anything else
  revision 1 — so an adapter that never set it served every client at
  revision 1 without a word. `docs/reference/engine.md` and `engine.d.ts`
  say so, and the engine contract checks that the server-side socket's
  `protocol` is the subprotocol the handshake selected, on both engines.
- **The broker binding negotiates the revision; a stateless request holding
  bytes is answered.** A session's `hello` and `welcome` now say whether
  each side reads framed messages (`wrpc-version: 2`), and a session sends
  a frame only to a side that said so — two ends whose `attachments`
  disagreed used to send each other frames the other refused unread, a
  `408` per call. A stateless request is revision 1 both ways: its body is
  read as text and its answer was always JSON, yet the client sent a frame
  whenever the arguments held bytes, and the call timed out even between
  two ends with the defaults. Its bytes now travel as 1.0's JSON.
- **WebRTC negotiates the revision, per half of a peer.** Two `WrpcPeer`s
  whose `attachments` disagreed (`host: { attachments: false }`, or a
  client half with `attachments: false`) sent each other frames the other
  refused unread, and a call holding bytes was never answered. Each
  description now carries `caps.f` — bit `1` this peer's host reads framed
  messages, bit `2` its client does — and each half sends a frame only where
  the other peer's matching half said so. `PeerHost#revision` is what a peer
  announces for its host. Over a raw channel there is no handshake: the two
  applications set `attachments` alike, as they agree on compression.
- **WebTransport negotiates the revision.** It was "always revision 2", so
  two ends whose `attachments` disagreed sent each other frames the other
  refused unread — a call holding bytes timed out (`408`) where the same
  pair over a WebSocket settled on revision 1. Each end now says in its
  capabilities message whether it reads framed messages (`f: 1`) and sends a
  frame only once the peer said so and it reads them itself; until then a
  packet's bytes leave as 1.0's JSON. `client.revision` and the server's
  `context.client.revision` say what was settled.
- **An answer whose form follows `Accept` says `Vary: Accept`.** A packet-mode
  or conventional REST answer is a frame for a request that names
  `application/octet-stream` and JSON otherwise, and carried no `Vary` for
  it: a shared cache could hand one caller's frame to another that reads
  JSON. It is added (joined onto `Vary: Origin` and `Accept-Encoding`)
  wherever the server can answer a frame; a server under
  `attachments: false` or a packet codec does not vary on it.
- **WebTransport delivers what the peer sent before a graceful close, under
  an asynchronous codec too.** A channel stopped reading its control stream
  at four inflates in flight — a browser's `DecompressionStream` answers
  asynchronously — so a peer's last burst stayed unread in the stream, and
  the session close that follows a graceful close resets the stream and
  drops what it holds; what had been read was dropped by the shut. The
  reader now stops on BYTES held (1 MiB read and not yet delivered), not on
  a count, and on the session's graceful end both ends let the channel
  deliver what it read (`closeTimeout` at most) before shutting it.
- **`acceptSessions` checks the per-session options at the call.** A bad
  `maxBackpressure`, timeout, stream cap or compression codec was accepted
  and then failed every session it attached — each client saw `Not
  connected`, `onError` a `TypeError` per session. They are checked once,
  where `acceptSessions` is called, by the same check `attachSession` runs
  before a handshake.
- **A `WtSocket` whose option is refused leaves no timer behind.** The idle
  timer was armed before the channel was built, so an option the channel
  refuses (an unknown compression codec) threw its `TypeError` — and
  `idleTimeout` ms later the timer read the channel that never was: an
  uncaught `TypeError` that ended the process. The timer is armed once the
  channel exists.
- **`upload()` of a blob uploader runs once.** A second call wrote into the
  stream the first had ended and waited for a `'drain'` that never came —
  a promise that never settled. It rejects at once now; create another
  uploader for another upload.
- **The worker proxy opens one upstream connection, and answers its pages
  when it is lost.** Pages whose first packets arrived together each started
  a connect — three tabs, three sockets to the server — and when the
  upstream closed under a call, the page heard nothing until its own
  `callTimeout`: the proxy's client answers only its own calls, and a page's
  went up as raw packets. `open()` is single-flight now, and on the
  upstream's `close` every page's call in flight is answered `503` and every
  subscription ended with the same error.
- **An HTTP client that sent a frame to a server that reads none sends it
  again as JSON instead of timing out.** The revision an HTTP client learns
  from `wrpc-version: 2` was never lowered, so behind one address shared by
  2.x and 1.0 instances — or after a rollback to 1.0 — every call holding
  bytes that landed on a 1.0 instance was refused before it was read (an
  id-less `500`) and ended in a `408` after `callTimeout`. A frame answered
  by wrpc without `wrpc-version: 2` now lowers the client to revision 1 and
  the same packets go once more as JSON; an answer with no packet in it (a
  proxy's error page) changes nothing.
- **A worker port under a packet codec no longer opens with a malformed
  packet.** The page's first `ping` — the one naming its revision — was
  JSON text whatever the client's `codec`, and a server attached to the
  port decodes everything with its own: `packet.malformed` on every
  connect, and an id-less `500` the page heard as an error. The ping goes
  through the codec now and its `pong` is read back through it, so the page
  still learns it talks to a 2.x end and still says goodbye on `close()`.
- **The Autobahn runner no longer calls a truncated run a pass.**
  `node scripts/autobahn/run.js` graded whatever cases the report held, and
  the fuzzing client writes a report even when it gives up half-way — one
  connect to the echo server that times out (an emulated image on a busy
  Docker VM) ends the whole suite. Such a run printed "all cases passed" on
  262 of 517 cases. The runner now reads the client's output as it goes: a
  lost connection, or a report with fewer cases than were started, fails
  the run, and a pass says how many cases it stands on ("all 517 cases
  passed").
- **Kafka feeds: a resume storm is queued, and identical pages are one
  read.** A catch-up page is a consumer group of its own (the KafkaJS shape
  has no manual assignment) — a connection, a JoinGroup, seconds of a
  coordinator's time — and after a deploy every resuming client opened one
  at once: hundreds of groups joining together. `createKafkaBroker` takes
  `maxCatchUp` (4): that many pages are read at a time, the rest wait first
  come first served, and a page that fails hands its turn on. Pages asked
  for with the same topic, resume token and size — a room that lost one
  instance — share a single read. Latency under a storm is the trade; the
  option is validated (a positive integer).
- **Docs: what a retry delay means on RabbitMQ, and how to drain a
  dead-letter queue.** The AMQP adapter republishes every retry to one
  `<queue>.retry` queue with a per-message expiration, and RabbitMQ expires
  only the head of a queue — so under the *default* policy (exponential,
  full jitter) a retry due in 300 ms can wait behind one due in 8 s. The
  guide advised a "uniform" schedule without saying the default was not
  one; it now says the delays are a lower bound there, gives the policy
  that makes them exact (`backoff: { base, max: base, factor: 1, jitter:
  false }`), and that the retry queue is classic — durable, not replicated.
  The consumers guide gained "Draining a dead-letter queue": the two
  headers a dead letter carries, where to alert, and why a message moved
  back verbatim goes straight to the dead-letter queue again (it still
  carries `x-wrpc-attempt`) — re-drive by publishing a new one.
- **A mesh makes a lost edge again.** `Mesh` linked a member when it
  joined and never looked back: once a link gave up — its redial budget
  spent, a goodbye to the link that was not a leave of the room, an
  `accept()` that refused — the two peers stayed in the room unlinked for
  good, and `broadcast()`/`ask()` went around the member without a word.
  The mesh keeps the roster now, and an edge to a member still on it is
  dialled again: after `minDelay` (1 s), backing off with full jitter to
  `maxDelay` (60 s), then every minute while the member stays — no attempt
  count, since a refusal arrives as a close like any other. `'unreachable'`
  (`{ id, attempts }`, and `mesh.unreachable` in the log) says once per
  outage that the pace has reached that floor; `'join'` fires again when
  the edge is back. `peer.join(room, { relink })` sets the pace or, with
  `false`, restores the old behaviour. A member that left, a mesh that
  left, and a member that was only `away` when its link went are not
  dialled.
- **WebRTC port: `send()` must copy, and the contract says so; the
  declarations match the runtime.** The framing layer writes every fragment
  of a message into one reused buffer and hands `channel.send()` a view of
  it — which relies on `send` copying synchronously, and copying the view's
  own offset and length. A browser and node-datachannel do; neither the port
  contract, its types nor the wrapper advice in the guide said so, and the
  shared contract suite sent only whole-buffer views, so a wrapper doing
  `Buffer.from(view.buffer)` passed it and corrupted every multi-fragment
  message. The contract is stated (`src/webrtc/port.js`, the JSDoc of
  `RtcDataChannelLike.send`, the guide) and tested
  (`tests/webrtc/portContract.js`, against the fake and, by hand,
  node-datachannel). Types: `PeerHostOptions.introspection` takes
  `'session'` and `{ access, schemas }` as the runtime does;
  `FrameEncoder.encode`/`encodeText` answer the fragment count;
  `FrameDecoder` has `compressed` and `push()` says whether its result is
  still deflated; `FramingError` codes include `'inflate'`; `WrpcPeer#log`
  is declared.
- **WebTransport client: `highWaterMark`, `lowWaterMark`, `maxBackpressure`
  and `maxMessage` in the `wt` bag of `connect()` take effect.** The
  transport read those four from its constructor's options only, and
  `connect()` builds the transport with none — so the documented
  `connect(url, { wt: { highWaterMark } })` was ignored and the defaults
  applied. They are read per open, from the same merged bag as
  `compression` and `closeTimeout`; a bad `maxBackpressure` there rejects
  `open()`.
- **`@alexify/wrpc/wt`: the types caught up with the runtime, and a
  throwing `onError` no longer rejects `done`.** `acceptSessions` calls
  `onError(error, null)` when the session SOURCE fails, which the type did
  not admit (`session: WtSession`) — so the natural handler,
  `(error, session) => session.close()`, threw there, and that throw
  rejected the `done` promise documented as always resolving: an unhandled
  rejection. `onError` is typed `WtSession | null`, and one that throws is
  logged as `wt.onError`. Also typed now: `WtSocket.send(data, { compress })`,
  `WtSocket.streamControl(packet)`, and `frame()` with the compressed kinds
  3 and 4 it has always written.
- **`rooms.compression` and `rooms.encryption` are validated on an instance
  without a backplane, `rooms.backplane` is refused, an unknown `rooms` key
  warns.** The rooms envelope was only built once a backplane existed, so a
  single-instance server accepted a codec name the platform lacks or a
  keyring that is not one and found out on the day a backplane was added;
  and `rooms: { backplane }` — the compression guide's own snippet — was a
  silent no-op (the backplane is a top-level option): a TypeError now, and
  any other unknown key a `rooms.option` warning. The guide's snippets and
  the wire-format reference are brought to the code (the data-channel
  header's COMPRESSED bit, the five WebTransport frame kinds, the PeerHost's
  real `maxCalls` default, the WebTransport example's manual fallback, the
  `auth` import the WebTransport guide's snippet needed).
- **`createRedisBroker({ client: new Redis() })` type-checks again — and
  every injected client type is held against the real package.** The
  Redis client interface spelled each stream, sorted-set and `set` command
  with exact arguments; ioredis declares them as stacks of overloads, which
  no single signature is assignable from, so the documented use was a
  TypeScript error (ten of twenty-six members). Those commands are
  `(...args) => Promise<any>` now, in `RedisBrokerClient` and the session
  store's client alike, and the tsd suites hold the real `Redis`, kafkajs
  `Kafka`, Confluent `KafkaJS.Kafka`, NATS connection and amqplib
  `ChannelModel` types against the interfaces they are meant to satisfy.
- **`wrpc.rtc.assertions` says why a trust assertion was refused.** The
  counter read a `reason` no `AssertionError` ever had, so every refusal
  was `invalid` and a substitution (`signature`, `fingerprint`, `subject`)
  could not be told from a clock or a rotation (`expired`, `kid`). It
  carries the verifier's code now; the telemetry guide says which outcomes
  are security signals. Redials are counted where they happen, and a
  `signaling.undeliverable` is a debug line (a trickled candidate that
  crossed a `leave` is a routine race).
- **A connection that dies on an engine leaves a line.** The uWebSockets.js
  engine ignored the logger the `Server` shell handed to `attach()` (its own
  default was `false`), so `uws.dropped` went nowhere whatever the shell was
  told; it takes the attached writer now unless built with its own, and the
  fastify and express adapters pass the server's. A permessage-deflate
  failure on the way OUT was an `'error'` nobody may be listening to; it is
  `ws.deflate`, the mirror of `ws.inflate`. And a socket's `error` under a
  client is a debug `socket.error` line beside the engine's own.
- **A broadcast flood during a client's Noise handshake no longer costs
  it the connection.** A sealed socket held everything sent before the
  handshake in one queue of 256 and closed the connection past it — so a
  busy room closed every client that was still connecting. It offers
  `sendPrepared` now: a shared (broadcast) message before the handshake is
  held under its own bound of 256, past which the rest is dropped for that
  client, counted, and said once as `encryption.queue.dropped` when the
  handshake completes; a direct send flood still closes (`1008`, `queue`).
  After the handshake every recipient seals its own copy, as before.
- **The rooms backplane's per-channel publish counters no longer grow with
  every room name an instance ever published to.** The `seq` table of loss
  detection kept one entry per channel forever (300k unique rooms held ~38
  MiB). It is two generations of `rooms.maxTracked` channels now (16384 by
  default; the hot path is still one get and one increment); a channel
  evicted and published to again starts a new count under a suffixed epoch,
  `<epoch>.<n>`, which a receiver already reads as a restart — never a
  false gap. `maxTracked` must be a positive integer.
- **`sendTo` carries bytes to a client on another instance.** A cluster
  command envelope was JSON, so a `Uint8Array` in the event's data arrived
  on the other node as the `{"0":…}` object JSON makes of it, and `sendTo`
  still answered `true` — the natural 1:1 relay of a `createSealer` payload
  broke only in production, with two instances or more. An envelope whose
  application payload holds bytes now leaves as the binary envelope the
  rooms backplane already uses (`wrpc-bin:` + the attachments frame, or the
  same frame inside a sealed one): `sendTo`/`cluster.send`,
  `cluster.sendEvent`, the question and the answers of `cluster.ask`, and
  the answers a broadcast `ask` collects from other instances. Under
  `cluster.secret` it is signed over the frame's bytes — verified by
  encoding the decoded envelope again — with the same counter, channel and
  clock as a JSON one, and a signature made for one form does not verify
  as the other. Presence and room commands are never walked for bytes;
  `attachments: false` keeps every leg the JSON of 1.0. `cluster.bytes` is
  now only what a `Cluster` constructed without the core's envelope logs
  when it has to refuse (`false`) rather than mangle.
- **Worker proxy: an answer for a tab that left is dropped, and a tab's
  release cancels what it was waiting for upstream.** A `callback`, `data`
  or `end` whose id no port waited for — the tab closed, or unsubscribed
  — was broadcast to every other tab (a private answer handed around, and
  a feed nobody read fanned out); it is dropped now, while events and
  server-opened streams still reach every tab. A closed tab's calls ran on
  and its subscriptions kept streaming for the life of the connection:
  releasing a port sends `cancel` for its calls and `unsubscribe` for its
  subscriptions. The page transport's `close()` posts a `wrpc:close`
  goodbye before closing its port — to an end that named a revision on the
  port's first ping and pong, a 2.x one: a 1.0 proxy reads every message as
  a packet and throws on it — so an engine that never fires the
  `MessagePort` close event releases a tab of a 2.x worker too; an upstream
  close answers what the pages were waiting for and forgets every id.
- **The connect URL's two declared bags share ONE query budget, as the
  server measures it.** Each bag was capped on its own, so two that fit
  separately — with whatever query the url already carried — were sent
  together past the server's limit, where the WHOLE query is dropped
  silently on the side that cannot see it. Headers are declared first,
  then meta, against one 2048-byte budget over everything after `?`
  (the encryption marker of a WebTransport session included); what does
  not fit is refused with `meta.oversize { carrier: 'query', param, bytes }`
  and the connection works un-labelled.
- **`sealedStore`: a key provider must answer `kids()`, and `seal: false`
  is the first of three deploys.** A provider without `kids()` was
  accepted and every session under an older kid became unreadable the
  moment `current` moved — a mass logout at the first rotation; it is a
  TypeError at construction now. Adopting the store over a fleet that
  already holds sessions needed a deploy that reads sealed rows without
  writing them (an instance rolled back must still find every session):
  `seal: false` writes plaintext under the token and removes the token's
  sealed slots, reads a sealed row where it is without moving it, and
  touches and deletes the row on either side. The sessions guide has the
  three-deploy table, mirroring the backplane's.
- **permessage-deflate: `level` and `memLevel` apply on every deflate
  path, and are validated at construction.** The two knobs, introduced on
  this branch with context takeover, reached the live context only: a
  `level` on the default no-takeover connection was silently ignored on
  the one-shot, fan-out and threadpool paths, which compressed at zlib's
  6 whatever was asked. The negotiated params now carry the zlib options
  once (`zlibOptions`, null when neither is set, so the common path builds
  nothing), and every path takes them; the fan-out cache stays keyed by
  window (two engines on different levels in one process would share the
  first recipient's bytes — correct for all, and one `PreparedFrames` is
  one broadcast). `level` outside −1..9 or `memLevel` outside 1..9 is a
  TypeError from `WebsocketServer`, not a zlib error at the first
  message. `bench/send-path.js` measures levels 1, 3 and 6 on 2 KB and
  24 KB, and `bench/deflate-context.js` the same under a live context. The
  default stays 6: one-shot it has the knee `bench/algorithms.js` found
  (level 3 at 3.2× the throughput for the same ratio on 24 KB), but under
  context takeover — the mode where the level matters most — level 6 buys
  a 19% better ratio (10.6× vs 8.9×) for 6% more CPU, because the stream's
  own overhead dominates there.
- **Trust assertions: one failure of `keys()` no longer poisons the
  verifier, a broken JWK is no unhandled rejection, and a refresh for an
  unknown kid is bounded.** The verifier kept a failed first load as "the"
  load, so every verify after an outage of the keys endpoint awaited the
  same rejection until the process restarted; the set and the load in
  flight are kept apart now — a failed first load is retried on the next
  verify, concurrent verifies share one load, and a refresh that fails
  keeps the set that was. A JWK the platform refuses (`use: 'enc'`, bad
  coordinates) rejected its import with nobody listening until a token
  named its kid — handled then, never unhandled. Every token under an
  unknown kid asked `keys()` again: at most once per `refreshInterval`
  now (30 s; 0 asks every time), on `createAssertionVerifier` and
  `WrpcPeer`'s `assertions`.
- **WebRTC redial: a responder no longer burns its budget in milliseconds
  or kills the link its initiator is rebuilding; a knock on a link the
  initiator thinks is up rebuilds it.** A responder whose link failed
  knocked, re-armed itself at once and counted each knock as an attempt —
  the whole `retries` budget gone within one backoff step, before the
  initiator's dial had even timed out — and then gave up with a goodbye
  that ended the link the initiator was still redialling. It now re-arms
  once the connect window has passed, and gives up quietly (`abandon`,
  no goodbye); the initiator's goodbye still ends a link nobody else can
  rebuild. A knock arriving at an initiator whose link looks connected
  but once opened is the responder saying its half is gone — an
  asymmetric failure the initiator's pc never noticed — so the link is
  failed (`RtcLink.fail()`) for the redial cycle to rebuild; a knock
  during a dial is ignored. The mirror case is covered too: an offer under
  a NEW certificate arriving at a responder whose link still looks
  connected — the initiator redialled after a failure only it noticed —
  makes the responder dial a fresh pc rather than renegotiate the old one,
  which was never the new pc's to renegotiate. The fake's channels now
  carry a close to the peer only over a live path (a dead one carries no
  SCTP reset), which is what surfaced this. `wrpc.rtc.redials` is counted where a redial
  or knock actually happened, not where one was scheduled, and a
  scheduled one is cancelled when the link comes up on the peer's offer.
  The relay's `signaling.undeliverable` — a trickle candidate that
  crossed the peer's leave, mostly — is `debug`, not a warning per
  candidate.
- **WebRTC peers: one link per peer under a racing `connect()`, and no
  unhandled rejection from a signal, a join or a dial.** A `connect()`
  made while an inbound open for the same peer was still in its
  `accept()` hook got a second `PeerLink` over it when the hook answered
  — the first leaked, with its client and its half of the signals: the
  hook's queue is the connecting link's now, and an accept that finds its
  queue taken opens nothing (`#create` also refuses to make a second link
  over one that is not closed, logged `rtc.peer.duplicate`). A signal
  whose handling rejected, a fire-and-forget `peer.join()` whose roster
  fetch failed, and a redial whose `createPeerConnection()` threw (a
  browser past its connection cap) were each an unhandled rejection or an
  uncaught exception from a timer: the first two reach the peer's error
  listener (the mesh detaches — it never joined), the dial failure is
  reported and leaves the link failed for the next attempt, and a first
  dial that cannot be made throws from `start()`/`connect()` with no link
  kept.
- **`createBlobUploader().upload()` honours backpressure, and a connection
  closing mid-upload is a rejection.** It wrote every chunk of the blob
  as fast as the source produced them — a 1 GiB file went into the
  transport's buffer whole, whatever `write()` answered — and resolved
  even when the connection had closed halfway. A chunk the transport did
  not accept now waits for the stream's `'drain'`, a close before the last
  chunk rejects with the `503` `WrpcError` a call gets, and a source that
  throws terminates the stream so the server stops waiting for its end.
- **Compression on WebTransport and WebRTC: an inflate is never an
  unhandled rejection, and no more than four run at once.** The
  `Sequencer` that keeps an asynchronous codec's output in order attached
  its handler to a promise only when that promise's turn came, so a decode
  rejecting behind a slower one (a bomb, a truncated frame) was reported
  unhandled before it was handled; a promise queued behind another is
  adopted the moment it is pushed. Every compressed frame used to start
  its inflate at once — a burst of them was a burst of parallel inflates
  on `CompressionStream` or the threadpool: past four in flight the rest
  start in their slot (the `Sequencer` takes a thunk), and a WebTransport
  reader waits for them before it reads on, so the bytes wait in the
  stream under QUIC's flow control. `bench/message-compression.js`: the
  plain path is unchanged (104M vs 107M pushes/s), the queued-promise path
  pays the adoption (1.65M vs 1.93M/s on 200 000 resolved promises).
- **`RpcServer.attach` and `PeerHost.attach`: the transport contract is
  checked whole, and nothing a packet handler throws escapes as an
  unhandled rejection.** The structural check accepted a transport with
  `write`/`close`/`on`/`once` and no `send`/`error`/`off`, which the
  dispatcher then called on the first packet — a TypeError at attach now,
  named in the message; `InboundTransport` in the types says so. A 'chunk'
  whose handling rejected (a stream the client never opened, on a transport
  whose `error()` throws) was an unhandled rejection, and a 'packet'
  listener that threw rejected the transport's `emit()`, which nobody
  awaited: both are contained and logged through the client, as every
  other handler failure is (`dispatchMessage`/`dispatchBinary` in the
  dispatcher, used by `attach`, `attachPort` and `PeerHost.attach`).
- **WebRTC: a `send()` the channel throws from cannot desynchronise the
  wire, and never reaches the core.** `RTCDataChannel.send()` throws when
  the channel closed under the transport or refuses a message, and the
  frame encoder used to go on with the next fragment — the peer was left a
  message with no end, after which nothing parsed — while the exception
  came out of `write()` into the dispatcher. The codec now owns the one
  call to `send()`: thrown mid-message, the encoder stops, the fault is
  reported (code `desync`) and the CHANNEL is closed, locally, so over a
  link the link redials rather than ending; thrown before the first
  fragment, that message alone is lost and reported (code `send`); on a
  channel that is no longer open the close event says it all. `write()`
  answers `false` for a lost message. Also: an `RtcPeerTransport` over a
  channel that is closing or closed is a `TypeError` at construction, not
  a surprise at the first write; a channel a factory produced after
  `terminate()` won is closed, not left open for nobody; an inflate
  settling on a channel a redial replaced no longer hangs up the new one.
- **WebRTC: a `false` from `write()` under an asynchronous codec is
  followed by `'drain'`; the water marks are validated.** The transports
  counted the bytes a codec was still compressing towards the high-water
  mark but left `'drain'` to the channel's own `bufferedamountlow`, which
  bytes waiting in a codec never cross — so a `false` answered for them
  (a large message under `CompressionStream`, or zlib's threadpool) was a
  false with no drain ever after, and a `WrpcWritable` waiting for it hung.
  The codec now owns the decision: one `'drain'` after a false, once the
  channel's buffer and its own pending bytes are under the low mark,
  whichever of the two settled last. `highWaterMark`/`lowWaterMark` on
  `ClientRtcTransport`, `RtcPeerTransport`, `attachChannel` and
  `WrpcPeer`'s `host` are validated at construction: positive integers,
  the low mark no higher than the high one (a `TypeError`), and a high mark
  set below the default low mark pulls the low mark down with it — a low
  mark above the high one used to mean a drain that never came.
- **WebTransport: `pause()` stops the side streams too, and their bytes
  keep the session alive.** The server socket's `pause()` — what the core
  calls while a binary stream's readable is over its high-water mark —
  stopped the control stream only, so an upload on its own WebTransport
  stream kept flowing around it and the readable's mark had to grow to
  hold what arrived (an overflow in the making on a large upload into a
  slow handler). Every inbound read now waits on one gate the pause holds
  and `resume()` (or the close) releases. Bytes on a side stream also
  re-arm `idleTimeout`: a session busy with nothing but an upload used to
  idle out. `bench/wt-framing.js` is unchanged by it — the gate is one
  call per read on the mux path, which the bench does not cover.
- **WebTransport: every `false` from `send()`/`write()` is followed by a
  `'drain'`; chunks waiting for a side stream are counted; an open the
  host never answers falls back.** A `false` answered from the side-stream
  path, from a message compressing in flight or from a frame queued behind
  one set no mark, so the `'drain'` that should follow never came and a
  `WrpcWritable` waiting for it waited forever — the same on the client
  transport's sealed path under session encryption. Every path now answers
  through one gate that arms the drain. Chunks held for a WebTransport
  stream still opening did not count towards `bufferedAmount` (an unbounded
  hold against a host that never opened it); they count from the moment
  they are held, once. A `createUnidirectionalStream()` that never settles
  — a browser waits for stream credit — is given five seconds, after which
  that stream and every later one ride the control stream, as a refused
  open already did; a stream granted late is reset unused. A write that
  settled after `terminate()` took `bufferedAmount` negative; the count
  is zeroed and stays so. `ClientWtTransport` gained `bufferedAmount`.
  The two ends of the channel now share one behavioural suite
  (`tests/wt/channelContract.js`), so a fix on one cannot skip the other.
- **Kafka: topics are created with the broker's default replication
  factor, and their creation is logged.** `replicationFactor` defaulted to
  `1`, so every topic the adapter made on a production cluster was a
  single-replica topic whatever the cluster's own default said. The default
  is now `-1` — the broker's `default.replication.factor` (KIP-464, Kafka
  2.4+), verified on both client shapes — and each creation is logged once
  as `broker.kafka.topic` with the partition count and replication factor.
  An existing topic keeps what it was created with; the option is
  documented, and the guide has a Topics section on sizing replication.
- **NATS queues: `prefetch` is each instance's, the group's cap is
  `maxAckPending`; a pause keeps its leases; readers delete their
  consumers.** `prefetch` was written into the durable consumer's
  `max_ack_pending` — the cap on unacked messages for the WHOLE group —
  so a fleet of four with `prefetch: 16` held 16 between them, not 64, and
  the last instance to bind set it for all. The prefetch is now counted
  per instance (a pull waits for a settlement at capacity), and the new
  broker option `maxAckPending` sets the group's cap (JetStream's default
  otherwise); a durable that already exists with other values is served
  with those and logged `broker.nats.consumer.config` once. `pause()`
  used to clear the keepalives of the messages it still held, so
  JetStream redelivered them to another member while a draining node was
  still working on them — a pause keeps its leases now, a stop lets them
  go. A feed's readers left their ephemeral consumers on the server (one
  per catch-up page, one per tail) until its default reaping; they are
  deleted when the read is done, with a 30-second `inactive_threshold` as
  the backstop for a process that died mid-read.
- **NATS queues: a short `ackWait` no longer expires under a live
  handler.** The keepalive (`working()`) ran every `ackWait / 2` but never
  more often than once a second, so a window shorter than two seconds
  expired before the first keepalive — the redelivery it existed to
  prevent. It runs every third of the window now (100 ms at the least).
  The unit test that was meant to prove the keepalive could not: it waited
  900 ms of real time against a 2-second window, which passes with no
  keepalive at all; it now ticks a mocked interval and counts the
  `working()` calls the fake receives, and the integration suite holds a
  message for longer than `ackWait` against a real server. A broker built
  without JetStream simply has no `log` and no `queue` — the `501` guards
  behind those two are gone with the test that reached past them.
- **Redis RPC groups: one instance stopping no longer takes the group
  offline, and `close()` stops its timers.** A service group's presence was
  one key, refreshed by every member and deleted by whichever member
  stopped first — from that moment a sender found "nobody there" (`503`)
  while the other instances were still taking work off the list. Each
  listener now holds its own lease in a members set (`…:members`, a
  sorted set scored with the lease's expiry), and the group is present
  while any lease is live; a crashed member's lease runs out on its own.
  `close()` releases the leases and clears the heartbeat and sweep timers,
  which used to keep firing against the injected client after the broker
  was closed.
- **Redis queues: a delayed retry can no longer overwrite another, and its
  promotion is atomic.** A delayed retry was a sorted-set member made of
  the message's body and headers, so two retries of one payload were ONE
  member and the second overwrote the first — a message gone; and the
  promotion was `ZREM` then `XADD` as two commands, so an instance that
  fell between them (a crash, a refused `XADD`) took the entry off the set
  and never put it on the stream. The member now carries the message id,
  and the promotion is one `EVAL` (`ZREM` then `XADD`) — a client without
  `eval` gets the two steps apart, with the entry put back at its original
  time when the stream refuses it, and kept in memory for the next sweep
  if even that fails. A queue's keys are `<prefix>:q:{<queue>}` and
  `…:delayed` — braces being the Cluster hash tag that keeps both in one
  slot, so the script runs on a cluster too. (The key layout changed from
  the unreleased `<prefix>:q:<queue>`; nothing migrates a queue left
  there.)
- **A feed's live read that the broker ends is replaced; the subscribers
  miss nothing.** `TopicTails` shares one live read of a topic among every
  local subscriber, and that read had no way to say it had died: a
  RabbitMQ channel the server closed, a NATS pull that ended, a kafkajs
  consumer that crashed left every subscription of the topic frozen for
  good, silently. The adapters' `live()` now reports its end (`onEnd`,
  additive — `broker.<name>.tail` in the log); the readers move to a fresh
  tail, positioned before each catches up from its own cursor, so nothing
  appended meanwhile is lost. A broker that cannot start the fresh tail is
  asked again five times with a backoff, then the subscriptions end with
  `503` and clients resubscribe with `lastEventId`. `TopicTails.close()`
  fails a parked reader with `503` instead of leaving it waiting.
- **A feed's catch-up no longer mistakes a slow page for the tip.** A
  reader resuming from a position, or reading from `'earliest'`, catches
  up through range reads until a page comes back short — which is the end
  for a log read straight off its store (memory, Redis), and was taken for
  the end on the three brokers that page by *time* too: a RabbitMQ stream
  reader that paused for 60 ms handed back a page called complete with
  entries still behind it, a Kafka page whose 10-second window opened
  before the group had joined, a NATS pull cut by its expiry. The reader
  then joined the live tail past what it had not read: a silent hole in a
  durable feed. Those three now answer `{ entries, done }`, complete only
  once the page reached the tip read before it started — RabbitMQ reads
  the stream's last offset first and waits up to 250 ms of idle / 10 s
  overall, Kafka opens its window after the join and the seek and counts
  from the low watermark, NATS stops at the stream's last sequence instead
  of parking for the expiry — and `TopicTails` pages on until `done`,
  asking again after a pause when a page brought nothing (503 after ten).
  RabbitMQ also declares its offsets dense: a page whose head skipped past
  the cursor is asked again rather than yielded with a hole. The in-repo
  fakes now pause stream deliveries and park a NATS fetch for its expiry,
  as the brokers do, and the log contract reads 300 entries across two
  pages on every adapter.
- **Kafka and RabbitMQ: a settlement the broker refuses no longer loses
  the message.** On Kafka a refused settlement — a retry's copy the
  producer could not write, a commit the group would not take — was
  swallowed after one log line, and the next message's commit moved the
  group's offset past it; on RabbitMQ the retry's or dead letter's publish
  failed once and the original sat unacked on a channel that might never
  close. Both now try the settlement again (100 ms doubling to 1 s, three
  times), then hand the message back on purpose: Kafka seeks the partition
  back to that offset (`broker.kafka.settle`, `healthy` false until a
  settlement lands), RabbitMQ requeues it (`broker.amqp.settle`, attempt
  untouched). A Kafka retry's in-process delay is cut into heartbeat-sized
  steps (3 s), so a long wait no longer looks like a dead member to the
  coordinator; a heartbeat that fails mid-wait is a rebalance, and the
  message is left to the partition's new owner (`broker.kafka.rebalanced`)
  — neither republished nor committed by a member that no longer owns it.
  The queue contract exercises a refused settlement on every fake that can
  refuse a publish.
- **`consumers.healthy` on RabbitMQ and Kafka now turns `false`.** The
  guide says to wire it into readiness, and on those two brokers it never
  moved: a RabbitMQ consumer whose channel the server closed, and a
  kafkajs consumer whose fetch loop crashed, both reported a binding that
  consumed nothing as healthy. RabbitMQ flips while the channel is
  re-opened; kafkajs flips on `CRASH` (`broker.kafka.crash`) and back on
  the rejoin. A join that times out (more instances than partitions) is
  logged `broker.kafka.join-timeout` once and stays healthy — an empty
  assignment is a legitimate state, and a readiness that flipped there
  would crash-loop the fourth instance of a three-partition queue. The
  confluent facade reports no consumer events, which the guide now says.
  The queue contract exercises the flip on every fake that can break a
  consumer from the outside.
- **RabbitMQ backplane: one channel and one queue for every room, not
  one of each per room.** Every `subscribe` opened its own channel and
  declared its own exclusive queue — a room is a subscription, so a
  server with a few hundred rooms ran into RabbitMQ's `channel_max`
  (2047 by default, lower behind many proxies), after which every new
  room failed to subscribe. An instance now keeps one consumer channel
  and one exclusive auto-delete queue for the whole backplane, bound and
  unbound per room by routing key (bind and unbind of one room run in
  order, so a subscribe racing an unsubscribe settles as the last caller
  asked); a consumer channel closed under live rooms is replaced and every
  room bound again with a backoff (`broker.amqp.backplane.rebind`).
- **RabbitMQ: a channel the server closed is not used again, and a
  consumer comes back.** A channel-level error — a declaration that did
  not match what the server held (`406`), a queue deleted under a reader
  (`404`), a node going away — closes that channel, and the adapter kept
  handing out the closed one: every later declaration, publish and send on
  the broker failed with "channel closed" until the broker itself was
  closed, and a queue consumer sat on its closed channel forever,
  `healthy` still `true`, taking nothing. The memoized channels are
  forgotten the moment they close; a consumer re-opens its channel with a
  backoff (200 ms doubling to 5 s, `broker.amqp.consumer.closed` /
  `.reopen`), declares a deleted queue again, and settles every delivery
  on the channel it arrived on. A closed **connection** is reported once
  (`broker.amqp.connection`), marks every binding unhealthy for good and
  stops the re-open loops — nothing can be re-opened on it. The in-repo
  fake answers a mismatched redeclaration with `406`, cancels the
  consumers of a deleted queue, and refuses work on a closed channel, as
  RabbitMQ does.
- **RabbitMQ `direct`: one exchange, not one per address.** Every address
  — and an address is whatever a peer puts in `replyTo`, one per client
  inbox — got its own durable fanout exchange, which RabbitMQ never
  deletes by itself: a service's topology grew by one exchange per client
  for as long as the broker lived. Every address now binds to the one
  `<prefix>.direct` exchange under its own routing key; `mandatory` still
  reports "nobody there" as the `503`, and so does a publish the broker
  nacks (a queue being deleted under a listener that just stopped) — an
  inbox unbinds its queue before it goes, so that race is rare. The
  adapter declares exactly two exchanges, `<prefix>.bp` and
  `<prefix>.direct`. (A dev RabbitMQ that ran
  the unreleased per-address code keeps its `wrpc.direct.<address>`
  exchanges; delete them by hand — nothing migrates them.)
- **Broker adapters: a bad numeric option is a `TypeError` at construction,
  not a silent misbehaviour later.** Redis `blockMs` (`0` was `XREAD BLOCK
  0`, forever, and no pause after a failed read), `claimIdleMs` (`0` stole
  every other consumer's in-flight message), `maxLen`, `inboxTtl`; NATS
  `ackWait`; RabbitMQ `queueType` (`'quorum'` or `'classic'`), `inboxTtl`,
  `streamMaxBytes`; Kafka `replicationFactor` (a positive integer or `-1`
  for the broker's default) and `maxRetryDelay` — a string read from an
  environment variable compared as a number in each of these places.
  `queue.consume` on every adapter refuses a `deadLetter` that is not a
  queue name, as the in-process broker did. The NATS broker's `close()`
  stops its queue consumers, which kept their keepalives and their pull
  loop running against a connection the caller was about to drain.
- **`attachBrokerRpc`: a cap on sessions, and a live session cannot be
  taken over by a second `hello`.** Every `hello` that reached the service
  address opened a session — a Client, a transport, a table entry until
  `idleTimeout` — with no ceiling, so one sender could grow an instance
  without bound; and a `hello` naming an existing session id replaced that
  session outright, ending it for the client that held it and handing the
  id to whoever sent the hello. `maxSessions` (default 10 000, `0` for no
  limit) answers a hello past it with `bye` and reports the refusals as one
  `broker.rpc.capacity` line per sweep; a hello for a session that has seen
  a frame, or from another inbox, is ignored — only a client re-saying
  hello for a session that never got going is given a fresh one. The
  [trust model](./docs/guide/brokers/rpc.md#what-the-brokers-acl-is-the-boundary-for)
  of the stateless mode is written down.
- **Sealed broker messages: a key the service does not hold yet is a
  retry, refusals are counted, and a feed's are not a log flood.** A
  consumer dead-lettered every delivery it could not open with `400`,
  including one sealed under a key id its ring lacked — which is what a
  rotation in progress looks like across a fleet, and what a key dropped a
  moment too early looks like. That case (`reason: 'kid'`) is retried like
  a `503`, to the binding's `attempts`, before it dead-letters; the others
  (`unsealed`, `open`, `format`) stay dead at once. A feed logged every
  refused entry at `warn` — a topic holding a thousand entries under a
  retired key was a thousand lines per subscriber — and now logs one
  `feed.refused` per reason per ten seconds with the running `count`, the
  rest at `debug`, and an `info` summary when the feed ends. Both count
  `wrpc.broker.refused` by `messaging.system` and `wrpc.reason`. The
  headers a sealed message carries inside are the same string map a
  plaintext one has (`{ n: 7 }` arrives as `'7'` on both paths).
- **`MemoryBroker`: a handler that throws is retried with a backoff, and
  `trim()` frees what it trims.** A delivery whose handler threw was
  released — back at the head of the queue and re-dispatched on the next
  microtask — so a handler that always threw spun the queue without ever
  yielding to a timer. It is retried after a backoff now (50 ms doubling
  to 1 s, attempt + 1) — the delivery contract, and what the Redis, NATS,
  RabbitMQ and Kafka adapters do too (each released as well; the queue
  contract now pins attempt + 1). `trim()` moved the head index but never
  compacted the array, so
  a topic trimmed by hand kept every trimmed entry alive; it compacts like
  the retention cap does.
- **A dead-letter reason spanning lines no longer keeps the message
  alive.** `x-wrpc-dead-reason` is a broker header, and a header is a
  line: NATS refuses a value holding CR or LF, so a handler error whose
  message listed its failures one per line (a validator's) made the
  dead-letter publish reject, the settlement never landed, and the message
  was redelivered forever. Every adapter — memory, Redis, NATS, RabbitMQ,
  Kafka — now folds the reason to one line of at most 512 characters
  (runs of control characters become one space), and `attachConsumers`
  folds its `"<code> <message>"` the same way; `onDeadLetter` still
  receives the whole `error`. The in-repo NATS fake refuses CR/LF like the
  real client, so the contract suite proves it.
- **`attachConsumers`: evicting a token client no longer releases the
  deliveries it holds.** Under `identity.trust: 'token'` the per-token
  client cache (`tokenClients`, LRU) closed the evicted client on the spot,
  which settled its in-flight calls as released — the broker redelivered
  them, the handler ran twice, and with `prefetch` above `tokenClients` a
  busy queue could livelock, every delivery evicting the next before it
  finished. An evicted client now finishes what it holds and closes after
  its last settlement (never inside it, where the close would destroy the
  `Client` under the dispatcher). `tokenClients` must be a positive
  integer (`0` used to evict everything at once, a string never evicted).
- **WebRTC: a `leave` naming another incarnation of a member no longer
  tears down the live one.** A signaling `leave` that reached `Mesh` or
  `wrpcSignaler` late — a peer that had crashed and rejoined under the same
  id, or a relay replaying the old instance's departure — was applied to
  whichever link now carried that id. `Mesh` ignores a leave whose
  `instance` is not the member's (`mesh.leave.stale`, debug) and
  `wrpcSignaler` one whose `address` is not the one it knows for that id.
  Peer ids have one bound — `MAX_ID_LENGTH` (256) in `src/webrtc/ids.js`,
  what the signaling unit, the signaler and the mesh validate against — so
  `connect('x'.repeat(257))` is a `TypeError` at once rather than an id the
  relay refuses later.
- **`protocols: []` with a Bearer credential could not connect.** The client
  lifted the token into a lone `wrpc.bearer.<token>` offer, which no server
  echoes — and a client fails a handshake whose offers all went unanswered
  (Chrome closes 1006, Node's WebSocket errors). With nothing offered the
  credential now stays in the query carrier.
- **Two public telemetry types rejected the things they exist to accept.**
  A real `@opentelemetry/api` `Tracer` was not assignable to `WrpcTracer`,
  because `WrpcSpan` declared `addEvent`, `setStatus` and `recordException`
  more narrowly than the article they describe — so the structural view that
  exists precisely to let an SDK in kept it out. And `startActiveSpan` was
  declared with only its 3-argument form while `startSpanWith` calls the
  4-argument one whenever the arity allows, so a hand-written parented
  tracer type-checked and then broke at runtime. Both are typed from what
  wrpc actually calls now, with tsd assertions against the real SDK.
- `connect(url, { worker })` builds its own `ClientEventTransport` per
  client instead of sharing a class-level singleton. A second `connect` to a
  DIFFERENT worker on the same page used to reuse the first `MessageChannel`
  and never reach its worker, and closing one worker client closed the port
  of every other one; now each client has its own channel and lifecycle.
- `ClientEventTransport.close()` is idempotent: `terminate()` after `close()`,
  or the cleanup after an `open()` that threw before a port existed, no
  longer throws a `TypeError` in place of the original error.
- `attachPort` routed a `Buffer` chunk to the text handler; binary chunks
  now reach `handleBinary` whatever the view type.
- `WrpcClient.write()` returns the transport's backpressure signal and the
  client re-announces the transport's `'drain'`, so a `WrpcWritable` on the
  client side actually waits for the wire.
- **`SessionManager#destroy` could take the process down.**
  `initializeSession` calls `finalizeSession()` through `void`, so a
  `store.delete` that rejected became an unhandled rejection: a Redis blip
  ended the server rather than one session. It is guarded and logged now.
- The Redis backplane wrote its entries as `{ err, component }` with **no
  `event` field** — the one writer in the package breaking the convention
  its own guide documents, so those lines could not be alerted on alongside
  the rest. A test now asserts the rule on every entry a server writes.
- **A refused WebTransport handshake waited out the handshake timeout.**
  The server hung up on a hello it refused (a pin under a kid it no longer
  holds, say), the session closed, and the client's `open()` stayed
  pending until `handshakeTimeout` — ten seconds by default — because
  nothing told the handshake its transport was gone. `secure()` gained
  `cancel(error)`: the ws transport calls it from its close and terminate
  paths, the WebTransport client from its teardown, and a pending `ready`
  rejects the moment the connection does. The handshake timer is `unref`ed.
- **Five encryption seams could take the process down, or crash a handler.**
  `sealedStore.set` threw synchronously when the keyring lost its current
  key, out of the session manager's microtask flush (now `session.save`,
  logged); a shared replay store that rejected (`replay.seen` over a Redis
  that is down) was an unhandled rejection per sealed request (now a `503`
  and one `encryption.replay` line — a request that cannot be vouched
  fresh is not served); a primitive throwing inside `unwrap` was one too
  (now a `500` and `encryption.unwrap`); a static-key derivation that
  failed was cached as the answer for that kid forever (forgotten now);
  and a sealer that could not seal — the same lost key — threw out of
  `Broadcast.emit()` into the handler, or was filed as a serialization
  problem (`backplane.seal` / `cluster.seal` now, and the event stays
  local: never plaintext across the wire).
- **`connect()` with a transport list resolved unauthenticated when the
  hook refused the first candidate.** The `authenticate` hook throwing on
  candidate A was treated like A failing to open: the client advanced to
  B with `#connected` still set from A, so B opened as a "reconnect", the
  hook ran unawaited on the reconnect path, and `connect()` resolved with
  a client the application had just refused. A candidate that never opens
  still hands over to the next; a hook that refused after the transport
  opened is the application's verdict, and `connect()` rejects with it —
  the state a failed first connect leaves is reset the way `close()`
  resets it (`#resetSession`).
- **`encryption.required` broke `attachConsumers` and `attachChannel`.** A
  consumer binding attached its clients through `attach()` without
  vouching for the transport, so under `required` every attach threw
  inside the delivery path and every delivery settled nowhere — the queue
  stood still with no line to say why; a raw data channel (DTLS end to
  end) was refused the same way. `attachConsumers` now refuses to bind
  without `encryption` (a `TypeError` at bind time), attaches a sealing
  binding's clients as encrypted, dead-letters a plaintext delivery its
  `acceptPlaintext` let through (`broker.refused reason: 'plaintext'`,
  `400`) and settles a delivery whose `attach()` threw as a bounded retry
  then dead; `attachChannel` vouches for the channel by default
  (`encrypted: true`, `false` for one relayed in the clear).
  `RpcServer.encryptionRequired` is the flag a binding of your own reads.
- **Kafka: `close()` deleted the queue's durable consumer group.** The
  adapter deleted every group it had opened — to keep a backplane
  instance's or a reader's empty group from lingering until
  `offsets.retention` — and a queue's group was among them, committed
  offsets included: the last instance's clean restart redelivered the
  queue's whole retention. Only the groups the broker made for itself are
  deleted now, and each with its consumer rather than at `close()`: a
  catch-up page's group goes with the page, a tail's with the tail, and a
  reader whose subscribe or run fails leaves neither a joined consumer nor
  a group behind (it used to leave both, one per failed read). A group the
  broker refuses to delete yet (`NON_EMPTY_GROUP`) is a debug line.
- **A `'latest'` feed read lost what was appended between `ready` and its
  first `next()`.** `TopicTails` took a reader's start position from the
  shared tail at the first `next()`, not at `ready` — and the tail had
  already advanced past whatever arrived in between, so those entries,
  sitting in the reader's own queue, were called "covered" and dropped.
  The contract says entries appended after `ready` are read; the position
  is fixed at `ready` now, on every adapter built on `TopicTails` (Redis,
  NATS, AMQP, Kafka — `MemoryBroker` always did), and the log contract
  pins it.
- **A feed read closed before its first `next()` held the live tail
  forever.** `return()` on an async generator that never started runs no
  `finally`, so a subscription refused at once (a stale `lastEventId`, a
  snapshot that threw) left its reader on the shared tail — one broker
  consumer per such subscription, for the life of the process — and the
  same for a read whose iterator was taken and abandoned. The place is
  released from the iterator's `return`/`throw` now, an abort lets go until
  the body runs, a tail still positioning is stopped once it is (never in
  the middle of the adapter's setup), and `brokerFeed` scopes every read it
  opens to its own `AbortController`, aborted when the feed ends.

### Security
- **A sealed dead letter carries its code outside the seal, not its
  reason.** Under `encryption` a dead-lettered message keeps its body
  sealed, but `x-wrpc-dead-reason` rides outside the seal — and held the
  code and the handler's message, which is whatever the handler wrote,
  the data the seal was for included. It is the code alone now; the whole
  reason is on the `broker.dead` line and in `onDeadLetter`. The binding's
  own refusals (`Sealed delivery refused`, `Plaintext delivery refused`)
  keep their fixed text.
- **The sealed-envelope sender memory evicts the least recently heard
  sender, not the oldest.** Past `maxSenders`, a new sender evicted the
  first one in — the busiest, as often as not — which came back with a
  fresh replay window, so a frame of its that had just been refused as a
  replay opened a second time. The entry a message opens is moved to the
  end now (+0.05 µs an open at 64 B, medians of five processes). And the
  set of a process's own salts, kept to skip its echoes, holds the last 16
  rather than every salt of every reseed and rotation.
- **A full replay memory answers `503`, not a `409` that blames the clock.**
  The built-in memory of sealed requests can be filled by anyone holding the
  server's public key — which is public by design — and past its cap every
  sealed request was refused `409`, which the client reported as "refused
  as stale or replayed — check this device's clock". It is a `503` now (the
  server cannot vouch the request fresh; retry later), with that message on
  the client, and the encryption guide asks for a rate limit per client in
  front of the server, sized under `max / (2·maxSkew)`.
- **`maxStreams` caps the binary streams one connection holds open.** A
  peer announces a stream with one packet and the server held a readable
  for it until a handler read it — with no bound: 20 000 announcements from
  an unauthenticated WebSocket were 20 000 streams (about 45 MB). Past
  `maxStreams` (256 by default, on `RpcServer` and `PeerHost`, in
  `limits`) a `stream` packet answers `429`, logged as `stream.capacity` at
  debug, like `maxCalls` and `maxSubscriptions`.
- **The assertion verifier backs off a failed key load, and a revoked key
  stops verifying.** A `keys()` that failed was asked again by every verify
  — 25 verifies in a burst were 25 calls to an endpoint that was down — and
  a set was asked again only for an unknown `kid`, so a key the endpoint
  stopped publishing verified for the life of the verifier. A failure is
  now left alone for a second (at most `refreshInterval`), and a set is
  asked again once it is `maxAge` old (600 000 ms by default; `0` keeps
  the old behaviour), on `createAssertionVerifier` and `WrpcPeer`'s
  `assertions`.
- **A mesh does not dial again a link an application closed.** A
  `mesh.link(id).close()` with the member still in the room was undone
  within half a second — the mesh (and the other side, which heard the
  goodbye) dialled the edge again, and the member came back in `peers` with
  a new `join`. A link that ended with a goodbye — `link.close()` on either
  side — stays ended; one that ended by itself (a failure, a redial budget
  run out, a refusal) is still dialled again under `relink`. The goodbye
  goes through the signaling server while the channel resets go peer to
  peer, so the other side can see its channels close first and start a
  redial before the goodbye reaches it: the side that said goodbye ignores a
  knock or an offer from that incarnation for 5 s (`rtc.signal.goodbye`,
  debug), and dialling it again itself — `peer.connect(id)` — lifts that.
  **Changed:** the WebRTC guide used to promise a redial after a
  `link.close()` on the OTHER side, which is what undid a close.
- **The signaling unit's `maxRooms` holds for joins sent together.** The
  count was checked before the awaited `allow` hook and the room written
  after it, so joins sent at once all passed the check: ten joins under
  `maxRooms: 2` were ten rooms. A room being joined now counts from the
  check to the write.
- **A logout ends the session on every connection of the instance.**
  `finalizeSession()` deleted the session from the store and dropped it on
  the connection that called it, while another connection that had restored
  the same token — a second tab, a second device — kept answering `session`
  procedures as that user until it reconnected: the access gate looked only
  at whether a session object was there. The other connections' copies are
  now marked ended and the gate refuses an ended session (`403`); a handler
  already running finishes. Across instances the store is the signal, on the
  next restore — the sessions guide says so.
- **What the ws redial puts in the URL is named, and an ambiguous `wrpc.v1`
  answer is said.** A browser client that offered `wrpc.v2`, carried its
  `headers`/`meta` as subprotocol tokens and was answered `wrpc.v1` redials
  with the connect-URL query — where access logs keep it — and only an
  `authorization` header was named (`declared.exposed`); an `x-api-key`
  went into the URL without a word. The redial now names every declared
  header it moved (`declared.exposed`, `keys`). And a `wrpc.v1` answer is
  ambiguous — a 2.x server without frames gives it too, and reads the
  tokens — so a page that offered `wrpc.v1` alone (its own
  `attachments: false`) is never redialled and against a 1.0 server lost its
  labels silently: it says so once (`handshake.ambiguous`). The metadata
  guide, the protocol's versioning section and the migration notes describe
  both cases and the answer to each: `carrier: 'query'` for a 1.0 server,
  `carrier: 'protocol'` to keep labels out of URLs.
- **An SSE channel reference whose secret is not ASCII is a 409, not an
  unanswered request.** `holds` compared the secret's length in characters
  and handed the bytes to `timingSafeEqual`, which throws when the byte
  lengths differ — so a secret of 24 `é` against a 24-character channel
  secret, on `GET {basePath}/events` (query or `x-wrpc-channel`) or a
  channel POST, threw out of `handleHttpCall`: an unhandled rejection, and
  a request nobody answered, from an unauthenticated peer. The lengths are
  compared as bytes now, as `openId` in the broker always did.
- **`RpcServer.handleHttpCall` answers what throws while it routes.** Every
  host hands it a request without a catch of its own (`void
  rpc.handleHttpCall(call)` — the `Server` shell, the express middleware,
  the fastify plugin, the uws engine, the broker binding), so anything a
  peer's input made throw before a refusal existed for it was an unhandled
  rejection and a hung request. It is caught once in the core now: logged
  (`http.failed`, error, with `err`), counted on the calls series, and
  answered `500` — unless an answer or a stream had already started, which
  is left as it was. One case of the adapter spec runs it over every host.
- **A declared header name must be a header name; `_` counts as `-`.** The
  deny lists of declared headers are anchored patterns, so `x-real-ip ` (a
  trailing space), `x forwarded-for` and `remote_user` passed them and
  reached the application beside the real headers — and `remote_user` is
  `remote-user` to nginx with `underscores_in_headers`, to CGI and to the
  frameworks that fold the two. A name that is not an RFC 9110 token is now
  dropped, and `_` is read as `-` before the lists are checked, on the ws
  handshake and inside a sealed request alike.
- **A sealed HTTP request can no longer declare what an identity-aware
  proxy says about the user.** The names an OAuth2 proxy, AWS ALB OIDC,
  Google IAP, Azure Easy Auth or an Apache/nginx auth module set about the
  user they authenticated (`remote-user`, `x-auth-request-*`,
  `x-amzn-oidc-*`, `x-goog-authenticated-user-*`, `x-goog-iap-*`,
  `x-ms-client-principal*`) and the Fastly/Fly client-ip spellings were
  added to the handshake's deny list only. Inside a sealed request they were
  still the sender's: behind a proxy that set `remote-user: alice` on the
  outer request, a page declaring `admin` inside was `admin` to the handler.
  Both lists are now built from one set of names in `src/rpc/reserved.js`
  (`AMBIENT_HEADERS` adds them), so the inner value is dropped and the outer
  one stands, and a test keeps every name in both.
- **A packet `id` is a string of at most 255 characters, or a number.** The
  dispatcher checked an id by truthiness and echoed whatever came: an array
  nested 10 000 deep in a 20 KB POST threw out of the answer's
  `JSON.stringify` (`Maximum call stack size exceeded`) where nothing caught
  it, and at 1000 deep the array came back as the answer's id. Any other id
  is now refused id-less — `500`, `packet.unknown` — like any packet that is
  not one, on every carrier. A number is still answered on: a 1.0 client
  whose own `generateId` counted sent one.
- **A frame sent together with the upgrade request no longer ends the
  process (node engine).** The bytes behind a handshake (`head`) were
  parsed inside the `Connection` constructor: a frame breaking the protocol
  there — RSV1 without a negotiated extension, as Autobahn's 3.x cases send
  — emitted `'error'` before anyone could listen, `handleUpgrade` re-emitted
  it on a `WebsocketServer` none of the shells listens on, and the throw
  left the http server's `'upgrade'` listener. They are handed back to the
  socket now (`unshift`) and read through `'data'` once the connection is
  listened to: that connection is closed `1002`, nothing else. A throw in
  `handleUpgrade` itself is logged (`ws.upgrade`, error) and emitted only to
  a listener. The same change makes VALID frames sent that way arrive —
  they were parsed before the `'connection'` event and lost. (The uws engine
  does not deliver frames sent in the same write as the upgrade request
  either — uWebSockets.js drops them itself; nothing fails there.)
- **`Accept-Encoding` is read in one pass and capped at 256 bytes.** The
  coding scan searched for the next `;` from every token, so a header of
  8000 one-letter tokens cost 1.9 ms of CPU per request and 16 KB of commas
  3.8 ms — unauthenticated, once `http.compression` was on. The next `;` is
  remembered now (one pass), and a header longer than 256 bytes is treated
  as absent: identity is always a correct answer, and a real header is 20–100
  bytes. `bench/http-compression.js` carries the adversarial rows.
- **Docs without dangerous promises, and one warning.** The encryption
  guide's table said a sealed HTTP request hides "the headers"; `Cookie`
  and `Set-Cookie` stay on the outer request and response by construction
  (script cannot set HttpOnly), and the guide now says so — and says that
  under a terminator you do not trust the cookie is therefore the wrong
  session credential (`bearerTransport()`/`payloadTransport()` carry it
  inside). A server built with `encryption` and the cookie transport warns
  once at construction (`encryption.ambient-session`). The end-to-end
  section names what it left out: whoever hands out public keys is in the
  middle (pin, compare, or exchange out of band), and a stolen recipient
  seed forges as well as reads under `senderKey`. The seed exists for
  portability; a browser that never needs it keeps a non-extractable
  `x25519().generateKeyPair()` in IndexedDB and hands the pair over (JSDoc
  and typings say so). The compression guide's custom-codec example checked
  the inflated size after inflating — too late for a bomb — and now refuses
  before, with the output buffer as the bound.
- **The pure-JS inflater's cost per dynamic block is bounded by its
  header, not by the codes it declares.** `inflateRaw` built a decoding
  table of `1 << maxLen` entries for every dynamic block — 128 KB, and as
  many writes, when a block declared a 15-bit code — and a block that emits
  nothing is outside `maxOutput`'s reach, so a stream of such headers cost
  seconds of CPU per megabyte. The table is two-level now (zlib's scheme):
  a 12-bit root plus sub-tables a prefix-free code bounds by itself, an
  eighth of the old worst case per block and the same whatever the block
  claims. Decoding is at parity or better on every row of
  `bench/deflate-js.js`, which gained a many-blocks row and a Huffman-only
  row that runs every rare symbol through the sub-table path. The
  `./deflate` budget is 5 KB (was 4; the entry is 4.1).
- **A key id withdrawn from a live key provider stops working at once.**
  The server derived its static key pairs once per kid and answered from
  that cache before it asked the keyring, and the envelope sealer kept a
  known sender's subkey the same way — so with a provider (`{ current(),
  get(kid) }` over a KMS) a kid taken off the ring because its key leaked
  went on finishing Noise handshakes, opening sealed requests and opening
  envelopes sealed under a remembered salt (which is on the wire) until the
  process restarted. The ring is asked first now, every time: one
  synchronous lookup per handshake or sealed request, and one per envelope
  from a known sender (2.6 µs an open before and after on a ring, +0.04 µs
  through a provider). A session already established keeps its own keys.
  The encryption guide gained "Rotating the server key": an old pin works
  only while its key is on the ring, so dropping one is when its clients
  stop connecting — and what to do when the reason is a leak.
- **Client: `static encrypts` is checked by deed, and a per-request
  transport is checked for its key up front.** The client refused
  `options.encryption` for a transport without the static, but a static is
  inherited: a subclass of the ws transport with an `open()` of its own
  passed the check and could open a session nobody sealed. A session
  transport (`encrypts = true`) that says `'open'` with no `encryption` set
  is now terminated before `'open'` is announced, the `authenticate` hook
  runs or a packet leaves — `connect()` rejects with a `TypeError` (or moves
  to the next fallback candidate), and nothing reconnects. The http and sse
  transports declare `encrypts = 'request'`: an option with no `serverKey`
  (the `NN`, `XX`, `NNpsk0` patterns) is refused for them when the list of
  candidates is read, not on the day ws is unreachable and the fallback
  nobody tested is taken. `ClientTransport` types the static and the
  instance field; the transport contract suite checks both. The sse
  browser entry's budget is 28 KB (was 27: it is the main entry plus the SSE
  client, sat 11 bytes under, and the check is +0.1 KB in the shared core).
- **Sealed envelopes: `maxSenders`, and a sender is known by its cipher
  too.** A receiver remembered senders under (key id, salt) and looked a
  known one up without the frame's suite byte, so a copy of a known
  sender's envelope with that byte changed was handled differently by an
  instance that knew the sender and one that did not; the cache key is
  (key id, suite, salt) now — such a copy derives another key and does not
  open, on every instance. And the cap on remembered senders, a constant
  1024, is the `maxSenders` option of an envelope `encryption` (rooms, cluster,
  brokers): a forgotten sender comes back with an
  empty replay window, which a broker RPC address with more client
  processes than that reached by itself. The guides and the protocol
  reference now state the edges of the replay memory — per sender, in
  memory, empty after a restart, bounded by `maxSenders`, no time in the
  frame — instead of "a replay is dropped". No change to the wire or the
  additional data.
- **`cluster.secret` refuses a replayed or transplanted envelope.** The
  HMAC covered an envelope's bytes — not when or where they were seen — so
  anything that could read the backplane and write to it (a compromised
  broker, a client with too wide an ACL) could publish a signed
  `disconnect` again, move an addressed `sendTo` or `join` to another
  instance's inbox, or replay a dead process' `hello` to wipe the presence
  of the one that replaced it. A signed envelope now carries the sender's
  counter, channel and clock inside the signature, and a receiver keeps a
  sliding window of 1024 counters per life of each sender: a repeat, an
  envelope on a channel it was not signed for, one outside `maxSkew`
  (30 s — also the bound on what a node that was not listening can be fed)
  and one from a life older than the one being followed are refused,
  counted (`wrpc.cluster.verifications`, outcome `replay`) and logged as
  `cluster.replay` with the `reason` — one warn per sender and reason each
  `presenceTimeout`, debug in between. `cluster: { replay: 'accept' }` is
  the opt-out for a rolling upgrade from 1.x (see Changed (breaking)). The
  cluster guide's "Trusting the backplane" and the protocol reference
  describe the fields and the four reasons.
- **A refusal is one log line, at the level the refusal deserves, with the
  peer's strings clipped.** Every error answer the server sent also wrote
  `rpc.error` at `error`, so the 429 and oversize-batch refusals the
  dispatcher deliberately logs at `debug` — reachable by any peer in a loop —
  came with an error-level twin, and a frame that would not parse was
  reported three times (`packet.malformed`, then `packet.unknown` for the
  empty packet it fell through as, then the answer). `Client.error()` takes
  a `level` now: `debug` from every site that already wrote its own line,
  `error` where nothing else said why (a handler that threw). A malformed
  frame is one `warn` and the same id-less 500. The method, id and packet
  type in those lines are clipped to 128 characters (`clip` in
  `src/rpc/errors.js`) — a log line is no longer as long as `maxPayload`.
- **Declared ws headers: an exact deny list for identity-aware proxies, an
  opt-in allowlist, and `meta.declared` naming what came from the
  declaration.** A hostile page could declare the headers an OAuth2 proxy,
  an ALB, IAP, Azure Easy Auth or an auth module set ABOUT the user they
  authenticated (`x-auth-request-*`, `x-amzn-oidc-*`,
  `x-goog-authenticated-user-*`, `x-goog-iap-*`, `x-ms-client-principal*`,
  `remote-user`) and the client-ip spellings of Fastly and Fly, and a
  handler reading them as the proxy's word could not tell; they are refused
  by name now, exactly (`x-auth-request-`, not `x-auth-` — an application's
  `x-auth-token` passes). `new RpcServer({ declaredHeaders:
  ['authorization'] })` allowlists the names a declaration may carry at
  all (`cookie` never), and `context.meta.declared` lists which of
  `meta.headers` the peer declared rather than the connection carried —
  the one thing a handler needed to tell a label from a fact.
  `readHandshake()` takes the allowlist and answers the list too.
- **The sealed-request replay memory refuses at its cap, and checks before
  it evicts.** Full of live entries, the built-in cache evicted the oldest
  to make room BEFORE looking the id up — so past ~167 requests a second
  (the default 100 000 entries over twice the five-minute skew) a replayed
  request whose entry had just been evicted was accepted again, and the
  "accepted once" guarantee did not hold under exactly the load an
  attacker brings. A known live id is a replay whatever the fill now, and
  at the cap the cache refuses (`409`, `encryption.replay.overflow` once
  per ten seconds with the count, no line per request) unless
  `overflow: 'evict'` asks for the old behaviour by name;
  `encryption.replay` takes the built-in cache's `{ max, overflow }`
  beside a shared `{ seen }`. The guide has the sizing formula.
- **Secrets stay out of logs and transport labels.** A broker RPC session
  id — what its client speaks under, a credential — was the transport's
  `source` (every log line and span of that client) and the `session`
  field of `broker.rpc.session.*`; both carry a 12-character SHA-256
  fingerprint of it now. The client's `handshake.fallback` warning carried
  the error undici raised, whose message repeats the offending header's
  VALUE (a bearer token, say); it carries the error's name only. A
  declared `authorization` header about to ride the connect URL — the
  query carrier, or WebTransport, which has no other — is said once as
  `declared.exposed` on every path, not only the browser ws one.
- **A session finalized on one connection or instance is not resurrected
  by a write on another.** A handler still holding the session — on the
  connection that was not the one signing out, or on another instance —
  wrote its state with an unconditional `store.set`, which brought the
  deleted row back, token and all. Every write after the one that creates
  the row is now `set(token, state, { create: false })`; the memory store,
  the Redis store (`SET … XX`) and `sealedStore` answer `false` for a row
  that is gone, and the session ends there (`session.save`,
  `reason: 'gone'`). `sealedStore` treats a row still under an older kid
  — or, adopting, in plaintext — as the row to move. The `SessionStore`
  contract gained the option; a store that ignores it writes as before.
- **`sealedStore`: a sealed record under the raw token is refused, and a
  fleet mid-rotation keeps one row per token.** With `acceptPlaintext` on,
  the raw token is a row name the store still answers to, and a sealed
  record placed there — a row copied from another session's slot, what
  someone holding one would try — was adopted as that session's state,
  re-sealed under the token and the original deleted; only a session-shaped
  object is taken for a plaintext session now, anything else is a missing
  session and a `session.unsealed` line. Two instances on different
  `current` kids over one store left two rows per token, each reading its
  own kid's stale one: a write removes the token's rows under the other
  kids, and a migration deletes the old row only while it is still the row
  that was read — a newer state an instance on the old kid wrote meanwhile
  is moved instead of dropped.
- **WebSocket engine: the inbound inflate queue has backpressure.** Under
  context takeover or `async` inflation every compressed frame the peer
  sent started its inflate at once, each holding its output until
  delivered in order — thousands of them in one segment were thousands of
  inflates in flight, bounded only by the segment queue's `maxBuffer`. At
  most 32 messages (4 on the threadpool path) or `maxPayload` of
  compressed bytes are in flight now: past that the socket is paused and
  the frame loop stops, taken up again once the queue drained below 8
  messages and half the bytes. An internal hold, apart from the
  application's `pause()` (`resume()` while held keeps the socket paused,
  a hold released under an application pause leaves it paused), and
  `isPaused` reports both so the heartbeat does not take a held
  connection for dead.
- **The signaling relay has ceilings, one lookup per room, and bounded
  queues on the peer.** One connection could join rooms without bound,
  replicate any amount of join `data` to every instance, relay a signal
  of any size the server's `maxMessage` let through, and make every
  signal to a peer this instance did not hold a cluster-wide fetch of its
  own — a burst of them to a peer that left was a burst of fetches on
  every node. `createSignalingUnit({ limits })` — `maxRooms` 32 (429),
  `maxDataBytes` 4096 and `maxSignalBytes` 65536 (413, the signal's size
  bounded without serializing it first), `maxResolves` 4 (503) — is on by
  default, each `false` to switch off; the room lookup behind `resolve()`
  is single-flight per room, so every signal waiting on it shares one
  fetch. On the peer, the signals held for a peer whose `accept()` is
  still thinking are capped at 64 and the candidates held before a
  description at 256, the rest dropped and said once
  (`rtc.signal.overflow`).
- **WebTransport and WebRTC: a consumer that never drains is disconnected
  at `maxBackpressure`.** Neither carrier had the cap the WebSocket engine
  has behind its high-water mark, so a peer that stopped reading could
  hold as much as the process had — every broadcast to it queued without
  bound. `WtSocket`/`attachSession` and the client's `wt` options take
  `maxBackpressure` (64 MiB by default, `0` off), checked before a frame is
  queued, as the engine counts it: one frame past the cap on an empty queue
  is sent, a queue the peer never drains terminates the session (the
  error's `code` is `backpressure`). `ClientRtcTransport`,
  `RtcPeerTransport`, `attachChannel` and a `WrpcPeer`'s `host` take the
  same option; a write that would put the channel past it — its buffer, the
  codec's pending bytes and the message together — is refused and the
  channel closed locally, a redial over a link, the end of a raw channel.
- **Broker RPC: a sealed session takes no plaintext frame.** Under
  `encryption: { keys, acceptPlaintext: true }` — the rollout's second
  deploy — a plaintext frame carrying the right session id and the next
  sequence number walked into a session a sealed `hello` had opened, on
  both ends: a `packet` was dispatched as the client's, a `bye` ended the
  session. A session welcomed sealed now takes sealed frames only; a
  plaintext one naming it is logged `broker.rpc.refused` with
  `reason: 'downgrade'` and dropped without consuming its sequence number.
- **Broker RPC: a captured `request` cannot be replayed to another
  instance.** The envelope's replay window is per sender and per process,
  and the service address is consumed by every instance, so a sealed
  frame replayed later reached an instance whose window had never seen it
  — and was served again. A sealed `request` or `hello` now carries the
  sender's clock inside the seal (`wrpc-t`), refused past
  `encryption.maxSkew` (five minutes) as `stale`; behind more than one
  instance, `encryption.replay` takes a shared "seen once" memory —
  `seen(id, ttl)`, as `createReplayCache()` answers it — keyed by the
  envelope's own header, and one that cannot be asked serves nothing
  (`broker.rpc.replay`). A 1.x sealed client sends no clock and is refused
  by a 2.0 service: upgrade the clients with the service.
- **`attachConsumers` under `identity.trust: 'token'`: a logout takes
  effect, and a failed restore is not remembered.** The per-token client
  cache kept a client, and with it the session it had restored, for the
  life of the binding: a token whose session had since been destroyed kept
  running deliveries as that user, and a token whose first restore failed
  — a store that was down, a token naming no session — was cached as an
  anonymous client that refused every later delivery `403`. A cached
  client is now re-validated after `tokenTtl` (default 60 s, `0` disables),
  `consumers.forget(value)` drops one at once (the logout hook), and a
  restore that did not happen is never cached. A client dropped
  mid-delivery finishes it first.
- **WebRTC: roster data could impersonate another peer.** `PeerHost.attach`
  spread what a peer said about itself at `join` OVER `peer` and `room`, so
  a member joining with `data: { peer: 'alice' }` ran every handler on the
  other peers as `context.session.data.peer === 'alice'` (and could plant
  `claims` where no assertion was verified). `peer`, `room` and `claims`
  are now written over the roster data, the built-in signaling unit refuses
  a `join` whose `data` names one of them (400), and `members` answers a
  member of the room only (403) — the roster of a room could be read, and a
  cluster-wide fetch triggered, by anyone who knew its name.
- **WebRTC framing: empty fragments slipped under the reassembly cap.** A
  peer could send non-final fragments with no payload for as long as it
  liked — each one a buffered view, none of them counted by
  `maxReassembly` — and with one-byte fragments the cap was met only after
  16 million views (~200× the bytes sent). A fragment that is not the last
  must now carry a byte (`FramingError` code `'empty'`), and the fragment
  count of one message is capped as well: `framing.maxFragments`, code
  `'fragments'`, default `maxReassembly` in 1 KiB pieces and never under
  1024. And a peer whose `a=max-message-size` is under 1 KiB — a demand for
  a send and a view per few bytes, on both sides, for every packet — is
  refused: the link fails (`'message-size'`) instead of connecting.
  `protocol.md#webrtc-framing` says so.
- **WebRTC trust assertions bound to the FIRST `a=fingerprint:` line.** DTLS
  binds to the media-level line (RFC 8122 §5), so a relay in the signaling
  path could keep the honest session-level line — the one the token names
  — and append its own certificate where DTLS looks: the assertion
  verified, the DTLS handshake was with the relay. `sdpFingerprint` now
  answers a fingerprint only when every `a=fingerprint:` line of the
  description, at either level and of any algorithm, is that one; a
  description naming two is refused (`'fingerprint'`), on a dial and on an
  ICE restart alike (the pinned shortcut needs a single fingerprint to
  compare), and `stamp()` refuses to sign an ambiguous local description.
  The `algorithm` parameter of `sdpFingerprint` (unreleased) is gone with
  it. `protocol.md#webrtc-assertions` says every line MUST equal `fp`.
- **Binary attachments lifted bytes out from behind `toJSON()`.** The walk
  that finds the bytes in a packet went through every enumerable field of
  every object, `toJSON()` or not — so a domain object that keeps a Buffer
  (a password hash on a user entity) and projects it away in `toJSON()`
  had the Buffer sent anyway, as an attachment, on every result and event
  that carried the object. An object with a `toJSON()` is opaque to the
  walk now: its projection is what travels, exactly as `JSON.stringify`
  would write it (the projection itself is never called by the walk), and
  the frame skips inherited keys like JSON does.
- **A packet with back-references hung the event loop.** `hasBytes` kept
  no memory of what it had visited, so a parent whose children point back
  at it was walked once per path — 12 children, 12^16 paths before the
  depth cap. The fast walk now hands over to one with an ancestor stack
  the moment it reaches the depth cap; a cycle answers `false` and the
  packet goes to `JSON.stringify`, whose "Converting circular structure"
  `TypeError` is the one the caller saw before attachments existed
  (`encodeAttachments` throws the same one). The frame's path bookkeeping
  is one mutable path copied at each leaf instead of an array per
  container: 414 → 137 µs on a 30 KB result with an attachment
  (`bench/attachments.js`).
- **The worker proxy did not know the attachments frame.** A call with
  bytes from a page arrived at `WrpcClientProxy` as a frame, which it
  refused as "not JSON" (an unhandled rejection in the worker, a call that
  waited out its timeout on the page); an answer with bytes from the
  server was broadcast to EVERY tab instead of the one that asked, and a
  batch or an unparseable frame the same. The proxy routes a frame by the
  packet inside it now, exactly like its JSON twin, forwards the page's
  frames upstream as they are, and answers a call it could not forward
  (no connection, no packet) with a coded error instead of silence.
  `failPackets` — the http/sse leg's "this request died" answer — reads a
  frame too, so a call with bytes that failed no longer waits out its
  `callTimeout`.
- **An injected `Cipher` sealed envelopes under an all-zero key.** The
  envelope sealer behind `rooms.encryption`, `cluster.encryption`, every
  broker binding's `encryption` and `sealedStore` wiped the derived subkey
  right after `cipher.key(subkey)` — correct for the built-in ciphers,
  which copy it into a `KeyObject`, and exactly wrong for a cipher that
  keeps the reference, which is the shape the guide shows (`key: (raw) =>
  ({ seal: … xchacha20poly1305(raw, …) })`): every message was sealed with
  32 zero bytes, and its opener, seeing the same zeros, opened it. From
  `key(raw)` on the bytes belong to the cipher (the contract says so now);
  the sealer wipes only what a cipher built by wrpc was handed. The probe
  that admits a cipher is a round trip under a random key — one that
  cannot open its own seal is refused where it is configured — and the
  guide no longer suggests an injected cipher for a Noise session, whose
  server half takes the two built-in names only.
- **A Noise client delivered frames behind one that did not open.** With
  a cipher over `crypto.subtle` the sealed frames arriving right behind a
  tampered one were already in the inbound queue, resolved after it had
  failed, and were handed to the application in order — after the session
  had been declared over and the socket told to close. Nothing is
  delivered, stepped or sealed once the connection failed; the counter
  advancing on a failed decrypt (a departure from Noise §5.1) is documented
  as the deliberate choice it is.
- **A sealed event stream's key was a function of the request alone.** It
  was `Export("wrpc sse stream")` from the HPKE context, and its frames
  counted from zero — so the same open request, replayed onto another
  instance (whose replay memory is its own) or accepted twice by a shared
  replay store that evicted early, opened a second stream under the SAME
  key with the SAME nonces: two ciphertexts of the `ready` frame under one
  (key, nonce), which is the one thing an AEAD must never be given. The
  server now draws 32 bytes per stream and carries them as the `n`
  parameter of the stream's `Content-Type`; the key is
  `Expand(Extract(enc ‖ n, Export(…)), "key")`, and a client refuses a
  sealed stream without a 32-byte `n`. A wire change, before the format is
  frozen. `protocol.md#sealed-requests` says so.
- **A sealed request could declare what the proxy knew about it.** The
  headers inside a sealed request were laid over the outer request's, any
  name, no cap — so a page behind a proxy that sets `x-forwarded-for`,
  `cf-connecting-ip` or `x-real-ip` on the outer request (which the proxy
  can see) could name any address inside (which it cannot), and a rate
  limit, an allowlist or an audit log keyed on those, or `sse.clientAddress`
  counting channels per address, saw the sender's word. What the connection
  or a proxy says about the sender — the forwarded chain, the client-ip
  spellings, `host`, `origin`, `via`, `sec-*` — is never taken from inside
  now, whether or not the outer request carried it; the framing names are
  the outer request's; an outer `cookie` (the HttpOnly one script cannot
  set) wins over an inner one; and the inner header is refused above 16 KiB
  before it is parsed. The list lives in `src/rpc/reserved.js`, beside the
  ws handshake's, and the core hands it to the sealing layer.
- **`encryption.required` did not reach the fastify adapter's REST routes.**
  The adapter mounts the router's REST routes natively and runs them
  through `delegatedContext`, outside `handleHttpCall` — where the `426`
  gate lives — so a server that answered every packet, socket and
  core-served route with "encryption required" served those routes in the
  clear, and added a client for each. `delegatedContext` refuses under
  `required` now, before a client exists, with the same `426` and the same
  `encryption.refused` line; the adapter's onSend/onError/onResponse
  wrappers leave a refused request's payload alone instead of throwing
  the refusal a second time into the error reply.
- **The broker binding's goodbye went past the sealer.** Every frame of a
  sealed broker session was sealed except `bye`, so a sealed client
  dropped the binding's goodbye as `unsealed` — on `stop()`, on a server
  close, on `client.close()` from a handler — and went on waiting for a
  session that was over. It rides `sealFrame` like the rest now, the
  reason inside.
- **An SSE channel opened without a cookie or a bearer was held by its id
  alone.** The channel's identity key is `''` for such a channel, so the
  authorization check compared `''` with `''` and the id — minted by the
  application's `generateId`, which the production guide happily shows as
  a counter — was the whole credential: whoever guessed it could POST on
  the channel, replay its stream, and take over the session it signed
  into. The id stays the application's (a uuid, a cuid, a counter — the
  format is its business, and `generateId` still covers it); what
  authorizes a request is now a **channel secret** the server draws (18
  random bytes, base64url) and hands out after the id in the `ready` frame
  — ONE string, `<id>.<secret>`, in the field 1.0 named `channel`.
  A re-attach or POST presents it back whole in the one `x-wrpc-channel`
  header (split at the last dot; no new header, so a CORS
  `Access-Control-Allow-Headers` stays what it was), compared in constant
  time; a request without the channel's secret is answered `409` exactly
  like an unknown id. The cookie/bearer binding stays on top. **Not a wire
  break**: a 1.0 client presents whatever its `ready` frame's `channel`
  held, so it presents the secret without knowing there is one.
  `protocol.md`'s SSE section says so.
- **A response header could split the response.** `context.http.setHeader`,
  a procedure's static `http.headers` and the fastify adapter's reply seam
  wrote whatever value they were handed: on node the engine refused a
  value with a line break and the request hung, unanswered, until the peer
  gave up; on uWebSockets.js — which writes what it is given — the value
  reached the wire, `\r\n` and all, as a second header or a second
  response. Every seam now checks the name (an RFC 7230 token) and the
  value (node's own rule: no CR, LF or NUL) and throws where the value was
  set, a handler error the caller sees as `500`; a second `setHeader` under
  another spelling of the same name replaces the first instead of sending
  both; and a host that still refuses a response answers a bare `500` and
  closes the request rather than leaving it hanging.
- **A signed feed id positioned a reader on any feed sharing the secret.**
  `brokerFeed`'s `secret` signed the bare id, so a token issued by the
  `orders` feed verified on `invoices` when both used one `FEED_SECRET` —
  the documented setup — and a subscriber of one could resume from a
  position on the other. The MAC binds the id to its topic now, under a
  versioned, length-prefixed layout; a token from one feed is a `400` on
  another. A MAC change: ids clients hold from before are refused once,
  and `onGap` answers as for any rotation.
- **WebTransport: a peer could fill the server's memory through streams it
  never named.** The server read every incoming unidirectional stream to
  its end and buffered the chunks of any whose open packet had not passed
  — for an id the peer never named, forever — from any session, before any
  authentication and past `maxMessage`; a stream from a peer that never
  announced streams was read the same way. A stream is now read no further
  than the read that carried its header until its open packet passes (the
  rest waits in the peer's stream under QUIC's own flow control), at most
  `maxHeldStreams` (32) are held at once, a held stream is cancelled
  unread after `holdTimeout` (10 s), and an empty id, a second stream for
  an id, or any stream from a peer that announced none is cancelled at
  once — each a `wt.mux.refused` line with the reason, the session left
  alone. Both options ride `attachSession` / `WtSocket` and are validated.
- **WebTransport: one silent session blocked every session behind it.**
  `acceptSessions` attached sessions one at a time, so a peer that
  connected and never opened its control stream held the accept loop for
  the whole `acceptTimeout` (10 s) — and a session whose `ready` never
  settled held it forever, outside any timeout. Sessions attach
  concurrently now, at most `maxPending` (256) in their handshake at once
  — the next is refused `503` and `wt.accept.saturated` is logged once per
  episode — under ONE `acceptTimeout` that covers `verify`, the session's
  `ready` and the first stream; `stop()` closes what is still handshaking
  (`1001`) and `done` waits for it; `attachSession` takes a `signal` for
  the same. `onClient` may therefore be called out of arrival order.

## [1.0.0] - 2026-08-23

### Added

**2026-08 re-review batch (resilience, security, scale, types)**
- Client resilience: `connectTimeout` (default 30 s — a handshake that never
  answers no longer parks the reconnect ladder), `reconnect.stableAfter`
  (the attempt counter resets only after the connection SURVIVES the window,
  so an accept-then-drop peer climbs the backoff instead of pinning at
  `minDelay`), coded rejections everywhere (`callTimeout` → 408 `WrpcError`,
  dead-transport sends and batched flush failures → 503), and the SSE POST
  settling the exact calls it carried.
- Refresh hardening: a call made BY the refresh handler surfaces its refusal
  instead of deadlocking the single-flight run; a refused **re-subscribe**
  now runs the same refresh and re-opens once (feeds heal like calls after a
  long outage); a THROWING refresh clears the `bearerAuth` store; failures
  log `refresh.failed`, emit `'refresh-failed'` and count on
  `wrpc.client.refreshes`.
- Auth carriers: the `TokenTransport` port now receives the core's parsed
  `declared`/`meta` bags (strategies can no longer drift from the wire
  parser — `payloadTransport` reads both `x-wrpc-meta` spellings on every
  carrier); on browser ws a Bearer credential rides a `wrpc.bearer.<token>`
  subprotocol offer instead of the connect URL; `cookieStorage` stamps
  `Secure` by default; the ws connect-URL query is client-capped with a
  `meta.oversize` warning.
- Per-call deadlines and retry: `CallOptions.timeout` (rides the packet; the
  server SHORTENS the procedure budget to match) and the opt-in client
  `retry` policy (`{ attempts, on: [503], … }`, jittered backoff, fresh
  packet id per attempt, never an offline buffer).
- Typed events: reserved contract keys `events` (server → client; narrows
  the unit emitter and types `client.respond`) and `sends` (client → server;
  types `client.sendEvent`) — declarations only. The router's inbound `on`
  handlers and the new declaration-only `emits` key now travel through
  introspection, and `wrpc types` generates both blocks.
- `wrpc types --openapi <path>`: an OpenAPI 3 document projected from every
  procedure with an `http` mapping (path/query parameters and request body
  from the fastify-shaped schema parts, wire error as the default response).
- Query bindings: `infiniteQueryOptions(path, args, { cursorKey, ... })` —
  the tRPC-v11 paging factory, cursor merged over args, lazy resolution and
  AbortSignal forwarding as ever.
- Cluster at scale: presence's periodic corrective message is now a
  **digest** (hash) with an addressed `sync`/`state` exchange only on
  drift; `cluster.rooms` replication filter; `cluster.maxFetch` (loud
  truncation, `clients.truncated`); opt-in `cluster.secret` HMAC envelope
  authentication; honest `cluster: false`; `healthy` getters with
  `'degraded'`/`'recovered'` events and backplane subscribe RETRY (rooms
  and cluster channels); `rooms: { linger }` grace window on emptied room
  channels; the SSE per-address cap gained an injected `clientAddress`
  seam (and the express adapter reports `req.ip`).
- Observability of the newest subsystems: the mapped REST leg traces on
  both ends (real `traceparent` headers ↔ the synthetic packet), delegated
  fastify routes emit the same spans/metrics as the packet path
  (`RpcServer#otel`, `@experimental`), cluster envelopes carry trace
  context and three `wrpc.cluster.*` instruments, early HTTP/SSE refusals
  log and count (`http.refused`/`sse.refused`/`cors.refused` on
  `wrpc.server.calls` under `<unknown>`), SSE gaps/expiries are logged and
  counted (`wrpc.server.sse.events`), reconnects count every attempt.
- The HTTP side's version marker: every response echoes `wrpc-version: 1`
  (requests may send one; revision 1 accepts and ignores it) — the ws
  subprotocol ladder's counterpart, reserved inside the freeze.
- Guard tests for every hand-synced pair (VitePress keywords/nav label,
  `RPC_OPTION_KEYS`, `scripts/size.js` ENTRIES, runtime-exports ⊆ d.ts,
  d.ts cross-references), a structural client-transport contract
  (`isClientTransport` + `tests/client/transportContract.js`), and docs:
  a dedicated [Authentication](https://wrpc.vercel.app/guide/auth) page,
  [Stability & deprecation](https://wrpc.vercel.app/reference/stability)
  reference, refreshed homepage grid/README/why.md (REST finally on the
  front door; honest tRPC bench footnote — the sequential number is a
  client flush-timer artifact).

### Changed
- **Breaking (nothing released yet):** `Procedure#invoke` takes an optional
  5th `budget` argument; the introspection unit object carries reserved
  `on`/`emits` keys (clients skip them; older generated artifacts are
  unaffected); `fetchClients` remote replies changed shape internally
  (`{ list, truncated }`); presence's periodic full `state` broadcast was
  replaced by the digest flow; `bearerTransport` no longer parses the raw
  `wrpc_h` URL itself (the core hands it the parsed bag);
  `maxChannelsPerAddress` keys on the injected `clientAddress`.
- Performance: `Allow-Headers` memoized per cors object
  (bench/cors-headers.js), `runValidator` synchronous fast path
  (bench/validate.js), ring-buffer replay logs (bench/replay-buffer.js),
  `sanitizeMeta` upper-bound walk and the `wrpc_meta` substring gate
  (bench/meta.js), batch flush skips the meta aggregate off-HTTP.
- Internal layout: `src/rpc/core.js` split (`client.js` — Context/Client;
  `meta.js` — the connection-metadata parser), the REST trie moved to
  `src/rpc/rest.js`, the wire names centralized in `src/wire.js`.


**Core RPC**
- `defineRouter`/`procedure`/`Router`/`Procedure`: units declared with versions
  as `'unit.vN'` keys, bare-function shorthand, per-procedure `access`
  (default `'session'`), `input`/`output` validators (plain functions or
  Standard Schema objects; failures map to 400/500), `timeout` (408), `queue`
  concurrency limits backed by a `Semaphore` (503), `meta`/`signature`
  descriptors, and lifecycle **hooks**: `onRequest`, `preValidation`,
  `preHandler`, `preSerialization`, `onSend`, `onResponse`, `onError`,
  `onTimeout`, `onSubscribe`, `onUnsubscribe`, plus router-level
  `onConnect`/`onDisconnect({ rooms })` (a pre-teardown snapshot of the
  client's rooms). Registered at three levels — `defineRouter({ hooks })`, a
  unit's reserved `hooks` key, `procedure({ preHandler })` — flattened once
  at router build, plus `router.addHook(name, fn)`. See the
  [Hooks guide](https://wrpc.vercel.app/guide/hooks).
- `system/introspect` is auto-registered from the router (`client.load()`
  needs no hand-rolled introspection); `introspection` option (`true`
  default / `'session'` / `false`).
- `context.method`/`context.procedure` set at every context creation site
  (calls, subscriptions, inbound events, fastify's delegated REST routes).
- `RpcServer`: engine-agnostic core, no `node:http` on the request path —
  `attachSocket(socket, meta)`, `handleHttpCall(call)` (abstract
  `{ method, url, headers, body, respond }`), `attachPort`. `Server` composes
  it with `node:http(s)` + a WebSocket engine.
- Sessions: `SessionManager` over a structural `SessionStore` (`{ get, set,
  delete }`, `MemorySessionStore` built in, anything store-shaped injects via
  `sessions.store`). Cookies restore automatically on HTTP calls and WS
  upgrades (`client.sessionReady`), default
  `HttpOnly; Secure; SameSite=Lax; Path=/`, survive disconnects.
  `MemorySessionStore` is bounded (LRU `maxSessions`, default 10000; `ttl`,
  default 24h) and gained `touch(token)` to slide the TTL on restore.
  CSRF: safe methods (`GET`/`HEAD`) dispatch without the cookie session
  unless Fetch metadata (`Sec-Fetch-Site`) proves same-origin intent.
- `basePath` (default `/api`): packet endpoint `POST <basePath>`, REST at
  `<basePath>/unit/method`, WS upgrades gated to `/` and basePath paths.
  REST version strategy: `defineRouter(units, { rest: { version: 'path' } })`
  maps a versioned unit under a `/vN` prefix (function form for full
  control); survives `merge()`.
- `cors: { origins, credentials, headers, methods }` — per-request origin
  echo, `Vary: Origin`, credentials only for allowed origins, origin gate on
  both HTTP calls and WS upgrades.
- `codec.rest`: an optional `rest` section on the wire codec
  (`{ encode, decode, contentType? }`) frames REST bodies (binary allowed) on
  both REST modes; rest-only codecs are valid. `RpcServer.codec` getter.
  Refused next to fastify's delegated REST routes.
- `maxCalls` (1000, 429 past cap), `maxBodySize` on the built-in `Server`,
  `logger`/`console` normalization (below), graceful shutdown:
  `server.close({ drain: ms })` stops intake, refuses new calls with 503,
  waits for in-flight calls, sends every peer a 1001 close frame; `drain()`
  and `draining` are public.

**Engine & transport**
- `@alexify/wrpc/engine` subpath: replaceable engine port (`WrpcSocket`,
  `Engine`, capability flags), `createNodeEngine()`. A **standalone** engine
  kind (`standalone: true`, uWebSockets.js) owns the whole network stack
  including `node:http`; `Server.address()` reports the bound address
  regardless of which side owns the listener (`Server.httpServer` is `null`
  under a standalone engine).
- WebSocket engine hardening: write backpressure (`send`/`sendText`/
  `sendBinary` return `false` above the high-water mark, `'drain'`,
  `bufferedAmount`, `maxBackpressure` terminates non-draining peers — control
  frames respect the cap too); end-to-end stream flow control (`Connection`
  gains `pause()`/`resume()`/`isPaused`, a slow stream consumer propagates
  backpressure through TCP); O(n) receive path (`SegmentQueue`, incremental
  header parsing, word-wise unmasking); subprotocol negotiation
  (`protocols`/`handleProtocols`, exposed as `connection.protocol`) — the
  client offers `wrpc.v1` by default and both engines echo it back;
  outgoing fragmentation (`fragmentThreshold`); permessage-deflate (RFC 7692,
  off by default, no-context-takeover, `maxOutputLength` capped by
  `maxBuffer`); inbound pings surfaced as a `'ping'` event; graceful
  `close({ code, reason })`; `wss.connections` snapshot. `maxPayload`
  (default 16 MiB) on the engine is a dedicated inflated-size cap for
  permessage-deflate, separate from `maxBuffer`.
- `WebsocketServer`'s `server` option is optional — an unbound server drives
  upgrades by hand through the new public `handleUpgrade(req, socket, head)`,
  which is what lets a middleware adapter perform the upgrade from a
  listener it does not own.
- `@alexify/wrpc/ws` subpath (`ws.js` + hand-maintained `ws.d.ts`), the
  engine's own entry point with full typings.

**Adapters** (`@alexify/wrpc/uws`, `/fastify`, `/express`) — each following
the root-shim + `.d.ts` + `exports` + `tests/*.test-d.ts` convention, and
each taking its host framework strictly by injection (devDependency used
only by adapter tests; never a runtime dependency).
- **uws engine adapter**: uws' tri-state `send()` collapses to a boolean —
  `SUCCESS`/`BACKPRESSURE` map to `true`/`false`, `DROPPED` fails loudly
  (`'error'` + terminate, since a silently dropped frame corrupts the
  protocol); every payload is copied at the callback boundary; a
  poisoned-handle guard latches `closed` once uws invalidates the handle;
  `listen()` tags a refused bind as `EADDRINUSE`. Capability flags reflect
  real behavior differences: `ping: false` (uws owns liveness via
  `idleTimeout`), `pause: false` (no receive-side flow control under uws).
- **fastify plugin** (`wrpcFastify`): two backends by feature detection — a
  plain `fastify()` gets the node engine on its `'upgrade'` event,
  `fastify({ serverFactory })` from `fastify-uws` gets a uws engine over the
  same uws app. HTTP calls run through real fastify routes, so hooks/auth
  run before wrpc sees the call; logging adapts to fastify's own logger.
- **express (and bare `node:http`) adapter**: `createWrpc({ ... })` returns
  `{ rpc, engine, wsServer, handler, upgrade, close }` and owns no listener
  — a request outside `basePath` passes to `next()` instead of a `404`, so
  wrpc composes with the rest of the app.
- Shared engine contract suite (`tests/engine/engineContract.js`) run against
  both hosted and standalone engines via a harness, plus a **swap test**
  running one behavioral spec against all five ways of standing wrpc up.

**Rooms & realtime** (`src/rpc/rooms.js`)
- `ctx.client.join(room)`/`.leave(room)`/`.rooms`/`.in(room)`;
  `server.to(room).emit(name, data)`, `.to(a, b)` (union), `.except()`,
  `.local()`, `server.broadcast()`. `emit()` returns how many clients
  received it on this instance. The chainable `Broadcast` is immutable —
  every modifier returns a new target. `to()` with no rooms reaches
  **nobody**, never everybody. `Context.server`/`Client.server` reach rooms
  from a handler.
- Client → server events: a unit's reserved **`on`** key declares inbound
  handlers, reachable with `client.sendEvent('unit/name', data)`; ordinary
  procedures (`access`/`input`/`timeout`/`queue` apply); `on` cannot be used
  as a method name and is not introspected.
- Encode-once fan-out: `Broadcast.emit` serializes the packet once and hands
  every recipient the same text through `Client.sendRaw`.
- `@alexify/wrpc/scaling` subpath: structural backplane contract
  (`publish`/`subscribe`/`close`), `MemoryBackplane`, and an ioredis-shaped
  `createRedisAdapter({ pub, sub, prefix })` (`sub` defaults to
  `pub.duplicate()`; the injected Redis clients are never `quit()`ed, only
  a self-opened `sub` is). `new Server({ backplane })` publishes every
  non-local emit as `{ v, instance, rooms, name, data }` with echo
  suppression by instance id; a room-targeted emit uses that room's
  channel, everything else the shared `broadcast` channel. Delivery is
  documented as **at-most-once**; backplane failures are isolated and local
  delivery continues.
- **Cluster layer**: `server.cluster` — presence, introspection and
  node-to-node messaging across every instance sharing a backplane, on two
  channels (`cluster`, `inst:<instanceId>`); every operation degrades to a
  local-only view without a backplane.
  - `cluster.count/presence/instances` are local reads kept warm by
    join/leave deltas plus a periodic snapshot (`presenceInterval`,
    default 5 s) that heals lost deltas; a restart's fresh epoch replaces
    counters instead of doubling them.
  - `cluster.fetchClients({ room }?)` collects descriptors
    (`{ id, instance, rooms, data, transport, session }`) from every node,
    resolving as soon as the last live node answers (`incomplete: true` on
    timeout, never silently).
  - `cluster.join/leave/disconnect(target, ...rooms)` — client ids are now
    instance-prefixed (`<instanceId>.<generateId()>`, so `instanceId` may
    not contain `'.'`), letting an id-addressed command travel as one
    message to one node. `client.data` is the app's bag, carried by
    descriptors; `rpc.getClient(id)` looks a local client up.
  - `cluster.sendEvent(name, data)` fans out to every other node's
    `cluster.on(name, fn)`; `cluster.ask(name, data)` collects one answer
    per node via `cluster.respond(name, fn)`.
- **Acks**: a server → client event may carry an `id`, making it a question
  the client answers with an ordinary `callback` packet.
  `client.ask(name, data, { timeout })` resolves with the answer (408/503/501
  on timeout/disconnect/no-responder); the client registers exactly one
  responder per name with `client.respond(name, fn)`/`unrespond(name)`.
  `server.to(room).ask(...)` aggregates
  `{ answers, errors, expected, incomplete }` cluster-wide via two-phase
  accounting, and serializes the payload once for the whole fan-out.

**Subscriptions, batching & SSE** — wire protocol v2: `subscribe`/`data`/
`end`/`unsubscribe`/`cancel` packets, plus a JSON array as a batch frame
(`docs/reference/protocol.md`).
- Subscription procedures — an async-generator handler answers with a
  stream of values (`procedure.subscription({ handler })` only needed for a
  plain function returning an async iterable). `queue`/`timeout` are
  refused on a subscription. The pump respects transport backpressure and
  always answers `end` exactly once (completion, throw, unsubscribe, or
  disconnect), closing the generator so its `finally` runs.
- Resume: `tracked(eventId, data)` labels a value; the client sends the
  last one back as `lastEventId` after reconnect. `createEventLog({ size })`
  is the ring buffer behind it — ids are `<epoch>.<n>` with a random epoch
  per instance, so `since()` answers `null` (an honest "cannot resume") for
  a foreign epoch or a gap past the buffer; persisted logs pass a stable
  `epoch`.
- `createEventStream()` (also on the browser entry): the push→pull adapter
  between "something calls me with a value" and a `for await` consumer.
  Bounded — an outrun producer drops the oldest value and reports it via
  `dropped`.
- Cancellation: `client.api.unit.method(args, { signal })` sends
  `{ type: 'cancel' }`; the caller rejects with **499** and `ctx.signal`
  aborts. Best-effort — a handler that ignores its signal keeps running, but
  its late result is dropped. A call cancelled while still queued is
  removed rather than racing the `cancel` ahead of its `call`. Cancel and
  unsubscribe are registered synchronously (a same-turn cancel is never
  missed). A disconnect aborts everything running for that peer.
- Batching: `batch: { flush: 'microtask' | ms, maxSize, maxBytes }`
  coalesces same-tick calls into one frame (a ping/cancel/unsubscribe never
  batches; a batch of one is sent bare). HTTP answers come back as one array
  in request order. `maxBatch` (128) caps a frame; `maxSubscriptions` (256)
  caps concurrent generators per client. A malformed element keeps its own
  id, preserving the array's positional guarantee; one unroutable answer no
  longer strands the rest of a batch.
- `@alexify/wrpc/sse` subpath: SSE as a full duplex transport. A channel is
  `GET {basePath}/events?channel=<id>` plus `POST {basePath}` with
  `x-wrpc-channel`, both bound to one server-side `Client` (the POST answers
  `202`; every reply travels on the stream). The channel id is
  **server-minted** (never client-proposed) and bound to the cookie identity
  that created it — a different identity gets 403, an unknown id gets 409.
  A dropped stream is held for `retention` (30 s) and a reconnect with
  `Last-Event-ID` re-attaches, replays missed frames, and **resumes**
  (rather than orphans) live subscriptions; `replayBytes` (1 MiB) bounds the
  replay buffer by bytes, and an id older than the buffer answers
  `event: gap` instead of a truncated replay. `maxChannels` (10000) and
  `maxChannelsPerAddress` (100) cap creation with 503/429. Comment frames
  and `X-Accel-Buffering: no` keep proxies from buffering/timing it out.
  Cross-origin requests carry full CORS headers including the
  channel/resume headers in the preflight allowlist. The session cookie
  from the opening GET restores on the channel exactly as `attachSocket`
  does for an upgrade. Text-only — binary streams are refused. Client half
  is browser-safe (`fetch` + a hand-written incremental parser, not
  `EventSource`), registered as `WrpcClient.transport.sse`;
  `connect(url, { transport: 'sse' })` selects it.
- `HttpCall` gained an optional `stream({ status, headers })` — the node
  shell, express and fastify implement it; a host that cannot answers the
  events endpoint with 501.
- `Context.signal`, `Client.calls`, `Client.subscriptions`, `Client.drain()`,
  `Client.binary`; `RpcServer.eventsPath`/`RpcServer.sse`.
- `client.close()` ends every live subscription uniformly (not just
  `iterate()` consumers) and delivers the same terminal callback an `end`
  packet does, exactly once; each listener is contained so one throwing
  handler cannot rob the next of its signal. `unsubscribe()` stays silent on
  purpose. `close()` also releases an `iterate()`'s `AbortSignal` listener.

**Typed client, codegen & Query bindings** — no TypeScript at runtime.
- Contract-first typed client: declare the API as an interface and thread
  it through `connect<Api>(url)` (a one-line alias of
  `WrpcClient.connect`). A call keeps its declared arguments plus a
  trailing `CallOptions` (`{ signal }`); a member typed
  `SubscriptionContract<Args, Data>` becomes `subscribe`/`iterate` instead
  of callable; `load()` only accepts declared unit keys. Utilities:
  `TypedApi`, `TypedUnit`, `TypedMethod`, `TypedParams`,
  `TypedSubscriptionMethod`, `InferArgs`, `InferResult`, `FirstArg`,
  `UntypedApi`, `IsAny`, `InvalidContractMember`. Without a contract
  everything stays exactly as loose as before. A zero-argument member keeps
  its args slot (`ping(undefined, { signal })`); a two-parameter/rest/
  non-function member maps to `InvalidContractMember`; a contract key named
  `on` is not mapped (a unit is an `Emitter` at runtime).
- `wrpc types <url> --out api.d.ts [--units ...] [--interface Api]
  [--package ...] [--schema <path> [--format cjs|esm]]` generates that
  interface (or a raw introspection artifact) from `system/introspect`;
  output is sorted for byte-identical re-runs. `client.use(introspection)`
  scaffolds units from that artifact synchronously, before `open()`, with
  zero wire traffic — a `load()`ed unit still wins and reloads on reconnect.
- The `signature` descriptor is specified (`docs/reference/protocol.md`): a
  type name, a field map (keys may end in `?`), or a one-element array
  meaning "array of". A closed, depth-capped format — names are JSON-quoted,
  types matched against an allowlist, `__proto__` is data, unrecognized
  types become `unknown`. `Signature`/`SignatureShape` type it.
- `@alexify/wrpc/query` subpath: `createQueryUtils(client, { prefix,
  queryClient })` → `queryKey`/`queryOptions`/`mutationOptions`/
  `subscriptionHandler`, as option **factories** (tRPC v11 style, not
  hooks) serving React/Solid/Svelte/Vue Query and query-core alike.
  Requires nothing (1 KB min+gzip); `queryFn` resolves `['unit','method']`
  lazily via `Object.hasOwn` on both hops (so `['chat','on']` cannot reach
  `Emitter.prototype.on`); TanStack's `AbortSignal` forwards into the call;
  `subscriptionHandler` writes through `setQueryData` and needs nothing on
  reconnect.
- Bundle-size budgets: `scripts/size.js` fails CI when a browser-reachable
  entry exceeds its min+gzip budget; an esbuild resolve plugin fails the
  build naming any non-relative import in a browser entry (catches a
  devDependency getting silently inlined, not just a bare `node:*`).
- Package consistency tests (`tests/package/consistency.test.js`): every
  exports target exists and ships, every subpath has an ordered `types`
  condition and a tsd file, shims resolve, plus the `./package.json` export.
- Browser type conditions: the surface split into `client.d.ts`
  (browser-safe) re-exported by `index.d.ts`/`browser.d.ts`/
  `sse.browser.d.ts` under the `browser` condition — importing a server name
  in a browser bundle is a compile error, and a project without
  `@types/node` compiles clean (checked by a tsc fixture compiled with
  `types: []`).
- A real Redis integration test (`tests/scaling/redis.integration.test.js`,
  manual/local, `REDIS_URL`-gated) exercises two independent
  `createRedisAdapter` instances over separate connections.
  `socket.io`/`tRPC` (`wsLink`) joined `bench/rpc-comparison.js`, each
  measured sequential and pipelined (64 in flight).

**Client resilience**
- Reconnect: truncated exponential backoff with full jitter
  (`reconnect: { minDelay, maxDelay, factor, jitter, retries }`; the
  `reconnectTimeout` shorthand now clamps the same way), `'reconnecting'`/
  `'reconnect-failed'` events, `client.attempt`. A rejected `open()` now
  reschedules the next attempt instead of stalling the loop; the reconnect
  timer is not `unref`'d (a live socket already holds one). `'reconnect'`
  fires after the api is rebuilt: loaded units reload, removed server
  methods drop, `api` unit objects are reused so their listeners survive.
- App-level heartbeat (`{type:'ping'}`/`{type:'pong'}`,
  `heartbeat: { interval, timeout }`) — the only defense against a dead
  `WebSocket` that never sent a close frame; only the WS transport starts
  one, both sides answer an inbound ping.
- An event reaching no listener surfaces as `'unhandled-event'`; a
  background failure with no `'error'` listener is logged, not thrown.
- In-flight calls reject with a coded 503 the moment the connection dies;
  client streams terminate on disconnect; reconnect-restore re-opens
  subscriptions before (and independently of) `load()` — a failing reload
  emits `'restore-failed'` and forces a clean reconnect rather than
  silently killing every subscription.

**Authentication & metadata**
- Client `authenticate` hook: awaited inside `open()` on the first connect
  (so `connect()` resolves an already-authenticated client) and on every
  reconnect **before** the subscriptions re-open and the units reload — the
  window an `'open'` listener structurally cannot reach. A throw terminates
  the transport, emits `'authenticate-failed'` and walks the normal backoff;
  `client.close()` inside the hook stops the cycle. With a hook configured,
  `'open'` fires after a successful authentication.
- Client `refresh` hook (`fn` or `{ on, handler }`, default trigger `[401]`):
  single-flight credential refresh — N concurrent refusals produce one
  handler run — with each refused call re-issued exactly once under a fresh
  packet id, on both the packet and the REST leg; on failure the original
  refusal surfaces. Never fires for calls made inside `authenticate`.
- Public `client.call(target, args, options)` — one call by wire target with
  no scaffolding: the escape hatch a first-connect hook needs, since `api`
  is built by `load()`.
- `client.meta` / `context.meta`: a frozen snapshot of what the peer
  presented — request/upgrade `headers`, `url` (every attach site used to
  drop `req.url`), `remoteAddress`, negotiated ws `protocol`, and declared
  `data`.
- Client `headers` option (connection-phase, re-evaluated per open): real
  request headers on http/sse/worker, one `wrpc_h` query parameter on
  browser ws (the WHATWG constructor takes no headers; observed headers win
  the merge, reserved names are dropped from the query path). Validated when
  a procedure declares `schema.headers` — the part was previously accepted
  and silently ignored; delegated fastify routes still validate in fastify,
  not twice.
- Client `meta` option and per-call `meta` (`client.call(..., { meta })`,
  `method.withMeta({...})(args)`): an optional additive `meta` field on
  `call`/`subscribe`/`event` packets, surfaced as `context.callMeta`
  (frozen-empty default) and `client.meta.data`; deliberately outside the
  `validation` option. Two wire spellings, both emitted by the client and
  both accepted from plain HTTP callers: the `x-wrpc-meta` header
  (percent-encoded JSON, the default — type-faithful, one CORS entry) and
  the per-key `x-wrpc-meta-<key>` form (the S3 `x-amz-meta-*` idiom; string
  values, one CORS entry per key), chosen with the client's
  `metaFormat: 'json' | 'prefixed'`. The JSON header wins a key collision.
  Both channels share one sanitizer: `metaMaxBytes` cap (default 2048) on
  the encoded input, plain-object check, `__proto__` drop, freeze.
- **Keys of both declared bags are normalized to kebab-case** (`userId` ->
  `user-id`, `xAppVersion` -> `x-app-version`) on every transport and on
  both ends, so `schema.headers` has one casing to validate and the two meta
  spellings collide on the same key instead of sitting side by side as
  lookalikes. Underscores are left alone; keys differing only in acronym
  casing merge (last write wins); an external caller must write kebab itself
  because HTTP lowercases header names before the server observes them.
- Per-call `meta` now reaches the client's **mapped REST leg**, which
  silently dropped it: with no packet to ride, it merges over the connection
  bag and travels as request headers, the per-call half winning. Under
  `batch: true` the request headers carry the batch's **aggregate**
  (last write wins) as a summary for gateways and access logs — each call's
  exact meta still rides its own packet and is what `context.callMeta`
  reports. An oversize aggregate is refused client-side with a
  `meta.oversize` warning rather than left to the server's whole-bag drop.
- `cors.metaHeaders: string[]` names the per-key meta headers CORS cannot
  wildcard (`['userId']` grants `x-wrpc-meta-user-id`, normalized with the
  same rule the client uses); appended to `cors.headers`, which now also
  accepts an array. `ClientTransport.request` takes `{ rest, meta }` in
  place of its trailing `rest` argument.
- Pluggable session token carrier (`sessions: { transport }`, structural via
  `isTokenTransport`): the cookie default is byte-identical; a non-ambient
  carrier (`ambient: false`) is exempt from the safe-method CSRF rule it
  never needed, and SSE channel identity keys on whatever the carrier reads.
- New **`@alexify/wrpc/auth`** subpath (browser-safe, own 2 KB budget):
  token stores (`memoryStore`/`webStorage`/`cookieStorage` — a `Map`
  already satisfies the contract), `bearerAuth()` composing
  `headers`+`authenticate`+`refresh` around a store, and the server halves
  `bearerTransport()` / `payloadTransport()`.
- Server dispatch now gates on `client.ready` — session restore **plus**
  settled `onConnect` hooks — so a subscribe racing the hooks can no longer
  miss a room broadcast; a hook stalled past 5 s logs `onConnect.stalled`.

**Observability**
- Structured `logger` option (replacing `console`): one injected writer
  (`src/logging.js`, zero-import) normalizing a structured logger (pino/
  bunyan/winston, `(entry, message)`), a `Console` (`(message)`), or
  nothing. `false` silences a server outright; a shape matching neither
  disables logging rather than throwing. wrpc binds children per subsystem/
  connection/call, reachable as `context.log`; a throwing sink is contained
  to the line, not the call. Client `logger` is **off by default** — when
  on, an error is logged *and* emitted as `'error'`.
  `WrpcClientProxy` forwards the option.
- Three silent failure paths now report: a server-side subscription death
  used to answer `end` and log nothing; an aborted subscription's generator
  error was dropped entirely; `jsonParse(data) || {}` conflated "malformed"
  with "empty", hiding every unparseable packet behind one `||`.
- OpenTelemetry: `telemetry` accepts the `@opentelemetry/api` module or a
  custom `{ tracer, meter }` (tracer-only and meter-only both work; the
  module itself is never imported). Spans follow the OTel `rpc.*`
  convention and bracket the whole invocation. Fourteen instruments cover
  calls, durations, connections, subscriptions, broadcasts/fan-out size,
  stream bytes, backpressure, sessions and SSE channels.
  `includeIdentity: false` drops the peer address; a session token is never
  recorded at any setting. Every recording path contains its own failures.
- W3C trace context: `call`/`subscribe`/`event` packets may carry optional
  `tp`/`ts` fields, propagated per *packet* (not per connection) so each
  call in a batch keeps its own parent. wrpc hands the field to your
  propagator rather than parsing it, so propagation needs `{ api }` (or an
  explicit `propagation`). `trustRemoteContext` defaults to `true`; set it
  `false` when peers are untrusted.
- Telemetry discipline: unresolved method/event names collapse into an
  `<unknown>` bucket (never minted from peer-controlled text); metric
  attributes match span attributes per RPC semconv; the server dispatch
  path skips telemetry allocations entirely when disabled.
- Hot path: UTF-8 validation delegates to `node:buffer.isUtf8` above the
  native-call threshold (up to 70x on large frames vs `ws`); the frame
  parser stopped copying the 4-byte mask and allocating a `Result` per
  not-enough-bytes attempt; fragmented sends cork once per message; client
  batching serializes each packet once; error logging materializes
  `error.stack` only when a logger is enabled.
- Pluggable `generateId: () => string` on client (packet/subscription/
  stream ids) and server (context uuids, server-side stream ids, synthetic
  REST packet ids); a stream id is validated against the 255-byte
  chunk-header limit at the source. The browser runtime gained a
  `Math.random`-based uuid fallback for plain-http pages.
- Robustness against malformed/adversarial input: a malformed packet
  target is type-checked rather than trusted (an un-awaited dispatch that
  threw used to take the process down); every fire-and-forget dispatch has
  a terminal catch; a wire event or contract key named after an
  `Object.prototype` key cannot resolve up the prototype chain
  (`load()` defines units instead of assigning them); an `event`/`pong`
  packet over HTTP requires a persistent transport (400) instead of hanging
  the request; a socket abandoned by `terminate()` cannot close its
  reconnected replacement (scoped by socket identity); `createRedisAdapter`
  quits the subscriber it opened itself (never an injected one).
- A graceful WebSocket close now completes in milliseconds instead of ~1 s:
  the side *answering* a Close writes the echo, half-closes, and destroys
  after a short grace, per RFC 6455 5.5.1/5.5.2.
- A real `SECURITY.md` (scope, acknowledgement/fix windows, supported
  versions) and a stability/deprecation policy in `CONTRIBUTING.md`, with
  `@experimental` markers on the telemetry shapes and the engine-port
  `capabilities`.

### Fixed

- A cluster node that asked a peer for its presence `state` and never got
  the answer (the reply travels at-most-once too — the node's own inbox
  channel may not be subscribed yet on the first digest) kept its
  `syncing` flag forever and ignored every later digest, so its view of that
  peer stayed wrong until restart. The wait is now bounded: after two
  presence intervals without an answer the sync is asked again. Found by
  the multi-node bench on its first run.
- A ping arriving after the engine had FAILED the connection (a protocol
  error, an oversized or undecodable message) was still answered with a
  pong; RFC 6455 7.1.7 says nothing after the failure is acted on. Autobahn
  cases 4.1.3–4.2.5 flagged it; the full suite now passes. A ping after an
  app-initiated `close()` is still answered, as before.
- The uws engine never compressed an outbound frame: `UwsSocket.send` did not
  pass uws' third `compress` argument (which defaults to false), so a
  configured `compression` only ever applied to inbound messages while
  `capabilities.deflate` reported true. It now asks uws to compress, and
  `tests/adapters/uws.test.js` asserts RSV1 on the wire.
- `client.sessionReady` is assigned **before** the `onConnect` hooks run —
  the documented `await client.sessionReady` recipe used to await the
  constructor's resolved default and see `session === null`; the packet-POST
  and delegated paths now share the same restore promise instead of
  discarding it.
- A restore (or authenticate) failing **after** the socket opened restores
  the attempt count before terminating, so the backoff grows and `retries`
  exhausts instead of hammering `minDelay` forever — which also means the
  transport-fallback list is actually reached from a post-open failure.
- A rejected `WrpcClient.connect()` closes the half-born client instead of
  leaking it into `WrpcClient.connections` for `online()` to revive; a
  throwing `'restore-failed'` listener is escalated rather than becoming an
  unhandled rejection; `WrpcClient.online()` no longer aborts its re-open
  loop on the first client without an `'error'` listener.

### Changed (breaking)

- Unit version keys must be `unit.vN` (`auth.v1`, not `auth.1`) — the wrong
  spelling throws a `TypeError` at router build. The token is stored
  verbatim, which is what lets the REST `/vN` prefix be a plain
  concatenation.
- `new Server(application, options)` is gone: the server takes one options
  object with `router` (`new Server({ router, host, port, protocol,
  sessions, cors, basePath, engine, ws, logger })`); the metarhia-style
  `application.getMethod()` coupling is fully removed, procedures come from
  `defineRouter`, handlers receive `(context, args)`.
- `console` is gone (not deprecated) in favor of `logger` — the fastify
  adapter's `toConsole` shim went with it, `fastify.log` (a pino) now goes
  in directly.
- `Client.emit` is the local `Emitter` emit again, not a wire send for
  every name but `'close'` — use `client.sendEvent(name, data)` to send.
- `instanceId` must not contain `'.'` (it prefixes every client id as
  `<instanceId>.<generateId()>`).
- 5xx error messages no longer travel to the caller — only the status line
  does, details stay in the server log correlated by packet id; a 4xx
  message still travels verbatim. `error.expose = true` opts a message in.
- `cors.origins` is enforced on HTTP calls too, not only the WS upgrade —
  a disallowed origin gets 403 instead of running with the grant withheld.
- Unknown `access` values throw at router construction instead of silently
  meaning "any session".
- The per-call success log line moved to `debug`, and a Console sink drops
  `debug` outright.
- `maxBackpressure` defaults to `maxBuffer` (was unbounded) — `0` opts back
  into unbounded.
- `ServerWsTransport` is constructed as `(connection, meta)`;
  `ServerHttpTransport` wraps an abstract call description instead of node
  `req`/`res`.
- `Client.restoreSession`/`finalizeSession` are async (store-backed);
  dropping a connection no longer deletes the session.
- The `Emitter` warns instead of throwing when `maxListeners` is exceeded
  (fan-out to many stalled streams is legitimate); duplicate-listener and
  unhandled-`'error'` throws remain.
- `websocketPath` option removed — path gating follows `basePath` (or pass
  `ws: { path }`/`ws: { verifyClient }` through to the engine).
- Data-send methods' boolean now means "accepted without exceeding the
  buffer", not "accepted for send" — wait for `'drain'` after `false`
  (check `closed`, since a closed transport also reports `false`).
- The WebSocket engine internals (`WebsocketServer`, `Connection`, `Frame`,
  `FrameParser`, `ParseError`, `PARSE_ERR_CODES`, `OPCODES`, `CLOSE_CODES`,
  `CLOSE_TIMEOUT`, `MAGIC`) live at `@alexify/wrpc/ws`, not the main barrel
  — the main entry keeps only the RPC-level API.

### Changed

- Writes to `session.state` coalesce: the assignments of one turn become one
  `store.set` on a microtask (`create()` still persists the initial state
  immediately), and a session finalized in the meantime is not written back
  (`Session.end()`, called by `finalizeSession`). One round trip per turn to
  a shared store instead of one per assignment.
- Unicast frames are one contiguous buffer up to 16 KiB — header and payload
  in a single socket write, text utf8-encoded from a module scratch buffer
  instead of an intermediate `Buffer.from` — and header + payload writes
  above it. `sendText 4 KB` 735,099 → 1,671,520/sec; 200 B unchanged.
- `docs/guide/performance.md` no longer claims the fan-out frame was encoded
  once — before this release only the JSON was; utf8, deflate and framing
  were per recipient.
- Server transports carry a `kind` — `ws`, `http`, `sse` or `event` — as a
  metric attribute and log field.
- Every shell and adapter funnels its option bag through `rpcOptions()`
  rather than re-listing the core's options by hand.
- `ServerTransport.send()` returns the transport's backpressure signal, so
  a producer can wait for `'drain'` instead of buffering without limit.
- `src/telemetry/` is three files (shared/server/client) instead of one, to
  keep the browser bundle under its size budget.

### Documentation

- **The wire protocol is frozen as 1.0** (`docs/reference/protocol.md`):
  packet types, fields and meanings do not change within the major version;
  a new optional field may be added, and an unknown packet type still
  answers a `callback` with code 500, which is what makes an additive
  change safe for an older peer.
- The documentation site is the full structure, not a skeleton: a guide
  track (getting started, server, router, sessions, rooms, subscriptions,
  streams, scaling, client, typed client, CLI, TanStack Query, SSE, hooks,
  logging, OpenTelemetry, one page per adapter) plus a reference track
  (wire protocol, wire format, engine port) with grouped nav/sidebar.
- README rewritten: badges, a positioning table against tRPC and
  Socket.IO, an honest *When NOT to use wrpc*, the feature matrix, an
  exports table with one row per subpath, and the `pnpm size` bundle-size
  table.
- `CONTRIBUTING.md` added: development workflow, house rules not visible in
  the code (zero dependencies, `.d.ts`/`tsd` pairing, the uws teardown trap
  that wedges `node --test`), and the manual release checklist.

[Unreleased]: https://github.com/Alexis-Technologies/wrpc/compare/v5.0.1...HEAD
[5.0.1]: https://github.com/Alexis-Technologies/wrpc/compare/v5.0.0...v5.0.1
[5.0.0]: https://github.com/Alexis-Technologies/wrpc/compare/v4.2.1...v5.0.0
[4.2.1]: https://github.com/Alexis-Technologies/wrpc/compare/v4.2.0...v4.2.1
[4.2.0]: https://github.com/Alexis-Technologies/wrpc/compare/v4.1.1...v4.2.0
[4.1.1]: https://github.com/Alexis-Technologies/wrpc/compare/v4.1.0...v4.1.1
[4.1.0]: https://github.com/Alexis-Technologies/wrpc/compare/v4.0.0...v4.1.0
[4.0.0]: https://github.com/Alexis-Technologies/wrpc/compare/v3.1.0...v4.0.0
[3.1.0]: https://github.com/Alexis-Technologies/wrpc/compare/v3.0.0...v3.1.0
[3.0.0]: https://github.com/Alexis-Technologies/wrpc/compare/v2.2.0...v3.0.0
[2.2.0]: https://github.com/Alexis-Technologies/wrpc/compare/v2.1.0...v2.2.0
[2.1.0]: https://github.com/Alexis-Technologies/wrpc/compare/v2.0.1...v2.1.0
[2.0.1]: https://github.com/Alexis-Technologies/wrpc/compare/v2.0.0...v2.0.1
[2.0.0]: https://github.com/Alexis-Technologies/wrpc/compare/v1.0.0...v2.0.0
[1.0.0]: https://github.com/Alexis-Technologies/wrpc/releases/tag/v1.0.0
