# Client

```js
const { WrpcClient } = require('@alexify/wrpc');

const client = await WrpcClient.connect('wss://host/api');
await client.load('chat');

const { id } = await client.api.chat.send({ text: 'hi' });
```

`load()` fetches the unit's shape from `system/introspect` and scaffolds
`client.api.chat` out of it: each method becomes a function, each subscription
a `{ subscribe, iterate }` object, and the unit itself is an `Emitter` where
server → client [events](./rooms) arrive.

::: warning `api` exists after `load()`
`client.api.chat` is `undefined` until `load('chat')` resolves, and every unit
is rebuilt on reconnect. Do not capture `client.api.chat.send` in a long-lived
variable — call through `client.api` each time.
:::

## Transports

One router answers on every transport below — the same procedures, rooms and
sessions, whichever one a client arrives on. Without `options.transport` the
URL picks: `ws:` and `wss:` mean a WebSocket, `http:` and `https:` plain
requests. Any other transport is a class you import and hand over, alone or in
an ordered fallback list.

<!-- The home page's "One router, every transport" table mirrors this one:
     tests/package/consistency.test.js keeps the shared columns equal. -->

| Transport | Chosen by | Calls | Events, subscriptions, cancel | Binary streams | Bytes in a packet | Compression | Encryption |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `ws` | `ws:` / `wss:` URL | ✅ | ✅ | ✅ | ✅ | ✅ | Noise |
| `http` | `http:` / `https:` URL | ✅ | ❌ (code 400) | ❌ | ✅ | ✅ | HPKE |
| `sse` | `ClientSseTransport` of `/sse` | ✅ | ✅ | ❌ | ❌ | ✅ | HPKE |
| `wt` | `ClientWtTransport` of `/wt` | ✅ | ✅ | ✅ | ✅ | ✅ | Noise |
| `webrtc` | `ClientRtcTransport` of `/webrtc` | ✅ | ✅ | ✅ | ✅ | ✅ | DTLS |
| `event` | `ClientEventTransport` of `/worker`, with `worker` | ✅ | ✅ | ✅ | ✅ | — | — |
| `broker`, stateless | `ClientBrokerTransport` of `/broker` | ✅ | ❌ (code 400) | ❌ | ❌ | ✅ | sealed |
| `broker`, session | the same, `mode: 'session'` | ✅ | ✅ | ✅ | ✅ | ✅ | sealed |
| `worker`, session | `ClientWorkerTransport` of `/worker` | ✅ | ✅ | ✅ | ✅ | — | — |
| `worker`, stateless | the same, `mode: 'stateless'` | ✅ | ❌ (code 400) | ❌ | ✅ | — | — |

- **Bytes in a packet** are [binary attachments](./streams#attachments): a
  `Uint8Array` in arguments, a result or an event arrives as bytes. Where the
  cell is ❌ — SSE and a stateless broker request, both [revision
  1](../reference/protocol#versioning) — bytes travel as the JSON objects 1.0
  made of them.
- **Compression** is off everywhere until both ends turn it on —
  [Compression](./compression) has the knob for each wire. A worker port never
  leaves the process, so there is nothing to compress.
- **Encryption** is the layer _above_ TLS, opt-in and experimental: a
  [Noise session](./encryption#session) on `ws` and `wt`, HPKE per request on
  `http` and `sse`, [sealed broker messages](./encryption#brokers). A WebRTC
  data channel is already DTLS end to end; a worker port never leaves the
  process — give `encryption` to the `WrpcClientProxy` in the worker instead.

The two a URL picks, `ClientWsTransport` and `ClientHttpTransport`, are in the
main entry. Every other class is its subpath's, so a page that does not use one
does not download it:

```js
import { connect, ClientWsTransport } from '@alexify/wrpc';
import { ClientWtTransport } from '@alexify/wrpc/wt';

// WebTransport where the browser has it, a WebSocket otherwise
const client = await connect('https://host/api', {
  transport: [ClientWtTransport, ClientWsTransport],
});
```

`wt` is [WebTransport](./wt) (experimental), `sse` is [Server-Sent
Events](./sse), `webrtc` is a [WebRTC](./webrtc) data channel to a peer,
`broker` is [RPC over a message broker](./brokers/rpc) between services
(experimental), `event` is a [worker](#workers) that holds the connection of
every tab, `worker` a [thread](./workers#service) of a Node.js process.

A transport nobody gave is refused, not guessed: a `broker://`, `worker://` or
`webrtc:` URL without its class is a `ConfigError` that names the class and the
import, and so are `wt` options without `ClientWtTransport`. Next to `worker`
the class is always `ClientEventTransport`: the URL is a label there, and its
scheme picks nothing. Only an `https:` URL says nothing of SSE: without
`ClientSseTransport` it means plain requests.

A class of your own goes in the same place. It has `open()`, `close()`,
`write()` and `on()`, and extending an exported class is the short way to them;
`static kind` is what logs, `'transport-fallback'` and
[hooks](./hooks#client-hooks) call it.

Anything HTTP cannot carry is an **error**, not a silent no-op: asking for a
subscription over HTTP is answered with code `400` rather than hanging.

::: tip Compression is the server's decision — and, in Node, one-directional
`ws` frames are compressed only when the server enables `perMessageDeflate`
(off by default). A browser then compresses both directions itself; a Node
client does not — its built-in `WebSocket` inflates but never deflates, so
client→server frames from Node are sent as-is unless the client's own
`compression` option is on and the server accepts it
([the Node client's frames](./server#node-client-frames)). See
[performance](./performance#compression-is-off-by-default).
:::

### Injecting `fetch` (http/sse)

The `http` and `sse` transports call `fetch` for every request; `options.fetch`
lets you hand in your own implementation instead of the runtime's global one —
re-resolved on every open, like `headers`. The intended use is a Node process
that talks wRPC to another wRPC server (a microservice calling a sibling
service) and wants undici's connection pooling, proxying, or caching tuned for
that traffic, without wRPC depending on undici itself:

```js
const { Agent, fetch: undiciFetch } = require('undici');

const agent = new Agent({ keepAliveTimeout: 10_000, connections: 128 });
const client = await WrpcClient.connect('http://internal-service/api', {
  fetch: (url, init) => undiciFetch(url, { ...init, dispatcher: agent }),
});
```

This is **not** a way to reach arbitrary third-party REST APIs through wRPC —
the http/sse transports only ever call the one connected wRPC server (packet
POSTs, or a [mapped REST leg](./rest) against that same server's own base
URL). Calling another service's API is still a plain, direct `fetch`/undici
call; `options.fetch` only tunes the transport wRPC itself uses.

## Options

```js
await WrpcClient.connect(url, {
  callTimeout: 7000,
  reconnect: { minDelay: 2000, maxDelay: 30000, factor: 2, jitter: true, retries: Infinity },
  heartbeat: { interval: 30000, timeout: 10000 },
  batch: { flush: 'microtask', maxSize: 16, maxBytes: 65536 },
});
```

| Option | Default | Meaning |
| --- | --- | --- |
| `callTimeout` | `7000` | Milliseconds a call waits for its answer; expiry rejects with a coded **408** `WrpcError`. A number from 1 to 2³¹ − 1 — anything else (a string from an environment variable, `Infinity`) is a `TypeError`, as it is for a call's own `timeout`. |
| `connectTimeout` | `30000` | Cap on the transport handshake **and on each hook the connection waits on** — `headers()`, `meta()`, `authenticate`, `refresh`; expiry rejects with a coded **408** and the normal backoff continues. `false`/`0` disables. A hook that waits for a person (a sign-in prompt) needs it raised, or belongs in an `authenticate-failed` listener. |
| `reconnect` | see below | `false` disables reconnection entirely. |
| `reconnectTimeout` | — | Shorthand for `reconnect.minDelay`. |
| `heartbeat` | `{ interval: 30000, timeout: 10000 }` | `false` disables it. |
| `maxStreams` | `256` | [Binary streams](./streams#limits) the server may have open on this client at once; past it an announcement is refused (`429` to a server that asked to hear). |
| `maxOutboundStreams` | `256` | Streams this client may have open **towards** the server at once; past it `createStream()` and `createBlobUploader()` throw a `WrpcError` of `429`. `Infinity` lifts it. |
| `maxStreamBuffer` | 64 MiB | Bytes this client holds in streams for readers that have not taken them — nothing in a browser can pause a WebSocket, so a reader that is behind counts too, past its mark of 32 chunks or two megabytes. The stream past it fails with `413`. It is also what [the window](./streams#limit) a download is held to is a share of: a server that waits on `write()`'s answer never gets that far. |
| `streamIdleTimeout` | `30000` | Milliseconds a stream from the server may go without a reader and without a byte — or with a reader that takes nothing of what waits — before it fails with `408` and is forgotten; and, twice that, how long an upload the server [holds back](./streams#limit) may hear nothing before this client stops it with a `408`. `Infinity` turns all of it off. |
| `streamHoldTimeout` | `300000` | Milliseconds an upload may stand at **one** [limit](./streams#limit) of the server's before this client stops it with a `408` — a server that keeps repeating a limit and never moves it. Looked at on the sweeps of `streamIdleTimeout`; `Infinity` turns it off. |
| `ws` | `{ highWaterMark: 1 MiB, lowWaterMark: 256 KiB, maxHighWaterMark: 16 MiB }` | The marks the `ws` transport [paces its writers](./streams#backpressure) by, in bytes the socket holds unsent: a stream's `write()` answers `false` above `highWaterMark`, and `'drain'` follows at `lowWaterMark`. `maxHighWaterMark` is how far the mark may grow in a tab whose timers are throttled — it comes back once they are not; equal to `highWaterMark`, it never grows. A value that is no positive integer, a low mark above the high one or a ceiling below it is a `ConfigError` from `connect()`. |
| `batch` | off | `true` takes the defaults. |
| `retry` | off | Opt-in retry of calls **and subscriptions**: `{ attempts: 2, on: [503], minDelay: 200, maxDelay: 2000, factor: 2, jitter: true }`, `true` for the defaults — see [Retrying](#retrying). |
| `transport` | from the URL | The class of a transport, or an ordered fallback list such as `[ClientWtTransport, ClientWsTransport]`. See [Transports](#transports). |
| `worker` | — | With `ClientEventTransport`: the worker that holds the connection — a `ServiceWorker`, a `SharedWorker`, a dedicated `Worker` or a raw `MessagePort` — or a function that answers one, asked on every open. See [Workers](#workers). |
| `workers` | — | With `ClientWorkerTransport`: the groups of threads the `worker://<group>` of the URL is one of — see [Worker threads](./workers#service). |
| `session` | — | With `ClientWorkerTransport`: the session you vouch for — see [Worker threads](./workers#service). |
| `authenticate` | — | Presents the connection's credential; awaited before the reconnect restore — see [Authenticating](#authenticating). |
| `refresh` | — | Single-flight credential refresh with a one-shot retry — see [Refreshing a credential](#refreshing-a-credential). |
| `credential` | — | A function whose answer rides every call, subscribe and event packet — and, on the REST leg, `Authorization: Bearer` — for a server that checks it per call — see [A credential on every packet](#per-packet-credential). |
| `signOut` | `'anonymous'` | What a [sign-out](#signing-out) does to the connection: `'anonymous'` keeps it for public methods, `'close'` closes the client. |
| `onSignOut` | — | Runs once per sign-out, before `'signed-out'`: where a token store is cleared — see [Signing out](#signing-out). |
| `hooks` | — | The [lifecycle hooks](./hooks.md#client-hooks) of this client: what it calls, what it answers, `onConnect`/`onDisconnect` — `defineHooks({ … })` of `@alexify/wrpc/hooks`. `client.addHook(phase, fn)` adds one later, to a client that has `hooks`. The five options below are read by them: without phases of your own, pass `defineHooks()`. |
| `observerTimeout` | `1000` | Milliseconds the [observers of a failure](./hooks#observer-timeout) — `onTimeout` and `onError`, together — may keep the caller from hearing of it. `0` waits for none, `Infinity` for as long as they take. |
| `eventOrder` | `'all'` | How events wait for the hooks of the ones before them, each way: `'all'`, `'event'`, `'none'`, a function, or `{ in, out, limit, bytes, drop }` — see [Event order](./hooks.md#event-order). |
| `preAuthorize`, `authorize` | — | Refuse a call the introspected `authz` says the user may not make, before it is sent: the functions of a server's policy, at the same stages — see [Checking a right before calling](#checking-a-right-before-calling). |
| `principal` | — | Who the user is, for those two and for `context.principal` of every hook: a value, or a function (async too) asked for every attempt. |
| `headers` | — | Connection-phase headers, re-evaluated per open; validated by `schema.headers` — see [Metadata](./metadata). |
| `meta` | — | Connection-phase metadata (unvalidated); per-call twin via `{ meta }` / `withMeta()` — see [Metadata](./metadata). |
| `carrier` | `'auto'` | ws only — how `headers`/`meta` leave on the handshake: real headers from Node, subprotocol tokens from a browser; `'protocol'` / `'query'` force one — see [Choosing the ws carrier](./metadata#choosing-the-ws-carrier-carrier). |
| `fetch` | global `fetch` | http/sse only — see [Injecting `fetch`](#injecting-fetch-http-sse). |
| `random` | `Math.random` | Jitter source; injectable so tests can pin the schedule. |
| `generateId` | uuid v4 | Packet/subscription/stream ids, and the [broker transport's](./brokers/rpc) session and correlation ids — bring your own (cuid/ulid/a test counter). Correlation ids, not secrets; every id must stay within 255 UTF-8 bytes. |
| `protocols` | `['wrpc.v2', 'wrpc.v1']` | WebSocket subprotocols to offer: the [protocol revisions](../reference/protocol#versioning) this client speaks, newest first, of which the server selects one — a 1.0 server selects `wrpc.v1`, and is then spoken to as 1.0 was (`client.revision` reads `1`). A [negotiated codec](./protoarray)'s tokens go first, and `client.codec` says which the server picked. `['wrpc.v1']` alone under `attachments: false`. `[]` offers nothing — revision 1, and a browser's declared bags go through the connect-URL query, since a carrier token needs a protocol the server can answer. |
| `validatorCompiler` | — | Pre-validates a call against the input schemas [introspection](./router#validators) carried, so a doomed call is refused here with the server's `400` — fastify's `({ schema, httpPart }) => validate`, or ajv itself. `validation: { ajv }` before 4.0. Under `validation: { output: true }` it checks an [ask's answer](./rooms#answers) too. |
| `serializerCompiler` | — | Writes an [ask's answer](./rooms#answers) by its `emits` entry's `schema.returns`, which introspection carries — fastify's `({ schema }) => serialize`, or fast-json-stringify behind `{ compile }`. |
| `validation` | `{ input: true, output: false }` | Which checks the `validatorCompiler` runs: `input`, a call before it is sent; `output`, an ask's answer before it is — one that does not hold is answered `500`. |
| `logger` | off | A Console or pino-shaped logger; observes errors in addition to the `'error'` event. |
| `telemetry` | off | `createTelemetry({ api })` of `@alexify/wrpc/telemetry` — see [Telemetry](./telemetry). |

## Starting without a server {#start}

`connect()` resolves with a connected client, and rejects when the first
connection cannot be made. `WrpcClient.start()` takes the same arguments and
answers the client itself, at once:

```js
import { WrpcClient } from '@alexify/wrpc';

const client = WrpcClient.start('wss://api.example.com/api', {
  retry: { attempts: Infinity },
});
client.on('open', () => client.load('chat'));
```

The first connection is made behind it, by the cycle that makes every later one:
a server that is down is a [reconnect](#reconnecting) to come, with its backoff, its
`'reconnecting'` and its `'reconnect-failed'`. It is for what has to start without a
server — a page opened offline, a [worker](./browser#shared-connection).

Until `'open'` the client is one during an outage. A call is refused with `503`, or
waits its turn under [`retry`](#retrying); a subscription is opened with the
connection. `load()` needs the server, `use()` with a
[static introspection](./typed-client) does not. A fallback list is gone through once
per attempt, from its first transport, until one of them opened. An `authenticate`
that fails is run again — told `reconnected: false` until a connection was usable, as
`'reconnect'` is said only of what follows one — and one that is refused for good is a
[sign-out](#signing-out). Options that are wrong throw from `start()` itself.

## Calls

```js
const result = await client.api.unit.method(args, { signal });
```

Slot 0 is always the procedure's arguments and slot 1 is always the client's
options — even for a procedure that takes nothing:
`client.api.system.ping(undefined, { signal })`.

The options slot also takes a per-call **`timeout`** (ms), overriding
`callTimeout` for this call and riding the packet so the server shortens the
procedure's own budget to match — the gRPC-deadline shape. Expiry rejects
with a coded **408**. And `retry: false`, which leaves the call out of the
client's [`retry`](#no-retry).

Aborting `signal` sends `{ type: 'cancel', id }` and rejects the call with a
`WrpcError` carrying code **499**. Cancellation is best-effort by nature — a
handler that never looks at `context.signal` runs to completion — but the
caller is rejected immediately and whatever the handler eventually returns is
dropped rather than delivered late.

Failures reject with a `WrpcError` whose `code` is the server's:

```js
try {
  await client.api.chat.send({ text: '' });
} catch (error) {
  error.code;      // 400 invalid input, 403 no session, 404 unknown method,
                   // 408 timeout, 499 cancelled, 503 queue overflow, 500 …
  error.message;
}
```

## Retrying

Off by default. With `retry`, a refusal with a code of `on` is tried again
after a jittered backoff, up to `attempts` more times — a call's, and since 4.2
a subscription's:

```js
const client = await connect(url, {
  retry: { attempts: Infinity, on: [503], minDelay: 200, maxDelay: 10_000 },
});
```

- **A call** goes out again with a fresh packet id, and its promise waits. It is
  never a silent offline buffer: nothing is queued, and a call may be made
  twice — list only codes that are safe for procedures that are not idempotent,
  or leave the call out with [`retry: false`](#no-retry).
- **A subscription** that ended with a listed code — refused when it was opened,
  on the way back from a reconnect, or failed later — is opened again from the
  last eventId it saw. `onError` is called once the last attempt was refused; a
  `for await` loop waits, and throws then.

A subscription's attempts are counted anew once it is open. The protocol has no
word for that, so the client goes by what it sees: the first value, or
`callTimeout` without a refusal. A feed that says a value and fails each time is
therefore opened again for as long as it does, whatever `attempts` says.

A credential that ran out is the [refresh](#refreshing-a-credential)'s first: a
`401` it answers for costs no attempt. `unsubscribe()`, an aborted `signal` and
`client.close()` end the wait. So does a lost connection: the reconnect opens
each subscription, once, and the count goes on. What a [hook](./hooks#client-hooks)
of this client refused is not tried again.

### A call that is not retried {#no-retry}

The policy is one for the whole client. What suits a feed, `attempts: Infinity`,
is wrong for a call whose caller has to hear that it was refused:

```js
await client.api.orders.push(order, { retry: false }); // a 503 rejects at once
await client.call('orders/push', order, { retry: false }); // the same
```

`false` is the only value. A `401` is still answered by the
[refresh](#refreshing-a-credential), which asks once more. It holds for packets
and for endpoints alike.

Under `attempts: Infinity`, give it to the calls your `authenticate` and
`refresh` hooks make. Those have a schedule of their own, and a call that is
tried again for ever outlives the run that made it: the next run adds another,
and each may spend a refresh token.

```js
refresh: async (c) => {
  tokens = await c.call('auth/refresh', { token: tokens.refresh }, { retry: false });
},
```

## Batching

```js
const client = await WrpcClient.connect(url, { batch: true });

const [a, b] = await Promise.all([
  client.api.math.double({ n: 1 }),
  client.api.math.double({ n: 2 }),
]);   // one frame, two answers
```

Calls issued in the same tick travel as one JSON array — one frame on a
WebSocket, one request on HTTP. `flush` is `'microtask'` or a delay in
milliseconds; `maxSize` and `maxBytes` force an early flush. `client.flush()`
sends whatever is waiting, right now.

Only `call` packets batch. A ping, a cancel or an unsubscribe is a control
packet whose entire point is to arrive immediately.

The server caps a frame at `maxBatch` packets (128 by default) — one frame
asking for unbounded work would otherwise be a denial of service.

## Reconnecting

The client reconnects on its own, with truncated exponential backoff and full
jitter:

```
delay = random(0, min(maxDelay, minDelay * factor ** attempt))
```

```mermaid
stateDiagram-v2
  state next <<choice>>
  [*] --> connecting: connect()
  connecting --> authenticating: transport open,<br>authenticate hook set
  connecting --> open: transport open,<br>no hook
  authenticating --> open: hook resolved
  open --> restoring: after a reconnect
  restoring --> open: units re-loaded —<br>'reconnect'
  connecting --> next: open failed<br>or connectTimeout
  authenticating --> next: hook threw
  restoring --> next: load() failed —<br>'restore-failed'
  open --> next: closed, or<br>heartbeat timeout
  next --> waiting: retries left
  next --> connecting: retries exhausted, next candidate —<br>'transport-fallback'
  next --> failed: last candidate exhausted —<br>'reconnect-failed'
  waiting --> connecting: the jittered delay
  failed --> connecting: 'online', or open()
```

That is the cycle after the first connection. The **first** connect never
waits: a candidate whose transport does not open hands over to the next one
on the list at once, and when the last one fails, or the `authenticate` hook
throws, `connect()` rejects and the client is closed.

`restoring` re-sends every subscription's `subscribe` (with its
`lastEventId`) first, then re-`load()`s the units, then emits `reconnect`. A
`restore-failed` means the `load()` failed. The client terminates that
connection and goes round again rather than staying half-restored. A
subscription the server refuses on the way back is opened again where
[`retry`](#retrying) lists the code, and otherwise ends on its own, with an
`end` packet carrying the error. `failed` is not final either: the browser's
`online` event or a manual `open()` starts the cycle again.

Jittering the **whole window** rather than adding a small offset is what breaks
up the thundering herd: after a server restart, a thousand clients that
disconnected in the same millisecond would otherwise all come back in the same
millisecond.

The attempt counter resets only after the connection has **survived**
`reconnect.stableAfter` milliseconds (default: `minDelay`) — a TCP open by
itself proves nothing. A peer that accepts the upgrade and immediately drops
it (a server shedding load mid-restart, a proxy that resets after the
handshake) therefore keeps climbing the backoff, exhausts `retries` and
reaches the fallback transport, instead of hammering the struggling server
at `minDelay` forever. `stableAfter: 0` restores the old reset-on-open
behavior.

On a successful reconnect the client reloads every unit it had loaded — the new
connection is a new server-side client, so its introspected method list has to
be rebuilt — re-opens every subscription from the last eventId it saw, and then
emits `reconnect`. The `api` unit objects themselves are reused, so event
listeners registered on them survive the outage.

## Authenticating

A reconnected socket is a **new server-side client**: whatever a login call
established belongs to the connection that died. The restore machinery
re-sends its `subscribe` packets *synchronously, before any await*, so an
`'open'` listener — whose body past its first `await` resumes a microtask
later — structurally cannot present a credential first. The `authenticate`
option is the seam that can:

```js
const client = await connect(url, {
  authenticate: async (client, { reconnected }) => {
    await client.call('auth/signIn', { token: readToken() });
  },
});
```

The hook is awaited in two places:

- **Inside `open()` on the first connect** — `await connect(...)` resolves an
  already-authenticated client. A throw here rejects `connect()` and leaves
  nothing behind (no reconnect timer, no registered connection) — with a
  [transport list](#transport-fallback) too: the hook's refusal is the
  application's verdict on the connection, not a transport failure, so no
  further candidate is tried behind its back. Only a candidate that never
  opened hands over to the next.
- **On every reconnect, BEFORE the restore** — the subscriptions are
  re-opened and the units re-loaded only after the hook resolved, so a
  `session`-gated feed resumes instead of being refused with a terminal 403.
  This also unblocks `introspection: 'session'` servers, whose reconnect
  `load()` would otherwise 403 forever.

Inside the hook, address methods as `client.call('unit/name', args)` — `api`
is built by `load()`, which runs after auth. With a hook configured, `'open'`
fires **after** a successful authentication: "open" means usable.

A throw on a reconnect terminates the transport, emits
**`'authenticate-failed'`** (`{ error, attempts, reconnected }`), and hands
control to the normal backoff — retries grow, `retries` exhausts, a
[fallback transport](#transport-fallback) gets its turn (the hook runs there
too). A credential that will not fix itself (a revoked account, a bad
password) should not retry: call `client.close()` inside the hook before
throwing, and the cycle stops.

### Refreshing a credential

`authenticate` heals a **new** connection; `refresh` heals a **live** one
whose credential expired mid-session:

| | `authenticate` | `refresh` |
|---|---|---|
| Runs | on open / reconnect, before restore | when a call is refused with a listed code |
| Concurrency | one connection, one run | **single-flight**: N concurrent refusals, one run |
| On success | `'open'`, then restore | each refused call retried **exactly once**, fresh packet id |
| On failure | terminate + backoff | the **original** refusal surfaces, never the refresh's error |

```js
const client = await connect(url, {
  authenticate: (c) => c.call('auth/signIn', { token: tokens.access }),
  refresh: {
    on: [401, 403], // wrpc's own "no session" refusal is 403; app-level is usually 401
    handler: async (c) => {
      tokens = await c.call('auth/refresh', { token: tokens.refresh });
    },
  },
});
```

The retry path covers both the packet leg and the REST leg of mapped
methods, **and the subscribe leg**: a subscription refused with a listed
code runs the same single-flight refresh and is re-opened exactly once —
the case that matters is the reconnect after an outage longer than the
credential, where every re-subscribe would otherwise earn a terminal 403
while plain calls quietly heal. Guard rails, by construction: the retry
calls the wire directly, so a second refusal surfaces as-is (no loop);
calls made *inside* the `authenticate` hook never trigger a refresh (no
recursion); and a call made *by the refresh handler itself* that is refused
surfaces its refusal instead of joining the run that is awaiting it (no
deadlock). A subscription refused with a code **outside** `refresh.on` is
left to [`retry`](#retrying), and is terminal where that does not list it
either — re-subscribe from the handle's `onError` if such a feed can outlive
its session.

A call refused for the credential **before** — it crossed the renewal on the
wire — goes out again under the new one, with no second refresh. Aborting a
call's `signal` ends its wait for a refresh at once, with a `499`.

### A credential on every packet {#per-packet-credential}

`headers` present a credential to the **connection**. A server with
[per-call checks](./auth#per-call-checks) can be handed one with every packet
instead, and checks the call by it alone:

```js
const client = await connect(url, {
  credential: () => tokens.access, // a string, or null for none
  refresh: async (c) => (tokens = await c.call('auth/refresh', { token: tokens.refresh })),
});
```

It is read on every open — after `authenticate` — and again inside every
refresh, so a packet never waits for it, and it wins over the connection's
session for that call. `bearerAuth({ perCall: true })` from
[`@alexify/wrpc/auth`](./auth#the-client-half-stores-and-bearerauth) wires it
to a token store. On the REST leg it is the request's `Authorization: Bearer`,
unless `headers` declare one — and on plain requests a `headers` function is asked
again after every refresh and sign-in. Send it only to a 4.0 server: an older one ignores the field and hands it
to its hooks.

### When a refresh fails {#when-a-refresh-fails}

Not every failure of a refresh means the user must sign in again. A server
restarting answers the refresh call `503`, or closes the socket under it —
signing the user out for that would be wrong. So the client tells them apart:

| The refresh failed with | Means | What happens |
| --- | --- | --- |
| a code of `refresh.fatal` (default `[401, 403]`), or an error with `signOut: true` | the credential was refused | the client [signs out](#signing-out) |
| anything else — `408`, `429`, `5xx`, a closed socket, an error without a code | the server's moment | tried again |

Tried again how: never while the connection is down — the reconnect's
`authenticate` heals that — and otherwise `refresh.retry.attempts` times (5)
a growing wait apart (500 ms doubling, up to 30 s, with jitter), one run for
every caller. A run that still fails rests the refresh for
`refresh.cooldown` ms (60 s; `0` turns the breaker off): a refused call
meanwhile comes back at once, and the next refusal after the rest lets ONE
attempt through. `refresh.onExhausted: 'signOut'` signs out instead of
waiting. A caller waits for a run no longer than its own deadline
(`timeout`, `callTimeout`) and then gets its refusal back with
`details.refresh: 'pending'`; the run goes on.

```js
const client = await connect(url, {
  refresh: {
    handler: async (c) => (tokens = await c.call('auth/refresh', { token: tokens.refresh })),
    fatal: [401, 403],
    retry: { attempts: 5, minDelay: 500, maxDelay: 30_000 },
    cooldown: 60_000,
    onExhausted: 'wait',
  },
});
```

`retry: false, cooldown: 0` is one attempt and no breaker — the 3.1 schedule.
A feed whose refresh failed for now is owed one: it opens again once a later
refresh, a sign-in or a reconnect succeeds, and the client tries for it by
itself when the breaker's rest is over — a page that only listens makes no call
that would.

| `refresh.…` | Default | |
| --- | --- | --- |
| `handler` | — | Renews the credential; `refresh: fn` is the same with every default |
| `on` | `[401]` | The refusal codes that run it |
| `fatal` | `[401, 403]` | The codes of its own failure that sign out |
| `retry` | `{ attempts: 5, minDelay: 500, maxDelay: 30000 }` | The attempts of a run; `false` for one |
| `cooldown` | `60000` | Milliseconds the breaker rests it; `0` for no breaker (a feed is then tried for every `maxDelay`) |
| `onExhausted` | `'wait'` | Or `'signOut'` |

A server with [per-call checks](./auth#per-call-checks) says why it refused:
a `403` with `details.reason: 'forbidden'` is a right the caller lacks and is
never refreshed, even with `403` in `refresh.on`; a `401` with `revoked` is a
session that was ended, and signs out without a refresh. A `403` without a
reason (a server without `auth`) is refreshed as before when it is listed.

### Signing out {#signing-out}

A refused credential or a revoked session signs the client out — once, and so
does a reconnect whose `authenticate` is refused with a code of
`refresh.fatal`: the next one would present the same credential.
`client.signedOut` is true at once, `onSignOut(client, { reason, error })` runs
(where a token store is cleared: `bearerAuth` does it), and `'signed-out'` is
emitted when it is done — so a listener may sign in again there. `reason` is
`'revoked'`, `'refresh'`, `'authenticate'` or `'refresh-unavailable'`. `signOut: 'anonymous'` (the default) keeps the connection for public
methods and refreshes nothing until a sign-in; `signOut: 'close'` closes the
client.

```js
client.on('signed-out', ({ reason }) => router.push('/login'));
// … after the user signed in again:
await client.reauthenticate(); // runs `authenticate` on the live connection, reads the credential again
```

A reconnect whose `authenticate` succeeds signs back in too.

### Checking a right before calling

With the server's `introspection: { authz: true }`, each method carries its
`authz`, and the client can refuse a call before it is sent. It takes the two
functions of the server's [policy](./auth#rights), with the same arguments, so
one module serves both ends:

```js
// shared/access.js
export const preAuthorize = (context, principal, authz, extra) => {
  if (principal === null) return undefined; // a page nobody signed in to: the server says 401
  if (principal.roles.length === 0) return false; // Kerberos throws on it
  return kerberos.isAllowed({ principal, resource: resourceOf(authz, extra.args), action: authz.action });
};

// the page
import { defineHooks } from '@alexify/wrpc/hooks';

const client = await connect(url, {
  hooks: defineHooks(), // what asks them: a right without it is a ConfigError
  preAuthorize,
  // What only a page knows: the record it has loaded already.
  authorize: (context, principal, authz, args) => {
    const patient = cache.get(args.id);
    if (principal === null || patient === undefined) return undefined; // the server knows
    return kerberos.isAllowed({ principal, resource: toResource(patient), action: authz.action });
  },
  principal: () => session.user,
});
```

| | When | Is handed |
| --- | --- | --- |
| `preAuthorize` | behind `onRequest`, before the args are checked | `(context, principal, authz, extra)`; `extra.args` are the caller's |
| `authorize` | behind `validatorCompiler`, before `preHandler` | `(context, principal, authz, args, extra)`: the args that leave, as `preValidation` hooks left them |

`true` lets the call go. So does `undefined`, which on a server refuses: this
end may not know the record a call names, and the server does. Anything else is
a `403` with `details: { reason: 'forbidden', local: true }`, and nothing goes on
the wire. What a function throws rejects the call as it is, and is neither
retried nor refreshed for.

A [feed](./subscriptions) is asked the same way, by a function that answers a
promise too, and again every time it is opened again. `context.role` is
`'caller'` here and `'handler'` on a server.

It is advice for the interface — hide a button, skip a doomed round trip: the
server asks its own functions regardless. A call by name (`client.call`) and a
method without an `authz` are asked nothing.

## Transport fallback

`transport` also accepts an **ordered list** of candidates:

```js
import { connect, ClientWsTransport, ClientHttpTransport } from '@alexify/wrpc';
import { ClientSseTransport } from '@alexify/wrpc/sse';

const client = await connect('wss://host/api', {
  transport: [ClientWsTransport, ClientSseTransport, ClientHttpTransport],
});
```

There is deliberately **no default order** — the list is yours. Every class
is checked up front (a fallback that fails at fall-back time is a fallback
nobody tested), and `ClientEventTransport` cannot appear in one: behind a
worker there is one way to go. Neither can `ClientRtcTransport` in practice: it
speaks over a `link` (or a raw data `channel`) given in the options rather than
to a URL, and [`WrpcPeer`](./webrtc) constructs it for you.

The semantics:

- `reconnect.retries` applies **per candidate**. When one exhausts its
  budget, the next takes over with a fresh counter and an immediate first
  try — the backoff was guarding the old endpoint, not the new one.
- **The default never exhausts.** `retries` defaults to `Infinity`, so once a
  connection has been up, the client retries the candidate it is on forever
  and never reaches the next one. Only the first connect walks the list
  without a budget, because nothing was connected yet to recover. For the
  list to matter after that, give it a finite budget:
  `reconnect: { retries: 5 }`.
- Each hand-over emits `'transport-fallback', { from, to }`, by name
  (`'wt'`, `'ws'`); only the LAST
  candidate exhausting emits `'reconnect-failed'`. There is no wrap-around,
  and no automatic upgrade back — reconnect the client if you want `ws`
  again.
- **Calls find their way by themselves.** On `'http'` a method whose procedure has
  an [`http` mapping](./rest) goes to its endpoint, any other as a packet — also
  the methods learnt over the socket, and even where the server refuses to be
  introspected again (`'restore-failed'`; what is known stays known).
- The URL is re-spelled per candidate (`wss:` ⇄ `https:`), so one URL
  serves the whole list.
- **Capability loss is loud.** Falling onto a non-persistent transport
  (plain `http`) fails every live subscription immediately with code `400`
  — not one refused re-`subscribe` at a time. Prefer `sse` ahead of `http`
  in the list if feeds matter: it carries events, subscriptions and cancel
  (everything but binary streams).

A fallback list is several ways to reach **one** backend. Talking to several
*different* backends at once — a REST service, a realtime one, a local
worker — is a separate concern; see [Multiple backends](./multiple-backends).

## Heartbeat

A browser `WebSocket` exposes no protocol-level ping, so a connection that died
without a close frame — a dropped NAT mapping, a suspended laptop, a proxy that
stopped forwarding — looks perfectly open from JavaScript until the first call
times out.

The client therefore sends an application-level `{ type: 'ping' }` every
`interval` and expects a `{ type: 'pong' }` within `timeout`; a miss emits
`heartbeat-timeout` and forces a reconnect.

Each transport decides whether it wants one: the persistent ones — the
WebSocket, [SSE](./sse), [WebTransport](./wt), a [WebRTC](./webrtc) data channel
and a [broker session](./brokers/rpc) — do; plain HTTP and a stateless broker
request do not, since a request/response transport has no connection to keep
alive. Behind a [worker](#workers) there are two: the `WrpcClientProxy` keeps
one with the server, and each page keeps one with the worker, which answers
it itself. A port says nothing when its worker is gone — terminated, crashed,
a Service Worker its browser stopped — so without it a call waited out its
timeout and an upload the worker was pacing waited for good; with it the page
closes the port and dials the worker again, which also wakes a Service Worker
that was stopped. A worker that is gone for good is dialled, found silent and
dialled again, one `heartbeat-timeout` at a time: a port cannot fail to open.
A Service Worker that was **replaced** is not waited for like that — it says
so, and the page [dials the one that took over](#a-worker-that-is-replaced).

A deadline that fires a whole `timeout` late was slept through — a tab that
was frozen, a loop that was blocked — and the pong may be waiting right
behind it: the client asks once more before it gives the connection up.

## Events

```js
client.on('open', () => {});
client.on('close', () => {});
client.on('reconnecting', ({ attempt, delay }) => {});
client.on('reconnect', ({ units, attempts, subscriptions }) => {});
client.on('reconnect-failed', ({ attempts }) => {});
client.on('restore-failed', ({ error, attempts }) => {});
client.on('authenticate-failed', ({ error, attempts, reconnected }) => {});
client.on('refresh-failed', ({ error, cause, transient }) => {}); // once per run; `transient`: it is tried again
client.on('refresh-stalled', ({ error, cooldown }) => {}); // the breaker rests the refresh
client.on('signed-out', ({ reason, error }) => {});
client.on('heartbeat-timeout', () => {});
client.on('transport-fallback', ({ from, to }) => {});
client.on('drain', () => {}); // a paced transport takes more
client.on('rooms-left', ({ rooms, code, reason }) => {}); // rooms a call joined for an identity that is over
client.on('unhandled-event', ({ name, data }) => {});
client.on('error', (error) => {});
```

Server → client events for a **loaded** unit arrive on the unit itself
(`client.api.chat.on('message', …)`); anything that reaches no listener
surfaces as `unhandled-event` rather than vanishing. A client with
[hooks](./hooks#client-hooks) keeps events in the order they came, each way, by its
[`eventOrder`](./hooks#event-order); and what must be there before the first call —
settings, a joined room — belongs in its [`onConnect`](./hooks#client-onconnect),
which `connect()` waits for, not in an `'open'` listener.

`client.attempt` is how many reconnect attempts have been made since the last
successful open, and `client.active` is whether the transport is up.

## Answering the server

The server can [ask](./rooms#asking-a-room) — an event that expects an
answer. The client registers exactly one responder per event name:

```js
client.respond('chat/confirm', async (data) => ({ ok: true }));
client.unrespond('chat/confirm');
```

The responder's return value (or thrown error, with its `code`) travels
back as the answer. An ask with no responder is answered `501` immediately
and still surfaces as `unhandled-event`. Registration is client-level, not
per-unit — unit objects carry server-named methods, where a method called
`respond` would collide — and works before `load()`.

## Offline and online

```js
WrpcClient.offline();   // close every client's transport
WrpcClient.online();    // reopen them
```

Static, because connectivity is a property of the machine rather than of one
connection. `WrpcClient.initialize()` wires them to the browser's `online` /
`offline` events; `WrpcClient.connections` is the live set.

## Workers

A worker can hold the connection while every page talks to the worker over a
`MessagePort` — one socket for all tabs, and (with a Service Worker) a peer
that survives a page reload. In the worker:

```js
import { WrpcClientProxy } from '@alexify/wrpc/worker';

const proxy = new WrpcClientProxy({ callTimeout: 7000 });
await proxy.open();
```

…and in the page, hand `worker` whatever holds the proxy, with the transport
that dials it:

```js
import { connect } from '@alexify/wrpc';
import { ClientEventTransport } from '@alexify/wrpc/worker';

// a Service Worker
const client = await connect(url, {
  transport: ClientEventTransport,
  worker: navigator.serviceWorker.controller,
});

// a SharedWorker — reached through its port
const shared = new SharedWorker('/wrpc-worker.js', { name: 'wrpc' });
const client = await connect(url, { transport: ClientEventTransport, worker: shared });
```

A dedicated `Worker` or a raw `MessagePort` work the same way. `url` is the
server the proxy connects to; without it the URL is derived from the worker's own
`location` — right for a Service Worker on the site it serves, and what a
SharedWorker proxying to another origin overrides. Of the client's options such a
proxy reads `callTimeout`, `reconnect`, `heartbeat`, `ws`, `encryption`, `telemetry`
and `logger`. For any other — `authenticate`, `headers`, a codec — make the client
yourself and hand it over: `new WrpcClientProxy({ client })`, which is also how the
worker's own code [uses the same connection](./browser#shared-connection).

### A worker that is replaced {#a-worker-that-is-replaced}

A page outlives its Service Worker: a new version installs, takes over, and
the old one is `redundant` for good — whatever is posted to it goes nowhere.
The client follows by itself. It listens to the worker it dialled, closes the
port the moment that worker turns `redundant` (no heartbeat is waited for),
and the reconnect that follows dials `navigator.serviceWorker.controller`:
the worker that took over. Calls and streams in flight fail as on any
reconnect (`503`); subscriptions, loaded units and `authenticate` are
restored. A browser calls the old worker redundant a moment **before** it
moves the page to the new one, so until the page has a controller that is
another worker and alive, an open fails (`Worker not available`) and the
reconnect cycle keeps asking — in Chrome the page is back within some tens
of milliseconds, whether the new worker calls `clients.claim()` or only
`skipWaiting()`. A worker that waits (no `skipWaiting()`) replaces nothing
while the page is open, and neither does `unregister()`: the page keeps its
worker, and its connection, until it unloads.

`worker` also takes a **function**, asked on every open — for a worker that
is not the page's controller, or one you want to choose yourself:

```js
const client = await connect(url, {
  transport: ClientEventTransport,
  // the registration's active worker, whichever version that is by now
  worker: async () => (await navigator.serviceWorker.ready).active,
});
```

It may be async and is held to `connectTimeout`; answering `null` fails that
open and is asked again at the next. On the **first** `connect()` a failed
open is a rejection, so wait for the worker there, as above. Until 3.1 the
client dialled the object it was handed for as long as it lived: after an
update, every reconnect "opened" a port to the dead worker and timed out on
its heartbeat, for good.

The packets are identical on both hops, so nothing above the transport
changes. Each `connect()` gets its own `MessageChannel` to the worker — two
workers from one page are two independent clients; the
proxy routes answers back to the port that asked and broadcasts events to
every port, sends a binary stream's chunks after its announcement, and lets
go of a port when its page closes it, terminating any upload it left half
sent.

An upload is [held back](./streams#backpressure) across both hops. A port
takes whatever it is posted and has no buffer to ask about, so the page asks
the worker instead: a megabyte posted, a ping, and the pong is the stream's
`'drain'`. The worker answers once it has taken what the page posted — and
not while its own socket is full, which is what keeps a large upload out of
the worker's memory. No timer is involved, so a hidden tab uploads as fast
as one in front; the socket's own marks are the proxy's
[`ws` option](#options). Nothing is asked before the worker's first answer
to the port — the moment `connect()` resolves is a few messages earlier.

A stream's [limit](./streams#limit) crosses the worker too. The server's
word on an upload goes to the page that announced it. A page's word on a
server stream goes up as the least of what the pages reading that stream
said — every page is sent the stream, and the slowest reader is the one to
wait for; a page that has said nothing for a minute no longer counts, so a
tab that died without closing its port does not hold the page beside it.
And an upload the worker cannot take further — its connection lost, or
never made — is answered `503` on the stream's id: its `writable.error`
says so and `upload()` rejects, where it used to resolve with nothing sent.

A subscription is answered the same way. When the worker loses its server,
every feed of its pages ends with `503`, and so does one a page asks for while
there is no server: with [`retry`](#retrying) on the **page's** client they
come back by themselves. A worker of 4.1 or older drops the second kind without
a word, so update the page and the worker together.

The worker can answer calls itself, with a server or without one: `router` takes
[procedures that run in the worker](./browser#worker-procedures), and the page calls them
like any other. This is also how a purely local backend — one fronting `IndexedDB`, say —
joins a client that otherwise talks to remote services over `ws`/`http`/`wt`;
see [Multiple backends](./multiple-backends#a-local-backend-behind-a-worker)
for the combined picture.

## In a browser bundle

The package ships a browser entry (`src/index.browser.js`), resolved
automatically by any bundler that honours the `browser` field — webpack,
Vite, esbuild with `platform: 'browser'`, Rollup (with
`@rollup/plugin-node-resolve` and `browser: true`), Parcel, Bun. It contains the client, the streams and the
chunk helpers, and **no Node builtins** — the server half is not in it.

The main entry is under 30 KB min+gzip in that build; `scripts/size.js` enforces a
budget on it in CI. What a page may not need is a subpath of its own:
[hooks](./hooks#client-hooks), [telemetry](./telemetry), every transport but
`ws` and `http`, a worker's proxy. See [Browser & bundling](./browser) for the full table, the
`browser` field map, and what is deliberately missing from that entry.
