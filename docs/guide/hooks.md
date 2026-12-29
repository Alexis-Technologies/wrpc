# Hooks

Cross-cutting behavior — tenancy, audit, rate limits, a user loaded for every
call — lives in **hooks**: named lifecycle phases, in the fastify tradition.
There is deliberately no `(ctx, next)` middleware chain: a hook runs and either
returns (the pipeline continues) or throws a coded error (the call ends with
that code). "After the handler" is a **later phase**, not code after a `next()`
call.

```js
const { defineRouter, WrpcError } = require('@alexify/wrpc');
const { defineHooks } = require('@alexify/wrpc/hooks');

const router = defineRouter(units, {
  hooks: defineHooks({
    onRequest: async (context, head) => {
      if (blocked.has(context.client.source)) throw new WrpcError('Blocked', { code: 403 });
    },
    preHandler: async (context) => {
      context.state.user = await loadUser(context.session);
    },
  }),
});
```

`defineHooks()` checks the phases and answers a value for the `hooks` option of a
server, a router and a [client](#client-hooks) alike: one may be given to all of
them. A client takes nothing else — in a browser the value is what brings the
machinery, so a page without hooks does not carry it. A server has its own, and
takes the bare object of phases too.

Since 4.0 there is **one lifecycle**. A call over a WebSocket, an HTTP request, a
[REST endpoint](./rest), a batch, an event stream, WebTransport, a WebRTC peer, a
worker's port or a [queue](./brokers/consumers), a subscription, an inbound
event, inside [fastify](./adapters/fastify) or not — each passes the same
phases, in the same order, with the same arguments. So does what a
[client](#client-hooks) sends.

## The pipeline {#the-pipeline}

```mermaid
flowchart TD
  P["routing, session"] --> R{{"onRequest"}}
  R -->|"access: identity, preAuthorize"| SUB{{"onSubscribe<br>a feed only"}}
  SUB --> PP{{"preParsing"}}
  PP -->|parsing| V1{{"preValidation"}}
  V1 -->|input validation, authorize, queue| V2{{"preHandler"}}
  V2 -->|handler| V3{{"preSerialization"}}
  V3 -->|output validation, serialization| SND{{"onSend"}}
  SND -->|write| RSP{{"onResponse"}}
  ERR["a failure, wherever it happens"] --> OT{{"onTimeout<br>a 408 only"}}
  OT --> OE{{"onError"}}
  OE --> SND
  GONE["cancelled, or the caller left"] --> AB{{"onRequestAbort"}}
```

Hexagons are phases; the labels between them are what wRPC itself does there.
*Who may do what* is no hook: it is [`auth`](./auth#rights), whose `preAuthorize`
and `authorize` stand at two of those labels. They refuse unless they answer
`true`, and are asked again while a feed or a room of the call lasts; a hook
refuses only by throwing, and runs once.

**Every `onRequest` ends in exactly one `onResponse` or `onRequestAbort`** —
whatever happened in between, a refusal and a 404 included — so what
`onRequest` takes, those two give back.

## Phases {#phases}

| Phase | When | Arguments | What it may do |
| --- | --- | --- | --- |
| `onRequest` | the session is restored; nothing is checked or parsed | `(context, head, extra)` | refuse: rate limits, blocks |
| `onSubscribe` | access passed, a feed is about to start | `(context, head, extra)` | refuse: quotas |
| `preParsing` | access passed, the payload is still raw | `(context, raw, extra)` | return another `raw`: decrypt, decompress, measure |
| `preValidation` | the payload is parsed | `(context, args, extra)` | refuse, or change fields of `args`: a tenant, a default |
| `preHandler` | the args are valid, and the caller has the right to them | `(context, args, extra)` | refuse, load, open a transaction |
| `preSerialization` | the handler answered | `(context, result, extra)` | return another result: redact, wrap |
| `onSend` | the answer is written as text | `(context, head, payload, extra)` | return another payload: sign, stamp |
| `onResponse` | the answer is sent | `(context, head, extra)` | observe: audit, metrics |
| `onRequestAbort` | the caller cancelled or left before an answer | `(context, head, extra)` | observe, in the place of `onResponse` |
| `onError` | any failure, before it is answered | `(context, error, extra)` | observe: reporting |
| `onTimeout` | a 408, before `onError` | `(context, error, extra)` | observe |
| `onUnsubscribe` | a feed that passed `onSubscribe` ended, whatever ended it | `(context, terminal, extra)` | observe: give a quota back |
| `onConnect` / `onDisconnect` | a client attached / went away (host and router only) | `(client, null)` / `(client, { rooms })` | per-connection state |

The arguments, on every carrier:

- **`head`** is the packet without its payload, frozen. In `onRequest` and
  `onSubscribe`: `{ type, id, method, meta }`, with `type` one of `'call'`,
  `'subscribe'`, `'event'` (and `lastEventId` on a subscribe). In `onSend`,
  `onResponse` and `onRequestAbort`: `{ type, id }`, with `type` one of
  `'callback'`, `'data'` (one value of a feed), `'end'`, `'event'` — and
  `error: { code }` where the answer is an error.
- **`raw`** is the payload as it arrived: text, bytes (`Uint8Array`), or `null`
  for a request without one. A hook answers in the same form.
- **`args`** are the parsed args, the same object the handler gets.
- **`payload`** is what will be written: the JSON text of a result, of a feed's
  value or of an error — or the [attachments](./streams#attachments) frame of an
  answer that holds bytes.
- **`context`** is the handler's own: `context.state` is what one phase leaves
  for the next, `context.method` and `context.procedure` say which call it is
  (`procedure` is `null` for a method that does not exist),
  `context.procedure.meta` is the place for a hook's per-procedure settings.

### `extra` {#extra}

The last argument of every phase holds what depends on the carrier or on the
stage. It is read-only, and made only for a call that has hooks.

| Field | What it is |
| --- | --- |
| `transport` | `'ws'`, `'http'`, `'sse'`, `'wt'`, `'webrtc'`, `'event'` (a worker's port), `'broker'` |
| `via` | `'rest'` for a call that came to an endpoint, `'packet'` for every other |
| `format` | the form of the payload being read or written: `'json'`, `'typed'` ([its schema's](../reference/protocol#typed-payloads)), `'frame'` (it holds bytes), `'codec'` (the application's own), `'raw'` (an endpoint's answer that is [no JSON](./rest#other-types)), `'parsed'` (a host's parser read it) |
| `part` | which part that is: `'args'`, `'body'` (an endpoint's, a queue message's), `'data'`, `'result'`, `'error'` |
| `args` | the args, from `onRequest` on |
| `source` | what arrived, in the shape its carrier gives it; up to `preHandler` |
| `result`, `error` | in the last phases: the result as the handler returned it, the whole error |

A credential is in none of them: the packet's `auth` field is taken off before
the first hook runs. Who authenticates a call reads it in
[`auth.authenticate`](./auth#per-call-checks).

::: warning `extra.args` in `onRequest` parses for anybody
Before `preParsing` the args are parsed when a hook first reads `extra.args` —
which in `onRequest` is **before the access check**: a body parsed for a caller
nobody has checked. Args that do not parse (broken JSON, a sealed body that
`preParsing` would open) make the read throw a `400`, which ends the call unless
the hook catches it. For a rule about the *data*, use `preValidation` or
`preHandler`: only callers who were let in get there.
:::

## Rules that hold everywhere

- **A throw ends the call.** The error's numeric `code` becomes the wire code
  ([which numbers do](../reference/errors#throwing-from-a-handler)),
  and (for a 4xx, or with `error.expose = true`) its message travels.
- **An error is an answer.** It passes `onError`, then `onSend` (`head.error`,
  `extra.part` is `'error'`), then `onResponse`. An `onSend` that throws on an
  error leaves a bare `500`: the error may be what it refused to let out.
- **The observing phases are contained**: a throwing `onResponse`, `onError`,
  `onTimeout`, `onRequestAbort`, `onUnsubscribe`, `onConnect` or `onDisconnect`
  is a `hook.error` line, and changes nothing it observes.
- **What observes a failure does not keep it from its caller for long**: see
  [below](#observer-timeout).
- **What `onSend` answers inside a packet is JSON** — a string of its own among it:
  `JSON.stringify(sealed)`. A text that is none is a `500`; only the body of an
  [endpoint](./rest) may be anything.
- **`onSend` changes what leaves only by what it returns.** The payload *is* the
  result, already written, so there is no `result` on the head to edit.
- **A method that does not exist** runs the host's and the router's hooks: what
  counts requests counts a scanner's too. What the server refuses before a call
  exists runs none — a `429` of `maxCalls`, a `503` while draining, a repeated
  id, a frame that is no packet.
- **`onConnect` is ordered against dispatch**: the first call of a connection
  waits until those hooks settled, with no deadline of its own
  (`onConnect.stalled` says so after 5 s).
- `system/introspect` is a procedure like any other: router-level hooks apply to
  it.
- **A `preParsing` hook has its price for the whole router.** With one anywhere in
  it, every message is read with its payload cut out as text and parsed after the
  hook: about 1.5 times the parse of a small message (`bench/raw-slice.js`). A
  router without one parses whole, as before.

## How long a hook may take {#observer-timeout}

Hooks are awaited, and a hook may wait for something that never comes: a report
to a service that is down, a lock, a `fetch` without a deadline. What holds then:

| A hook that never settles | What the caller gets |
| --- | --- |
| `preValidation`, `preHandler`, `preSerialization`, `onSend` | a `408` once the procedure's [`timeout`](./router#timeouts-and-queues) has passed |
| `onTimeout`, `onError` | the failure itself, once `observerTimeout` has passed |
| `onResponse`, `onRequestAbort`, `onUnsubscribe` | nothing waits for them |
| `onRequest`, `onSubscribe`, `preParsing` | nothing, until its own deadline: give what it waits for an `AbortSignal.timeout` |

`observerTimeout` — of a server, an adapter, a `PeerHost` and a
[client](#client-hooks) — is how long the observers of one failure may hold its
answer up, all of them together:

| `observerTimeout` | |
| --- | --- |
| `1000` (default) | the answer leaves a second later at most |
| any number of ms | the same with that bound |
| `0` | the hooks are started, and nobody waits for them |
| `Infinity` | they are waited for however long they take, as in fastify |

Every hook of the phase is started whatever the one before it did, works on past
the bound, and is said once in `hook.stalled`.

```js
new Server({ router, observerTimeout: 250, hooks: defineHooks({ onError: reportToSentry }) });
```

## Subscriptions and events {#subscriptions-and-events}

A **subscription** passes the phases of a call up to its handler, then
`preSerialization` and `onSend` for **every value** it yields (`extra.part` is
`'data'`), and `onResponse` and `onUnsubscribe` once it is over. A hook on a
feed's hot path is paid per value; a procedure that should not pay says
`preSerialization: false` or `onSend: false` ([below](#levels)).

An **inbound event** passes the phases of a call that nobody answers: no
`preSerialization`, no `onSend`, and a failure is `onError` and `onResponse`.

### Event order {#event-order}

Hooks are awaited, so an event with a slow hook could be overtaken by the one
behind it. `eventOrder` — of a server, an adapter, a `PeerHost`, and of a
[client](#client-hooks) — says how the events of one connection wait for each
other:

| `eventOrder` | An event waits for |
| --- | --- |
| `'all'` (default) | every event that came before it |
| `'event'` | the ones of its own name |
| `'none'` | nothing |
| `(name) => key \| null` | the ones with the same key; `null`: nothing |

```js
new Server({
  router,
  // A cursor is superseded by the next one: it holds nobody up.
  eventOrder: (name) => (name === 'cursor/move' ? null : name),
});
```

It waits for the one before it to **start** — its handlers run side by side, as
without hooks. Without hooks nothing waits at all. What waits is bounded per
connection: `eventOrder: { in: 'all', limit: 1024, bytes: 16_777_216, drop: 'new' }`
— by `limit` events and by the `bytes` of the messages they came in. Past either the
newest event is dropped, or the ones that waited longest under `drop: 'old'`, before
its first phase, with an `events.dropped` line; an event larger than `bytes` waits
alone. What a client **sends** is counted by `limit` only. Calls and asks never
wait.

::: warning A slow hook is slow for the events behind it
Under `'all'` one event with a hook that takes a second delays every event of
that connection by a second. Give the slow one a key of its own, or keep the
slow work out of its hooks.
:::

## Four levels, one flat pipeline {#levels}

```js
new Server({ router, hooks: defineHooks({ onRequest: audit }) });   // every router of the server

const router = defineRouter(
  {
    billing: {
      hooks: { preHandler: requireTenant },   // this unit only
      charge: procedure({
        access: 'session',
        preHandler: requireRole('admin'),      // this procedure only
        handler: async (context, args) => { /* ... */ },
      }),
      ping: procedure({
        access: 'public',
        preHandler: false,                     // none of the levels above
        handler: async () => 'pong',
      }),
    },
  },
  { hooks: defineHooks({ onRequest: rateLimit }) },   // every procedure
);

router.addHook('onError', reportToSentry);     // additive, after the fact
```

The server's hooks run first, then the router's, the unit's and the procedure's.
A procedure takes its phases as keys of its own, beside `handler`; the other three
take them under `hooks` — a unit as the bare object, which is where a phase may be
`false`. A phase in the wrong place is a `ConfigError` that says
where it goes, as is any option nobody reads: a guard that looks set and never runs
is the one thing a hook must not be.
Any level may name any phase of a call; `onConnect` and `onDisconnect` belong to
the server and the router. The levels are flattened **once**, when the router is
bound to its server, and a phase nobody registered costs a length check.
`merge()` carries a router's three levels with it.

**`false` takes a phase back** from every level above, in a unit or a procedure;
a list that starts with it takes back and adds its own:
`preHandler: [false, mine]`. The procedures that run without an inherited
`onRequest`, `preValidation` or `preHandler` are listed once at startup
(`hooks.disabled`), because a guard that does not run should not be a surprise.

## Where the queue stands {#queue}

A procedure's [`queue`](./router#timeouts-and-queues) is taken after validation
and before `preHandler`, so an invalid call never waits, and one that waits holds
nothing. `queue.before` — or `queueBefore`, for every procedure of a router or a
server — moves it.

## Client hooks {#client-hooks}

```js
import { connect } from '@alexify/wrpc';
import { defineHooks } from '@alexify/wrpc/hooks';

const client = await connect('wss://api.example.com', {
  hooks: defineHooks({
    onRequest: async (context, head) => {
      if (context.attempt > 1) metrics.retry(head.method);
    },
    onError: async (context, error) => report(context.method, error),
  }),
});
client.addHook('onResponse', async (context, head, extra) => log(context.method, head.error, extra.result));
```

The same phases, with the same arguments, in a browser as in Node. Hooks are not
in the main entry ([8 KB](./browser#what-a-page-adds) of a page that imports
them), so the value is all a client takes: bare phases are a `ConfigError`, and so
is what only hooks read — `observerTimeout`, `eventOrder`, `principal`, the local
[rights](./client#checking-a-right-before-calling) — or `addHook()` on a client
without `hooks`. Where you have no phases to give yet, pass `defineHooks()`.

A client has
two parts to play, and `context.role` says which one a hook is called for:

| | `'caller'`: what it calls, subscribes to, sends | `'handler'`: an ask it answers, an event it hears |
| --- | --- | --- |
| `onRequest` | an attempt begins | the message arrived |
| *access* | the local [`preAuthorize`](./client#checking-a-right-before-calling) | — |
| `preValidation`, `preHandler` | around the local check of `validatorCompiler` and the local [`authorize`](./client#checking-a-right-before-calling), before anything is sent | before the responder or the listeners |
| `preSerialization`, `onSend` | the args, then their text | the responder's result, then its text; an error's text |
| `preParsing` | the answer as it arrived: `extra.part` is `'result'`, `'data'` or `'error'` | the data as it arrived |
| `onResponse` | the attempt is over; `extra.result` holds the result | the answer is written, the listeners are done |
| `onRequestAbort` | its `signal` was aborted, or the connection closed | the connection closed before the answer |

So one function can serve both ends — `context.method`, `context.principal`,
`context.callMeta`, `context.state`, `context.signal` and `context.log` are there on either:

```js
const audit = async (context, head) =>
  context.log.info({ event: 'rpc', role: context.role, method: context.method, type: head.type });

const hooks = defineHooks({ onRequest: audit });

new Server({ router, hooks });
await connect(url, { hooks });
```

What is a client's own:

- **Every try is an attempt**, with a `context` of its own and `context.attempt`
  counting from 1: a [`retry`](./client#retrying), the call after a
  [refresh](./client#refreshing-a-credential), a feed opened again — after a
  reconnect, a refresh or a refusal `retry` lists.
- **What this side's own hook or validator throws is final**: it is neither
  retried nor refreshed for, whatever its code.
- `args` are a shallow copy per attempt: a field a hook sets is sent, and does
  not appear in the caller's object.
- The call's `timeout` includes its hooks, the ones that read its answer among
  them, and its `signal` takes it back whatever a hook is doing. A `preParsing` hook
  has as long for each value of a feed (`callTimeout`): past it the feed ends with a
  `408`.
- `onTimeout` hears of every `408`, this side's deadline and the server's answer
  alike: a call's own `timeout` runs at both ends, and either may be the first.
- Events wait for the hooks of the ones before them **each way**:
  `eventOrder: { in, out, limit, bytes, drop }`. An event sent with
  `unreliable: true` waits for none. The values of one feed always keep their
  order; more than `limit` of them, or of `bytes`, waiting behind a slow `preParsing` ends the
  feed with a `413`.
- `load()` and the calls of an `authenticate` hook pass the hooks too. A ping, a
  stream's chunks and `system/rooms-left` do not.
- A hook that calls the same client starts a lifecycle of its own: guard against
  a loop.
- In a [service worker](./browser), a page's hooks run in that page. The worker's
  proxy has none.

### `onConnect` and `onDisconnect` {#client-onconnect}

```js
const client = await connect(url, {
  hooks: defineHooks({
    onConnect: async (client, { reconnected, attempts }) => {
      settings = await client.call('app/settings');
    },
    onDisconnect: (client, { reconnecting }) => banner.show(reconnecting ? 'Reconnecting…' : 'Offline'),
  }),
});
// `settings` is there.
```

`onConnect` is a phase, not another name for the `'open'` event: `connect()`
waits for it, and so do the feeds and units that a reconnect restores. It runs on
every connection, in this order: the socket opens → `authenticate` →
`onConnect` → `'open'` → the feeds open again → `load()` → `'reconnect'`. It has
the time of `connectTimeout`; one that fails or takes longer is a `hook.error`
line, and the connection stays.

::: tip Calls the application makes meanwhile are not held
During a **re**connect the connection is usable while `onConnect` runs, because
the hook itself calls over it, and the client cannot tell its calls from the
application's. Code that must wait listens for `'open'`.
:::

## Recipe: a rate limit

See [Rate limiting](./rate-limiting#the-mechanism-onrequest) — one `onRequest`
hook, with limits per procedure, per unit and by default.

## Recipe: subscription quotas {#recipe-subscription-quotas}

`onSubscribe` refuses, `onUnsubscribe` releases — and because
`onUnsubscribe` fires on every ending (completion, error, unsubscribe,
disconnect), the quota cannot leak:

```js
const held = new WeakMap();

const hooks = defineHooks({
  onSubscribe: async (context) => {
    const used = held.get(context.client) ?? 0;
    if (used >= 10) throw new WrpcError('Subscription quota exceeded', { code: 429, expose: true });
    held.set(context.client, used + 1);
  },
  onUnsubscribe: async (context) => {
    held.set(context.client, (held.get(context.client) ?? 1) - 1);
  },
});
```

## Recipe: a sealed payload {#recipe-sealed-payload}

Both halves of one format, on every carrier: the caller seals the text in
`onSend`, the server opens it in `preParsing`, and what stands between — routing,
access, `meta` — stays readable.

```js
const seal = async (context, head, payload) =>
  payload === undefined ? undefined : JSON.stringify(await encrypt(payload));
const open = async (context, raw) => (raw === null ? null : decrypt(JSON.parse(raw)));

const hooks = defineHooks({ onSend: seal, preParsing: open });

await connect(url, { hooks });
new Server({ router, hooks });
```

The payload stands inside a JSON packet, so what `onSend` answers must itself be
JSON — here a string. For end-to-end encryption with key exchange see
[Encryption](./encryption).
