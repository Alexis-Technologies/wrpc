# Router & procedures

A router is a plain object of units, each holding procedures. It is the one
thing the server needs to know, and the thing `system/introspect` describes to
clients.

```js
const { defineRouter, procedure } = require('@alexify/wrpc');

const router = defineRouter({
  chat: {
    send: procedure({
      access: 'session',
      input: (args) => {
        if (typeof args?.text !== 'string') throw new Error('text is required');
      },
      handler: async (context, { text }) => ({ id: await store.append(text) }),
    }),
  },
  'auth.v1': {
    signIn: procedure({ access: 'public', handler: async (context, args) => { /* ... */ } }),
  },
});
```

## A call, end to end

```mermaid
sequenceDiagram
  autonumber
  participant C as client
  participant D as dispatcher
  participant R as Router
  participant P as procedure
  C->>D: call { id, unit, name, args }
  D->>R: getProcedure(unit, name)
  R-->>D: procedure + its flattened hook chain
  D->>P: invoke(context, args)
  Note over P: access → input → queue slot →<br>handler → output, under a timeout
  P-->>D: result
  D-->>C: callback { id, result }
```

A failure takes the same path back: the procedure throws, and the client
receives `callback { id, error: { code, message } }` with the error's numeric
`code`. Nothing about that shape depends on the transport — the same exchange
happens over [HTTP](./server), [SSE](./sse) and a worker port.

## Procedures

`procedure(options)` builds one. Everything but `handler` is optional:

| Option | Default | Meaning |
| --- | --- | --- |
| `handler` | — | `(context, args, subscription) => result`. Required. |
| `access` | `'session'` | `'public'` is callable by anyone. **Any other value requires a session.** |
| `input` | — | Validates/coerces the arguments. Failure is code `400`. |
| `output` | — | Validates/coerces the result. Failure is code `500`. |
| `timeout` | `0` | Milliseconds; exceeding it fails the call with code `408`. |
| `queue` | — | `{ concurrency, size, timeout, before }`; overflow fails with code `503`. |
| `meta` | `{}` | Free-form; surfaced by introspection. `meta.description` becomes a doc comment in generated types. |
| `signature` | — | A descriptor for [codegen](./cli), not validation. |
| `kind` | inferred | `'call'` or `'subscription'`; an async generator handler is detected. |
| `worker` | — | `true` or `{ group, exclusive }`: the handler runs in [a group of threads](./workers#handlers) of the server's `workers`; `{ file, name }` in the place of a `handler`. Written with `procedure()`. |

Three spellings are accepted wherever a procedure goes, so the simple case
stays simple:

```js
defineRouter({
  math: {
    double: procedure({ access: 'public', handler: async (ctx, { n }) => n * 2 }),
    triple: { access: 'public', handler: async (ctx, { n }) => n * 3 },  // options object
    quadruple: async (ctx, { n }) => n * 4,                              // bare function
  },
});
```

A bare function gets the defaults — which means `access: 'session'`. That is
deliberate: forgetting to declare access should close a procedure, not open it.

### Access

The dispatcher's rule is exactly one line: a client with no session may call
`access: 'public'` and nothing else. There is no third value: `access: 'admin'` is
a `ConfigError`, because a level that looks enforced and is not would be a hole.
What a session may do is the [`auth` policy](./auth#rights)'s to ask —
`preAuthorize` and `authorize`, with a policy engine of yours behind them.

### Validators

An `input`/`output` validator is either a plain function or a
[Standard Schema](https://standardschema.dev) object — which means Zod, Valibot,
ArkType and friends plug in **without wRPC depending on any of them**:

```js
const { z } = require('zod');

procedure({
  input: z.object({ text: z.string().min(1) }),
  output: z.object({ id: z.string() }),
  handler: async (context, { text }) => ({ id: '1' }),
});
```

### Compilers {#compilers}

The third spelling is **declarative**: a fastify-shaped `schema` object plus
injected compilers, with fastify's names and shapes. wRPC imports no schema
library — you pass your own — and every declared part compiles **once**, when
the router is built and bound to its server:

```js
const Ajv = require('ajv');
const fjs = require('fast-json-stringify');

const router = defineRouter(units, {
  validatorCompiler: new Ajv({ coerceTypes: true }),            // or ({ schema, httpPart }) => validate
  serializerCompiler: ({ schema }) => fjs(schema),              // or { compile: (schema) => fjs(schema) }
});

procedure({
  http: { method: 'POST', path: '/projects/:orgId', status: 201 },
  schema: {
    params: { type: 'object', properties: { orgId: { type: 'string' } } },
    body: { type: 'object', required: ['name'] },
    response: { 201: { type: 'object', properties: { id: { type: 'string' } } } },
  },
  handler: async (context, { params, query, body }) => { /* ... */ },
});
```

- A compiler is fastify's — `validatorCompiler({ schema, httpPart, httpStatus,
  method, url, target })` answers a validate function, `serializerCompiler({
  schema, httpStatus, method, url, target })` a serialize function — or an
  object with `compile(schema)`, taken as it is: ajv itself,
  fast-json-stringify behind `{ compile }`. A validate function answers
  ajv's way (a boolean, the issues on `.errors`) or fastify's other one
  (`{ error }` when it fails, `{ value }` with what it made of the value) —
  now, or as a promise the call waits for (a client's own validator answers
  synchronously). A serialize function answers the payload's JSON text:
  anything else — nothing, an object, a promise — answers the call `500`
  rather than send what the schema leaves out.
- `params`/`querystring` (or `query`)/`body` compile into ONE input
  validator; a failure answers 400 with part-prefixed issue paths in
  [`error.details`](../reference/errors#the-error-shape).
- `schema.response[status]` (the mapped status, else the first 2xx) is what
  the result is **serialized** by: the serializer is the projection of the
  schema — the fields it does not name are not sent — on every path, one
  call, an HTTP batch, a REST body, a feed's values (see
  [Hooks](./hooks#the-pipeline)). Checking a result against it is off unless a
  level asks (`validation: { output: true }`), as in fastify.
- A schema whose checks no level can compile is refused when the server
  binds the router: a declaration nothing enforces would be an authorization
  bug in waiting. `defineRouter(units, { strict: true })` refuses it at once,
  for a router that keeps its compilers at its own levels rather than the
  server's. Under the [fastify adapter](./adapters/fastify) the
  procedure's compilers are its native route's too.
- `schema` and `input`/`output` are mutually exclusive on one procedure.
- A result that holds bytes cannot go through a serializer — it would have
  to skip them, and the projection with them: such a call answers 500, and
  `serializer: false` on the procedure is the way out.
- The input parts travel through introspection, so a browser client with
  its own `validatorCompiler` (`WrpcClient.connect(url, { validatorCompiler:
  ajv })`) **pre-validates locally** and rejects a doomed call with the same
  400 + details, without the round trip. Strip them with
  `introspection: { schemas: false }` if the payload matters.

### Levels {#levels}

The compilers and the switches are set wherever they apply — on the server
(`RpcServer`, `Server`, the adapters, `PeerHost`), on a router, on a unit
(reserved keys, like `hooks`) and on a procedure — and each **field** comes
from the nearest level that sets it, as a route's options win over a plugin's
in fastify:

```js
new Server({ router, validatorCompiler: ajv, serializerCompiler: ({ schema }) => fjs(schema) });

defineRouter({
  reports: {
    validation: { output: true },              // this unit's results are checked
    export: procedure({
      serializer: false,                       // this one is written whole: it holds bytes
      schema: { response: { 200: reportSchema } },
      handler: async () => ({ pdf: bytes }),
    }),
  },
});
```

A router merged into another keeps its own levels beneath the merged
router's, and `validatorCompiler: null` takes a compiler back for a level and
the ones below it. The levels resolve once, when the server binds the router —
a call reads the outcome, never the levels.

### Switches {#switches}

| Field | Default | Meaning |
| --- | --- | --- |
| `validation.input` | `true` | Run the input check (`schema` parts, or `input`). |
| `validation.output` | `false` | Check a result (and each value of a feed) against `schema.response` or `output` — a 500 when it fails. |
| `serializer` | `true` | Serialize by `schema.response` where a `serializerCompiler` is given; `false` writes the result whole with `JSON.stringify`. |
| `codec` | nothing typed | What a negotiated packet codec does from this level down — the payloads it writes by their schemas, on which carriers, REST bodies, the backplane: [The protoarray codec](./protoarray#typed-payloads). |

`validation` was where 3.x took the compilers (`validation: { ajv,
serializer }`); that spelling is a `ConfigError` that names the new one. An
`emits` entry is a level too — `schema: { data }` beside its declaration
serializes the event's data wherever it is sent.

A function validator returns the (possibly coerced) value, or throws.
Returning `undefined` keeps the original — so a pure assertion needs no
`return`:

```js
procedure({
  input: (args) => {
    if (!args?.room) throw new Error('room is required');
  },
  handler,
});
```

On a subscription, `output` — where `validation: { output: true }` turns it on
— validates **each yielded value**, and it sees the payload rather than the
[`tracked()`](./subscriptions#resuming) wrapper: a schema describes what the
client receives, not how it is labelled.

### Timeouts and queues

```js
procedure({
  timeout: 5000,
  queue: { concurrency: 10, size: 100, timeout: 1000 },
  handler: async (context, args) => expensive(args),
});
```

`timeout` rejects the **caller** with code `408`. It does not cancel the
handler — nothing in JavaScript can — so a handler that should stop when
nobody is listening must watch `context.signal`. It holds the call from
`preValidation` to the answer's `onSend`, hooks and validators included: one that
never settles is a `408` too, and a handler is not started for a caller that has
its `408` already. What runs before — `onRequest`, `preParsing`, the access check —
is not in it: a hook that waits for something there needs a deadline of its own
(`AbortSignal.timeout`).

`queue` is a semaphore: `concurrency` run at once, up to `size` wait, and a
waiter gives up after `timeout`. Both overflow and starvation fail with code
`503`. The slot is held until the handler settles, not until the caller is
answered, so a timed-out call still occupies its slot — anything else would
break the concurrency guarantee it exists to provide.

**Where the queue stands** is `queue.before` — or `queueBefore` of the router or
the server, for every procedure that does not say:

| `before` | Who waits in it | What a waiting call holds |
| --- | --- | --- |
| `'preValidation'` | every call, invalid ones too | nothing |
| `'authorize'` | valid calls, with the right to run or not: the queue bounds what [`authorize`](./auth#rights) asks as well | nothing |
| `'preHandler'` (default) | valid calls with the right to run | nothing; [`afterQueue`](./auth#after-queue) says whether that right is asked again |
| `'handler'` | valid calls, after their `preHandler` hooks | whatever those hooks took |

```js
procedure({ queue: { concurrency: 5, before: 'handler' }, handler });
new Server({ router, queueBefore: 'preValidation' }); // where it stood before 4.0
```

`timeout` counts from `preValidation` in all four, the wait included. A slot is
given back the moment a call fails before its handler ran — and, while none has
started, at the call's `timeout`, its cancel and its caller's disconnect: a right
or a hook that hangs in front of the handler does not keep it.

::: tip Give a procedure with a queue a `timeout`
Nothing else ends a call whose `authorize`, or a hook behind the queue, never
answers and whose caller stays: `concurrency` of those and the queue is shut.
:::

::: warning `'handler'` waits with its hands full
A `preHandler` hook that opened a transaction or took a connection holds it for
as long as the call then waits in the queue — and a full queue holds as many of
them as it is long.
:::

Neither is available on a subscription: a feed lives until it is cancelled, so
both would have to mean something else, and quietly meaning something else is
worse than refusing. `procedure.subscription({ timeout })` throws.

## The context

Every handler's first argument:

| Member | What it is |
| --- | --- |
| `context.client` | The [`Client`](./rooms#the-client) — rooms, events, streams, sessions. |
| `context.session` | The [`Session`](./sessions), or `null`. |
| `context.server` | The `RpcServer` this call arrived on — how a handler reaches rooms. |
| `context.signal` | Aborted on cancel, unsubscribe or disconnect. |
| `context.state` | A per-call scratch object. |
| `context.uuid` | The call id. |
| `context.request` | The host framework's request — [fastify's](./adapters/fastify#request-user) — or `null`. |
| `context.http` | On a REST call: its `params`, `query`, `headers`, and `status()`/`setHeader()` for the answer. |
| `context.role` | `'handler'`. A [client's hooks](./hooks#client-hooks) see `'caller'` too. |

Use `context.server` rather than closing over the server you created: the
router is usually defined before the server that serves it exists.

```js
handler: async (context, { room, text }) => {
  const sent = context.server.to(room).except(context.client).emit('chat/message', { text });
  return { sent };
},
```

## Units and versions

A unit key is `unit` or `unit.vN` — the version token is `v` plus a number, and anything else (`auth.1`, `auth.beta`) is rejected loudly. Both live side by side, and a client
loads whichever it wants:

```js
defineRouter({
  auth: { signIn: procedure({ /* the default version */ }) },
  'auth.v1': { signIn: procedure({ /* the pinned one */ }) },
});
```

```js
await client.load('auth');    // the default version
await client.load('auth.v1');  // the pinned one
```

On the wire that is the `method` string: `auth/signIn` or `auth.v1/signIn`.
`'unit.v1.2'` is rejected outright rather than silently truncated.

`on` is **reserved** inside a unit — it holds the unit's inbound event
handlers, so no method may be called `on`. `hooks` is reserved too: the
unit's slice of the [lifecycle pipeline](./hooks), and so are `emits` (the
declared outbound events) and `consumes` (the unit's
[queue consumers](./brokers/consumers)). None is usable as a method name:

```js
defineRouter({
  chat: {
    send: procedure({ /* ... */ }),
    on: {
      typing: procedure({ access: 'session', handler: async (context, data) => { /* ... */ } }),
    },
  },
});
```

Event handlers are procedures too, so `access`, `input` and `queue` all apply.
An event never answers, though — a rejected one is logged, not reported. See
[the protocol reference](../reference/protocol#event-both-directions).

### Procedure names and the client's unit

On the client a unit is one object: its procedures by name, and the event
emitter its server-sent events arrive on (`client.api.chat.on('message', …)`).
`on` and `emits` are reserved for that — a procedure cannot be called either.
Any other name is yours, including the ones an emitter has: a procedure named
`once`, `off`, `emit`, `clear` or `listenerCount` **is** `client.api.unit.once()`
on the client, and the emitter's method of that name is no longer reachable on
that unit (`Emitter.prototype.off.call(client.api.unit, name, listener)` still
is). Events are delivered all the same: the client never reads those methods
off a unit.

## Composing routers

`merge()` returns a **new** router; on a collision the other router's procedure
wins:

```js
const router = defineRouter(core).merge(defineRouter(plugins));
```

That is also how `system/introspect` gets there: the server merges it in unless
your router already defines one, so you can replace it (to hide units from
anonymous clients, say) simply by declaring `system.introspect` yourself.

## Introspection

`router.introspect(units?)` is what `load()` and `wrpc types` consume:

```jsonc
{
  "chat": {
    "send":      { "access": "session", "meta": { "description": "Post a message" } },
    "onMessage": { "access": "session", "kind": "subscription" }
  },
  "auth.v1": { "signIn": { "access": "public" } }
}
```

`kind` appears only on subscriptions — a client scaffolds a call unless told
otherwise. The full shape, including the `signature` descriptor, is in
[the protocol reference](../reference/protocol#introspection).
