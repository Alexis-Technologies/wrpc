# Fastify

```js
const fastify = require('fastify')();
const { wrpcFastify } = require('@alexify/wrpc/fastify');

await fastify.register(wrpcFastify, { router });
await fastify.listen({ port: 8000 });
```

That is the whole integration. The plugin registers the RPC HTTP routes under
`basePath`, attaches a WebSocket engine to whatever fastify is running on, and
decorates the instance with `fastify.wrpc` — the `RpcServer` — so handlers
outside wRPC can reach rooms and clients:

```js
fastify.get('/admin/announce', async (request, reply) => {
  fastify.wrpc.broadcast('system/announce', { text: 'maintenance in 5m' });
  return { ok: true };
});
```

::: info fastify is injected, never depended on
`fastify` is a devDependency here, used only by the adapter tests. The plugin
receives the instance from `register()` and duck-types it, so nothing under
`src/` ever `require`s a framework.
:::

## Two backends, detected

One plugin covers both ways of running fastify:

| What fastify runs on | Engine |
| --- | --- |
| a real `http.Server` (plain `fastify()`) | the built-in [node engine](../../reference/engine), attached to its `upgrade` event |
| a `fastify-uws` server factory | the [uWebSockets.js engine](./uws) over the same uws app |

```js
const { serverFactory } = require('fastify-uws');
const app = require('fastify')({ serverFactory });

await app.register(wrpcFastify, { router });
```

Detection is by feature, not by configuration. Pass `engine` explicitly to skip
it.

```mermaid
flowchart TD
  F["fastify.register(wrpcFastify, { router })"] --> RT["fastify routes under basePath<br>packet · /:unit/:method · /events · /encryption-key"]
  F --> DR["a fastify route for every<br>procedure with an http mapping"]
  F --> WR["one address for connections<br>ws.path, or basePath"]
  RT & DR & WR --> H["your hooks<br>onRequest … preHandler"]
  H -- "requests" --> L["the lifecycle of wRPC"]
  H -- "handshakes" --> D["the engine fastify runs on<br>node · uWebSockets.js"]
  D -- "every message" --> L
```

## Options

Everything [`RpcServer`](../server#rpc-options) takes, plus:

| Option | Meaning |
| --- | --- |
| `rpc` | Reuse an existing `RpcServer` instead of building one from `router`. What it was built with holds, its `cors.origins` on the WebSocket upgrade included; an option of the server's beside it is a `ConfigError`, but for `cors` (the upgrade) and `querystring` (a [mirrored route](#mirroring-existing-routes)). |
| `engine` | Skip backend detection. |
| `ws` | Forwarded to the engine's `attach()` — `path`, `protocols`, `verifyClient`, … `ws.path` is the one address that takes a WebSocket; without it, `basePath`. |
| `wt` | `{ path }`: the route whose hooks a [WebTransport](../wt) session passes; without it, the WebSocket's. |
| `handshake` | fastify hooks and `config` of the [handshake route](#handshakes), or a function `(transport) => ({ … })` where `'ws'` and `'wt'` have a route each. |
| `rest` | [REST without wRPC](#rest-without-wrpc): `{ lifecycle, hooks, context, unguarded, authorize }`. |
| `restErrors` | `'app'`: errors of declared routes in your application's own format. |
| `maxBodySize` | A per-route `bodyLimit` for the RPC routes. |
| `routeCompilers` | Whose compilers a [declared REST route](#declarative-rest-routes) runs: `'wrpc'` (default) or `'fastify'`, or `{ validator, serializer }` for each. |

`logger` defaults to `fastify.log`. That is a pino, which wRPC detects as a
[structured logger](../logging) and calls natively — so your RPC entries land
in fastify's own stream, with its bindings, and no adapter in between.

::: tip `maxBodySize` only narrows
Unlike the express and uws adapters, this plugin never reads the request
stream — fastify parses the body, so its own `bodyLimit` (1 MiB by default)
already guards these routes and answers `413 FST_ERR_CTP_BODY_TOO_LARGE`. Set
`maxBodySize` only to make that stricter; leaving it unset keeps the app's own
limit, because a plugin silently *raising* the host's body limit would be a
security regression the app never asked for.
:::

## Your hooks run first {#hooks-run-first}

Whatever reaches wRPC here came through one of fastify's routes, so your
application's hooks run around it — the same way for an RPC call, a REST
endpoint and a handshake:

```
app.onRequest → app.preParsing → app.preValidation → app.preHandler
  → [ the lifecycle of wRPC ]
  → app.onSend → app.onResponse
```

```js
fastify.addHook('onRequest', async (request) => {
  request.tenant = await resolveTenant(request);
});

await fastify.register(wrpcFastify, { router });
```

What they leave in `request.body` is the body: a field your `preValidation`
forces or strips stays so, on every route, whatever a `preParsing` hook of wRPC's
reads. Such a hook is handed the body **as it arrived**, before your changes — and
one that answers another payload answers for all of it.

Inside the brackets stands the whole [lifecycle](../hooks) every other host
runs. fastify is handed a finished text, so an application's
`preSerialization` does not run on these routes; its `onSend` does.

The routes registered are `POST {basePath}`, `{basePath}/:unit/:method`,
`{basePath}/events` and `{basePath}/encryption-key` — the SSE endpoint and the
[key discovery](../encryption) path are static segments on purpose, so
find-my-way prefers them over the parametric route they would otherwise fall
into. A path outside `basePath` gets **fastify's** 404, not wRPC's error packet.

Two request bodies fastify does not parse reach those routes as raw bytes: an
[attachments](../streams#attachments) frame (`application/octet-stream` — a call whose
arguments hold bytes, between two 2.0+ ends) and a sealed request
(`application/wrpc-sealed`). The plugin registers a buffer parser for each,
**unless the app already has one** — fastify would otherwise answer `415`
before wRPC saw the call. An app that parses `application/octet-stream`
itself keeps its parser, which must then hand the body over as a `Buffer`.

### WebSocket and WebTransport handshakes {#handshakes}

A connection is opened on **one address** — `ws.path`, or `basePath` without it —
and its handshake is a request to a route like any other: your global hooks run
on it, and one that throws refuses the connection with its status.

```js
await fastify.register(wrpcFastify, {
  router,
  ws: { path: '/ws' },
  handshake: { preValidation: fastify.authenticate, config: { rateLimit: { max: 20 } } },
});
```

- `request.headers` holds what the client declared beside what arrived. A page
  can set no header on a WebSocket or a WebTransport session; the
  `authorization` its [`headers`](../metadata#declared-headers-the-headers-client-option)
  option declares is there all the same.
- `request.wrpc.transport` says which handshake it is: `'ws'` or `'wt'`.
- A plain `GET` to the address is answered `426`; any other address refuses an
  upgrade.
- A [WebTransport](../wt) session arrives on an HTTP/3 server fastify never sees.
  `acceptSessions(fastify.wrpc, …)` runs its handshake through the route of
  `wt.path` (without it, the WebSocket's) after `verify`, and closes the session
  with the status a hook refused it with.
- `@fastify/websocket` may be registered beside the plugin, before it or after:
  each keeps its own routes.

## `request.user`: who is calling {#request-user}

Every hook and handler has the request its call came with as
**`context.request`** — so the function that authenticates your routes
authenticates every call, whichever way it came:

```js
fastify.decorateRequest('user', null);
fastify.decorate('authenticate', async (request) => {
  request.user = await verifyJwt(request.headers.authorization);
});

const router = defineRouter(units, {
  hooks: defineHooks({
    preValidation: async (context) => {
      if (context.request) await fastify.authenticate(context.request);
    },
  }),
});

// later, in a handler:
handler: async (context) => orders.of(context.request.user.id),
```

| The call came | `context.request` |
| --- | --- |
| as a request of its own: REST, one packet a `POST`, SSE's `POST` | that `FastifyRequest` itself |
| on a connection: WebSocket, WebTransport | an object of the call's own over the handshake's request |
| in a [batch](../client#batching) | an object of the call's own over the batch's request |
| over a WebRTC channel, a worker's port, a broker | `null` — or what you gave as `hostRequest` to `attachChannel`, `attachPort`, `attach` |

"Of the call's own" means that what a hook writes there (`request.user = …`) is
this call's: two calls side by side on one socket do not see each other's user.
What the call did not write is read from the handshake. On it,
`request.headers.authorization` is the call's own
[`credential`](../client#per-packet-credential) when the client sends one, so a
token on a socket is as fresh as the client's; `request.body`, `params` and
`query` are the args of the call.

`request.headers.authorization` is where the token is, whatever brought it:

| The call came by | The token of its `request` |
| --- | --- |
| WebSocket, WebTransport, a batch, one packet a `POST` | the call's own `credential`, else the header of its request — for a page, what its `headers` option declared |
| REST | the request's header |
| a worker's port, a WebRTC channel, a broker | what `hostRequest` holds, if you gave one |

The other place for the check is [`auth.authenticate`](../auth#per-call-checks): the
gate runs it before the payload is parsed and caches nothing you have to clear, and
what it answers is `context.principal`. It asks the function about a caller who
presented something — a call's `credential`, or the token its connection came with —
and answers `401` `missing` for one who did not:

```js
await fastify.register(wrpcFastify, {
  router,
  // Where the gate looks for the token a connection came with; a cookie by default.
  sessions: { transport: bearerTransport() }, // from '@alexify/wrpc/auth'
  auth: {
    authenticate: async (context, { credential, principal }) => {
      if (context.request === null) return principal; // a queue, a peer
      await fastify.authenticate(context.request);
      return context.request.user; // { id, roles, … } — or throw a 401
    },
  },
});
```

::: warning The handshake's user is as old as the connection
A call that nobody authenticated reads the `request.user` the handshake left —
hours old on a long-lived socket. It says who opened the connection, not what this
call may do. Authenticate every call, in one of the two ways above; the gate also
ends a feed whose identity expired.
:::

An error those functions throw is read the way fastify reads it: a numeric `code`
is the call's code, and without one its `statusCode` is — so the `401` of a JWT
plugin is a `401` on a socket too, and starts the client's
[`refresh`](../client#refreshing-a-credential). That holds inside fastify; on other
hosts a `statusCode` means nothing.

### The `statusCode` of a handler's error {#error-status}

A hook's `statusCode` is always the call's. A **handler's** counts only where it is
meant for the caller — the error has `expose: true`, as
[`http-errors`](https://github.com/jshttp/http-errors) and `@fastify/sensible` set it
on a `4xx`, or a code of fastify's (`FST_…`):

```js
throw app.httpErrors.notFound('No such order');   // 404, its message travels
throw new WrpcError('No such order', { code: 404 }); // the same on every host
await s3.send(command);                            // its 401 or 403: a 500, no message
```

The error of an SDK or an HTTP client carries a status of **another** conversation:
a `401` there is about your server's credentials, its text may name them, and a
client that took it for its own would start a refresh. Such an error is a `500`
without its message, as on every other host, and whole in your log. Catch it and
throw what the caller should hear.

`restErrors: 'app'` hands your error handler the error as it was thrown, whatever it
is: what of it leaves is that handler's to decide.

With types, name your request once:

```ts
declare module '@alexify/wrpc' {
  interface HostRequest extends FastifyRequest {}
}
```

### Moving a pair of checks into one {#one-authenticate}

An application that authenticated its routes in one function and its sockets in
another keeps the first:

```js
// before: two functions for one rule
fastify.addHook('preValidation', fastify.authenticate);          // routes
ws: { verifyClient: ({ req }) => socketAuthenticate(req) },      // sockets, once

// after: the handshake is a request, and so is what a call shows
handshake: { preValidation: fastify.authenticate },              // who may connect
hooks: defineHooks({ preValidation: (context) => fastify.authenticate(context.request) }), // who is calling
```

## Declarative REST routes {#declarative-rest-routes}

A procedure with an [`http` mapping](../rest) is a **fastify route** under this
plugin: fastify owns its address, reads its body and shows it in swagger — and
what runs inside is the same call an RPC client makes. The endpoint is the
fallback for RPC, and the other way round, so the two differ only in what HTTP
itself is.

```js
const router = defineRouter({
  projects: {
    create: procedure({
      http: { method: 'POST', path: '/projects/:orgId', status: 201 },
      schema: { body: { /* JSON Schema */ }, response: { 201: { /* … */ } }, tags: ['Projects'] },
      handler: async (context, { params, query, body }) => { /* ... */ },
    }),
  },
});
```

- **Everything a procedure declares holds**: `access`, `auth`, `input`, `queue`,
  `timeout`, its hooks, `callMeta`, `context.signal` when the caller leaves, `503`
  while the server drains.
- `schema` is forwarded to `fastify.route.schema` (plus wRPC's
  [default error responses](../rest#default-error-responses)), for swagger.
  Validation and serialization are stages of the lifecycle — after
  `preValidation`, after `preSerialization` — and run once, by the compilers of
  the procedure's [levels](../router#levels). `routeCompilers: 'fastify'` (or
  `{ validator: 'fastify' }`, `{ serializer: 'fastify' }`) gives them the
  instance's own ajv and fast-json-stringify, its formats and options included.
- **Errors answer the wire shape** `{ message, code, details? }` with the code as
  the status. `restErrors: 'app'` hands them to your application's error handler
  instead — after `onError`; wRPC's `onSend` does not see those. What failed
  validation is there a wRPC error with `code` and `statusCode` `400` and the
  issues in `error.details.issues`, not fastify's `error.validation`.
- A refusal of wRPC's own — `401`, `403` — comes after fastify read the body, as
  on the RPC route; `bodyLimit` bounds that. An `onRequest` hook of the
  application refuses before.
- `config.wrpc` of the route is `{ lifecycle, unit, method, procedure }`: what a
  plugin that reads `routeOptions.config` goes by.
- `http.headers`, `http.cache` with its `ETag` and `304`, and `context.http` work
  as on every host. Compression is `@fastify/compress`'s.
- A string or bytes under a [`Content-Type` of its own](../rest#other-types) leaves
  as it is, and so does a stream, which only a fastify route can answer.

What is left of the difference between the two is HTTP's own:

| | RPC | The endpoint |
| --- | --- | --- |
| Carries | calls, feeds, events, streams | calls |
| The answer | a callback packet with the call's id | the plain result, its error by status |
| `query` and `params` | the values the caller sent | text, or a list of texts: coerce in the schema |
| Per-call `meta` | the packet's `meta` | the `x-wrpc-meta` headers |
| The credential | the packet's `auth` | `Authorization: Bearer` |
| Cancelling | a `cancel` packet | closing the request |
| `head.id` in a hook | the caller's | one of the server's |

A collision between a mapped path and an app route under `basePath` makes
find-my-way throw at registration — the correct failure.

## REST without wRPC {#rest-without-wrpc}

The endpoints are the way out when RPC is what broke. For the day when the
*lifecycle* is what broke — a session store that hangs, a hook that throws, a
release that went wrong — `rest.lifecycle` takes wRPC out of a declared route
altogether: fastify runs it alone, and calls the procedure's handler.

```js
await fastify.register(wrpcFastify, {
  router,
  rest: {
    // Asked for every request, before any hook; a string says it for good.
    lifecycle: (route, raw) => (flags.restBypass ? 'fastify' : 'wrpc'),
    // The guards of that mode.
    hooks: { preValidation: fastify.authenticate },
    // What a handler finds in its context there; `principal` is whose rights are asked.
    context: (request, reply) => ({ principal: request.user }),
  },
  acceptRpc: () => !flags.rpcOff,
});
```

```
app.onRequest → … → app.preHandler → rest.hooks → rest.context
  → preAuthorize → authorize → procedure.handler → app.preSerialization → app.onSend → app.onResponse
```

::: danger What a procedure declared to wRPC does not hold there
| | `'wrpc'` | `'fastify'` |
| --- | --- | --- |
| `http`, `schema` | holds | holds: fastify validates and serializes |
| **`access`**, `auth.authenticate`, the session | holds | **does not** |
| `auth.preAuthorize`, `auth.authorize` | holds | holds, for the `principal` of `rest.context` |
| `input`, `output`, `queue`, `timeout`, hooks, telemetry | holds | does not |
| the shape of errors, a numeric `code` as the status | the same | the same |
:::

So the guards of that mode are your own, and they are checked **when the plugin
is registered**, not in the hour the switch is thrown: a procedure that is not
`access: 'public'` and has no `onRequest`, `preParsing`, `preValidation` or
`preHandler` in `rest.hooks` is a `ConfigError` that names it. An application whose
global hooks guard it — they can tell the mode by
`request.routeOptions.config.wrpc.lifecycle` — says `unguarded: true`, and gets a
warning line instead. A `rest.bypass` line lists what else will not run.

The [rights](../auth#rights) of a policy are functions of your own, so they are
asked in this mode too, with no gate on the way: behind `rest.hooks`, once fastify
has validated the args, with the `principal` that `rest.context` answers. A caller
without one is a `403`, and a procedure that asks a right is a `ConfigError` at
registration where there is no `rest.context`. Their `context` is the one below:
a function that reads `context.client` or `context.session` throws there, and
refuses. Where `rest.hooks` asks the rights already, `rest.authorize: false` says
so, and a `rest.unauthorized` line names the procedures.

A switch that throws, or answers neither mode, is `'wrpc'`: a broken flag does
not take the guards away. Every change of its answer is a `rest.lifecycle` line.

`context` holds `request`, `reply`, `server` (live: rooms and broadcasts work),
`state`, `log`, `signal`, `http`, `meta`, `callMeta`, `method` and `procedure`;
`session`, `client` and `principal` are `null`, and what `rest.context` answers is
laid over it.

### Moving the clients {#moving-the-clients}

`acceptRpc: false` (an option of every host) switches RPC off: packets,
`/unit/method` calls and new connections are answered `503`, a live connection is
answered once more and closed. A client moves to the endpoints by itself, if it
was built for it:

```js
const client = await connect(url, {
  transport: [ClientWsTransport, ClientHttpTransport],
  reconnect: { retries: 3 }, // endless by default — and then it never moves on
});
client.use(introspection);   // or load(), once, while RPC was up
```

From there `client.api.items.get({ params: { id: 7 } })` is `GET /api/items/7`,
with the client's `credential` as its `Authorization: Bearer`; a `401` starts its
`refresh` as before. Feeds, events and procedures without an `http` mapping have
no endpoint, and stay down.

In an incident, in this order: switch `rest.lifecycle`, check an endpoint, then
switch `acceptRpc`. And because a path nobody takes is the one that fails, keep a
share of the traffic on it: `lifecycle: (route, raw) =>
(raw.headers['x-canary'] ? 'fastify' : 'wrpc')`.

::: info What it does not save you from
The mode takes the lifecycle out, not the package: the router, the plugin and the
handler are still there. A handler that calls a database that is down fails in
either mode.
:::

## Mirroring existing routes {#mirroring-existing-routes}

The reverse direction: your **existing fastify routes** become wRPC
procedures, without rewriting any of them.

```js
await fastify.register(wrpcFastify, {
  router,
  mirror: {
    access: 'session',
    headers: (context) => ({ authorization: `Bearer ${context.session?.state.token ?? ''}` }),
  },
});

// later, from a browser:
await client.load('projects');
await client.api.projects.create({ params: { orgId: '42' }, body: { name: 'Alpha' } });
```

The generated procedure dispatches through `fastify.inject()`
(light-my-request, no network), so the route's **whole pipeline** — your
onRequest hooks, auth, schema validation, serialization — runs exactly as
for a real request. Route errors flow back with their status, message and
`details`.

The injected request arrives from inside the process — past the proxy that
strips client-supplied headers at your edge. So its headers are yours:
`mirror.headers(context)` derives them from the session, and nothing a caller
passes can replace one of them. A caller's own `args.headers` reach the route
only for the names you list, and never for the ones a client may not declare
on a handshake either (`cookie`, `host`, `x-forwarded-*`, …):

```js
mirror: {
  headers: (context) => ({ 'x-user-id': context.session.state.userId }),
  allowHeaders: ['x-request-id', 'accept-language'], // none by default
}
```

A path parameter that is a path of its own — `''`, `.` or `..` — is answered
`400`: resolved by the URL parser, it would have reached another route.

Rules of the collection:

- Register the plugin **before** the routes it should mirror — collection
  happens via an `onRoute` hook.
- **Naming is reverse REST semantics**: `POST /projects` → `create`,
  `GET /projects/:id` → `findById`, `GET /projects/slug/:slug` →
  `findBySlug`, `GET /projects/archive` → `findAllArchive`,
  `POST /projects/:orgId/archive/:id` → `createArchive`; `PATCH` → update,
  `PUT` → replace, `DELETE` → delete. The unit is the last static segment
  before the first param. Anything the semantics cannot express is what
  `config.wrpc` is for:

```js
fastify.route({
  method: 'DELETE',
  url: '/projects/:orgId/archive/:id',
  config: { wrpc: { name: 'unarchive' } },   // instead of deleteArchive
  handler,
});

fastify.get('/internal/health', { config: { wrpc: false } }, handler);  // opt out
```

- A naming collision throws at `onReady`, naming both routes.
- A derived unit name containing a dot registers as a versioned key, so it
  must fit the `unit.vN` syntax — a path segment like `/api.internal/x`
  throws loudly at `onReady` instead of being silently split into a version;
  give such a route an explicit `config.wrpc.unit`.
- Mirrored procedures carry a `signature` distilled from the route's JSON
  Schemas, so [`wrpc types`](../cli) types them; `meta.mirrored` records
  the origin.
- Mirrored calls are calls only — no subscriptions or binary streams — and
  `fastify.inject` makes this a colder path than a native procedure.

## Worker threads <Badge type="warning" text="experimental" /> {#worker-threads}

A handler that computes for 300 ms holds every route of the instance for as
long, wRPC's and yours alike. [Worker threads](../workers) and fastify go
together in two ways:

| You have | Then |
| --- | --- |
| Handlers that wait: a database, another service | Neither. One event loop does thousands of them |
| A few handlers that compute for more than a few milliseconds | [They go to a group](#handlers-in-a-group), and fastify stays in the one thread it has |
| A core that is full with ordinary traffic | [Fastify in every thread](#fastify-in-every-thread), or more processes |

### Handlers in a group {#handlers-in-a-group}

The router is loaded twice, by fastify and by each thread. The threads have no
fastify in them:

```js
// router.js
const { defineRouter, procedure } = require('@alexify/wrpc');
const { buildReport } = require('./reports.js');

module.exports = defineRouter({
  reports: {
    build: procedure({
      access: 'session',
      worker: { exclusive: true }, // it computes: a thread to itself
      timeout: 30_000,
      handler: async (context, { year }) => buildReport(year, context.principal?.id),
    }),
  },
});
```

```js
// cpu.js: what a thread of the group is
const { serveWorker } = require('@alexify/wrpc/worker');

module.exports = serveWorker({ router: require('./router.js') });
```

```js
// app.js
const { bearerTransport } = require('@alexify/wrpc/auth');
const { wrpcFastify } = require('@alexify/wrpc/fastify');
const { createWorkers } = require('@alexify/wrpc/worker');
const router = require('./router.js');
const { verifyJwt } = require('./jwt.js');

const fastify = require('fastify')({ logger: true });
fastify.decorateRequest('user', null);
fastify.decorate('authenticate', async (request) => {
  request.user = await verifyJwt(request.headers.authorization); // { id, roles, … } or a 401
});

const threads = createWorkers(
  { cpu: { file: require.resolve('./cpu.js'), size: 3 } },
  { logger: fastify.log },
);
fastify.addHook('onReady', async () => { await threads.start(); });
fastify.addHook('onClose', async () => { await threads.close({ drain: 5_000 }); });

await fastify.register(wrpcFastify, {
  router,
  workers: threads,
  drain: 10_000,
  sessions: { transport: bearerTransport() },
  auth: {
    authenticate: async (context) => {
      await fastify.authenticate(context.request);
      return context.request.user; // context.principal, in the thread too
    },
  },
});

fastify.get('/health/ready', async (request, reply) => {
  reply.code(threads.healthy ? 200 : 503);
  return { ready: threads.healthy };
});

await fastify.listen({ port: 8000 });
```

Nothing changes for the client, and a procedure with an
[`http` mapping](#declarative-rest-routes) runs in the group as well. In ES
modules the file of a group is `new URL('./cpu.js', import.meta.url)`, and what
it exports is its default export.

- **Start the groups in `onReady`.** The plugin is registered by then, so a
  procedure that `cpu.js` lacks fails `listen()` and not the first call.
- **Close them in `onClose`.** The plugin's `drain` comes first, on `preClose`:
  the calls of clients are over before their threads go.
- **The instance does not come along.** In a thread
  [`context.request`](#request-user) is `null` and there is no `fastify.db`:
  who is calling is `context.principal`, and what a handler needs is opened in
  `cpu.js` and closed in its [`onStop`](../workers#life). The hooks, the rights
  and the validation stay with fastify.

A route of your own gives the group the same work with
[`run()`](../workers#run):

```js
fastify.get('/reports/:year', { onRequest: fastify.authenticate }, async (request) =>
  threads.pool('cpu').run(
    'reports/build',
    { year: Number(request.params.year) },
    { exclusive: true, timeout: 30_000 },
  ));
```

`run()` checks the arguments and nothing else: no hook, right or session stands
in front of it, so the route has its own `onRequest`. It does not read the
procedure's `worker` and `timeout` either: both are said again.

### Fastify in every thread {#fastify-in-every-thread}

A group that [listens](../workers#network) has a fastify in each of its threads.
The thread that created them serves nothing: it watches over them and keeps what
they share.

```js
// main.js
const { createWorkers } = require('@alexify/wrpc/worker');

const threads = createWorkers({
  web: { file: require.resolve('./web.js'), size: 4, listen: { port: 8000 } },
  cpu: { file: require.resolve('./cpu.js'), size: 3 },
});
await threads.start();
process.once('SIGTERM', () => threads.close({ drain: 10_000 }));
```

```js
// web.js
const { wrpcFastify } = require('@alexify/wrpc/fastify');
const { serveWorker } = require('@alexify/wrpc/worker');
const router = require('./router.js');

module.exports = serveWorker(async (host) => {
  const fastify = require('fastify')({ logger: true });
  // your hooks, routes and `auth`, as in app.js
  await fastify.register(wrpcFastify, {
    router,
    workers: host.workers, // what computes goes to `cpu` from here too
    drain: 10_000,
    ...host.shared, // one session store, and rooms that span the threads
  });
  await fastify.ready();
  return {
    rpc: fastify.wrpc,
    listen: () => fastify.listen(host.listen),
    close: () => fastify.close(),
  };
});
```

- **One port for all of them** takes Linux and Node.js 22.12 or later. On a
  developer's macOS use `size: 1`, or a port for each thread:
  `listen: { ports: [8001, 8002] }`.
- **`host: '0.0.0.0'`** belongs in `listen` where fastify needs it, a container
  for one: `host.listen` is what `fastify.listen()` is given.
- **`drain` is said twice.** `fastify.close()` takes none, so the plugin has its
  own, no longer than the group's.
- **Options of `sessions`** go beside the shared store and not in its place:
  `sessions: { ...host.shared.sessions, transport: bearerTransport() }`, after
  `...host.shared`.

What the threads have in common, and what each keeps to itself, is in
[One application in several threads](../workers#shared).

## Shutdown

`fastify.close()` is enough: the plugin closes the core and the engine on
fastify's `preClose` hook.
Calls in flight get the plugin's `drain` option (milliseconds, 0 by default) to
finish in first — [`Server#close({ drain })`](../production#graceful-shutdown)
under fastify: `register(wrpcFastify, { router, drain: 10_000 })`.

What stops the process has to wait for longer than that. Under `fastify start`
it is `FASTIFY_CLOSE_GRACE_DELAY`, 500 ms by default: set it above the plugin's
`drain` and that of the [groups](#handlers-in-a-group) together.

## Types

```ts
import fastify from 'fastify';
import { wrpcFastify } from '@alexify/wrpc/fastify';
import type { RpcServer } from '@alexify/wrpc';

declare module 'fastify' {
  interface FastifyInstance { wrpc: RpcServer }
}
```

`findUwsApp(server)` is exported too — it digs the uWebSockets.js app out of a
fastify-uws server, and answers `null` for anything else.
