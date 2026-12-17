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
  F["fastify.register(wrpcFastify, { router })"] --> RT["fastify routes under basePath<br>packet · /:unit/:method · /events · /encryption-key<br>→ rpc.handleHttpCall"]
  F --> DR["procedures with an http mapping<br>→ native fastify routes"]
  F --> D{"what fastify runs on"}
  D -- "a real http.Server" --> NE["the node engine,<br>on its 'upgrade' event"]
  D -- "a fastify-uws server factory" --> UE["the uWebSockets.js engine,<br>over the same uws app"]
  NE & UE -- "'connection'" --> AS["rpc.attachSocket"]
```

## Options

Everything [`RpcServer`](../server#rpc-options) takes, plus:

| Option | Meaning |
| --- | --- |
| `rpc` | Reuse an existing `RpcServer` instead of building one from `router`. |
| `engine` | Skip backend detection. |
| `ws` | Forwarded to the engine's `attach()` — `path`, `protocols`, `verifyClient`, … |
| `maxBodySize` | A per-route `bodyLimit` for the RPC routes. |
| `routeCompilers` | Whose compilers a [delegated REST route](#declarative-rest-routes) runs: `'wrpc'` (default) or `'fastify'`, or `{ validator, serializer }` for each. |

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

## Hooks run first

HTTP calls arrive through fastify's own routes, so the app's `onRequest`,
`preHandler`, authentication and error handling all run **before** wRPC sees
the call. That is the point of registering as a plugin rather than mounting a
second server:

```js
fastify.addHook('onRequest', async (request) => {
  request.tenant = await resolveTenant(request);
});

await fastify.register(wrpcFastify, { router });
```

The routes registered are `POST {basePath}`, `{basePath}/:unit/:method`,
`{basePath}/events` and `{basePath}/encryption-key` — the SSE endpoint and the
[key discovery](../encryption) path are static segments on purpose, so
find-my-way prefers them over the parametric route they would otherwise fall
into.

Two request bodies fastify does not parse reach those routes as raw bytes: an
[attachments](../streams#attachments) frame (`application/octet-stream` — a call whose
arguments hold bytes, between two 2.0+ ends) and a sealed request
(`application/wrpc-sealed`). The plugin registers a buffer parser for each,
**unless the app already has one** — fastify would otherwise answer `415`
before wRPC saw the call. An app that parses `application/octet-stream`
itself keeps its parser, which must then hand the body over as a `Buffer`.

A path outside `basePath` gets **fastify's** 404, not wRPC's error packet. That
difference is the whole reason to compose as a plugin.

## Declarative REST routes {#declarative-rest-routes}

A procedure with an [`http` mapping](../rest) becomes a **native fastify
route** under this plugin — not a proxy into the wRPC dispatcher. Fastify
owns routing, schema validation, serialization and (through
@fastify/swagger) documentation; wRPC supplies the per-request `Context`
(session, rooms, client lifecycle) and runs the bare handler under the
procedure's own queue/timeout semantics. The internal API over HTTP is
therefore the **same endpoint external consumers hit**.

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

`schema` is forwarded to `fastify.route.schema` verbatim (plus wRPC's
[default error responses](../rest#default-error-responses)), so swagger
sees everything. wRPC's lifecycle hooks map onto fastify's phases by name —
the naming and, since 4.0, the order were fastify's to begin with — with the
payload differences documented in the adapter source: `preParsing` is handed
the body stream, and `onSend` the packet `{ type: 'callback', id }` and the
body fastify serialized.

Three things to know:

- **Validation runs once, in fastify — with the procedure's compilers.** By
  default (`routeCompilers: 'wrpc'`) the route is handed the
  `validatorCompiler` and `serializerCompiler` its procedure's
  [levels](../router#levels) resolve to, so a router's ajv validates its
  native routes as it does every other path, and a procedure without a
  serializer answers `JSON.stringify` of its result, as everywhere else.
  `routeCompilers: 'fastify'` (or `{ validator: 'fastify' }`,
  `{ serializer: 'fastify' }`) gives the route the instance's own ajv and
  fast-json-stringify instead — the 3.x behaviour, its `ajv-formats` and
  custom options included. `validation: { input: false }` passes everything
  and `serializer: false` writes the result whole either way.
- **The output check is wRPC's.** Fastify checks no result; where a level
  turned `validation: { output: true }` on, the route checks it after its
  `preSerialization` hooks and answers 500 for one its schema refuses.
- **Errors answer the wire shape** `{ message, code, details? }` with the
  code as the status. Pass `restErrors: 'app'` to keep your app's own error
  format instead (the default error responses are then not documented, so
  your format survives serialization).

A collision between a mapped path and an app route under `basePath` makes
find-my-way throw at registration — the correct failure.

One combination is refused outright: [`codec.rest`](../codec#rest-bodies-codec-rest)
together with delegated REST routes throws at registration. Delegation
exists *for* fastify's serialization, schemas and swagger — a codec-framed
(possibly binary) body would silently bypass `fast-json-stringify` and
`preSerialization`, shipping msgpack from a route that documents JSON.
Serve binary REST from a core host (the node shell, express, uws — all
Buffer-native), or drop the `http` mappings under this plugin; `codec.rest`
without mappings registers normally.

### Response headers and caching on delegated routes

A mapped route's static `http.headers`, the `context.http` seam
(`setHeader`, `status`) and its `http.cache` policy apply on the delegated
path too, onto fastify's own `reply` — with the same session rule as the
core hosts (`private, no-store` for anything session-bearing). `ETag` and
`304` are left to fastify: register `@fastify/etag` for them. See the
[REST guide](../rest#caching). So is compression: a delegated route answers
through fastify's reply, where `@fastify/compress` does that job —
[`http.compression`](../server#compression) covers the packet endpoint and
the conventional REST paths under the plugin, like on every other host.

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

## Shutdown

`fastify.close()` is enough: the plugin closes the core and the engine on
fastify's `preClose` hook.
Calls in flight get the plugin's `drain` option (milliseconds, 0 by default) to
finish in first — [`Server#close({ drain })`](../production#graceful-shutdown)
under fastify: `register(wrpcFastify, { router, drain: 10_000 })`.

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
