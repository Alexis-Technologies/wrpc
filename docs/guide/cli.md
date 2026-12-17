# Codegen CLI

A running server already describes itself. `wrpc types` turns that description
into the same shape of contract interface you would otherwise hand-write for
[`connect<Api>()`](./typed-client):

```bash
npx wrpc types http://localhost:8000/api --out api.d.ts
```

```ts
import type { Api } from './api';
import { connect } from '@alexify/wrpc';

const client = await connect<Api>('wss://localhost:8000/api');
```

The command talks plain HTTP — one `POST` carrying a `system/introspect` packet
— so it needs no socket, no client library and no running build.

## Usage

```
wrpc types <url> [options]

Arguments:
  <url>                 The server's wrpc endpoint, e.g. http://localhost:8000/api

Options:
  --out <path>          Write the declaration file here; '-' writes to stdout
  --units <a,b>         Only these units (repeatable, or comma-separated)
  --interface <name>    Name of the generated interface (default: Api)
  --package <specifier> Where to import SubscriptionContract from (default: @alexify/wrpc)
  --schema <path>       Also write the raw introspection as a module for
                        client.use(); '-' writes to stdout
  --openapi <path>      Also write an OpenAPI 3 document projected from the
                        procedures that declare an 'http' mapping
  --protoarray <path>   Also write the protoarray codecs of the payloads the
                        server types, and their contract
  --format <cjs|esm>    Module format for --schema and --protoarray (default: cjs)
  --timeout <ms>        Give up on a server that has not answered in full by
                        then (default: 30000)
  -h, --help            Show this help
  -v, --version         Show the wrpc version
```

```bash
wrpc types http://localhost:8000/api --units chat,auth.v1 --out src/api.d.ts
wrpc types http://localhost:8000/api --out api.d.ts --schema api.static.js
wrpc types http://localhost:8000/api --out -          # stdout, for piping
```

`--package` matters in a monorepo that re-exports wRPC under its own name: the
generated file imports `SubscriptionContract` from wherever you say.

`--schema` writes a second artifact from the same fetch: the raw
`system/introspect` result as an importable module (`module.exports = {...}`,
or `export default {...}` with `--format esm`). It is what
[`client.use()`](./typed-client#static-introspection) consumes to scaffold the
api with no introspection round-trip — the runtime counterpart of the
generated types. One stdout per run across `--out`, `--schema` and
`--openapi`.

`--openapi` writes a third artifact from the same fetch: an **OpenAPI 3
document** projected from every procedure that declares an [`http`
mapping](./rest) — verb, `/vN`-versioned path, declared status, path/query
parameters and request body straight from the fastify-shaped `schema` parts,
plus the wire error object as the default response. A mechanical projection,
not an inference: what the introspection carries is what the document says.
(Under the fastify adapter you can also let `@fastify/swagger` build one
from the delegated routes; `--openapi` covers the built-in `Server` and
every other host.)

`--protoarray` writes the codecs of every payload the server types with the
[protoarray codec](./protoarray#typed-payloads), from the snapshots its
introspection carries under `introspection: { snapshots: true }`: one
standalone module of protoarray's `inline` runtime — both wires, no
`new Function`, no protoarray at run time — exporting each schema and
`contract`, the schemas by payload key, which `protoarrayCodec({ contract })`
takes. protoarray itself is resolved from the project the command runs in.
One stdout per run across all four.

## Describing procedures

Generated types are only as precise as the `signature` descriptors your router
carries. A procedure with none is emitted honestly as
`(args?: unknown) => Promise<unknown>` — which still buys you the method names,
the units and the call/subscription split.

```js
procedure({
  meta: { description: 'List the messages in a room' },
  signature: {
    args: { room: 'string', 'limit?': 'number' },
    returns: [{ id: 'string', text: 'string' }],
  },
  handler: async (context, { room }) => load(room),
});
```

becomes

```ts
export interface Api {
  chat: {
    /** List the messages in a room */
    list(args: { room: string; limit?: number }): Promise<Array<{ id: string; text: string }>>;
  };
}
```

A shape is one of three things — a type name (`'string'`, `'number[]'`,
`'string|null'`), a field map (keys ending in `?` are optional, and they nest),
or a one-element array meaning "an array of that". The type names are exactly
`string`, `number`, `boolean`, `object`, `null`, `unknown`, `any` and `never`.
There is no `Date`, because there is no `Date` in JSON. The full grammar is in
[the protocol reference](../reference/protocol#the-signature-descriptor).

`meta.description` is the **one** home for prose: the CLI turns it into a doc
comment, so it does not also live in the signature.

Subscriptions use `data` rather than `returns` and come out as
`SubscriptionContract<Args, Data>`:

```js
procedure.subscription({
  signature: { args: { room: 'string' }, data: { text: 'string' } },
  handler: async function* (context, { room }) { /* ... */ },
});
```

```ts
onMessage: SubscriptionContract<{ room: string }, { text: string }>;
```

Getting it the wrong way round (`returns` on a subscription, `data` on a call)
is a warning, not a silent misgeneration.

## Signatures are not validation

A signature says what a procedure **looks like**; `input`/`output` are what
actually enforce anything. The two are deliberately separate — a schema library
is your choice, while this has to survive a JSON round trip and end up inside a
file someone compiles.

Which is also why the descriptor format is a small **closed** set rather than an
open schema language. Every byte of it arrives over the network, so nothing is
interpolated verbatim: names are JSON-quoted, type names are matched against an
allowlist, nesting is depth-capped, and anything unrecognised degrades to
`unknown` with a warning. A hostile server can make the output useless; it
cannot make it dangerous.

The same holds for the terminal the command runs in. A warning or a failure
quotes text the server chose — a unit name, a type name, an error message —
so control characters are printed as their escapes (`\u001b`, `\u000a`) and
one message is cut at 2,048 characters: nothing a server answers recolours
the screen or starts a line of its own. The exchange is bounded as well:
`--timeout` (30 seconds by default) covers the headers and the body, and an
answer longer than 64 MiB is refused.

## Determinism

Units and methods are emitted sorted, so re-running the command produces a
byte-identical file. A diff means the server changed — which makes the
generated file worth committing and checking in CI:

```bash
wrpc types "$WRPC_URL" --out api.d.ts && git diff --exit-code api.d.ts
```

## How it is built

`bin/wrpc.js` is a shim; the logic lives in `src/cli/types.js`, where the
coverage thresholds reach it. Everything beyond `argv` is injected — stdout,
stderr, `fetch`, the file writer, the version string — so the command can be
driven in-process with no network and no filesystem:

```js
await main(['types', 'http://host/api', '--out', '-'], { log, error, fetch, write });
```

That module is internal (there is no `@alexify/wrpc/cli` subpath), but the
shape is worth knowing if you want to read the tests: `tests/cli/types.test.js`
drives `main` directly, and `tests/cli/e2e.test.js` stands up a real server,
runs the actual binary, and type-checks the declaration file it wrote with
`tsc --noEmit`.
