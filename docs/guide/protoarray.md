# The protoarray codec

[protoarray](https://protoarray.vercel.app) writes a value as the positional
array of its schema — `{ name: 'Ada', age: 36 }` as `["Ada",36]` — and wRPC's
own packets the same way. `@alexify/wrpc/protoarray` is the official codec
over it: put it in the `codec` option of a server, a client or a WebRTC
peer, and the two ends of every connection **negotiate** it — a connection
with nothing in common, or with a peer of an older release, speaks JSON as
before.

```js
const { protoarrayCodec } = require('@alexify/wrpc/protoarray');

// Server
new Server({ router, codec: protoarrayCodec() });

// Client
const client = await WrpcClient.connect(url, { codec: protoarrayCodec() });
client.codec; // { token: 'pa.t.6833230d', form: 'text', … } — or null for JSON
```

Unlike a [static wire codec](./codec), which both ends must simply share,
this one is agreed on per connection, on every carrier: the WebSocket
subprotocol, an HTTP response header, the SSE stream's query, a worker
port's first ping, WebTransport's capabilities, a WebRTC link's caps, a
broker session's hello. The [protocol reference](../reference/protocol#packet-codecs)
has each one.

## What it saves

On the packets a connection carries most — calls, callbacks, events, feed
values (`bench/protoarray-codec.js`, Node 24):

| Form | Bytes (6 packets) | 100 mixed, deflate-raw | encode | decode |
| --- | ---: | ---: | ---: | ---: |
| JSON | 596 | 376 | 5.1 M/s | 3.2 M/s |
| protoarray, text | 431 | 309 | 5.1 M/s | 3.6 M/s |
| protoarray, binary | 446 | 333 | 1.7 M/s | 2.3 M/s |

The envelope alone takes a packet's keys off the wire; [typed
payloads](#typed-payloads) take its payload's too.

## Two forms

`forms` says which this end speaks, preferred first — `['text', 'binary']`
by default. A server answers with its own first form the client offered.

- **text** (`pa.t.<id>`) — a packet is a JSON array, `[tag, …fields]`. It
  rides every carrier, SSE included, and is the one to start with.
- **binary** (`pa.b.<id>`) — framed message kind 7: protoarray's binary
  wire of the envelope, the payload after it. It pays off for typed
  payloads of numbers, dates and bytes. A string past 21 characters — a
  uuid id, a token, a chat message — is written as UTF-8 by the built-in
  module and by an injected protoarray 3.1 or later (its
  `strings: 'utf8'`, which the codec asks for). An injected 3.0 writes
  it as UTF-16, which makes packets whose ids are uuids larger than the
  text form's: inject 3.1 or later where you prefer binary. Every reader
  reads both, so the two ends need not agree on it.

```js
protoarrayCodec({ forms: ['binary', 'text'] });
```

Bytes in a packet travel as an attachments frame in either form, its
header in the codec's text form: a codec connection speaks revision 2 —
which is also why a server with `attachments: false` negotiates no codec.

## The envelope ships with wRPC

The codec needs neither protoarray nor metaschema at run time: the
envelope's codecs are a standalone module protoarray wrote, kept in the
package and generated from its definition (`scripts/protoarray-envelope.js`).
Inject protoarray to have it read the same snapshots instead — and to
compile the schemas of typed payloads:

```js
protoarrayCodec({
  protoarray: require('@alexify/protoarray'),
  binary: require('@alexify/protoarray/binary'), // for the binary form
});
```

The envelope has versions, and they only ever append: two ends of
different releases settle on the newest version both know.

## Typed payloads {#typed-payloads}

A payload can travel written by the schema of the procedure, event or
answer it belongs to, where both ends hold that schema — a procedure's
`input` and `output` and an event's data, given as metaschema Schemas:

```js
const { Schema } = require('@alexify/metaschema');

const User = new Schema('User', { name: 'string', age: 'number' });
const Greeting = new Schema('Greeting', { text: 'string', at: 'number' });

const router = defineRouter({
  users: {
    greet: procedure({ input: User, output: Greeting, handler: … }),
    emits: { joined: { data: User } },
  },
}, { codec: { payloads: true } });

new Server({
  router,
  introspection: { snapshots: true },
  codec: protoarrayCodec({ protoarray: require('@alexify/protoarray') }),
});
```

Nothing is typed unless a level says so: `codec` is a setting of every
level — the server's (`protoarrayCodec({ payloads, carriers, rest,
backplane })`), the router's, a unit's, a procedure's, an `emits` entry's —
read field by field like the [compilers](./router#levels):

| `codec` | Means |
| --- | --- |
| `true` / `false` | type every payload part / turn every switch off |
| `payloads` | `true`, or by part: `{ args, result, data, returns }` — `data` is a feed's values and an event's data, `returns` an ask's answer |
| `carriers` | where, by carrier: `{ ws, http, sse, port, wt, webrtc, broker }`, every one by default |
| `rest` | [REST bodies](#rest-bodies) |
| `backplane` | [the backplane](#the-backplane) |

A client needs the same schemas. It gets them from the server's
introspection — the snapshots `introspection: { snapshots: true }` carries,
compiled by an injected protoarray — or, with no protoarray in the page,
from a contract the [codegen CLI](./cli) writes:

```bash
npx wrpc types http://localhost:8000/api --out api.d.ts --protoarray api.codec.js
```

```js
const { contract } = require('./api.codec.js');
const client = await WrpcClient.connect(url, { codec: protoarrayCodec({ contract }) });
```

The client offers the schemas it holds on a ping, and the server takes
those it holds the same schema of (the same id), on this carrier, where a
level types them — the first 4096 keys of an offer; the clients of one
build make one offer, and the server keeps one table for all of them. A schema that changed at one end is not agreed on, and
that payload travels as JSON. A typed result replaces the serializer — the
schema is the projection; a typed payload that does not read is a `400`.

A value its schema does not describe — a handler that answers `null`, or
an array where the schema is a record — is not an error of the codec's:
that one payload leaves as JSON, the server logs `payload.untyped` with
its key, and the client that agreed on the schema is answered exactly as a
JSON client is. That covers what cannot be written. A value that can be
written and is still wrong — a number where the schema says string — is
written, and refused by the end that reads it (`Invalid typed result`): to
catch those where they are made, check results against their schema while
you test, with `validation: { output: true }` on the level they belong to.

## REST bodies {#rest-bodies}

With `codec.rest` on a level, a REST body is written by a schema where it
IS the value the schema describes: a conventional call's args
(`Content-Type: application/x-protoarray; schema=<id>` — a `415` for a
schema the server does not read it by), and a declared route's result for
a request that asks (`Accept: application/x-protoarray`). The client's REST
leg asks where it holds the result's schema. Everything else stays JSON.
The fastify adapter's native routes are fastify's to serialize, and are
not typed.

## The backplane

With `codec.backplane` on an `emits` entry, a room's event crosses the
[backplane](./scaling) in the codec's envelope (`wrpc-pa:<id>:`), its data
written by the entry's schema. An instance without the codec cannot read
it — it drops it and logs `backplane.encoded` — so this is the second step
of a rollout whose first put the codec on every instance.

## Things to know

- An application that negotiates WebSocket subprotocols itself (`ws:
  { protocols | handleProtocols }`) never sees the codec's tokens, and its
  WebSockets speak JSON.
- An absent payload — a procedure that returns nothing — arrives as `null`
  on a codec connection: the wire does not tell the two apart.
- A typed payload arrives as its schema gives it: a field the value left
  out is **present, and `null`** — `{ name: 'Ada' }` sent by a schema with
  an optional `age` is read as `{ name: 'Ada', age: null }`, where a JSON
  connection hands the handler `{ name: 'Ada' }`. Test a field for a value
  (`args.age == null`), not for its presence (`'age' in args`), in code
  that serves both.
- The codec types a result by the procedure's `output` — its metaschema
  schema — and a serializer writes it by `schema.response`. Where a
  procedure declares both, keep them one shape: a client that agreed on the
  schema gets the fields `output` names, a JSON client the ones
  `schema.response` does.
- On packet-mode HTTP a call written with the codec is sent again, as JSON,
  only when a server said it read none of it — a `415`, or the answers of an
  instance without the codec, which name no call — and once. A gateway's
  own answer sends nothing again: the call fails with its status.
- `compression` compresses both forms. From a Node client over a WebSocket
  ([its frames](./server#node-client-frames)) the binary form needs a client
  later than 4.2: an earlier one sends it uncompressed.
- A stateless broker request stays JSON; a session negotiates.
- `WrpcClientProxy` posts its pages JSON whatever its own uplink speaks.
