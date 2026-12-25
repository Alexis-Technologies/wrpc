# Wire codec

::: tip A codec both ends negotiate
[The protoarray codec](./protoarray) is one the two ends of every
connection agree on — in a text or a binary form, falling back to JSON
with a peer that offers none — rather than one both must share. This page
is about the static kind.
:::

By default every wRPC packet travels as JSON. The `codec` option replaces
that framing with your own — superjson, devalue — injected on **both** sides
(for encryption, see [Encryption](./encryption): a codec is synchronous and
text-only, so it cannot reach WebCrypto and does not cover stream chunks):

```js
const codec = {
  encode: (packet) => superjson.stringify(packet),
  decode: (text) => superjson.parse(text),
  contentType: 'application/x-superjson',   // optional
};

// Server
new Server({ router, codec });

// Client
const client = await WrpcClient.connect(url, { codec });
```

The shape is structural — `isCodec(value)` is the check the options run —
and wRPC imports nothing: the codec is yours.

## Scope

The codec frames **wRPC packets**: WebSocket frames, packet-mode HTTP
(`POST {basePath}`, batches included), SSE `data:` payloads, worker ports,
WebTransport sessions, WebRTC data channels (`client: { codec }` on a
[peer](./webrtc#options)) and the [broker binding](./brokers/rpc).

It deliberately does **not** touch:

- **REST mode** — both the conventional `/:unit/:method` mode and
  [declaratively mapped routes](./rest) stay JSON *unless the codec carries
  a [`rest` section](#rest-bodies-codec-rest)*. curl, browsers and swagger
  are that surface's default audience; the packet codec is packet framing,
  not a body format.
- **SSE control frames** (`ready`, `gap`) — connection plumbing the client
  must parse before any codec could be negotiated.
- **Binary stream chunks** — already a binary protocol of their own.

## Text-only, single-line

`encode` must return a **single line of text** (no raw newlines): SSE
frames by line, and a batch is one frame. Binary codecs (msgpack, cbor) are
out of scope for the *packet* half — a binary packet would be
indistinguishable from a stream chunk on a WebSocket, and could not ride
SSE at all. REST bodies have no such collision, which is exactly what the
`rest` section below exists for.

A packet codec owns the wire, so [binary attachments](./streams#attachments)
are off under one: bytes in a packet are the codec's to carry (msgpack does
natively), and the default frame is not written.

## REST bodies: codec.rest {#rest-bodies-codec-rest}

The optional `rest` section of the same codec object re-frames **REST
bodies** — and here binary is fine: an HTTP body is a whole value with no
framing to collide with. msgpack fits naturally:

```js
const codec = {
  rest: {
    encode: (value) => msgpack.encode(value),          // Buffer/Uint8Array ok
    decode: (body) => msgpack.decode(body),            // body: Buffer on the server, Uint8Array on the client
    contentType: 'application/msgpack',
  },
};

new Server({ router, codec });                          // rest-only codecs are valid
const client = await WrpcClient.connect(url, { codec }); // the REST leg speaks it too
```

What it encodes are **values, not packets**: the plain result of a
[declaratively mapped route](./rest), the wire error object
(`{ message, code, details? }`), the request body — and, in the
conventional `/:unit/:method` mode, the callback envelope that IS that
mode's body. One opt-in governs **both** REST modes, requests and
responses, errors included; `contentType` rides on all of them in both
directions. A request body the codec cannot decode answers `400`.

The two halves are independent: a codec may carry only `rest` (packets stay
JSON), only the packet half (REST stays JSON), or both. The rules that
follow:

- **Both sides or neither**, exactly like the packet half — there is no
  negotiation.
- **The core hosts serve it natively** — the node shell, express and uws
  pass bodies through as Buffers untouched. Express 4 with a global
  `express.json()` would consume JSON-typed bodies before wRPC reads them;
  a binary `contentType` is unaffected.
- **So does the fastify adapter**, whose [declared
  routes](./adapters/fastify#declarative-rest-routes) hand the body on as it
  arrived. The plugin registers a buffer parser for the codec's `contentType`,
  unless the application has one, which must then keep the `Buffer`.
- **Hooks see your framing.** `preParsing` is handed `codec.encode(args)`, and a
  REST body as `codec.rest` wrote it, both with `extra.format` `'codec'`. The codec
  reads a packet whole, so this is the one carrier where the args were parsed
  before the hook ran.
- Like the packet codec, `codec.rest` is an opt-in framing **outside** the
  protocol's interop promise.

## The rules that follow

- **Both sides or neither.** A codec server answers a JSON client with
  malformed-packet errors, and vice versa — there is no negotiation.
- **One codec per server**, which is what keeps a room broadcast
  single-encode for the whole fan-out. The [ask](./rooms#asking-a-room)
  fan-out and client batching take a per-recipient / whole-array encode
  instead of the JSON fast paths — deliberate slow paths, only the codec
  knows its framing.
- **Beside compiled response serializers** ([`serializerCompiler`](./router#compilers)):
  the serializer is the projection of a result, and a codec that encodes
  objects is handed the projected value — the fields the schema leaves out
  do not reach it. 3.x refused the combination at construction.
- **Content-Type**: packet-mode HTTP requests and responses carry
  `codec.contentType` when set. Under the [fastify adapter](./adapters/fastify)
  a non-JSON content type needs an app-side `addContentTypeParser` (as raw
  text), or fastify rejects the body before wRPC sees it.
- The [protocol](../reference/protocol) is JSON: a codec is an
  opt-in framing **outside** that interop promise. Two peers you control,
  one codec — that is the contract.
