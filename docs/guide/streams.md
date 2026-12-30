# Binary streams

Calls carry JSON. For bytes — a file upload, a video download, anything big
enough that buffering it would be a mistake — wRPC has a second framing:
**binary chunks**, interleaved on the same connection.

Two objects, one on each end:

- **`WrpcWritable`** — the sending side. `write(chunk)` reports whether the
  transport accepted it; `end()` closes the stream.
- **`WrpcReadable`** — the receiving side. Async-iterable, or `pipe()` into a
  node `Writable`, or `toBlob()` in a browser.

The stream id prefixes every chunk, which is what lets several streams
interleave over one connection without head-of-line blocking. Streams need a
persistent, binary-capable transport: not HTTP, and not [SSE](./sse).

## Uploading

Announce the stream, call the procedure with its id, then push the bytes:

```js
// client
const blob = new Blob([bytes]);
blob.name = 'video.mp4';                  // optional; defaults to 'blob'
const uploader = client.createBlobUploader(blob);

const receiving = client.api.media.receive({ id: uploader.id });
await uploader.upload();
console.log(await receiving);
```

`upload()` is paced by the transport — a chunk it did not accept waits for
the stream's `'drain'` — and rejects with a `503` `WrpcError` when the
connection closes before the last chunk went, instead of resolving with the
rest gone nowhere; a source that fails mid-way terminates the stream on the
server, which stops waiting for its end. When it is the server that ends the
stream under the upload, `upload()` rejects with
[the server's reason](#ended-by-the-receiver).

```js
// server
receive: procedure({
  handler: async (context, { id }) => {
    const stream = context.client.getStream(id);
    for await (const chunk of stream) {
      await sink.write(chunk);          // throws if the stream is cut short
    }
    return { name: stream.name, size: stream.bytesRead };
  },
}),
```

Note the order: the call is issued **before** the upload finishes. The handler
gets the stream as soon as its opening packet has arrived and consumes chunks
as they land — the call's promise resolves when the handler returns.

Without a `Blob`, hand a `WrpcWritable` the bytes:

```js
const stream = client.createStream('report.csv', bytes.length);
const receiving = client.api.media.receive({ id: stream.id });
await stream.writeAll(bytes); // 64 KiB at a time, each when the transport takes it
stream.end();
```

`writeAll(bytes, chunkSize?)` is the loop you would otherwise write — a piece
the transport did not accept waits for `'drain'` — and answers whether every
byte went: `false` once the connection closed, the
[receiver ended the stream](#ended-by-the-receiver), or the stream was ended
or terminated under it. It never rejects for a closed transport and never
ends the stream, so several buffers make one stream. To feed it from a source
of your own, the loop is under [Backpressure](#backpressure).

The `size` you announce is a promise the other end holds you to: write
exactly that many bytes before `end()`, or `terminate()` — see
[the announced size](#size).

## Downloading

The same machinery, mirrored:

```js
// server
download: procedure({
  handler: async (context, { name }) => {
    const payload = await load(name);
    const stream = context.client.createStream(name, payload.length);
    queueMicrotask(async () => {
      await stream.writeAll(payload);
      stream.end();
    });
    return { id: stream.id };
  },
}),
```

```js
// client
const { id } = await client.api.media.download({ name: 'report.csv' });
const readable = client.getStream(id);

const blob = await readable.toBlob('text/csv');   // browser
readable.pipe(fs.createWriteStream('report.csv')); // node
for await (const chunk of readable) { /* ... */ }  // either
```

`createStream()` sends the opening packet immediately, so writing from inside
the same tick as the `return` would race the caller's chance to register a
consumer — hence the `queueMicrotask`. And `writeAll`, not one `write` of the
whole payload: written whole it is a single message, which nothing paces and
an engine's message limit refuses once the payload is large enough.

## Backpressure

This is the part that makes streams usable for real payloads, and it works end
to end:

```js
if (!stream.write(chunk)) {
  await new Promise((resolve) => stream.once('drain', resolve));
}
```

`write()` returns the **transport's real answer**: `false` means the socket
buffer is above its high-water mark. Wait for `'drain'` before writing more.
`writeAll()` and a Blob uploader's `upload()` do exactly that for you.

Every transport that carries streams answers. A WebSocket takes whatever it
is handed and has no event for "drained", so the client's `ws` transport —
in a browser and in Node — paces its writers itself: it answers `false`
while the socket holds more than `ws.highWaterMark` unsent (1 MiB of
`bufferedAmount`), and asks the socket on a timer until it is back at
`ws.lowWaterMark` (256 KiB). A 64 MiB upload used to sit in the socket's
buffer whole; it holds a megabyte. The marks are [options of
`connect()`](./client#options). A worker's port has no buffer to ask about,
so it [asks the worker](./client#workers): `false` a megabyte past the
worker's last answer, and `'drain'` at the next.

::: warning A hidden tab
A browser grants a hidden tab one timer a second, and after five minutes one
a minute, so there the socket is asked that seldom. The mark grows to make
up for it — it doubles each time the socket ran dry behind a late tick, up
to `ws.maxHighWaterMark` (16 MiB), and halves back once eight ticks in a row
came on time, so a tab that was hidden once is not left with sixteen megabytes
in front of every call — but an upload in a tab nobody looks at is
slower than one in front. Raise `ws.maxHighWaterMark` for more per tick, or
keep the connection in a [worker](./client#workers), whose timers are not
throttled the same way.
:::

`false` can also mean the stream was closed under you — the transport went
away, or the [receiver ended the stream](#ended-by-the-receiver) — and no
`'drain'` will ever follow: check `stream.closed`, or listen for `'close'`.

On the receiving side, `WrpcReadable` applies its own high-water mark
(`highWaterMark`, 32 chunks by default — or two megabytes, whichever its
queue reaches first) once a consumer has attached, and the server pauses
socket reads while a chunk waits for room. So a slow consumer pushes back
through the queue, through the socket, and into TCP — the producer on the
other end sees `write()` return `false`. Nothing between them buffers
without bound — and what arrives before there is a consumer is bounded by
[`maxStreamBuffer`](#limits).

A pause stops the socket, not what it had read already: those chunks wait
too, one behind another, and are let in **in the order they came** as the
consumer makes room — however many of them one read of the socket held.

```mermaid
flowchart LR
  P["producer<br>stream.write(chunk)"] --> F["chunkEncode<br>binary framing"]
  F --> SB["socket buffer"]
  SB --> TCP(["TCP window"])
  TCP --> RB["receive buffer"]
  RB --> Q["WrpcReadable<br>highWaterMark: 32"]
  Q --> CN["consumer"]
  CN -. slow .-> Q
  Q -. pause reads .-> RB
  SB -. above high-water mark .-> P
```

Every dotted arrow is one hop of the same signal travelling backwards: a slow
consumer pauses socket reads, TCP stops moving bytes, the sender's buffer fills,
and `write()` starts answering `false`. Nothing in between buffers without
bound.

### Where the socket cannot be paused {#limit}

That chain needs a receiver that can stop reading. A uWebSockets.js socket
has no pause, nor has a WebRTC data channel, a broker session, a worker's
port — or a browser's WebSocket, on the receiving end of a download. There
the bytes arrive whatever the reader does, so the receiver holds the sender
back **by its word** instead: it says how far the stream may be sent, and
the sender's `write()` answers `false` there.

```mermaid
sequenceDiagram
  participant W as writer
  participant R as receiver
  participant C as reader (slow)
  W->>R: stream announced with pace
  W->>R: chunks
  C->>R: first read
  R-->>W: limit = read + window
  W->>R: chunks, up to the limit
  Note over W: write() answers false
  C->>R: reads half a window
  R-->>W: limit, further on
  Note over W: drain
```

- The **window** is how far past its reader a stream may be sent: an equal
  share of half the connection's [`maxStreamBuffer`](#limits) among its open
  streams — 2 MiB to start with, 64 KiB at least — and no more than is left
  of that half once what its other streams were told is taken off. One upload
  under the default 64 MiB runs two megabytes ahead of a sink that stalls;
  forty at once, 800 KiB each. So what a connection was promised is half the cap and a chunk
  for each stream, however its streams opened: under the cap while that is
  `2 × streams × 64 KiB` or more — 32 MiB for 256 of them. A stream that
  opens beside readers that stalled is told a chunk at a time until
  [the sweep](#limits) ends them.
- A window is **a round trip's worth at most**: the sender waits for the next
  word. So it follows a reader that keeps up — doubled at a word that comes
  within a second of the last from a reader that had run dry, as far as the
  stream's share of the cap, and halved back when half of it takes more than
  four seconds. Over a link of 200 MiB/s with a round trip of 100 ms a stream
  into a fast sink moves 168 MiB/s, where two megabytes a round trip were 20.
  A reader that is the slow end never widens it.
- Nothing is said **before the stream has a reader**. The call that brings
  the reader may be sent after the upload, and a sender held meanwhile would
  wait for a reader its own wait kept away. An upload sent ahead of its call
  is bounded by [`maxStreamBuffer`](#limits), as before.
- A writer that keeps writing past `false` is not stopped by the limit —
  it ends at [`maxStreamBuffer`](#limits) with a `413`, as a writer facing an
  older peer does. `writeAll()`, `upload()` and `pipe()` all wait.
- **Nobody waits for good.** A reader that takes nothing of what waits for
  it for a whole [`streamIdleTimeout`](#limits) fails the stream with `408`,
  and its sender is told. A sender that is held and hears nothing from its
  receiver for two of them — a page that left behind a worker, a peer whose
  program hangs — stops the stream itself: its `writable.error` is a `408`,
  and its receiver is sent a `terminate`. A reader that is slow and alive
  keeps the sender informed, so it is never cut for being slow — while its
  limit moves: a stream that stands at **one** limit for
  [`streamHoldTimeout`](#limits) (five minutes) is stopped the same way,
  whatever its receiver kept saying.

::: tip Coming from 3.0
A handler over uWebSockets.js, `attach` or a WebRTC peer that **pauses between
reads** — takes a chunk, works, reads on — used to be let be while the upload
fitted under `maxStreamBuffer`: the rest of it waited in memory. With a
client of 3.1 the sender is held to a limit instead, so a reader that takes
nothing for a whole `streamIdleTimeout` (30 seconds, swept between one and
two of them) fails the stream with `408`. Raise `streamIdleTimeout` on a
server whose handlers pause that long. Over the built-in engine nothing
changes: there the socket is paused.
:::

It is opt-in per stream on the wire ([`pace`](../reference/protocol#stream-flow-control)),
and every wRPC end from 3.1 asks for it and answers it. Facing an older
peer, a stream is paced by its carrier alone — and on a carrier that cannot
be paused a reader that falls behind still ends in the `413` under
[Limits](#limits).

A handler that pairs `stream.write()` with `client.drain()` waits on the
**transport's** drain, which a limit is not: wait on the stream's own
`'drain'`, as above, or use `writeAll()`.

::: tip Verified, not asserted
`tests/perf/stream-memory.perf.js` (`pnpm test:perf`) streams 1 GiB through and
fails if RSS grows with it.
:::

## Lifecycle

| Call | Effect |
| --- | --- |
| `writable.end()` | Normal end, after exactly `size` bytes. The reader's iteration finishes. |
| `writable.terminate()` | Abnormal end — the stream **fails** for its reader: the iteration throws `499`. |
| `readable.close()` | Waits for the announced `size` to be read, then closes. |
| `readable.terminate()` | Stops now, discarding what is queued — and [tells the sender](#ended-by-the-receiver), which stops sending. |
| `readable.terminate(message, code?)` | The same, with a reason the sender's writable closes with. |

A disconnect fails every stream the connection held — its reader is thrown a
`503`, as a call in flight is. `readable.status` is `'active'`, `'closed'`
(every announced byte was read) or `'terminated'` (cut short: `readable.error`
says why, or is `null` when the reader itself let go); `bytesRead` is what has
been consumed so far, against the announced `size`.

### A stream the receiver ended {#ended-by-the-receiver}

A receiver can end a stream before its sender does, and says so — once, on
the stream's id — so the sender stops instead of sending a body that is
dropped on arrival:

| The receiver… | The sender's `writable.error` |
| --- | --- |
| let go of it: `readable.terminate()` — a handler refusing an upload, a page dropping a download | `499`, `Stream … is no longer read` |
| let go of it with a reason: `readable.terminate(message, code)` | that message and code (`499` unless given) |
| was sent more than [the announced size](#size) | `400` |
| holds more unread than [`maxStreamBuffer`](#limits) allows (a server) | `413` |
| has a reader that stopped taking what waits for it ([`streamIdleTimeout`](#limits)) | `408` |
| [holds the stream back](#limit) and went silent — said by this end's own sweep, not by the receiver | `408`, `Stream … was held back by a receiver that went silent` |
| [holds the stream](#limit) at one limit past `streamHoldTimeout` — this end's own sweep again | `408`, `Stream … was held at one limit by its receiver` |
| has too many streams open ([`maxStreams`](#limits), a server): the announcement itself is refused | `429` |

The word reaches the `WrpcWritable` the stream belongs to, on either end:

```js
// client — an upload
const stream = client.createStream('report.csv', bytes.length);
const receiving = client.api.media.receive({ id: stream.id });
if (!(await stream.writeAll(bytes))) {
  // Closed under the writer: `error` is the receiver's reason — on a client
  // a WrpcError with the server's code — and null when it was the
  // connection that went away.
  throw stream.error ?? new Error('Connection lost');
}
stream.end();
```

```js
// server — a download the page may drop half-way
const stream = context.client.createStream(name, size);
queueMicrotask(async () => {
  for await (const piece of source) {
    if (!(await stream.writeAll(piece))) break; // the page let go (499), or left
  }
  stream.end(); // a no-op on a stream that is already over
  source.destroy?.();
});
```

From that moment the writable is over: `write()` answers `false`,
`writeAll()` resolves `false`, `closed` is `true`, `'close'` is announced —
exactly what a lost connection does, so a loop that already watches `closed`
stops without a change — and `stream.error` says why, which a lost connection
never does. Nothing more of the stream is sent but a `terminate`, which lets
the receiver forget it. `createBlobUploader().upload()` rejects with the same
error.

To refuse an upload with something the uploader can show, give the reason
as you let go:

```js
receive: procedure({
  handler: async (context, { id }) => {
    const stream = context.client.getStream(id);
    if (stream.size > quota) {
      await stream.terminate('This file is larger than your plan allows', 413);
      return { stored: false };
    }
    // …
  },
}),
```

It is still the quiet end on this side — the reader's loop stops, `error`
stays `null` — and the uploader finds the message and the code on
`stream.error`.

Three things are worth knowing about it:

- **The word is for bytes still to come.** A reader that lets go of a stream
  that has arrived whole tells nobody, reason or not: there is nothing left
  to stop, and what the reader made of the stream is the answer of the call
  that named it. A small upload has usually arrived whole by the time its
  handler runs.
- **An answer that arrives after `end()` has nobody to stop** — a stream
  small enough to be written and ended in one turn is always answered late.
  A failure is then raised on the client's `'error'` event (the server's
  own error, with its message and code) or logged by the server; a `499`
  that crossed the end of its stream is nobody's error and is dropped.
- **A reader's letting go is said only to a sender that asked.** A stream's
  announcement carries `cancel: true` when its sender listens — every
  `createStream()` newer than 2.0.1 does. A 1.0 or 2.0.1 peer does not ask and
  is not told (it would report a callback nobody waited for): it goes on to
  its own `end`, and every chunk it still sends is dropped on arrival, as
  before. Nor does a 1.0 or 2.0.1 receiver ever say it. Nothing needs
  setting, and the [protocol page](../reference/protocol#stream-both-directions)
  has the packets.

A worker that [shares its connection](./browser#shared-connection) hands a stream of
the server's to the one page that is told its id, and holds it until then — within
the `maxStreamBuffer`, `maxStreams` and `streamIdleTimeout` of the client it stands
on. It finds the id as text in a packet, so a server's stream ids have to be ones
that occur nowhere else: [not a counter](./production#identifiers).

Behind a [worker proxy](./browser) the word crosses the worker both ways,
routed like the stream it is about. Over [WebTransport](./wt) it
travels on the control stream, and the sender answers by resetting the
stream's own WebTransport stream.

### The announced size {#size}

`size` is what the sender says it will send, in bytes, and the receiving end
holds it to that. Zero is a size: an empty file is a stream of no chunks,
announced and ended, and its reader's iteration finishes without a turn —
in both directions.

A sender that does not keep its word **fails** the stream, in either of two
ways: a chunk that takes it past the announced size, or an `end` that comes
short of it. A failed stream is over — `status` is `'terminated'`, what was
queued is let go of — and its reader is told why: `readable.error` holds the
reason, the `for await` over it **throws** it, `toBlob()` rejects with it,
and `pipe()` destroys its sink with it.

```js
receive: procedure({
  handler: async (context, { id }) => {
    const stream = context.client.getStream(id);
    for await (const chunk of stream) await sink.write(chunk); // throws: "Stream … ended at 4 of 10 bytes"
    return { size: stream.bytesRead };
  },
}),
```

The error carries `code: 400`, so a handler that lets it through answers its
caller `400` with the reason. On a server the sender is told as well, once:
a `callback` error packet with the stream's id — `400` for the size — which
[ends the sender's writable](#ended-by-the-receiver), and whatever it still
sends into that stream is dropped. A stream that failed before anybody read
it is kept for its reader: `getStream(id)` still answers it, and reading it
throws the reason.

A stream that is **cut short** fails the same way, so a loop that ended is a
stream that arrived whole:

| What happened | The reader's iteration |
| --- | --- |
| The sender ended after exactly `size` bytes | finishes |
| The sender's `end` came short, or a chunk went past `size` | throws `400` |
| The sender called `writable.terminate()` — its source failed, it was told to stop | throws `499` (`Stream … was terminated by its sender`) |
| The connection closed | throws `503` (`Connection closed`) |
| The receiver held too much of it ([limits](#limits)) | throws `413` |
| Nobody read it within [`streamIdleTimeout`](#limits) | throws `408` |
| Its reader took nothing of what waited for it for that long, its sender [held back](#limit) | throws `408` (`Stream … was left unread by its reader`) |
| The reader's own `readable.terminate()` | stops, with no error |

Until 2.0.1 a terminated stream and a lost connection were the quiet end —
the loop simply stopped, and a handler that did not compare `bytesRead` to
`size` stored the part that had arrived as if it were the file. Only the
reader's own `terminate()` is quiet now: it knows that it stopped.

### Limits {#limits}

A connection holds at most [`maxStreams`](./server#rpc-options) streams at
once (256 by default): a stream is announced by the peer, and holds a
readable — with what was sent into it — until a handler reads it, so the
number is the peer's to choose and the cap the server's. Past it the
`stream` packet answers `429` (`stream.capacity` in the log, at debug).

The streams a handler opens are counted too, by
[`maxOutboundStreams`](./server#rpc-options) (256 as well): a writable, and
the file or the cursor that feeds it, is held for as long as its receiver
takes — and a peer that calls a download in a loop decides how many there
are. Past it `createStream()` **throws** a `WrpcError` of `429`, `Too many
open streams`, and a handler that lets it through answers its call with
that; nothing is announced. A stream counts while it is open: until its
`end()`, its `terminate()`, its receiver's word on it, or the connection's
close.

What those streams hold is capped too. The high-water mark of the
[backpressure](#backpressure) above needs a reader — a readable cannot hold
the socket back for a handler that a later packet on that same socket
starts — so until one attaches every chunk is kept, and the announced size
bounds nothing: it is the peer's word. [`maxStreamBuffer`](./server#rpc-options)
(64 MiB by default) is the most the streams of one connection may hold. The
stream nobody reads yet whose chunk goes past it fails — its bytes let go of,
its sender answered `413` (`stream.buffer` in the log, at debug), its
reader, if one comes, thrown the same — and the connection's other streams
keep what they had. A stream being read is never refused for it: it is
paced, **where the carrier can hold the sender back**. The built-in
WebSocket engine and WebTransport pause the socket while a chunk waits for
room — for room in its own stream, and for room in the [connection](#shared).
uWebSockets.js has no such pause, and neither has a WebRTC data channel
or a broker session: there the receiver [says how far the sender may
go](#limit), a share of this same option, and a sender that keeps to it —
every wRPC writer from 3.1 that waits on `write()`'s answer — never runs
ahead. What a stream's reader is behind by still counts against
`maxStreamBuffer` on those carriers, for the sender that does not: one that
asked for no limit (an older client), or wrote on past `false`. Nothing
makes such a chunk wait — a wait there holds nobody back — so it is queued
as it comes, in order, and the cap is the bound: under it a burst is taken
whole, and the stream that goes past it fails with `413` (`Stream … is too
far ahead of its reader`) — on both ends, instead of being read with a hole
in it. `maxStreamBuffer: Infinity` therefore means what it says on those
carriers: whatever the peer sends ahead of a slow reader is kept.

A chunk counts as its bytes plus 256: holding one costs a view and a slot
whatever it carries, and the size of a chunk is the peer's choice.

#### What a connection holds, where its socket can be paused {#shared}

Every stream is under its own mark, and a connection has 256 of them. So
the streams of a connection are counted **together**, read or not, by what
they have queued:

- The streams being read share **half** of `maxStreamBuffer`. Once they hold
  more, the next chunk of a stream whose reader still has something to take
  waits — the socket stays paused — until room is made: by its own reader, or
  by **any other** stream's, or by a stream that ends.
- A stream whose queue is empty takes its chunk whatever the connection
  holds. Its reader is waiting for exactly that chunk, and may be the one
  that reads the others next.
- A stream nobody reads yet never waits — the call that reads it may be
  behind it on the same socket — and is refused with `413` once **all** the
  connection's streams, with its chunk, pass the cap. What a slow reader has
  not taken yet counts here: an upload sent whole ahead of its call still
  holds its bytes when the handler has taken the first of them.

A connection therefore holds `maxStreamBuffer` and a chunk for each stream
being read — plus what its engine had read when the socket was paused: one
read of the socket, or what waits to be inflated under
[`perMessageDeflate`](./compression). Until 3.1 a stream that had a reader was not
counted at all, so an upload sent ahead of its call was a cap's worth of its
own once its handler came: eight of them held six megabytes under a cap of
one.

One socket carries all of them, so a chunk that waits holds every stream
behind it. A handler that looks at several uploads and then reads them **one
after another**, while their sender writes them in turn, can wait for bytes
of the first that lie behind a chunk of the second — which waits for room
only that handler can make. That wait has a deadline: while a chunk waits for
the connection, a stream being read whose reader had chunks queued and took
none for a whole [`streamIdleTimeout`](./server#rpc-options) fails with `408`
(`Stream … was left unread by its reader`), its sender is told, and the
connection goes on. Read streams as they arrive, or to their end; a reader
that is slow and takes its chunks is never ended by this, and neither is one
held only by its own stream's mark.

And a stream **nobody comes to read** is not kept for the life of the
connection. An upload whose call was refused before its handler looked at the
stream — a `403`, a validation error, a quota — is on its way all the same;
so is a stream a peer announced and left. Each used to hold its bytes and its
slot until the connection closed, and enough of them took the room the next
upload needed: three megabyte-sized uploads refused that way, and a 4 KiB one
behind them was answered `413` until the client reconnected.
[`streamIdleTimeout`](./server#rpc-options) (30 seconds by default) ends them:
a stream that has had no reader and no byte for that long **fails** with `408`
(`Stream … was never read`), lets go of what it held, and is forgotten once
its sender has ended it. Its sender is told to stop, unless the stream had
arrived whole; a reader that comes late, while the sender is still at it, is
thrown the `408`. The sweep runs on a timer of that period, so a stream goes
between one and two of them; one that is being read, however slowly, or still
receiving bytes, is not idle. The same sweep ends a stream whose reader has
chunks waiting and takes none while its sender is held back — [to a
limit](#limit), or by a socket that stays paused for the
[connection](#shared) — and a stream this end sends to a receiver that holds
it and went silent. `Infinity` turns all of it off.

A receiver that says its limit again is alive, and one that says the **same**
limit again holds its sender for as long as it likes: a download nobody takes
a byte of keeps its handler's producer, and the file or the cursor behind it.
`streamHoldTimeout` (five minutes by default, both ends) is how long a stream
may stand at one limit; past it the sender stops the stream with `408`, on
the same sweep. A reader whose limit moves, however slowly, is never cut by
it — which is also its edge: a receiver that moves its limit a byte at a time
holds a sender as a slow reader would, for each of the `maxOutboundStreams`
it may have open. Give a handler that streams to strangers its own
deadline.

**A client has the same limits for the other direction** — its own
`maxStreams`, `maxOutboundStreams`, `maxStreamBuffer` and
`streamIdleTimeout` options, with the same defaults. What sends a client its streams is not always a server it
trusts (a WebRTC peer is a stranger), and nothing in a browser can pause a
WebSocket: so a client [says how far a server may send](#limit) once a
download has a reader, and every byte its streams hold for readers that have
not taken it counts, whether the stream has a reader or not. A download that
runs more than `maxStreamBuffer` ahead of its reader — from a server that
did not wait — fails with `413`, and the server, which asked to hear, stops
sending it.

So issue the call **before** the upload, as above. The other order — the
whole upload first, then the call that reads it — works for as long as the
upload fits under `maxStreamBuffer`, and holds all of it in memory until the
handler starts.

## Bytes inside a call, not as a stream {#attachments}

A stream is for bytes that do not fit in memory or should not wait for
their end. Bytes that *do* fit — an avatar, a thumbnail, a signature, a
serialized model — belong in the call, and they can simply be put there:

```js
await client.api.files.put({ name: 'avatar.png', body: pngBytes }); // a Uint8Array
const { thumbnail } = await client.api.files.get({ id }); // arrives as a Uint8Array
context.client.sendEvent('files/ready', { preview: bytes });
```

Any typed array, `ArrayBuffer` or `DataView` anywhere in a packet's args,
result, event data or error details travels as **binary attachments**: the
packet's JSON goes out with `null` at each byte leaf and an index of where
the leaves were, the buffers follow in the same frame, and the other end
puts them back — as fresh `Uint8Array`s that own their bytes. No base64
(a third more), and none of what `JSON.stringify` makes of a typed array
otherwise: a `{"0":137,"1":80,…}` object nine times the size that used to
arrive silently as a plain object. Every transport carries it — a binary
WebSocket frame, a WebTransport or data-channel message, a broker session frame, a
worker port, an HTTP body under `application/octet-stream` — except SSE,
which is text-only: it speaks [revision 1](./sse#what-it-cannot-do) to
every client, so bytes on it travel as the JSON objects 1.0 made of them.

On by default between two 2.0+ ends. The frame is
[revision 2](../reference/protocol#versioning) of the protocol, negotiated
per connection, so a 1.0 peer is never sent one: its bytes arrive — and are
sent — as the plain objects 1.0 made of them, and `client.revision` (on the
client, and on `context.client` in a handler) says which kind of connection
this is. The cost is a walk of every outbound packet to find the bytes
(`bench/attachments.js`: tens of nanoseconds on a small callback, a few
microseconds on a 30 KB one); `attachments: false` skips it and makes that
end speak revision 1 — JSON, to everyone. Under a packet [codec](./codec)
it is off by itself — the codec owns the wire. A REST
result holding bytes needs `codec.rest` and answers `501` without it. A
room event with bytes crosses the [backplane](./scaling) too: its envelope
rides as the same frame, base64 under a `wrpc-bin:` marker (or inside the
sealed envelope, under `rooms.encryption`), and the members on another
instance receive bytes.

Two things the walk leaves to JSON. An object with a `toJSON()` **is its
projection**: what `toJSON()` answers is what travels, and a typed array
kept behind it (a password hash on a user entity, say) is never lifted out
and sent — put the bytes in the projection if they should go. And a packet
with a cycle in it answers `false` to the walk and is handed to
`JSON.stringify`, whose "Converting circular structure" `TypeError` is the
one you would have seen anyway; the walk itself stays linear on a graph
with back-references (a parent every child points at), where a walk with
no memory of what it visited would take 12^16 steps.
The frame's layout is on the [protocol page](../reference/protocol#binary-chunks).

## Chunk framing

Each binary frame is one chunk of one stream:

```
┌────────┬──────────────────┬──────────────────────────┐
│ 1 byte │  id (idLength)   │        payload           │
│ idLen  │  utf-8 stream id │        bytes             │
└────────┴──────────────────┴──────────────────────────┘
```

`chunkEncode(id, payload)` / `chunkDecode(chunk)` are exported if you need to
speak it yourself. The Node build uses `Buffer`, the browser build
`TextEncoder`/`TextDecoder` — swapped through the package's `browser` field, so
you never choose. Full details in
[the wire format reference](../reference/wire-format#binary-chunks).
