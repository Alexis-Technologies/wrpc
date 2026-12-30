/**
 * Honest bundle-size measurement for the README "Bundle size" table.
 *
 * Every entry from package.json#exports is bundled the way a consumer's
 * bundler would (browser condition for the main entry, plain Node
 * resolution for the server-only subpaths), then reports:
 *   - raw:      bundled, un-minified
 *   - min:      fully minified (whitespace + identifier mangling + syntax,
 *               comments stripped)
 *   - min+gzip: the number that matters for shipping to browsers
 *   - over main: what a page that has the main entry pays for this one
 *               beside it. An entry over the client core repeats it in its
 *               own number, and a page's bundle holds one copy
 *
 * The Node-only subpaths (ws/engine/uws/fastify/express) never ship to a
 * browser — they are reported for visibility into how much each one pulls
 * in, not because their gzip size is a real shipping cost. Only the entries
 * that DO reach a browser carry a `budget` (min+gzip KB), and exceeding one
 * fails the run, which is what keeps CI honest about bundle growth.
 *
 * Run with `pnpm size`.
 */

const { gzipSync } = require('node:zlib');
const path = require('node:path');
const esbuild = require('esbuild');

const ROOT = path.join(__dirname, '..');

// One row per package.json#exports entry. `platform: 'browser'` is the only
// one that actually ships to a browser bundle (via the `browser` condition);
// everything else is Node-only and bundled with `platform: 'node'` so
// `require('node:...')` stays a real require instead of failing to resolve.
const ENTRIES = [
  // Raised 10 -> 11 deliberately (the ratchet's documented escape hatch):
  // the v1 hardening added client-side substance a browser genuinely ships —
  // in-flight rejection on disconnect, restore decoupling, the wrpc.v1
  // subprotocol offer, pluggable generateId, and synthesized answers for
  // failed HTTP batches.
  // Raised 11 -> 12 for the REST bridge: the client's REST leg for mapped
  // procedures (URL building, plain-result/wire-error handling, pluggable
  // querystring), error.details on WrpcError, plus the transport-fallback
  // and codec seams of the same release. 12 -> 13 for static introspection
  // (client.use() + the #scaffoldUnit extraction it shares with load());
  // the same raise absorbs the codec.rest client bytes of this release.
  // 13 -> 14 for the auth + metadata batch: the authenticate hook (the
  // pre-restore seam), single-flight refresh with its one-shot retry,
  // public client.call(), the connection-phase headers/meta options across
  // all four transports, and per-call meta (withMeta) — measured together
  // at ~+750 B min+gzip.
  // 14 -> 15 for the resilience batch: connectTimeout (the handshake race),
  // the reconnect stability window (stableAfter), refresh-aware subscribe
  // restore, the joined-run refresh guard, coded 408/503 rejections and the
  // shared failPackets settlement — measured together at ~+450 B min+gzip.
  // 15 -> 16: the worker proxy grew a SharedWorker leg (the `connect`
  // listener, the `url` option, port cleanup on `close`) with 16 bytes of
  // headroom left; the marketing line moved to "~15 KB" in the same change.
  // 16 -> 17 for the WebTransport client transport (`transport: 'wt'`, in
  // the base entry so the `['wt', 'ws']` fallback list needs no import) and
  // its stream framing — measured together at +1.8 KB min+gzip (16.9); the
  // connect-URL builder it shares with ws moved into the core in the same
  // change, so the ws leg paid nothing twice.
  // 17 -> 19 for the rest of WebTransport: unreliable events over datagrams
  // and binary streams on their own WebTransport streams (the stream mux,
  // capabilities negotiation) — measured together at +1.5 KB (18.4).
  // 19 -> 20 for the call-path work behind the paper's 26 % figure: the
  // bucketed deadline scheduler (one timer for every call in flight instead
  // of a setTimeout + three closures per call), the synchronous `callback`
  // fast path and the per-message `compress` option — +0.6 KB (measured
  // 19.0), earned by bench/browser/calls.js and bench/bench.js.
  // 20 -> 22 for per-message compression on the WebTransport client
  // (src/compression: the structural codec seam, the Sequencer that keeps an
  // asynchronous CompressionStream's output in order, the KIND 3/4 framing
  // and the caps negotiation) — +1.3 KB, measured 20.8 against 19.5. Off by
  // default; the bytes are the seam every browser transport shares.
  // 22 -> 23 for binary attachments (src/attachments.js: the hasBytes walk,
  // the frame encoder/decoder, and the client's send/receive frame
  // classification — a Uint8Array in args or data travels as bytes instead
  // of a `{"0":1,…}` object nine times the size) — +1.2 KB, measured 22.4
  // against 21.2. On by default because it is a correctness fix, priced in
  // bench/attachments.js; `attachments: false` skips the walk.
  // 23 -> 24 for the choice of compression algorithm: `codec` as a name, a
  // Compressor or a preference LIST of them, the negotiation that gives
  // each direction its own codec (`{ encode, decode }` over two id lists,
  // bounded against a peer's junk), and the platform half that asks
  // CompressionStream which formats it has — +0.4 KB, measured 23.1
  // against 22.7. What it buys is the fallback: a peer without zstd is
  // served deflate instead of plain.
  // 24 -> 25 for the session-encryption SEAM — not the encryption: the ws and wt
  // transports run an injected handshake inside open() and hand every
  // frame to it afterwards, the client refuses up front a transport that
  // cannot carry `options.encryption`, and the worker proxy forwards the
  // option — +0.6 KB, measured 24.2 against 23.6. Noise, the AEADs and the
  // rest live in @alexify/wrpc/encryption, and only a page that injects
  // them pays for them.
  // 25 -> 26 for the 2.0 security review's fixes on the client half: the
  // attachments walk's toJSON and cycle guards, the SSE channel secret, the
  // worker proxy routing frames, `cancel()` on the Noise handshake, and the
  // WebTransport mux holding an inbound stream no further than its first
  // read until its open packet passes (capped, timed) — +1.0 KB, measured
  // 25.2 against 24.2.
  // 26 -> 27 for the observability pass on the client half: the typed
  // ENCRYPTION_REFUSED error (its status predicate in the client core) and
  // the WebTransport mux's fallback callback, which the wt client bundles
  // (+0.1 KB — measured 26,638 B against a 26,624 B budget: over by 14,
  // found by the size run, not shaved away to fit).
  // 27 -> 28 for protocol revision 2 on the client half (protocol.md
  // #versioning): the `wrpc.v2, wrpc.v1` offer and the revision a connection
  // negotiated, the one redial with the query carrier against a server that
  // answered `wrpc.v1`, the `Accept` that asks an HTTP server for a frame
  // and the `wrpc-version` that says it may be sent one, the worker port's
  // revision on its first ping — what lets a 2.x client talk to a 1.0 peer
  // without a flag (the http leg crossed it: 27,692 B against 27,648).
  // 28 -> 29 for the receiving half of a binary stream, which believed
  // whatever its sender did: a readable now drops what is pushed into it
  // once it is over, counts what it was sent against the announced size and
  // FAILS — an error its reader's iteration throws — on a chunk past it or
  // an `end` short of it (the reader hung until the connection closed), an
  // empty stream waits for its reader, and the client pushes a chunk in the
  // turn it arrived in so the `end` behind it finds it counted. Measured
  // 28,913 B against 28,672 (it stood at 28,636: 36 B of room). The
  // writable's paced `writeAll` is the last 60 B of it — 28,973.
  // 29 -> 30 for what a review of that hardening found the readable still
  // owed its receiver, and what a receiver owes a stream nobody reads. A
  // queue read through a head cursor instead of `shift()` — a million queued
  // chunks read back stalled the event loop for 350 s (bench/stream-queue.js)
  // — a chunk counted with what it costs to hold and an empty one not kept,
  // a reader too far behind FAILING the stream where chunks were dropped in
  // silence, a stream cut short thrown to its reader, and the sweep behind
  // `streamIdleTimeout` (a download nobody asked for was kept for the life of
  // the connection) with the timer the client arms for it. Measured 29,694 B
  // against 29,696 before the client's own limits, which take it over.
  // 30 -> 31 for what a review of the whole client found it owed its caller:
  // the `authenticate`, `headers()` and `refresh` hooks held to
  // `connectTimeout` (an `open()` that never settled), a timeout option that
  // is checked (a string switched timeouts off), a call that timed out here
  // cancelled on the server, the worker proxy routing a page's events and
  // batches (it dropped both), an `ask` answer that no longer carries an
  // internal error's text, one 'close' listener per transport for every
  // upload, and the cap on stream announcements nobody claimed in the
  // WebTransport mux. Measured 30,984 B against 30,720 (it stood at 30,474).
  // 31 -> 32 for what the review against alexiskills 1.2 found the client
  // owed: an emit that settles once all its listeners have, an observer of a
  // stream that cannot leave an unhandled rejection (`announce`), a retry
  // backoff and a drain that wake on their signal, packet POSTs aborted on
  // close, a ws error that is an Error, and refusals that are a ConfigError
  // or an ArgumentError with a code. Measured 31,765 B against 31,744 (it
  // stood at 31,555); the operational codes that come next need the rest.
  // 32 -> 33 for a stream's window (2026-12-09): where a carrier cannot hold
  // a sender back — uWebSockets.js, a WebRTC channel, a broker session, a
  // browser's WebSocket — the receiver says how far the stream may be sent
  // (`pace` on the announcement, `status: 'limit'` back) and the sender's
  // write() answers false there; a reader that leaves chunks waiting and a
  // receiver that goes silent both end in a 408 instead of a wait. An
  // upload into slow storage over uWebSockets.js was a 413; 256 MiB arrives
  // whole. The owner's word on bytes: raise the budget as far as the fix
  // needs. Measured 33,362 B against 32,768 (it stood at 32,717 with the ws
  // transport's own pacing, 32,022 before that).
  // 33 -> 34 for the worker's half of the same: a port that paces what it
  // posts by its far end's pong (33,565 B), and a proxy that carries a
  // stream's limit both ways — the server's to the page that announced the
  // upload, the least of the pages' to the server — and answers 503 to the
  // writer of an upload it could not forward, whose upload() used to resolve
  // with nothing sent. Measured 33,871 B against 33,792.
  // 34 -> 35 for what review №6 found in all of that (2026-12-10; the sse
  // entry's 35 -> 36 lists the first half): a page's heartbeat with its
  // worker, a pacing pong that says so, and a ws mark that comes back once
  // the page's timers are on time, each move said at debug. Measured
  // 34,890 B against 34,816.
  // 35 -> 37 for the client's half of per-call auth (2026-12-17): the
  // per-packet `credential`, a refusal's reason read (a 403 `forbidden` is
  // never refreshed, a 401 `revoked` signs out), a refresh that failed told
  // apart — a refused credential signs the user out, a server restarting is
  // tried again a growing wait apart and rested by a breaker, a caller waits
  // no longer than its own deadline — `signOut`, `onSignOut`,
  // `reauthenticate()`, the feeds a refresh still owes, and the advisory
  // `authorize` pre-check of an introspected `authz`. Measured 37,138 B
  // against 35,840.
  // 37 -> 38 for what review 7 found in it (2026-12-16): a refusal of the
  // credential before is asked again and not refreshed again, the feeds of a
  // client that makes no call are tried for, a wait for a refresh ends with
  // its caller and its connection, and a reconnect refused its credential
  // signs out. Measured 38,017 B against 37,888.
  // 38 -> 39 for the seam of a negotiated packet codec (4.0): the client
  // offers a codec's tokens, opens the one the server picked and reads its
  // frames — measured 39,086 B against 38,912. 39 -> 40 for typed payloads:
  // the client's offer of the schemas it holds (a contract, or the snapshots
  // introspection carries), and its payloads written and read by them —
  // 40,486 B against 39,936.
  // 40 -> 41 for review 8 on the client: an HTTP call under the codec sent
  // again only on a server's word that it read none, a gateway's JSON error
  // told from wRPC's answer, a typed payload that does not fit sent as JSON,
  // and typed payloads in a module of their own (src/client/payloads.js —
  // the class and the host it is handed are most of it): 41,151 B against
  // 40,960.
  // 41 -> 49 for the hooks of a client (4.0): the lifecycle both ends share
  // (src/lifecycle.js), the order of events (src/event-order.js), messages
  // read with their payload left as text (src/raw.js), and the attempts of
  // the client itself (src/client/hooks.js and what drives them in core.js)
  // — 41,472 B without them, 49,392 B with.
  // 49 -> 50 for hooks that never settle: `observerTimeout`, and the hooks
  // of an answer and of a feed's values held to the time of a call —
  // 50,198 B against 50,176.
  // 50 -> 30 (5.0), the ratchet turned the other way. What a page may never
  // use is a subpath's own, and only a page that imports it pays for it: the
  // WebTransport client with the per-message compression it brought (wt), the
  // worker's proxy and the transport to it (worker), the hooks of a client
  // (hooks), its OpenTelemetry writer (telemetry) and its typed payloads
  // (protoarray). 51,191 B before, 29,665 B after; tests/package/
  // browser-bundle.test.js holds the main entry to what it left out.
  { label: 'main entry — browser (@alexify/wrpc)', entry: 'src/index.browser.js', platform: 'browser', budget: 30 },
  { label: 'main entry — node (@alexify/wrpc)', entry: 'index.js', platform: 'node' },
  { label: 'websocket engine (@alexify/wrpc/ws)', entry: 'src/websocket/ws.js', platform: 'node' },
  { label: 'engine port (@alexify/wrpc/engine)', entry: 'src/engine/index.js', platform: 'node' },
  { label: 'uWebSockets.js adapter (@alexify/wrpc/uws)', entry: 'src/adapters/uws.js', platform: 'node' },
  { label: 'fastify adapter (@alexify/wrpc/fastify)', entry: 'src/adapters/fastify.js', platform: 'node' },
  { label: 'express adapter (@alexify/wrpc/express)', entry: 'src/adapters/express.js', platform: 'node' },
  { label: 'rooms backplane (@alexify/wrpc/scaling)', entry: 'src/scaling/index.js', platform: 'node' },
  // The broker family is Node-only: brokers are reached from servers, never
  // from a browser bundle.
  { label: 'broker core (@alexify/wrpc/broker)', entry: 'src/broker/index.js', platform: 'node' },
  { label: 'redis broker (@alexify/wrpc/broker/redis)', entry: 'src/broker/redis/index.js', platform: 'node' },
  { label: 'nats broker (@alexify/wrpc/broker/nats)', entry: 'src/broker/nats/index.js', platform: 'node' },
  { label: 'amqp broker (@alexify/wrpc/broker/amqp)', entry: 'src/broker/amqp/index.js', platform: 'node' },
  { label: 'kafka broker (@alexify/wrpc/broker/kafka)', entry: 'src/broker/kafka/index.js', platform: 'node' },
  // One connection for every tab: the proxy a worker runs and the transport of
  // its pages, in the main entry until 5.0, over the client core.
  // 33 -> 35 for a proxy on a client it was handed (`client`): one socket for
  // the worker's own code and its pages, the streams of the server's held
  // until a packet says whose they are (src/client/holds.js) — 35,204 B.
  // 35 -> 37 for the pages' packets that run in the worker (`router`): told
  // from the server's, their uploads held like the server's streams, and one
  // answer of the two to load() — 36,790 B. The router itself is the entry
  // below, a value the proxy knows by a symbol.
  // 37 -> 38 for a proxy that is the one of its worker and ends with close()
  // (the listeners of a worker scope, a page's port closed and noticed), what
  // it holds bounded by its client's limits, and its state kept by page
  // (Page, Limits, Local: three modules where there was one) — 38,060 B.
  // 38 -> 39 for `pages`: a page's share of the connection, counted from the
  // moment it asks, a page that said nothing let go of and taken back, and
  // the lines of what the proxy gave up or refused — 39,243 B.
  { label: 'worker — browser (@alexify/wrpc/worker)', entry: 'src/worker/browser.js', platform: 'browser', budget: 39 },
  // The procedures a worker runs beside its proxy: the router, the dispatcher
  // and the server's Client — RouterHost, what a WebRTC peer is without its
  // peers. For a worker that has some.
  {
    label: 'worker router (@alexify/wrpc/worker/router)',
    entry: 'src/worker/router.js',
    platform: 'browser',
    budget: 57,
  },
  { label: 'worker threads — node (@alexify/wrpc/worker)', entry: 'src/worker/index.js', platform: 'node' },
  {
    label: 'worker threads over Piscina (@alexify/wrpc/worker/piscina)',
    entry: 'src/worker/piscina/index.js',
    platform: 'node',
  },
  // 12 -> 13 alongside the main-entry raise: the sse entry bundles the same
  // client core, so the REST-bridge bytes land here too. 13 -> 14 with the
  // main entry's static-introspection raise, for the same reason; 14 -> 15
  // with its auth + metadata raise, again for the same shared core (plus
  // the sse transport's own declared-headers/meta legs); 15 -> 16 with its
  // resilience raise (same shared core, plus the sse POST settling its own
  // refused calls through failPackets).
  // 16 -> 17: bundles the main browser entry, so it inherits its SharedWorker bytes.
  // 17 -> 18 with the main entry's WebTransport raise, for the same reason (measured 17.8);
  // 18 -> 20 with its datagram + stream-mux raise (measured 19.2).
  // 20 -> 21 with the main entry's call-path raise (measured 19.9).
  // 21 -> 23 with the main entry's compression raise (measured 21.7).
  // 23 -> 24 with the main entry's attachments raise, plus the sse client's
  // explicit refusal of bytes (measured 23.4 against 22.0).
  // 24 -> 25 with the main entry's codec-list raise (measured 24.1 against 23.6).
  // 25 -> 26 with the main entry's session-encryption seam (measured 24.9 against 24.5).
  // 26 -> 27 with the main entry's 2.0 review raise, plus the SSE channel
  // secret the client carries after the id (measured 26.2 against 25.7).
  // 27 -> 28: this entry is the main one plus the SSE client (~1 KB), and
  // the main entry's own 26 -> 27 raise never reached it — it sat 11 bytes
  // under. The client core checking by deed that a session transport sealed
  // what it opened (+0.1 KB, measured 27,768 B against 27,648) is what crossed it.
  // 28 -> 29 with the main entry's revision-2 raise (measured 28,735 B
  // against 28,672).
  // 29 -> 30 for binary streams through the worker proxy: a chunk carries
  // only its stream id, so the proxy routes it by the stream's announcement
  // — an upload's chunks up from the page that announced it, a server
  // stream's down to where its announcement went — and terminates what a
  // leaving page or a lost upstream leaves hanging. Before, both directions
  // arrived empty. +0.2 KB in the shared client core (the main entry stays
  // under its 28 KB, measured 28,636 B); this one crossed: 29,753 B against
  // 29,696.
  // 30 -> 31 with the main entry's own raise for the readable's queue and the
  // stream sweep (see there): 30,828 B against 30,720.
  // 31 -> 32 with the main entry's 30 -> 31 (see there), and for the event
  // parser's own share: it scans each chunk once and keeps an unfinished
  // line as pieces — one line of 2 MiB fed in 1 KiB chunks took 6.4 s, each
  // doubling four times the time — and caps the event it is putting together
  // (`maxMessage`). Measured 32,288 B against 31,744.
  // 32 -> 33 for the error classes of alexiskills 1.2 (2026-11-27): every
  // class takes (message, options), one WrpcError for a wire status on both
  // ends (named, with `expose`, built from the wire by `toWrpcError`), a
  // TransportError for a carrier's own faults and the ALX_ERR_ names of the
  // 2.x codes — the classes live in src/errors.js, which every entry loads.
  // Measured 32,802 B against 32,768; the main entry grew by the same 119 B
  // and stays under its 31 KB.
  // 33 -> 34 for a ws transport that paces its writers (2026-12-09): write()
  // answers false above `ws.highWaterMark` and 'drain' follows at the low
  // mark, asked of the socket on one timer — a WebSocket has no event for it
  // — with the mark growing behind a late tick and the bytes an encrypted
  // connection is still sealing counted too. A 64 MiB upload held 63.5 MiB
  // in `bufferedAmount`; it holds 1 MiB. +541 B, of which the `ws` option's
  // check is 150. Measured 34,071 B against 33,792; the main entry grew by
  // the same and stands at 32,717 B of its 32,768.
  // 34 -> 35 with the main entry's 32 -> 33 for a stream's window (see
  // there: 34,707 B, 109 under), and for a worker's port that paces what it
  // posts — a megabyte, a ping, and the pong is its 'drain' — with a proxy
  // that holds that pong while its own socket is full: the upload of a page
  // behind a worker used to sit in the worker's socket whole. +221 B.
  // Measured 34,928 B against 34,816; the main entry stands at 33,565 B of
  // its 33,792.
  // 35 -> 36 for what review №6 found in that window and that worker
  // (2026-12-10): a limit said out of what is left of half the cap (roomOf),
  // a mark of a stream being read that counts bytes, a window that follows
  // a reader that keeps up, `streamHoldTimeout`, and a worker proxy that
  // keeps the time of the page whose limit holds a stream — with lines of
  // its own for it. Measured 36,093 B against 35,840.
  // 36 -> 37 for what the plan behind that review left to fix (2026-12-10):
  // chunks that wait for room in the order they came, a connection's streams
  // counted together where its socket can be paused, `maxOutboundStreams`,
  // and a page that follows a ServiceWorker that was replaced — it dialled
  // the dead worker at every reconnect, for good. Measured 37,038 B against
  // 36,864; the main entry stands at 35,666 B of its 35,840.
  // 37 -> 38 for the client's half of per-call auth (2026-12-17), what the
  // main entry's 35 -> 37 lists. Measured 38,526 B against 37,888.
  // 38 -> 39 for what the main entry's 37 -> 38 lists (2026-12-16). Measured
  // 39,395 B against 38,912.
  // 39 -> 40 for the client's half of 4.0's lifecycle (2026-12-17): its
  // `validatorCompiler` of either spelling and its switches, and an ask's
  // answer written by the `schema.returns` introspection carries — through
  // a `serializerCompiler`, checked under `validation: { output: true }`.
  // Measured 39,999 B against 39,936 (the main entry stands at 37.7 KB of
  // its 38). 40 -> 41 for the seam of a negotiated packet codec, on every
  // carrier of the base entry and on SSE's query and ready frame: 41,274 B
  // against 40,960. 41 -> 42: the client's half of typed payloads, as the
  // main entry's — 42,020 B against 41,984. 42 -> 51: the client's hooks,
  // as the main entry's — 50,990 B. 51 -> 52: the client's `authorize` and
  // its `principal`, over by 41 (the main entry stands at 49.5 KB of 50).
  // 52 -> 27 (5.0): with the main entry's, and without the ws and http
  // transports it used to bundle for the registry they were in.
  // 27 -> 28: the core a worker's proxy may stand on beside the client's own
  // code (RELAY in src/client/core.js), in every entry with a client in it —
  // 27,909 B against 27,648. The main entry took it within its 30.
  { label: 'sse — browser (@alexify/wrpc/sse)', entry: 'src/sse/client.js', platform: 'browser', budget: 28 },
  { label: 'sse — node (@alexify/wrpc/sse)', entry: 'src/sse/index.js', platform: 'node' },
  { label: 'query bindings (@alexify/wrpc/query)', entry: 'src/query/index.js', platform: 'browser', budget: 2 },
  // Browser-reachable like query (stores + bearerAuth ship to pages), and
  // deliberately OUTSIDE the main entry so only apps that opt into the
  // strategies pay for them. 2 -> 3 for the error classes the review
  // against alexiskills 1.2 gave the operational errors (ClosedError,
  // ProtocolError, the wider TransportError): they live in src/errors.js,
  // which this entry loads for its one ConfigError. Measured 2,083 B against
  // 2,048 — 35 B over a budget that had 11 B left.
  { label: 'auth strategies (@alexify/wrpc/auth)', entry: 'src/auth/index.js', platform: 'browser', budget: 3 },
  // The hooks of a client, in the main entry until 5.0: the lifecycle it
  // shares with a server, the order of events, messages read with their
  // payload left as text, and the attempts over the client core.
  // 34 -> 35: the core in it, with the seam of a worker's proxy and start()
  // (the sse entry above) — 34,825 B, over by 9.
  { label: 'hooks (@alexify/wrpc/hooks)', entry: 'src/client/hooks.js', platform: 'browser', budget: 35 },
  // The client's OpenTelemetry writer, in the main entry until 5.0: only a
  // page that measures its calls imports it.
  { label: 'telemetry (@alexify/wrpc/telemetry)', entry: 'src/telemetry/client.js', platform: 'browser', budget: 3 },
  // The per-call auth gate (src/auth/gate.js + its policy), a subpath of its
  // own: a host that is handed one — a WebRTC PeerHost in a page — imports
  // it, and the token stores of `./auth` do not carry its 4 KB. 5 -> 6 for
  // what review 7 found missing: a feed takes a call's admission again at each
  // `revalidate`, its watch goes by controller and survives a renewed token,
  // and a connection that presents made-up credentials is held off. Measured
  // 5,596 B against 5,120. 6 -> 7 for what outlives a call: a call's watch
  // (`Context#watch`) and the state it was admitted as, a credential renewed
  // before the one it replaces ran out handing its feeds over (`#finish`),
  // and `recheck` with its read that must begin after it. Measured 6,210 B
  // against 6,144. 7 -> 8 for review 9: a JWT no function had judged is
  // judged at once, a recheck owes an answer and ends 403 after three that
  // said nothing, and settles in time (6,848 B), and the gate's 1,135 lines
  // were cut in three — the states and refusals (src/auth/states.js), what
  // outlives an admission (src/auth/watches.js), the admission itself — for
  // two module wrappers and the host between them: measured 7,298 B against
  // 7,168.
  // 8 -> 9: the second right (`authorize`), asked again with the args of its
  // call, what a call that waited in a queue is asked (`afterQueue`), and a
  // connection's looks taken eight at a time — 8,264 B, over by 72.
  { label: 'auth gate (@alexify/wrpc/auth/gate)', entry: 'src/auth/gate.js', platform: 'browser', budget: 9 },
  // The pure-JS DEFLATE codec: inflate (stored, fixed, dynamic) and a
  // fixed-Huffman encoder against a preset dictionary — browser-reachable
  // by design, and deliberately OUTSIDE every other entry so only a page
  // that injects it pays for it. 5 -> 4: it takes the dictionary id from
  // the src/compression/ids.js leaf instead of the whole negotiation
  // (measured 3.8 against 4.5) — the ratchet, turned the other way.
  // deflate: 4 → 5 for the two-level decoding table (the root's width no
  // longer follows the longest code a block declares) — ~100 B of bound.
  { label: 'deflate codec (@alexify/wrpc/deflate)', entry: 'src/deflate/index.js', platform: 'browser', budget: 5 },
  // Encryption: the AEAD, X25519, HKDF and keyring primitives over
  // crypto.subtle — browser-reachable, and OUTSIDE every other entry like the
  // deflate codec: the base entry carries an injection seam, the page that
  // injects pays for the rest. Set from the measurement when the row landed
  // (3.1). 4 -> 9 for the session: the Noise handshake (NN, NK, XX, NNpsk0),
  // the sealed framing and `createEncryption` — measured 7.8. 9 -> 11 for
  // HPKE (RFC 9180 base + psk, DHKEM, the exporter) and the sealed `fetch` of
  // the http transport — measured 9.9. 11 -> 12 for the sealed event stream
  // (sse), HPKE's auth modes and the end-to-end helpers — measured 10.8.
  // 12 -> 13 for the codes of the review against alexiskills 1.2: an
  // EncryptionError (handshake, key, frame, state) where ~20 bare Errors were,
  // a handshake timeout and a closed connection that say so, and the classes
  // src/errors.js gained. Measured 12,479 B against 12,288.
  // The protoarray packet codec: the envelope's standalone module (the
  // closed kernels of protoarray's `inline` runtime, the text and binary
  // codecs of every envelope version) and the two forms over it. Outside
  // every other entry: only a page that injects the codec pays for it.
  // Measured 17.1 KB when the row landed (17,542 B), the module alone 12.2.
  // 18 -> 20 for typed payloads (contracts, compilation, the table) and the
  // backplane's envelope, a third schema of the module: 19,702 B.
  // 20 -> 21: one form a token, shared by its connections, and a payload
  // table a host can seal and hand to every connection that makes the same
  // offer (58 KiB a connection became 0.15) — 20,488 B against 20,480.
  // 21 -> 22: a packet read with its payload left as it arrived, in both
  // forms, for a host with a preParsing hook — 21,702 B against 21,504.
  // 22 -> 23 (5.0): the client's half of typed payloads, which was the main
  // entry's until then — 22,616 B against 22,528.
  {
    label: 'protoarray codec (@alexify/wrpc/protoarray)',
    entry: 'src/protoarray/index.js',
    platform: 'browser',
    budget: 23,
  },
  {
    label: 'encryption — browser (@alexify/wrpc/encryption)',
    entry: 'src/encryption/browser.js',
    platform: 'browser',
    budget: 13,
  },
  { label: 'encryption — node (@alexify/wrpc/encryption)', entry: 'src/encryption/index.js', platform: 'node' },
  // A peer is a client AND a server: the webrtc browser entry bundles the
  // client core plus the router, dispatcher, per-peer Client, rooms and
  // Broadcast (what makes a mesh broadcast/ask one fan-out: serialized,
  // utf8-encoded and compressed once, fragmented per link),
  // plus the link, framing, peer, mesh and signaler halves — measured at
  // 38.3 KB when the row landed. 40 -> 41 for the server telemetry writer:
  // a peer answers calls, so it emits the server spans and gauges a server
  // does (+1.9 KB, the whole of src/telemetry/server.js). 41 -> 42 for stable
  // identity: the signaler's instance/address bookkeeping, the peer's
  // incarnation check and the mesh's away set (+0.7 KB, measured 41.4).
  // 42 -> 45 for trust assertions: the JWS verifier over crypto.subtle
  // (base64url, the SDP fingerprint parser, key lookup and rotation) plus
  // the peer's per-link verify/stamp chains and the host's trust
  // 'assertion' (+2.6 KB, measured 44.0) — the cryptographic layer the
  // peer-to-peer trust model rests on, a deliberate spend.
  // 45 -> 46 for the shared fan-out message (`Client.sendShared`, the
  // `compress` option, `isReady`, the lazy Context uuid) — the rpc leaves
  // this entry bundles for PeerHost (+0.5 KB, measured 45.0).
  // 46 -> 47 for the message-broker telemetry seams (the CONSUMER span kind
  // a host-built client picks, withMessagingSpan, the wrpc.broker.*
  // instruments): they live in telemetry/server.js, which PeerHost bundles
  // (+0.3 KB, measured 46.2 against 45.9).
  // 47 -> 48 for the dispatcher's six refused-call log lines and the mesh
  // dial's. They had been silent while their subscription twin logged, so
  // half of what a dispatcher rejects was invisible to an operator; the
  // bytes are the entry objects on those branches (+0.5 KB, measured 47.0
  // against 46.5, which is the budget exactly and too thin to leave).
  // 48 -> 50 for per-message compression on the data channels: the
  // src/compression seam (shared with the main entry's wt client), the
  // ChannelCodec's two Sequencers and compress-before-fragmentation, the
  // DEFLATE header bit, the link's caps in the description signal and
  // WrpcPeer's option (+1.7 KB, measured 49.2 against 47.5). Off by
  // default; both peers must name the codec before a byte changes.
  // 50 -> 51 for `buildDictionary` in the browser barrel: a browser peer
  // builds the same router dictionary a Node peer does, for the pure-JS
  // dictionary codec (+0.9 KB, measured 50.3 against 49.4 — the packet
  // skeleton strings are most of it).
  // 51 -> 53 for binary attachments on both halves this entry bundles: the
  // client transport's frames and, through PeerHost, the server-side
  // encoder in server-transport.js and the dispatcher's frame routing
  // (+1.5 KB, measured 51.8 against 50.3). 53 -> 54 for the 2.0 security
  // review's fixes on the peer half: roster data written under
  // peer/room/claims, the fragment count cap and the 1 KiB message-size
  // floor, every a=fingerprint line compared, the stale-leave incarnation
  // check, the attachments walk's toJSON/cycle guards and the seal-failure
  // path of rooms (+0.6 KB, measured 53.4 against 52.8).
  // 54 → 55 (2026-09-27): the channel codec owns the 'drain' after a false
  // (bytes waiting in an asynchronous codec never cross the channel's own
  // threshold), the water marks and maxBackpressure are validated, and a
  // consumer that never drains is disconnected at the cap — ~0.5 KB of
  // backpressure correctness the wt/ws carriers already had.
  // 55 → 56 (2026-09-27): redial correctness — one link per peer under a
  // racing connect(), a responder that gives up quietly and re-arms after
  // the connect window, a knock or a new-certificate offer that rebuilds a
  // link only one side saw fail, and no unhandled rejection from a signal,
  // a join or a dial (measured 55.1).
  // 56 -> 57 for the goodbye's reason: the closed set on the wire, the
  // { reason, remote } closure RtcLink keeps and both 'close' events carry,
  // abandon() as a real method, and the wrpc.rtc.closes counter in the
  // telemetry writer (+0.3 KB, measured 56.2 against 55.9).
  // 57 -> 58: a mesh that dials a lost edge again (the roster, the backoff,
  // 'unreachable' — +0.5 KB) and a fan-out that prepares its message once
  // for every link — the UTF-8 and the deflated body shared, only the
  // fragments per link (+0.2 KB; bench/rtc-fanout.js: 37.7 -> 2.2 µs a
  // recipient compressed, 10.3 -> 1.7 plain, at 16 KB over 32 links).
  // Measured 58,498 B against 58,368.
  // 58 -> 59 (2026-10-03, review №3): the revision of each half in a
  // description's caps (`f` — two peers whose `attachments` disagreed sent
  // each other frames the other refused), an ended session refused by the
  // dispatcher's gates, `maxStreams` in the host, and the assertion
  // verifier's backoff after a failed key load and `maxAge` for a revoked
  // key. Measured 59,436 B against 59,392.
  // 59 -> 60 for `WrpcWritable.writeAll` — a buffer written in 64 KiB
  // pieces, each when the transport takes it: the loop every application
  // hand-rolled. The hardening of the receiving half (the dispatcher's
  // `maxStreamBuffer`, the readable's size checks — see the main entry)
  // had fitted, by 13 B: 60,403 against 60,416. This crossed it by 51.
  // 60 -> 61 for the same review as the main entry's 29 -> 30 — the
  // readable's cursor queue, the cost of a chunk, the stream that fails
  // instead of losing chunks — and for the server half a peer host carries:
  // a reader that is behind held to `maxStreamBuffer` on a channel nothing
  // can pause, and the per-connection sweep of streams nobody reads.
  // Measured 61,602 B against 61,440.
  // 61 -> 62 for the same review as the main entry's 30 -> 31 — the client
  // half a peer carries — and for the server half in a peer host: a call or
  // subscription slot released on every path out of the dispatcher (a
  // `meta` too deep to measure used to hold one for good), a caller's
  // `timeout` bounded, peer text escaped before it reaches a log line, the
  // lines a peer can cause said once and then at debug, and the signaling
  // lookups counted per connection. Measured 63,308 B against 62,464.
  // 62 -> 63 for the error classes of alexiskills 1.1 (2026-11-25): the
  // ConfigError and ArgumentError every refusal of an option or an argument
  // now throws, with its ALX_ERR_ code, instead of a bare TypeError — a
  // longer identifier at every such site this entry bundles, and the
  // require of src/errors.js in each file. Measured 63,706 B against 63,308,
  // and 64,472 B once src/ walks with loops and reads arrays by index (the
  // rest of alexiskills 1.1: no array iteration method, no array
  // destructuring), 40 B under the new budget.
  // 63 -> 64 for the error classes of alexiskills 1.2 (2026-11-27), as the
  // sse entry's 32 -> 33: (message, options) everywhere, the WrpcError the
  // router, the dispatcher, a peer host's Client and the streams throw for a
  // wire status in place of a hand-coded Error, TransportError, and the
  // ALX_ERR_ codes of the framing and the trust assertions — the longer
  // strings are most of it. Measured 64,813 B against 64,512.
  // 64 -> 65 for the stream's drain bookkeeping (2026-12-09): one 'drain'
  // listener per transport for every stream it holds back, as 'close' has
  // had since 2.1 — twelve uploads held back were twelve listeners and a
  // MaxListenersExceededWarning — one release over "the transport is
  // congested" and "a drain is owed", a pipe() that waits for its sink with
  // once(), and a writable that takes itself out of the registry when its
  // announcement throws. Measured 65,660 B against 65,536 (it stood at
  // 65,503, 33 B under).
  // 65 -> 66 for a window that fits what is left of the cap (2026-12-10): a
  // limit is said out of half of `maxStreamBuffer` less what the
  // connection's other streams were promised (roomOf, `promised`) — a share
  // alone was the share of the streams open when it was said, and 120
  // uploads opened one after another held 91 MiB under a cap of 64. Measured
  // 66,644 B against 66,560.
  // 66 -> 67 for three limits a peer host keeps with a server (2026-12-10):
  // chunks that wait for room in the order they came (they were let in out
  // of order, in every release from 1.0), a connection's streams counted
  // together where its socket can be paused (a stream being read was not
  // counted, backlog and all), and `maxOutboundStreams`, the cap on what a
  // handler opens. Measured 67,704 B against 67,584: the first two fitted,
  // the third is 120 B over.
  // 67 -> 68 for per-call auth (2026-12-17), which both ends of a link
  // carry: the router keeps each level of `auth` as written (the checking
  // stays out, in src/auth/gate.js — inside the router it cost 2.1 KB), the
  // dispatcher takes a packet's `auth` credential off it and asks the gate,
  // and the client reads its `credential` and puts it on every packet.
  // Measured 68,820 B against 68,608 (3.1 stood at 67,704).
  // 68 -> 69 for the rest of per-call auth on both ends (2026-12-17): a feed
  // the gate ends at once (the dispatcher's watch, the pump's race) and the
  // client's half the main entry's 35 -> 37 lists. Measured 70,349 B against
  // 69,632.
  // 69 -> 70 for what review 7 found in the feed and session paths a peer
  // host shares (2026-12-16): a feed opened again under one id keeps its
  // `end` and its watch to itself, a renewed token is not a logout, and a
  // refused feed says why at a level a peer cannot flood. Measured 70,780 B
  // against 70,656.
  // 70 -> 74 for 4.0's lifecycle (2026-12-17), which a peer host runs like
  // a server: the levels of the validator and serializer settings —
  // src/rpc/settings.js (1.2 KB: the compilers of either spelling, the
  // switches, the 3.x names refused by name) and the router's half (1.0 KB:
  // each procedure's levels kept through a merge, a host bound beneath
  // them, its hooks in front) — then the Serialization stage before onSend,
  // a feed's values and an outbound event through their serializers.
  // Measured 74,762 B against 71,680 (the entry stood at 70.0 KB before).
  // 74 -> 75: the same seam, on both halves of a peer — 76,110 B against 75,776.
  // 75 -> 78 for typed payloads on both halves: the client's, and the host's
  // agreement, the router's `codec` settings at every level (their checks
  // say what is wrong by name) and its snapshots — 79,165 B against 76,800.
  // 78 -> 79 for review 8's fixes on the host's half: a validator's promise
  // waited for, a serializer's word checked, an onSend hook handed the
  // answer without its result, a typed payload that does not fit sent as
  // JSON — 79,909 B against 79,872.
  // 79 -> 80 for the rest of that review: one table for the connections
  // that make one offer, what an offer came to said in the host's log, and
  // the client's typed payloads in a module of their own — 80,907 B
  // against 80,896.
  // 80 -> 81 for review 9 on the host's half: a session restored on a
  // connection ends what another user's admitted, a client that is gone
  // joins no room through the registry either, a room under a JWT nobody
  // judged yet waits for its first word (81,880 B, 40 B left), and the two
  // instruments that make what outlives a call visible —
  // `wrpc.server.watches` and `wrpc.server.identity.ends` in
  // src/telemetry/server.js, which a peer host bundles. Measured 82,171 B
  // against 81,920.
  // 81 -> 86 for one lifecycle on every carrier (4.0): src/lifecycle.js,
  // src/raw.js and src/event-order.js, and the phases of a refusal, a feed
  // and an event a peer host now runs — 87,668 B.
  // 86 -> 87 for a client that falls back to plain requests: REST chosen per
  // call, its credential as a Bearer, a list in a query — 86.1 KB. 87 -> 92 for its hooks, whose lifecycle
  // the peer host brought already — 92,936 B.
  // 92 -> 93 for a call that always ends: an error that cannot be written
  // answered without its details, hooks and all under the procedure's
  // timeout, a stream nobody sends closed — 94,311 B against 94,208.
  // 93 -> 94 for `observerTimeout`, `eventOrder.bytes` and the counters of
  // hooks that failed — 95,195 B, 37 short of 95,232: another zlib would be over.
  // 94 -> 95: the rights of a call past its admission (`Rights` in
  // src/rpc/dispatcher.js), a room held by the call that joined it, and the
  // client's own two — 96,276 B, over by 20.
  // 95 -> 96: a slot of a queue with one owner, the args a room keeps counted
  // (`maxHeldArgs`), and an option nobody reads refused — 97,678 B against 97,280.
  // 96 -> 91 (5.0): the client core of a peer without the hooks and the
  // telemetry of a client, which `options.client` takes as values.
  // 91 -> 92: that core again (sse above) — 93,307 B against 93,184.
  { label: 'webrtc — browser (@alexify/wrpc/webrtc)', entry: 'src/webrtc/browser.js', platform: 'browser', budget: 92 },
  { label: 'webrtc — node (@alexify/wrpc/webrtc)', entry: 'src/webrtc/index.js', platform: 'node' },
  // The client transport, in the main entry until 5.0: the client core and
  // the framing, the stream mux and the per-message compression over it.
  {
    label: 'webtransport — browser (@alexify/wrpc/wt)',
    entry: 'src/client/webtransport.js',
    platform: 'browser',
    budget: 34,
  },
  { label: 'webtransport — node (@alexify/wrpc/wt)', entry: 'src/webtransport/index.js', platform: 'node' },
];

// A browser entry has to be self-contained: no node builtins, and no packages
// either — esbuild resolves devDependencies happily, so a stray
// `require('@tanstack/query-core')` would be inlined into the bundle and only
// show up as a few extra KB. Failing at RESOLVE time names the offending
// import and its importer, which a substring search over the output cannot.
const selfContained = {
  name: 'self-contained',
  setup(build) {
    build.onResolve({ filter: /.*/ }, (args) => {
      if (args.kind === 'entry-point') return null;
      if (args.path.startsWith('.') || path.isAbsolute(args.path)) return null;
      const text = `browser bundle must not import '${args.path}' (from ${path.relative(ROOT, args.importer)})`;
      return { errors: [{ text }] };
    });
  },
};

const MAIN = 'src/index.browser.js';

// One entry, or several in one bundle, as a page that imports them has them.
const bundle = async (entries, platform, minify) => {
  const contents = `module.exports = [${entries.map((entry) => `require('./${entry}')`).join(', ')}];`;
  const result = await esbuild.build({
    ...(entries.length === 1
      ? { entryPoints: [path.join(ROOT, entries[0])] }
      : { stdin: { contents, resolveDir: ROOT, sourcefile: 'page.js' } }),
    bundle: true,
    minify,
    platform,
    conditions: platform === 'browser' ? ['browser'] : [],
    plugins: platform === 'browser' ? [selfContained] : [],
    write: false,
    logLevel: 'silent',
  });
  return Buffer.from(result.outputFiles[0].contents);
};

const kb = (bytes) => {
  return `${(bytes / 1024).toFixed(1)} KB`;
};

const gzipped = (bytes) => gzipSync(bytes, { level: 9 }).length;

const main = async () => {
  const rows = [];
  const over = [];
  const mainGzip = gzipped(await bundle([MAIN], 'browser', true));
  for (const { label, entry, platform, budget } of ENTRIES) {
    // The browser entries are bundled through the self-contained plugin, so an
    // import that does not belong fails the build here rather than inflating a
    // number nobody reads.
    const raw = await bundle([entry], platform, false);
    const min = await bundle([entry], platform, true);
    const gzip = gzipped(min);
    const isBeside = platform === 'browser' && entry !== MAIN;
    const beside = isBeside ? gzipped(await bundle([MAIN, entry], platform, true)) - mainGzip : 0;
    // A budget only makes sense where the number is a real shipping cost, so
    // only the browser-reachable entries carry one. It is a ratchet against
    // accidental bloat, not a target: raise it deliberately, in the same
    // change that earns the bytes.
    if (budget !== undefined && gzip > budget * 1024) {
      // The bytes too: a raise is written down to the byte (see the comments
      // over ENTRIES), and a rounded figure cannot say by how much it crossed.
      over.push(`${entry}: ${kb(gzip)} min+gzip (${gzip} B) is over its ${budget} KB budget (${budget * 1024} B)`);
    }
    rows.push({
      label,
      raw: kb(raw.length),
      min: kb(min.length),
      gzip: kb(gzip),
      beside: isBeside ? `+${kb(beside)}` : '—',
      budget: budget === undefined ? '—' : `${budget}.0 KB`,
    });
  }

  console.log('| Entry | raw | min | min+gzip | over main | budget |');
  console.log('| ----- | ---:| ---:| --------:| ---------:| ------:|');
  for (const row of rows) {
    console.log(`| ${row.label} | ${row.raw} | ${row.min} | ${row.gzip} | ${row.beside} | ${row.budget} |`);
  }

  // Reported after the table: seeing every number is what makes a budget
  // failure actionable.
  if (over.length > 0) throw new Error(`bundle size budget exceeded\n  ${over.join('\n  ')}`);
};

main().catch((error) => {
  // esbuild rejects with an object whose useful part is `errors[].text`; the
  // object itself prints as a wall of getters, which is how a clear "you
  // imported a package into the browser bundle" turns into noise.
  const reported = Array.isArray(error?.errors) ? error.errors : null;
  if (reported) for (const { text } of reported) console.error(text);
  else console.error(error);
  process.exitCode = 1;
});
