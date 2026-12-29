'use strict';

// The three built-in client transports, registered on WrpcClient.transport
// exactly the way the SSE subpath registers its own — the registry is the
// one seam every transport, built-in or not, goes through.

const {
  WrpcClient,
  ClientTransport,
  WRPC_V1,
  WRPC_V2,
  META_MAX,
  metaHeaders,
  refusedStatus,
  viewOf,
} = require('./core.js');
const { CODEC_PROTOCOL, CODEC_TOKEN, CODEC_HEADER, CODEC_TYPE } = require('../wire.js');
const { jsonParse, positiveInteger, normalizeWaterMarks, WRITE_HIGH_WATER_MARK, codecOfType } = require('../utils.js');
const { decodeAttachments, hasBytes, encodeAttachments } = require('../attachments.js');
const { createWsCompression } = require('./ws-compression.js');
const { openSocket } = require('./ws-handshake.js');
const { ConfigError, ClosedError } = require('../errors.js');

const { WebSocket } = globalThis;

// What a client that reads framed messages asks an HTTP server for: a 2.x
// server answers a result holding bytes as a frame only to a request that
// names it, and a 1.0 server ignores the header. CORS-safelisted, so it adds
// no preflight.
const ACCEPT_FRAMES = 'application/octet-stream, application/json';
// What the text of a REST answer is parsed under: JSON, and a codec's wire.
const JSON_TYPES = /[/+]json\s*(?:;|$)|^application\/x-protoarray/i;

// How far the ws transport's high-water mark may grow (`ws.maxHighWaterMark`)
// unless an option says otherwise, and how it looks at the socket: a
// WebSocket has no 'bufferedamountlow', so while a write is owed a 'drain'
// ONE timer asks — a millisecond after the refusal, then twice as late each
// time up to POLL_MAX, so a fast link is asked often and a slow one rarely.
// A tick that fires POLL_LATE past its time is a page whose timers are
// throttled (a hidden tab: one a second, then one a minute): the mark then
// doubles, so that such a page sends more per tick instead of a megabyte.
const MAX_HIGH_WATER_MARK = 16 * 1024 * 1024;
const POLL_MIN = 1;
const POLL_MAX = 64;
const POLL_LATE = 500;
// And how the mark comes back: halved once this many ticks in a row came on
// time and found the socket dry. One late tick — a long task, a pause of the
// collector, a laptop lid — used to raise it for the life of the connection,
// and with it what a call waits behind (the reason a writer is paced at
// all). Not at the first tick on time: on a page whose timers are throttled
// to a second, a tick armed behind a drain a message announced lands
// anywhere in that second, and every other one of them is "on time".
const POLL_CALM = 8;

// The `ws` option, checked: the two marks (normalizeWaterMarks) and the
// ceiling the high one may grow to — at least the mark itself, which is
// what switches the growth off.
const wsMarks = (options = {}) => {
  const { highWaterMark, lowWaterMark, maxHighWaterMark } = options;
  const { high, low } = normalizeWaterMarks(highWaterMark, lowWaterMark, 'WebSocket: options.ws');
  if (maxHighWaterMark === undefined) return { high, low, ceiling: Math.max(MAX_HIGH_WATER_MARK, high) };
  if (!positiveInteger(maxHighWaterMark) || maxHighWaterMark < high) {
    throw new ConfigError('WebSocket: options.ws: maxHighWaterMark must be an integer of bytes, highWaterMark or more');
  }
  return { high, low, ceiling: maxHighWaterMark };
};

// The ping a worker's port paces itself by (ClientEventTransport.write): a
// port takes whatever it is posted, like a WebSocket, and has not even a
// `bufferedAmount` to ask — so its far end is asked instead, and the pong
// is the 'drain'. `pace` tells it from a heartbeat, for a worker that holds
// the answer back while its own socket is full — and the answer says `pace`
// too, so that the pong of a heartbeat asked meanwhile is not taken for it.
// An end older than that answers it at once, like any ping, with a pong
// like any other.
const PACE_PING = { type: 'ping', pace: true };
const PACE_PING_TEXT = JSON.stringify(PACE_PING);

const isPongText = (data) => typeof data === 'string' && data.startsWith('{"type":"pong"');

// What the other end wrote, through the codec — null for anything it does
// not decode (an injected codec may throw on a message it did not make).
// A codec reads text or a view, and a WebSocket delivers an ArrayBuffer: the
// pong in a codec's binary form was not read, so its `enc` was not either,
// and the binary form was never compressed.
const decodeQuietly = (codec, data) => {
  try {
    return codec.decode(viewOf(data) ?? data);
  } catch {
    return null;
  }
};

// The worker to dial in place of `worker`: itself, unless it is a
// ServiceWorker that was replaced. Such a one is `redundant` for good and
// what is posted to it goes nowhere — a page that held on to it dialled it
// again at every heartbeat it missed, and "opened", since a port cannot fail
// to. The worker that took over is the page's controller: taken only when it
// is another one and alive, because a browser calls the old worker redundant
// before it has moved the page to the new one — until then there is nobody
// to dial, and the open says so (the reconnect cycle asks again).
const successorOf = (worker) => {
  if (!worker || worker.state !== 'redundant') return worker;
  const controller = globalThis.navigator?.serviceWorker?.controller;
  return controller && controller !== worker && controller.state !== 'redundant' ? controller : null;
};

// The answer to the first ping, or null for a message that is none.
const readPong = (codec, data) => {
  if (codec) return decodeQuietly(codec, data);
  return isPongText(data) ? jsonParse(data) : null;
};

class ClientWsTransport extends ClientTransport {
  static kind = 'ws';

  // Carries `options.encryption` (@alexify/wrpc/encryption): the handshake
  // runs inside open(), and every frame after it is sealed.
  static encrypts = true;

  // The one transport that can die without saying so.
  heartbeat = true;
  // Until the server selected `wrpc.v2`: a 1.0 server selects `wrpc.v1`.
  revision = 1;
  // The subprotocol the server selected, once open.
  protocol = '';

  #socket = null;
  #opening = null;
  // Per-message compression of what THIS side sends (ws-compression.js —
  // a stub in a browser): the offer goes out in a ping on open, and frames
  // change only once the server's pong agreed. Re-negotiated per open.
  #compression = null;
  #negotiating = false;
  // The encrypted session of this connection, from `options.encryption`:
  // `{ ready, send, receive }`. Re-made per open — a reconnect is a new
  // handshake and new keys.
  #secure = null;
  // Set once a server answered `wrpc.v1` to a handshake that carried the
  // declared bags as subprotocol tokens: a 1.0 server reads them from the
  // connect URL only, so every later open of this transport uses the query.
  #requery = false;
  // Said once: tokens rode an offer of `wrpc.v1` alone, and `wrpc.v1` came
  // back — which a 1.0 server and a 2.x one without frames both answer.
  #ambiguous = false;
  // Outbound flow control (wsMarks): write() answers false while the socket
  // holds more than `#mark` — the `ws.highWaterMark` of this open, grown on
  // a late tick up to `#ceiling` — and 'drain' follows at `#lowWater`.
  #mark = 0;
  #lowWater = 0;
  #ceiling = 0;
  // What the mark comes back to (`ws.highWaterMark`), and how many ticks in
  // a row found the socket dry on time (POLL_CALM).
  #high = 0;
  #calm = 0;
  // A write was answered false and no 'drain' followed yet: #poll is armed.
  #blocked = false;
  #poll = null;
  #delay = POLL_MIN;
  // What the sealer of an encrypted connection was handed and has not
  // written yet, in bytes and in messages: sealing is asynchronous in a
  // browser, so until it has caught up none of it is in `bufferedAmount`.
  #sealing = 0;
  #unsealed = 0;

  /** The session's facts once established (see WrpcClient#encryption), or null. */
  encryption = null;

  /** The compression codec id in effect on this side's frames, or null. */
  get compression() {
    return this.#compression === null ? null : this.#compression.id;
  }

  async open(options = {}) {
    if (this.active) return Promise.resolve();
    if (this.#opening) return this.#opening;
    // A negotiated codec is this connection's to agree on: the last one's
    // is gone with it (protocol.md#packet-codecs).
    if (this.negotiated) this.codec = null;
    // Under a static wire codec a packet is not JSON, and the negotiation
    // ping would not be either: the option is left off there. A negotiated
    // codec writes the ping, and the pong, in its own form.
    this.#compression = this.codec ? null : createWsCompression(options.compression);
    this.#negotiating = this.#compression !== null;
    const { high, low, ceiling } = wsMarks(options.ws);
    this.#idle();
    this.#mark = high;
    this.#high = high;
    this.#lowWater = low;
    this.#ceiling = ceiling;
    const opening = new Promise((resolve, reject) => {
      // The client OFFERS the protocol revisions it speaks, newest first, and
      // the server selects one (see protocol.md#versioning): a 1.0 server
      // picks `wrpc.v1`, and this connection then speaks what 1.0 spoke. A
      // client that sends no frames (`attachments: false`, a packet codec)
      // has nothing of revision 2 to offer. `protocols` overrides the offer,
      // and an empty array offers nothing — an escape hatch for a proxy that
      // mangles the header. The selected protocol lands on `this.protocol`.
      // The declared headers/meta leave with the handshake: real request
      // headers from Node, subprotocol carrier tokens from a browser, the
      // connect-URL query only by `carrier: 'query'` — see ws-handshake.js
      // and its browser half.
      const { encryption = null } = options;
      // Announced in the URL: the server may be the first to send, so it
      // has to know the mode before any frame. Not a secret — stripping it
      // gets a refusal, never plaintext.
      const url =
        encryption === null ? this.url : `${this.url}${this.url.includes('?') ? '&' : '?'}${encryption.param}=1`;
      const offer = options.protocols ?? this.#offer();
      // A copy the handshake may write to (`carried`), and where a transport
      // that already met a revision-1 server asks for the query carrier.
      const handshake = this.#requery ? { ...options, carrier: 'query' } : { ...options };
      const socket = openSocket(WebSocket, url, offer, handshake, this.log);
      // Bytes arrive as ArrayBuffers, never Blobs: an attachments frame is
      // classified synchronously on the way in, in order with the packets.
      socket.binaryType = 'arraybuffer';
      this.#socket = socket;
      const onClose = (event) => {
        // Scoped to the socket it was registered for. Both 'close' and
        // 'error' route here, and terminate() abandons a socket while it is
        // still alive — its later close must not clear the #socket of the
        // replacement a reconnect has already installed.
        if (this.#socket !== socket) return;
        this.#socket = null;
        // What arrives is the socket's Event or CloseEvent, never an Error:
        // an 'error' listener and a rejected ready() get an Error that
        // carries it as its cause.
        const error = new ClosedError('WebSocket connection closed', { cause: event });
        // A handshake still running is over with the socket: its ready()
        // rejects now, not at the handshake timeout.
        this.#secure?.cancel(error);
        this.#secure = null;
        this.encryption = null;
        if (this.#opening) {
          this.#opening = null;
          this.emit('error', error);
          return void reject(new ClosedError('Connection closed', { cause: event }));
        }
        if (!this.active) return;
        this.active = false;
        this.emit('close', event);
      };
      const established = () => {
        // First on the wire, before the core's own open handler sends
        // anything: the pong that answers it is what turns compression on.
        if (this.#compression !== null) {
          const { codec } = this;
          this.#send(codec ? codec.encode(this.#compression.ping) : this.#compression.offer);
        }
        this.active = true;
        this.emit('open');
        this.#opening = null;
        resolve();
      };
      const onOpen = () => {
        this.protocol = socket.protocol || '';
        // A codec's token: revision 2, and every packet in its form.
        const token = CODEC_TOKEN.test(this.protocol) ? this.protocol.slice(CODEC_PROTOCOL.length) : null;
        if (token !== null && this.negotiated?.speaks(token)) this.codec = this.negotiated.open(token);
        this.revision = this.protocol === WRPC_V2 || this.codec?.negotiated === true ? 2 : 1;
        // Offered `wrpc.v2`, answered `wrpc.v1`: possibly a 1.0 server, and
        // 1.0 reads the declared bags from the connect URL only — the
        // tokens this handshake carried went unread. Dialled again, once,
        // with the query 1.0 itself used; an application that chose its
        // carrier, or its offer, is left with its choice.
        if (handshake.carried && this.protocol === WRPC_V1 && (options.carrier ?? 'auto') === 'auto') {
          if (offer.includes(WRPC_V2)) {
            this.#requery = true;
            this.log?.warn({ event: 'handshake.requery' });
            // Every declared header now rides the URL, not only a credential:
            // an `x-api-key` lands in each access log on the way.
            if (options.headers) {
              this.log?.warn({ event: 'declared.exposed', keys: Object.keys(options.headers), carrier: 'query' });
            }
            // Abandoned, not closed-and-reported: its close is nobody's now.
            this.#socket = null;
            socket.close();
            this.#opening = null;
            return void this.open(options).then(resolve, reject);
          }
          // This end offered `wrpc.v1` alone (`attachments: false`, its own
          // `protocols`): the answer cannot tell a 2.x server, which read the
          // tokens, from a 1.0 one, which read none. No redial — but said.
          if (!this.#ambiguous) {
            this.#ambiguous = true;
            this.log?.warn({ event: 'handshake.ambiguous' });
          }
        }
        if (encryption === null) return void established();
        // The handshake first: nothing of this connection leaves in the
        // clear, the compression offer included. `connectTimeout` is racing
        // open(), so it covers this too; a failure closes the socket, which
        // is what rejects the pending open.
        this.#secure = encryption.secure({
          kind: 'ws',
          write: (bytes) => this.#sealed(socket, bytes),
          deliver: (data) => this.#deliver(data),
          fail: (error) => {
            this.log?.warn({ event: 'encryption.failed', err: error });
            socket.close();
          },
        });
        this.#secure.ready.then(
          (info) => {
            if (this.#socket !== socket) return;
            this.encryption = info;
            established();
          },
          () => {},
        );
      };
      socket.addEventListener('open', onOpen, { once: true });
      socket.addEventListener('close', onClose, { once: true });
      socket.addEventListener('error', onClose, { once: true });
      socket.addEventListener('message', ({ data }) => {
        if (this.#socket !== socket) return;
        if (this.#secure !== null) return void this.#secure.receive(data);
        this.#deliver(data);
      });
    });
    this.#opening = opening;
    return opening;
  }

  close() {
    if (!this.active) return;
    this.#socket.close();
  }

  // The subprotocols offered: a negotiated codec's tokens first — selected
  // only by a server whose codec reads one — then the revisions this end
  // speaks, newest first.
  #offer() {
    if (this.attachments === false) return [WRPC_V1];
    const tokens = this.negotiated ? this.negotiated.offers('ws') : [];
    const offer = [];
    for (let i = 0; i < tokens.length; i++) offer.push(`${CODEC_PROTOCOL}${tokens[i]}`);
    offer.push(WRPC_V2, WRPC_V1);
    return offer;
  }

  // A peer that stopped answering will never complete a close handshake, so
  // waiting for one would gate the reconnect on the socket's own timeout.
  // Report the close now; the socket's later 'close' is then a no-op.
  terminate() {
    // A connect still in flight (the connectTimeout race): closing a
    // CONNECTING socket aborts the handshake and fires 'close', which is
    // where onClose rejects the pending open().
    if (this.#opening) return void this.#socket?.close();
    if (!this.active) return;
    const socket = this.#socket;
    this.active = false;
    this.#socket = null;
    this.#idle();
    this.#secure?.cancel();
    this.#secure = null;
    this.encryption = null;
    this.emit('close');
    socket?.close();
  }

  // One inbound message, decrypted already when the connection is sealed.
  #deliver(data) {
    // Only until the first pong answered the offer — a plain pong is a
    // no, and either way nothing is inspected after that.
    if (this.#negotiating) {
      const { codec } = this;
      const answer = codec ? this.#compression.acceptPong(decodeQuietly(codec, data)) : this.#compression.accept(data);
      if (answer !== null) this.#negotiating = false;
    }
    // A message is a turn of the loop no timer had to grant: a held writer
    // is looked at here too, which is what a throttled page has plenty of.
    if (this.#blocked) this.#drained();
    this.emit('message', data);
  }

  // What the sealer wrote goes to the socket — and once it has caught up
  // with what it was handed (#send), its bytes are the socket's to count.
  // Not for a frame of the handshake, which nothing was counted for.
  #sealed(socket, bytes) {
    socket.send(bytes);
    if (this.#unsealed > 0 && --this.#unsealed === 0) this.#sealing = 0;
  }

  // Compress, then seal: ciphertext does not compress.
  #send(data) {
    if (this.#secure === null) return void this.#socket.send(data);
    // Counted before the sealer is handed it: where sealing is synchronous
    // (Node) the write below has happened by the time send() returns.
    this.#sealing += data.length ?? data.byteLength ?? 0;
    this.#unsealed++;
    this.#secure.send(data);
  }

  // No writer is owed anything: a connection that opens, closes or is let
  // go of starts from here.
  #idle() {
    if (this.#poll !== null) clearTimeout(this.#poll);
    this.#poll = null;
    this.#blocked = false;
    this.#calm = 0;
    this.#sealing = 0;
    this.#unsealed = 0;
  }

  // What this connection took and has not sent yet. A WebSocket that
  // reports no `bufferedAmount` holds nothing as far as anybody can tell:
  // `undefined` made every comparison below false, and every write a refusal.
  #queued() {
    return (this.#socket.bufferedAmount || 0) + this.#sealing;
  }

  // The 'drain' a refused write is owed, once the socket is back at the low
  // mark. Answers whether it was announced.
  #drained() {
    if (this.#queued() > this.#lowWater) return false;
    if (this.#poll !== null) clearTimeout(this.#poll);
    this.#poll = null;
    this.#blocked = false;
    // wRPC's own listeners: the client's re-announcement, the streams' hub.
    void this.emit('drain');
    return true;
  }

  // Asks the socket again in `#delay`, for as long as a write is owed its
  // 'drain'. Scoped to the socket it was armed for: a tick that outlived it
  // — a socket that closed leaves one, at most 64 ms long — has nobody to
  // tell: the close did, and the next open starts anew (#idle).
  #watch() {
    const socket = this.#socket;
    const delay = this.#delay;
    const due = Date.now() + delay;
    this.#poll = setTimeout(() => {
      this.#poll = null;
      if (this.#socket !== socket) return;
      const late = Date.now() - due >= POLL_LATE;
      if (!this.#drained()) {
        this.#delay = Math.min(delay * 2, POLL_MAX);
        return void this.#watch();
      }
      // The socket ran dry behind a tick that came late: what the mark let
      // through was all this page could send until its next one. And behind
      // POLL_CALM of them on time: the page is in front again.
      if (late) {
        this.#calm = 0;
        return void this.#move(Math.min(this.#mark * 2, this.#ceiling));
      }
      if (this.#mark === this.#high || ++this.#calm < POLL_CALM) return;
      this.#calm = 0;
      this.#move(Math.max(this.#high, this.#mark / 2));
    }, delay);
    // Node: not a reason to keep a process alive. A browser's timer has none.
    this.#poll.unref?.();
  }

  // The mark, moved — said at debug: a page that sends sixteen megabytes
  // before it answers false is one whose timers are held back, and nothing
  // else tells which connection that is.
  #move(mark) {
    if (mark === this.#mark) return;
    this.#mark = mark;
    this.log?.debug({ event: 'ws.mark', mark, ceiling: this.#ceiling });
  }

  // Reports whether the socket is under its high-water mark: false means
  // wait for 'drain'. A WebSocket takes whatever it is sent — a whole upload,
  // which used to sit in `bufferedAmount` in one piece (63.5 of 64 MiB) —
  // so the pacing is this transport's: the answer every writer above it
  // already waited on (WrpcWritable, writeAll, the Blob uploader).
  write(data) {
    if (!this.active) throw new ClosedError('Not connected');
    const frame = this.#compression === null ? null : this.#compression.encode(data);
    this.#send(frame ?? data);
    if (this.#queued() <= this.#mark) return true;
    if (!this.#blocked) {
      this.#blocked = true;
      this.#delay = POLL_MIN;
      this.#watch();
    }
    return false;
  }
}

// A body is wRPC's when it holds packets: a gateway's JSON error parses,
// and is as much the gateway's own as its HTML page.
const holdsPackets = (parsed) => {
  const first = Array.isArray(parsed) ? parsed[0] : parsed;
  return first !== null && typeof first === 'object' && typeof first.type === 'string';
};

// wRPC's own answers that name no call: what a server makes of a body it
// could not read — every one an error under no id. A server that read a
// call answers under that call's id.
const namesNoCall = (parsed) => {
  if (parsed === null || typeof parsed !== 'object') return false;
  const packets = Array.isArray(parsed) ? parsed : [parsed];
  if (packets.length === 0) return false;
  for (let i = 0; i < packets.length; i++) {
    const packet = packets[i];
    if (packet === null || typeof packet !== 'object') return false;
    if (packet.type !== 'callback' || packet.id || !packet.error) return false;
  }
  return true;
};

class ClientHttpTransport extends ClientTransport {
  static kind = 'http';

  // Carries `options.encryption`: no session here, so every request is
  // sealed to the pinned server key on its own (HPKE) — by wrapping fetch.
  // Per request, not per session: checked up front against the option's
  // `fetch` (see WrpcClient's #checkEncryption).
  static encrypts = 'request';

  // One request, one response: nothing to cancel or subscribe on.
  persistent = false;
  // No handshake to negotiate on: a server says the revision it speaks in
  // the `wrpc-version` of every response, so this side sends a frame only
  // after an answer said 2 — and a 1.0 server, which says 1, never gets one
  // unless it shares an address with 2.x ones; see write().
  revision = 1;
  // Can carry procedure-mapped REST requests (client/core #restCall): a
  // call whose procedure declares `http` goes out as the same REST request
  // an external consumer would send, not as a packet POST.
  rest = true;
  // Consumes write()'s meta argument as request headers — the flag the
  // batch flush checks before building its per-frame aggregate.
  metaHeaders = true;
  // Connection-phase headers and metadata, resolved per open — here they
  // ride as REAL request headers on every packet POST and REST leg.
  headers = null;
  meta = null;
  metaBag = null;
  prefixed = false;
  // Injectable fetch, defaulted here (not just in open()) so a caller that
  // uses this transport directly — request() without an open() — still
  // gets the runtime's own fetch. Re-resolved on open() like headers/meta:
  // lets a caller hand in undici's fetch bound to a tuned Agent/Pool
  // (keep-alive, proxy, an undici-cache-interceptor store) without wrpc
  // ever depending on undici.
  fetch = globalThis.fetch;
  // What close() aborts: the packet POSTs still in flight, which used to
  // outlive it — a closed client's request still running to its timeout.
  #closing = null;

  async open(options = {}) {
    this.headers = options.headers ?? null;
    // Stored and always CALLED unbound (never as this.fetch(...)): native
    // fetch throws "Illegal invocation" in browsers when invoked with a
    // receiver other than the global object, which a plain method call
    // would hand it. An injected fetch is called the same free-function way.
    this.fetch = options.fetch ?? globalThis.fetch;
    const { encryption = null } = options;
    if (encryption !== null) {
      if (typeof encryption.fetch !== 'function') {
        throw new ConfigError(
          'options.encryption has no serverKey to seal a request to — the http transport needs one',
        );
      }
      this.fetch = encryption.fetch(this.fetch, this.url);
    }
    // Built once per open, as a header BLOCK rather than a single encoded
    // value: which spelling it is (one canonical JSON header, or one header
    // per key) is the client's metaFormat choice, and every leg below just
    // spreads whatever came out.
    this.prefixed = options.metaPrefixed === true;
    // Both the raw bag and the prebuilt block: a call that brings its own
    // meta has to merge with the BAG, not with the block. In json mode the
    // two halves are the same header name, so layering blocks would replace
    // the connection's meta rather than extend it.
    this.metaBag = options.meta ?? null;
    this.meta = this.metaBag ? metaHeaders(this.metaBag, this.prefixed) : null;
    if (this.active) return;
    this.active = true;
    this.#closing = new AbortController();
    this.emit('open');
  }

  close() {
    if (!this.active) return;
    this.active = false;
    this.#closing?.abort();
    this.#closing = null;
    this.emit('close');
  }

  // The REST leg: one mapped call, one plain-bodied response. The caller
  // (client/core #restCall) interprets status and body; aborting `signal`
  // aborts the fetch. `rest` is the codec.rest section when configured —
  // it owns this leg's Content-Type and switches the read path to bytes.
  // The PACKET codec's contentType belongs to write() below, never here:
  // a JSON REST body must say JSON.
  async request(method, url, body, signal, options = {}) {
    const { rest = null, meta = null, trace = null, accept = null, credential = null } = options;
    // Declared first, wire headers after: the protocol's own always win.
    // A call's own meta merges over the connection's bag — per-call wins a
    // key collision — and only then becomes headers. `trace` is the REST
    // leg's traceparent/tracestate pair, injected by the telemetry writer.
    const block = meta ? this.#requestMeta(meta) : this.meta;
    const headers = {
      ...this.headers,
      ...block,
      ...trace,
      'Content-Type': rest?.contentType ?? 'application/json',
    };
    if (accept !== null) headers.Accept = accept;
    // The credential a packet carries beside its call: a request has a
    // header for it. One the application declared itself is left alone.
    if (credential !== null && this.headers?.authorization === undefined) {
      headers.Authorization = `Bearer ${credential}`;
    }
    const init = body === undefined ? { method, headers, signal } : { method, headers, body, signal };
    const doFetch = this.fetch;
    const res = await doFetch(url, init);
    const type = res.headers?.get?.('content-type') ?? null;
    if (rest) return { status: res.status, body: new Uint8Array(await res.arrayBuffer()), type };
    // An answer that is no JSON is the endpoint's result as it is: text, or
    // the bytes of a file.
    const isOwn = res.ok === true && type !== null && !JSON_TYPES.test(type);
    if (isOwn && !/^text\//i.test(type)) {
      return { status: res.status, own: new Uint8Array(await res.arrayBuffer()), type };
    }
    const text = await res.text();
    return isOwn ? { status: res.status, own: text, type } : { status: res.status, text, type };
  }

  // One request's meta block: the connection bag with this request's own
  // layered over it. Capped here rather than left to the server, whose
  // limit drops the WHOLE bag — a silent loss on the side that cannot fix
  // it. Refusing here keeps the connection's own label intact and says so.
  #requestMeta(meta) {
    const merged = { ...this.metaBag, ...meta };
    const block = metaHeaders(merged, this.prefixed);
    let bytes = 0;
    // String() defensively: a non-string slipping through would make bytes
    // NaN, and `NaN <= META_MAX` refuses the whole block with no real cause.
    for (const key in block) bytes += key.length + String(block[key]).length;
    if (bytes <= META_MAX) return block;
    this.log.warn({ event: 'meta.oversize', bytes });
    return this.meta;
  }

  // Malformed answers null either way — the codec's parse is the probe's.
  #decode(text, codec = this.codec) {
    if (!codec) return jsonParse(text);
    try {
      return codec.decode(text);
    } catch {
      return null;
    }
  }

  // What a response says of the negotiated codec (protocol.md#packet-codecs):
  // the tokens its server speaks, in its order — this side takes the first
  // it speaks too, on the next request. No header, no codec: an older
  // server, or one without one.
  #adopt(header) {
    const { negotiated } = this;
    if (!negotiated || this.attachments === false) return;
    const offered = typeof header === 'string' ? header.split(',') : [];
    if (this.codec !== null && this.codec.negotiated === true) {
      for (let i = 0; i < offered.length; i++) if (offered[i].trim() === this.codec.token) return;
    }
    let chosen = null;
    for (let i = 0; i < offered.length && chosen === null; i++) {
      const token = offered[i].trim();
      if (negotiated.speaks(token)) chosen = negotiated.open(token);
    }
    this.codec = chosen;
  }

  // The packets a codec wrote, written again as this side writes them now:
  // for a request the server did not read with that codec.
  #rewritten(codec, data) {
    const packets = codec.decode(data);
    const frames = this.attachments !== false && this.revision === 2;
    if (this.codec) return this.codec.encode(packets, null, frames);
    return frames && hasBytes(packets) ? encodeAttachments(packets) : JSON.stringify(packets);
  }

  // `resent`: these packets were already sent once, with a codec the server
  // did not read them with — and are not sent a third time.
  write(data, meta, resent = false) {
    // A batch's aggregated per-call meta (see client core flush) merges over
    // the connection bag for THIS request only. It is a summary: one POST
    // has one header block, so a key carried by several calls shows the last
    // value. Nothing is lost — each call's exact meta rides its own packet.
    const block = meta ? this.#requestMeta(meta) : this.meta;
    // An attachments frame is bytes and says so; a text body is the packet
    // codec's type, JSON by default.
    // A negotiated codec's body names its token, whatever its form.
    const codec = this.codec?.negotiated === true ? this.codec : null;
    let contentType =
      typeof data === 'string' ? (this.codec?.contentType ?? 'application/json') : 'application/octet-stream';
    if (codec !== null) contentType = `${CODEC_TYPE}; codec=${codec.token}`;
    const headers = { ...this.headers, ...block, 'Content-Type': contentType };
    // A client that reads frames says so; one that opted out, or speaks a
    // static packet codec, is answered in text as before.
    if (this.attachments !== false && (!this.codec || codec !== null)) headers.Accept = ACCEPT_FRAMES;
    const closing = this.#closing;
    const options = { method: 'POST', headers, body: data, signal: closing?.signal };
    const doFetch = this.fetch;
    const send = async () => {
      try {
        const res = await doFetch(this.url, options);
        // The server reads framed messages: from here on, bytes this side
        // sends travel as bytes.
        const modern = res.headers.get('wrpc-version') === '2';
        if (modern) this.revision = 2;
        const offered = res.headers.get(CODEC_HEADER);
        const type = res.headers.get('content-type') ?? '';
        const answeredBy = codecOfType(type);
        // An answer in the request's own codec: the server read it with it,
        // whatever became of the headers on the way back.
        const read = codec !== null && answeredBy === codec.token;
        // A frame answer (a result holding bytes) is read as bytes and
        // handed on as one; the core classifies it — and so is an answer of
        // the codec's binary form.
        if (
          res.ok &&
          (type === 'application/octet-stream' || (answeredBy !== null && answeredBy.startsWith('pa.b.')))
        ) {
          if (offered !== null) this.#adopt(offered);
          return void this.emit('message', new Uint8Array(await res.arrayBuffer()));
        }
        const text = await res.text();
        // Written with a codec this server did not read it with — an instance
        // without the codec, or of another envelope version — it read no
        // call out of it, and SAYS so: a 415, or answers of its own that name
        // no call (what 1.0 to 3.x make of such a body). Only then do the
        // same packets go again, once, as this side writes now. Anything
        // else proves nothing: a gateway's 504 comes after the server behind
        // it may have run the call, and sending it again ran it twice.
        const unread = codec !== null && !read && (res.status === 415 || namesNoCall(jsonParse(text)));
        // Refused a second time: these calls fail now, with that status,
        // rather than wait out their timeout on answers that name none of
        // them (before the codec changes: `data` is read back by its own).
        if (unread && resent) return void this.failPackets(data, res.status);
        // A proxy's own answer says nothing of what the server behind it
        // speaks: the codec changes on a server's word only.
        if (offered !== null || unread) this.#adopt(offered);
        if (unread) return void this.write(this.#rewritten(codec, data), meta, true);
        // A frame reached a server that does not say 2 — a 1.0 instance
        // behind the same address as 2.x ones, a rollback — and wrpc
        // answered it (a proxy's page has no packet in it, and says nothing
        // about the server behind). That server refused the frame before
        // reading a call out of it: this side speaks revision 1 again, and
        // the same packets go once more as the JSON 1.0 reads.
        if (!modern && typeof data !== 'string' && this.#decode(text) !== null) {
          this.revision = 1;
          return void this.write(JSON.stringify(decodeAttachments(data)), meta);
        }
        // Error statuses normally still carry wrpc callback packets (the
        // server answers errors as JSON with the same code). Only when the
        // body is NOT wrpc's — a proxy's HTML 502, its JSON error, an empty
        // body — are answers synthesized, so the exact calls this request
        // carried settle now instead of waiting out callTimeout.
        if (res.ok || holdsPackets(this.#decode(text))) return void this.emit('message', text);
        // The synthesized per-id answers live on the base class now — the
        // SSE transport's outbound half fails the same way (see failPackets).
        this.failPackets(data, res.status);
      } catch (error) {
        // Aborted by close(): the client settled these calls already.
        if (closing?.signal.aborted) return;
        // An 'error' nobody listens for throws; this one is told, not fatal.
        if (this.listenerCount('error') > 0) this.emit('error', error);
        // A sealed request the server refused in plaintext names its status
        // only for the closed set the sealing layer vouches for (400, 409,
        // 426 — a retired key, a clock, a required mode); the outer status
        // of anything else is unauthenticated and stays a 503.
        this.failPackets(data, refusedStatus(error));
      }
    };
    send();
  }
}

class ClientEventTransport extends ClientTransport {
  static kind = 'event';

  static instance = null;

  // A port has no handshake, so the revision rides the first ping and its
  // pong (protocol.md#versioning): until the other end — the worker proxy,
  // or a server the port is attached to — said it reads framed messages,
  // this side sends none. A 1.0 worker answers a plain pong.
  revision = 1;
  // And until that pong said `pace`: what is behind a port may be a worker
  // of an older release, which routes a stream's limit to no page at all
  // (2.0.1 hands one that crossed the stream's end to every page, each of
  // which had never heard of the stream).
  pacing = false;
  // A port says nothing when its far end is gone — a worker that was
  // terminated or crashed, a ServiceWorker its browser stopped: a call
  // waited out its timeout, and a writer held by write() waited for a pong
  // that never came, for good. The client's heartbeat is the one thing that
  // notices; a worker answers its ping itself (WrpcClientProxy), at once.
  heartbeat = true;

  #port = null;
  // What `worker` was given as, kept as given — a function is asked again
  // on every open — and what this open dialled: the worker, or the port of
  // a SharedWorker.
  #source = null;
  #worker = null;
  // The ServiceWorker this open dialled, listened to for its end
  // (#watch), and the listener.
  #watched = null;
  #onState = null;
  // Counts the opens that asked a function and every close: the answer of
  // one that was given up meanwhile is nobody's (open).
  #attempt = 0;
  // Set by a pong that names a revision at all: a 2.x end, which also
  // understands the goodbye a 1.0 proxy would throw on.
  #modern = false;
  // The pacing of write(): what was posted since the far end last answered,
  // whether it was asked again, and whether it answers at all — nothing is
  // paced before the first pong, by an end that may answer none (a server
  // under a codec of bytes reads a ping as a chunk).
  #posted = 0;
  #asked = false;
  #answers = false;

  // @deprecated Kept as the class-level singleton it always was, for code
  // that still calls it — but connect() no longer does: each connect({
  // worker }) builds its own transport, so the one returned here belongs to
  // no client. Use `new WrpcClient.transport.event(url)`.
  static getInstance(url) {
    if (ClientEventTransport.instance) {
      return ClientEventTransport.instance;
    }
    const transport = new ClientEventTransport(url);
    ClientEventTransport.instance = transport;
    return transport;
  }

  async open(options = {}) {
    if (this.active) return;
    const source = options.worker ?? this.#source;
    if (!source) throw new ConfigError('Worker not provided');
    this.#source = source;
    // A function is asked for the worker on EVERY open, like the channel of
    // a WebRTC transport: the worker of the last open may be gone — a
    // ServiceWorker is replaced under a page that stays. The answer of an
    // open that was given up meanwhile (the connect deadline terminates the
    // transport) opens nothing: it used to post a connect on top of the
    // attempt that followed. A worker handed over as it is takes no turn of
    // the loop to dial.
    let worker = source;
    if (typeof source === 'function') {
      const attempt = ++this.#attempt;
      worker = await source();
      if (attempt !== this.#attempt) throw new ClosedError('Connection terminated');
    }
    worker = successorOf(worker);
    // Nobody to dial yet: not a mistake in a program, and asked again.
    if (!worker) throw new ClosedError('Worker not available');
    // A SharedWorker is reached through its `port`; a ServiceWorker, a
    // dedicated Worker or a raw MessagePort posts directly. Resolved for
    // this open: online() and offline() address what it dialled.
    this.#worker = worker.port ?? worker;
    this.#watch(worker);
    const { port1, port2 } = new MessageChannel();
    this.#port = port1;
    this.revision = 1;
    this.pacing = false;
    this.#modern = false;
    this.#posted = 0;
    this.#asked = false;
    this.#answers = false;
    // A negotiated codec is this port's to agree on: the last one's is gone.
    if (this.negotiated) this.codec = null;
    // What this side reads: 2, or 1 under `attachments: false` / a codec.
    const { codec } = this;
    const mine = this.attachments !== false && !codec ? 2 : 1;
    let negotiating = true;
    port1.addEventListener('message', ({ data }) => {
      if (data === undefined) return;
      // Only until the first pong: it answers the ping below, and is the
      // transport's — the core never asked for it. Under a packet codec it
      // is the codec's, like everything the other end writes.
      if (negotiating) {
        const pong = readPong(codec, data);
        if (pong?.type === 'pong') {
          negotiating = false;
          this.#modern = pong.v !== undefined;
          this.revision = pong.v === 2 && mine === 2 ? 2 : 1;
          this.pacing = pong.pace === true;
          // The codec the far end picked from this ping's offer: every packet
          // after this pong, both ways (protocol.md#packet-codecs).
          if (this.negotiated && typeof pong.codec === 'string' && this.negotiated.speaks(pong.codec)) {
            this.codec = this.negotiated.open(pong.codec);
          }
          this.#answers = true;
          return;
        }
      }
      // The answer to this transport's own ping (write): what was posted
      // before it has been taken, and its writers may go on. It says `pace`
      // where the far end carries limits (`pacing`) — any other pong then
      // is the client's, the answer to its heartbeat. An end that never
      // said `pace` answers every ping at once and alike: any pong does.
      // Written in the codec of the port as it is NOW: one agreed on by the
      // first pong was not there when the port opened, and a writer waited
      // for good for a pong looked for in JSON.
      if (this.#asked) {
        const pong = readPong(this.codec, data);
        if (pong?.type === 'pong' && (pong.pace === true || !this.pacing)) {
          this.#asked = false;
          this.#posted = 0;
          return void this.emit('drain');
        }
      }
      this.emit('message', data);
    });
    port1.start();
    // Declared headers travel in the connect message for the port's
    // consumer. The built-in proxy (client/proxy.js) ignores them — its own
    // WrpcClient carries its own options — but a custom consumer that
    // attaches ports to an RpcServer can hand them to attachPort.
    const connect = { type: 'wrpc:connect' };
    if (options.headers) connect.headers = options.headers;
    if (options.meta) connect.meta = options.meta;
    this.#worker.postMessage(connect, [port2]);
    // First on the port, before anything the core sends: by the time a
    // `load()` is answered the revision is known. Not waited for — a call
    // sent before the pong leaves as revision 1, which every end reads. A
    // server under a packet codec decodes every message with it: a JSON
    // ping was a malformed packet there, answered with an id-less 500.
    const ping = { type: 'ping', v: mine };
    // A negotiated codec's tokens ride the same ping; the pong names the one
    // the far end picked, and every packet after it is in that codec.
    if (this.negotiated && mine === 2) {
      const tokens = this.negotiated.offers('port');
      if (tokens.length > 0) ping.codec = tokens;
    }
    port1.postMessage(codec ? codec.encode(ping) : JSON.stringify(ping));
    this.active = true;
    this.emit('open');
  }

  // A ServiceWorker says when it is over: `redundant`, once another took
  // its place or it was unregistered. Waiting for a heartbeat to miss it was
  // forty seconds of calls into a port nobody reads — so the port is closed
  // at once, and the open that follows dials the worker that took over
  // (successorOf). Only a ServiceWorker has a `state`: a dedicated Worker, a
  // SharedWorker and a MessagePort are left alone.
  #watch(worker) {
    this.#unwatch();
    if (worker.state === undefined || typeof worker.addEventListener !== 'function') return;
    const onState = () => {
      if (worker.state === 'redundant') this.terminate();
    };
    worker.addEventListener('statechange', onState);
    this.#watched = worker;
    this.#onState = onState;
  }

  #unwatch() {
    if (this.#watched === null) return;
    this.#watched.removeEventListener?.('statechange', this.#onState);
    this.#watched = null;
    this.#onState = null;
  }

  close() {
    // Whatever open is asking a function for its worker is given up.
    this.#attempt++;
    // A second close (terminate() after close(), or #openOrClose cleaning up
    // an open() that threw before a port existed) has nothing to close —
    // and must not replace the original error with a TypeError.
    if (!this.active) return;
    this.active = false;
    this.#unwatch();
    // A goodbye first: the worker releases what this page was waiting for
    // on it, where a MessagePort's own close event may never fire. Only to
    // an end that named a revision: a 1.0 proxy reads every message as a
    // packet and throws on this one.
    try {
      if (this.#modern) this.#port.postMessage({ type: 'wrpc:close' });
    } catch {
      // Already closed.
    }
    this.#port.close();
    this.#port = null;
    this.#asked = false;
    this.emit('close');
  }

  online() {
    this.#tell('wrpc:online');
  }

  offline() {
    this.#tell('wrpc:offline');
  }

  // To the worker the last open dialled. One that is gone may throw — and
  // WrpcClient.online() tells every connection in one loop, the ones behind
  // this one included: the open that follows finds another worker.
  #tell(type) {
    try {
      this.#worker?.postMessage({ type });
    } catch {
      // Nobody to tell.
    }
  }

  // Reports whether the far end has taken what was posted: false once more
  // than a megabyte went since it last answered — wait for 'drain', which is
  // its pong. No timer in it, so a hidden tab is paced like one in front;
  // and it is what stops a writer that never yields (writeAll() over one
  // buffer), which a message telling it to wait could not reach.
  write(data) {
    if (!this.#port) throw new ClosedError('Not connected');
    this.#port.postMessage(data);
    if (!this.#answers) return true;
    this.#posted += data.length ?? data.byteLength ?? 0;
    if (this.#posted <= WRITE_HIGH_WATER_MARK) return true;
    if (!this.#asked) {
      this.#asked = true;
      this.#port.postMessage(this.codec ? this.codec.encode(PACE_PING) : PACE_PING_TEXT);
    }
    return false;
  }
}

// Assigned INTO the class's null-proto registry, never replacing it: the
// sse subpath registers the same way, and require order stops mattering.
Object.assign(WrpcClient.transport, {
  ws: ClientWsTransport,
  http: ClientHttpTransport,
  event: ClientEventTransport,
});

module.exports = { ClientWsTransport, ClientHttpTransport, ClientEventTransport };
