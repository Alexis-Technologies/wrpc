'use strict';

// The per-connection halves of the engine-agnostic core: `Context` (one
// invocation's view) and `Client` (one peer). Split out of rpc/core.js —
// they reach the RpcServer only through the options bag #addClient builds,
// so the dependency is one-way: core requires this file, never the reverse.

const { Emitter, remember } = require('../utils.js');
const { readMessage, payloadOf } = require('../raw.js');
const { OBSERVER_TIMEOUT, Extra } = require('../lifecycle.js');
const { STATUS_CODES } = require('../status.js');
const { generateUUID } = require('../runtime/node.js');
const {
  WrpcWritable,
  sweepStreams,
  sweepWritables,
  STREAM_IDLE_TIMEOUT: DEFAULT_STREAM_IDLE_TIMEOUT,
  STREAM_HOLD_TIMEOUT: DEFAULT_STREAM_HOLD_TIMEOUT,
  MAX_STREAMS: DEFAULT_MAX_STREAMS,
  MAX_STREAM_BUFFER: DEFAULT_MAX_STREAM_BUFFER,
} = require('../streams.js');
const { RoomRegistry, checkRoom } = require('./rooms.js');
const { DEFAULT_META_MAX } = require('./meta.js');
const { createLoggerWriter, emitterWarning } = require('../logging.js');
const { clip, levelFor, withoutDetails } = require('./errors.js');
// The disabled shape only: a Client without an injected writer (a peer
// host, a standalone Client) must not pull the whole server facade into a
// browser bundle for it.
const { DISABLED: DISABLED_TELEMETRY } = require('../telemetry/shared.js');
const { packetText } = require('./server-transport.js');
const { types, dataPayload } = require('./payloads.js');
const { Memberships, tooManyWatches, tooMuchHeld, weightOf } = require('./memberships.js');
const { TYPED_IN, ROOMS_LEFT } = require('../wire.js');
const { ConfigError, ArgumentError, WrpcError, ClosedError } = require('../errors.js');

// One peer holding thousands of open generators is a denial of service the
// application never opted into; the cap is generous but present.
const DEFAULT_MAX_SUBSCRIPTIONS = 256;
// Same reasoning for in-flight calls: each holds a controller, a context and
// possibly a queue slot until it settles.
const DEFAULT_MAX_CALLS = 1000;
// What the rights of the watches and rooms of one connection are asked again
// with: a room named by a short string takes some fifty bytes of it.
const DEFAULT_MAX_HELD_ARGS = 1024 * 1024;
// The binary streams a peer announces, and what they hold before a handler
// reads them, are capped by defaults a client shares (MAX_STREAMS and
// MAX_STREAM_BUFFER in streams.js, where the reasons are).
// The longest delay a timer takes: past it Node fires after a millisecond.
const MAX_TIMER = 2 ** 31 - 1;
// How many streams this end stopped sending for a silent receiver it
// remembers the ids of (see Client.cancelStream).
const MAX_STOPPED = 64;
// How long client.ask() waits for the peer's answer. Mirrors the client's
// default call timeout: an ask is a call travelling the other way.
const DEFAULT_ASK_TIMEOUT = 7_000;

const noop = () => {};

// The empty halves of a ClientMeta. Null-prototyped: header names and
// declared metadata keys are peer-controlled, and a plain literal would
// answer meta.headers['toString'] with a real function.
const FROZEN_EMPTY = Object.freeze({ __proto__: null });
// The names in `headers` a ws handshake DECLARED (a carrier token, the
// query) rather than carried — what readDeclared answers; `[]` on every
// other transport, so a handler reads `meta.declared.includes(name)` bare.
const NO_NAMES = Object.freeze([]);

// The keys of buildMeta's answer, in its order: `declared` was missing here,
// and `meta.declared.includes(name)` threw on a client built without meta.
const EMPTY_META = Object.freeze({
  data: FROZEN_EMPTY,
  headers: FROZEN_EMPTY,
  declared: NO_NAMES,
  url: '',
  remoteAddress: '',
  protocol: '',
});

// The frozen snapshot of what the peer presented when the connection was
// made. `headers` is copied, not adopted: the source object belongs to the
// host request and other code may still be reading (or mutating) it. The
// copy is a plain spread whose prototype is dropped AFTER: a `__proto__:
// null` literal is born in V8's dictionary mode, and with one built per HTTP
// request and alive until its answer, leaving that mode took handleHttpCall
// from 256k to 305k requests/s (bench/http-call.js). Null-prototyped and
// frozen either way.

// A message a negotiated codec wrote; null for one it did not. A payload
// that alone is broken is left raw, and refused under its packet's id.
const decodeWith = (codec, data, raw = false) => {
  try {
    return codec.decode(data, raw);
  } catch {
    if (raw) return null;
  }
  try {
    return codec.decode(data, true);
  } catch {
    return null;
  }
};

const buildMeta = ({ headers, url, remoteAddress, protocol, data, declared } = {}) =>
  Object.freeze({
    data: data ?? FROZEN_EMPTY,
    headers: headers ? Object.freeze(Object.setPrototypeOf({ ...headers }, null)) : FROZEN_EMPTY,
    declared: declared ?? NO_NAMES,
    url: url ?? '',
    remoteAddress: remoteAddress ?? '',
    protocol: protocol ?? '',
  });

class Context {
  #log = null;
  #uuid = null;
  // What `request` is made of, and what it was made: only where the host
  // has requests of its own (`carries`).
  #carried = null;
  #request = null;
  // What outlives the invocation and keeps this context for it — how many
  // watches and rooms, and the bytes of args they are asked again with — made
  // with the first; and whether the invocation is over.
  #held = null;
  #isOver = false;

  constructor(client, signal = null, target = null) {
    this.client = client;
    this.state = {};
    // Aborted when the caller cancels, unsubscribes, or disconnects. A
    // handler that awaits anything long-lived should pass it along; one
    // that ignores it simply runs to completion and has its result dropped.
    this.signal = signal;
    // Call identity, so cross-cutting hooks need not re-derive it from the
    // packet: the wire target ('unit.ver/name'; an inbound event's name
    // verbatim) and the resolved Procedure handling it.
    this.method = target?.method ?? null;
    this.procedure = target?.procedure ?? null;
    // The caller's per-invocation metadata (the packet's optional `meta`
    // field, sanitized) — a frozen empty object rather than null, so a
    // cross-cutting hook reads context.callMeta.idem without `?.`.
    this.callMeta = target?.callMeta ?? FROZEN_EMPTY;
    // Who this invocation runs as, once the per-call gate admitted it (the
    // host's `auth`); null where no gate runs — read `session` there.
    this.principal = null;
    // Last, so the fields every call reads keep their slots
    // (bench/auth-gate.js). The gate's record of who it admitted the
    // invocation as, and what its rights are asked with — the gate's to
    // write and read (`watch`).
    this.admission = null;
    this.grant = null;
  }

  /** Which side of the call this is: a server's invocation is always the one that answers. */
  get role() {
    return 'handler';
  }

  /**
   * What tells the code of this invocation, past its end, that the identity
   * it was admitted as is over (`{ signal, release }`): see
   * `Client#watchIdentity`.
   */
  watch(onAdmitted = null) {
    return this.client.watchIdentity(this, onAdmitted);
  }

  /**
   * Joins `room` for as long as the identity this invocation was admitted
   * as lasts on the connection (`Client#joinAs`); `client.join` is for good.
   */
  join(room) {
    return this.client.joinAs(this, room);
  }

  /**
   * The request of the host framework this invocation came with — the
   * FastifyRequest inside fastify, of the handshake for a call on a
   * connection — and null where there is none. A call among others on one
   * request has an object of its own over it: what is written there is this
   * call's.
   */
  get request() {
    if (this.#request === null && this.#carried !== null) {
      const { hostRequest, shared, credential } = this.#carried;
      const view = this.client.server?.viewRequest;
      if (typeof view !== 'function') this.#request = hostRequest;
      else {
        const mapped = Boolean(this.procedure?.http);
        this.#request = view(hostRequest, { shared, credential, args: () => this.#carried.call.known, mapped });
      }
    }
    return this.#request;
  }

  /** The dispatcher's: the invocation is over, the hooks that observe its end included. */
  settle() {
    this.#isOver = true;
    if (this.#held !== null) this.#lighten();
  }

  /**
   * The client's: something that may outlive the invocation keeps this
   * context — a watch, a room. Answers the bytes it is kept with, once for all
   * of them; past `room` it is not kept, and the answer is -1.
   */
  hold(room) {
    let weight = 0;
    if (this.#held === null) {
      // No right to ask again, no args to keep; and no limit, no counting.
      if (this.grant !== null && room !== Infinity) weight = weightOf(Extra.known(this.grant.extra), room);
      if (weight > room) return -1;
      this.#held = { count: 0, weight };
      if (this.#isOver) this.#lighten();
    }
    this.#held.count++;
    return weight;
  }

  /** One of them let go: answers the bytes that are free again, with the last. */
  letGo() {
    if (--this.#held.count > 0) return 0;
    const { weight } = this.#held;
    this.#held = null;
    return weight;
  }

  // What is kept of an invocation that is over: the args its rights are asked
  // with again, and neither the payload they came in nor the result — a room
  // would hold them for as long as it lasts, 256 of them a connection.
  #lighten() {
    const { grant } = this;
    if (grant !== null) grant.extra = Extra.kept(grant.extra);
    if (this.#carried === null) return;
    const known = grant === null ? undefined : Extra.known(grant.extra);
    this.#carried = { ...this.#carried, call: { known } };
  }

  /** The dispatcher's: the host's request of this invocation, and what is the invocation's own of it. */
  carries(hostRequest, shared, credential, call) {
    this.#carried = { hostRequest, shared, credential, call };
  }

  get session() {
    return this.client.session;
  }

  /**
   * The HTTP response seam on a REST call — `{ method, url, headers,
   * setHeader(name, value), status(code) }` — and null on every other
   * transport (ws, wt, sse, port) and on packet-mode HTTP, where one
   * response answers a whole batch.
   */
  get http() {
    return this.client.http;
  }

  // Minted on first read: a Context is allocated for every call, and a
  // random id per call (crypto.randomUUID) is paid only by the handlers and
  // hooks that correlate on it — the child logger below is the usual one.
  get uuid() {
    return (this.#uuid ??= this.client.generateId());
  }

  // Bound lazily: a Context is allocated for every call, subscribe and
  // inbound event, and most handlers never log.
  get log() {
    return (this.#log ??= this.client.log.child({ callId: this.uuid }));
  }

  // Rooms are reached from a handler through here — `ctx.server.to(room)` —
  // rather than by closing over a server the router had to exist before.
  get server() {
    return this.client.server;
  }

  // The connection's presented metadata, mirrored the way `session` is: a
  // getter, so the per-call Context allocates nothing for it.
  get meta() {
    return this.client.meta;
  }
}

class Client extends Emitter {
  #transport = null;
  #sessions = null;
  #rooms = null;
  #server = null;
  #log = null;
  #otel = null;
  #codec = null;
  // id -> { resolve, reject, timer }: answers this client owes to asks the
  // server sent it. See ask()/expectAnswer()/settleAnswer().
  #asks = new Map();
  // The streams this end SENDS, by id, while they are open — `streams`
  // holds what the peer announced. Where the peer's word on one finds its
  // writable (cancelStream); each takes itself out (WrpcWritable).
  #writables = new Map();
  // The streams this end stopped sending because their receiver went silent
  // (watchStreams), by id: that receiver's own word on one may be on its
  // way still, and is nobody's warning when it comes.
  #stopped = new Set();
  // The timer of the next sweep of the streams of both directions, while
  // there are any — and never again once the connection is gone.
  #sweeper = null;
  // The connection is gone: a stream opened on it is not swept, a room is
  // not joined.
  #gone = false;
  // The watches of what outlives an invocation (Context#watch), by their
  // controllers: aborted when the connection goes. Made on the first.
  #watches = null;
  // The rooms calls joined for their identities (Context#join).
  #memberships = null;
  // The bytes of args those and the watches are asked again with.
  #heldArgs = 0;
  #ready = null;
  #isReady = false;
  /** The REST response seam (see Context.http); null except on a REST call. */
  http = null;
  /**
   * The per-message compression this connection's peer negotiated for ITS
   * frames (a Node ws client's `compression`, agreed on ping/pong), or
   * null. Set by the dispatcher, read by the core's frame path.
   */
  compression = null;
  // The facts of a session-encrypted connection once its handshake is done
  // — `{ protocol, pattern, cipher, kid, remoteStatic, handshakeHash }` —
  // and null on a connection that is not one (src/encryption/server.js).
  encryption = null;
  // What a host-built client (a broker binding) tells its spans: their kind
  // and extra attributes, null for the server's own. Read on every traced
  // call (src/telemetry/server.js).
  spanKind = null;
  spanAttributes = null;

  constructor(transport, options = {}) {
    super({ warn: emitterWarning(options.log) });
    const {
      sessions,
      rooms,
      server,
      log,
      otel,
      maxSubscriptions = DEFAULT_MAX_SUBSCRIPTIONS,
      maxCalls = DEFAULT_MAX_CALLS,
      maxStreams = DEFAULT_MAX_STREAMS,
      maxOutboundStreams = DEFAULT_MAX_STREAMS,
      maxStreamBuffer = DEFAULT_MAX_STREAM_BUFFER,
      streamIdleTimeout = DEFAULT_STREAM_IDLE_TIMEOUT,
      streamHoldTimeout = DEFAULT_STREAM_HOLD_TIMEOUT,
      observerTimeout = OBSERVER_TIMEOUT,
      maxHeldArgs = DEFAULT_MAX_HELD_ARGS,
      generateId,
      codec = null,
      meta = null,
      metaMax = DEFAULT_META_MAX,
      gate = null,
    } = options;
    // The dispatcher's cap on the per-packet `meta` field (sanitizeMeta).
    this.metaMax = metaMax;
    // What the peer presented when the connection was made (headers, url,
    // negotiated subprotocol) — frozen, EMPTY_META when nothing was. The
    // peer-controlled parts are labels, never authorization inputs.
    this.meta = meta ?? EMPTY_META;
    this.#transport = transport;
    this.#sessions = sessions;
    this.#codec = codec;
    // A Client built outside an RpcServer still has working rooms; it just
    // has nobody to share them with.
    this.#rooms = rooms ?? new RoomRegistry();
    this.#server = server ?? null;
    // Connection-scoped, bound once: a connection lives for minutes, and the
    // binding hoists the peer id out of every line logged for it.
    this.#log = createLoggerWriter(log ?? globalThis.console).child({ peer: transport.source });
    this.#otel = otel ?? DISABLED_TELEMETRY;
    this.source = transport.source;
    this.session = null;
    this.sessionReady = Promise.resolve();
    this.streams = new Map();
    // id -> AbortController, for the two things a peer can take back.
    this.calls = new Map();
    this.subscriptions = new Map();
    this.maxSubscriptions = maxSubscriptions;
    this.maxCalls = maxCalls;
    this.maxStreams = maxStreams;
    // And how many streams THIS end may have open towards the peer at once
    // (createStream): a stream a handler opens is held by its receiver for as
    // long as that likes — up to `streamHoldTimeout` at one limit — with its
    // producer behind it, and a peer that calls a download in a loop decides
    // how many.
    this.maxOutboundStreams = maxOutboundStreams;
    this.maxStreamBuffer = maxStreamBuffer;
    // How long a stream of the peer's may go without a reader and without a
    // byte before it is failed and forgotten (watchStreams).
    this.streamIdleTimeout = streamIdleTimeout;
    // How long a stream this end sends may stand at one limit of its
    // receiver's before the same sweep stops it (sweepWritables).
    this.streamHoldTimeout = streamHoldTimeout;
    // How long the observers of a failure may hold its answer up.
    this.observerTimeout = observerTimeout;
    // How many bytes of the args of calls that are over the watches and rooms
    // they left may keep, to be asked about their right with.
    this.maxHeldArgs = maxHeldArgs;
    // Whether this client's carrier can hold the peer back while a stream's
    // reader is behind (a socket with pause()): set by whoever attaches the
    // transport. Where it cannot, what a reader is behind by counts against
    // `maxStreamBuffer` (heldBytes in streams.js).
    this.paced = false;
    // Where it can: what the peer's streams have queued on this connection,
    // kept in step by the streams themselves (ledgerOf in streams.js) —
    // made with the first stream the peer announces, since most connections
    // carry none.
    this.ledger = null;
    // Whether this peer has broken the stream protocol on this connection:
    // the first time is a warning, the rest are not (the dispatcher's
    // `violation`).
    this.violated = false;
    // Set when the session store could not be asked for this client's
    // token (core #restoreToken): a session procedure answers 503, not 403.
    this.sessionUnavailable = false;
    // Context uuids and server-side stream ids; uuid v4 unless the app
    // brings its own (cuid/ulid/a test counter) — see RpcServerOptions.
    // A Client built by a host receives a generator that host already
    // resolved and probed, so this is a trust rather than a second
    // validation: probing here would cost one id per CONNECTION, which a
    // connection storm would feel. A standalone Client falls back.
    this.generateId = typeof generateId === 'function' ? generateId : generateUUID;
    // Instance-prefixed, so the id IS the address: a cluster command for
    // this client goes straight to this instance's channel, no broadcast.
    // A standalone Client (no server) has no instance and no prefix.
    this.id = this.#server ? `${this.#server.instanceId}.${this.generateId()}` : this.generateId();
    // The application's bag, carried by cluster descriptors — what
    // socket.data is in socket.io. wrpc itself never reads it.
    this.data = {};
    // Last, so the fields the call path reads keep the slots they had
    // (bench/auth-gate.js). The host's per-call auth gate
    // (src/auth/gate.js), or null: then the dispatcher checks a session the
    // way 3.1 did.
    this.gate = gate;
    // The gate's memory of this connection's session (principal, last
    // revalidation, store backoff) — the gate's to read and replace.
    this.authState = null;
    // While the store owes this connection its session — it was down when the
    // connection came — what asks it again (recoveryOf in core.js): the
    // dispatcher waits for `ready`, and `ready` goes through it.
    this.recovery = null;
    // Whether the request or handshake that made this client presented a
    // token at all: a 401 then says `invalid` rather than `missing`.
    this.presentedToken = false;
    // That token, when the store knows no session by it: for an
    // `authenticate` function of the gate's policy to judge (a JWT).
    this.unknownToken = null;
    // The events that wait for their turn behind hooks (src/event-order.js):
    // made by the dispatcher with the first one, and how many found no room.
    this.eventQueue = null;
    this.eventsDropped = 0;
    // The request of the host framework the invocations of this client come
    // with (Context.request), and whether several come with the same one: a
    // connection's, a batch's.
    this.hostRequest = null;
    this.hostShared = true;
  }

  // A hook that only observes threw: said, and nothing more — a line at the
  // level a peer-driven one gets, because hooks see every call, the ones of
  // a scanner too.
  hookFailed(phase, error) {
    this.#otel.recordHookFailure(phase, 'error');
    const entry = { event: 'hook.error', phase, err: error };
    this.#log[levelFor(this, `hook.error ${phase}`)](entry, `HOOK\t${phase}\t${error?.stack ?? error}`);
  }

  // One did not settle in the time observers have (`observerTimeout`): what
  // it held up went on without it.
  hookStalled(phase) {
    this.#otel.recordHookFailure(phase, 'stalled');
    const entry = { event: 'hook.stalled', phase, timeout: this.observerTimeout };
    this.#log[levelFor(this, `hook.stalled ${phase}`)](entry);
  }

  // `level` is the line's: `error` by default — a handler that threw, a
  // refusal nothing else reported — and `debug` from a site that already
  // wrote its own event, so one refusal is ONE alert at the level that site
  // chose (a 429 the dispatcher logs at debug used to come with an
  // error-level twin here, which made the choice moot). The id is the
  // peer's text, clipped for the line; the answer carries it whole.
  // `serialized`: the error as the onSend hooks left it.
  //
  // It always leaves: an error nobody can write — `details` its wire has no
  // spelling for, a hook's word that is none — goes without them, and
  // without its message where a hook had its say on it. Thrown from here,
  // it left the caller waiting, and over HTTP took the process down.
  error(code, { id = '', error = null, level = 'error', serialized = null } = {}) {
    const httpCode = code <= 599 ? code : 500;
    const status = STATUS_CODES[httpCode];
    const info = error ? error.stack : status || 'Unknown error';
    try {
      this.#transport.error(code, { id, error, serialized });
    } catch (thrown) {
      const entry = { event: 'answer.unwritable', code, id: clip(id), err: thrown };
      this.#log[levelFor(this, 'answer.unwritable')](entry);
      this.#transport.error(code, { id, error: serialized === null ? withoutDetails(error) : null });
    }
    this.#log[level]({ event: 'rpc.error', code, id: clip(id), err: error }, `${this.source}\t${code}\t${info}`);
  }

  // What dispatch actually gates on: the session restore PLUS the settled
  // onConnect hooks (#addClient assigns the combined promise). Two promises
  // on purpose — a hook may `await client.sessionReady`, so folding the
  // hooks into that same promise would make such a hook wait for itself.
  // Follows `sessionReady` until #addClient diverges them, so a standalone
  // Client that assigns sessionReady by hand keeps the gate it expects.
  get ready() {
    const ready = this.#ready ?? this.sessionReady;
    const { recovery } = this;
    return recovery === null ? ready : ready.then(() => recovery.attempt());
  }

  set ready(value) {
    this.#ready = value;
    this.#isReady = false;
    // Settled-state flag for the hot path: once the gate opened, a call
    // skips the `await` (and its microtask) instead of awaiting a promise
    // that has already resolved. A rejected gate stays "not ready" so the
    // await keeps surfacing the rejection.
    Promise.resolve(value).then(
      () => {
        if (this.#ready === value) this.#isReady = true;
      },
      () => {},
    );
  }

  /** True once `ready` has resolved — the dispatcher's cue to skip the await. */
  get isReady() {
    return this.#isReady && this.recovery === null;
  }

  /** The connection-scoped writer, reached by the dispatcher and handlers. */
  get log() {
    return this.#log;
  }

  /** The server's telemetry writer; disabled-shaped when unconfigured. */
  get otel() {
    return this.#otel;
  }

  /** An endpoint's result that leaves as the handler made it, or null (ServerHttpTransport#ownBody). */
  ownBody(result) {
    return this.#transport.ownBody?.(result) ?? null;
  }

  /**
   * True where the host answers errors itself — a fastify route under
   * `restErrors: 'app'` — in a format of its own, which no onSend hook is
   * handed.
   */
  get ownsErrors() {
    return this.#transport.ownsErrors === true;
  }

  /** 'ws' | 'http' | 'sse' | 'event' — a metric attribute and a log field. */
  get transportKind() {
    return this.#transport.kind;
  }

  // Diagnostics for packets that carry no id to answer on (inbound events):
  // the log is the only channel left.
  warn(message, entry = {}) {
    this.#log.warn({ event: 'rpc.warn', ...entry }, `${this.source}\t${message}`);
  }

  /**
   * Returns false when the transport is above its high-water mark.
   * `compress: false` sends this packet uncompressed on a transport that
   * negotiated permessage-deflate (ignored elsewhere).
   */
  send(packet, options = {}) {
    const { code, method, serialized = null } = options;
    const transport = this.#transport;
    let flushed = false;
    if (options.compress === false && typeof transport.writeWith === 'function') {
      flushed = transport.writeWith(packetText(transport, packet, serialized), options);
    } else {
      // Every transport takes what the Serialization stage wrote as it is —
      // one built by hand (attach) included, which turns it into text with
      // packetText, exported for it.
      flushed = transport.send(packet, code, serialized);
    }
    // Debug on purpose: one line per successful call is a firehose. A
    // console logger drops debug outright; a structured logger's own level
    // decides. Failures still log at error, unconditionally. The writer's
    // `debugEnabled` flag is what keeps the entry object and the message
    // string from being built for a writer that would drop them.
    if (this.#log.debugEnabled && packet.type === 'callback' && !packet.error) {
      this.#log.debug({ event: 'call.ok', method, id: packet.id }, `${this.source}\tCALL\t${method}\tOK`);
    }
    return flushed;
  }

  /**
   * Resolves when the transport has drained — or when it closes, so a
   * producer waiting on a peer that never reads is released by the
   * disconnect rather than parked forever.
   */
  // Resolves on the transport's 'drain' or 'close', or when `signal` aborts:
  // an unsubscribe frees its slot at once, and its generator — with the
  // `finally` that lets go of what it opened — used to stay parked here
  // until the peer drained or left.
  drain(signal = null) {
    return new Promise((resolve) => {
      if (signal?.aborted) return void resolve();
      const done = () => {
        this.#transport.off('drain', done);
        this.#transport.off('close', done);
        signal?.removeEventListener('abort', done);
        resolve();
      };
      this.#transport.on('drain', done);
      this.#transport.on('close', done);
      signal?.addEventListener('abort', done, { once: true });
    });
  }

  // True for transports that stay open (WebSocket, worker port): only
  // those can carry events and streams.
  get persistent() {
    return Boolean(this.#transport.connection);
  }

  /** The RpcServer this client belongs to; null for a standalone Client. */
  get server() {
    return this.#server;
  }

  /** False on a text-only transport (SSE), where binary streams cannot go. */
  get binary() {
    return this.#transport.binary !== false;
  }

  createContext(signal = null, target = null) {
    return new Context(this, signal, target);
  }

  // The inbound half of the wire codec: what handleMessage parses frames
  // with. Malformed input answers null, same contract as jsonParse.
  // `raw`: each payload is left as it arrived (src/raw.js), for a router
  // with a preParsing hook; a static codec reads its message whole.
  decodePacket(text, raw = false) {
    // A negotiated codec is the connection's own (src/protoarray/forms.js):
    // it reads text and its frames alike.
    const own = this.#transport.codec;
    if (own !== null && own !== undefined && own.negotiated === true) return decodeWith(own, text, raw);
    if (!this.#codec) return readMessage(typeof text === 'string' ? text : `${text}`, raw);
    try {
      return this.#codec.decode(typeof text === 'string' ? text : `${text}`);
    } catch {
      return null;
    }
  }

  // NOTE: `emit` is the inherited LOCAL Emitter emit — `client.on('x', fn)`
  // works, and Client is substitutable for the Emitter it extends. The wire
  // send has its own name and always had it: `sendEvent`.

  /**
   * `unreliable: true` sends the event as a datagram where the transport
   * has them (WebTransport) — lossy and unordered, for state a later event
   * supersedes — and reliably everywhere else; the application code is the
   * same either way.
   */
  /**
   * Whether bytes in a packet leave this connection as an attachments frame
   * (the server's `attachments` option, off under a packet codec): what
   * decides if a result is worth walking for bytes at all.
   */
  get attachments() {
    return this.#transport.attachments !== false;
  }

  /**
   * The packet codec this connection's packets are framed by — the
   * server's, or a REST route's body codec — or null for JSON: what decides
   * whether a result is serialized to text at all.
   */
  get codec() {
    return this.#transport.codec ?? null;
  }

  /**
   * The protocol revision this connection speaks: 2 when the peer reads
   * framed messages, 1 for a 1.0 peer (protocol.md#versioning) — a handler
   * that must know which form the bytes it was sent arrived in reads it.
   */
  get revision() {
    return this.#transport.revision ?? 2;
  }

  /**
   * A ping that names a revision (protocol.md#versioning) — how a transport
   * with no handshake of its own, a worker port, negotiates one. Returns
   * the revision to answer with, or 0 on a transport that settled it
   * elsewhere (a WebSocket's subprotocol), where the field is ignored.
   */
  negotiateRevision(v) {
    const transport = this.#transport;
    if (typeof transport.negotiate !== 'function') return 0;
    const answer = transport.negotiate(v);
    if (transport.revision === 1) this.log.debug({ event: 'revision.peer', transport: this.transportKind, named: v });
    return answer;
  }

  /**
   * A port's first ping offers a negotiated codec's tokens
   * (protocol.md#packet-codecs): the one this connection's host picks, or
   * null — a host without one, a revision-1 connection, nothing in common.
   */
  selectCodec(offered, carrier) {
    const host = this.#server;
    if (this.revision !== 2 || typeof host?.selectCodec !== 'function') return null;
    return host.selectCodec(offered, carrier);
  }

  /** Every packet of this connection from now on in the codec of `token`. */
  openCodec(token, carrier = 'port') {
    this.#transport.codec = this.#server.openCodec(token, carrier);
  }

  /**
   * The payloads of a client's offer (`pt` on a ping) this connection types
   * from now on, as the indices of the offer (protocol.md#typed-payloads).
   */
  agreePayloads(offer) {
    return this.#server?.agreePayloads?.(this, offer) ?? [];
  }

  sendEvent(name, data, options = null) {
    const packet = { type: 'event', name, data };
    if (!this.#transport.connection) {
      throw new WrpcError(`Can't send wrpc event to http transport`, { code: 400, expose: true });
    }
    const serialized = this.#eventData(name, data);
    if (options !== null && (options.unreliable === true || options.compress === false)) {
      return void this.sendRaw(packetText(this.#transport, packet, serialized), options);
    }
    if (serialized === null) this.send(packet);
    else this.send(packet, { serialized });
  }

  // An outbound event through the serializer its `emits` entry compiled
  // (`schema.data`), or null where it has none.
  #eventData(name, data) {
    // Typed, where the connection agreed on the event's schema.
    const serialize = this.#server?.router?.eventSerializer?.(name) ?? null;
    return dataPayload(this, types(this) ? `e:${name}` : null, serialize, data, 'An event');
  }

  /**
   * Writes an ALREADY-serialized packet. Returns the transport's
   * backpressure signal, like send(). `unreliable` and `compress` options
   * as on sendEvent.
   */
  sendRaw(text, options = null) {
    const transport = this.#transport;
    if (!transport.connection) {
      throw new WrpcError(`Can't send wrpc event to http transport`, { code: 400, expose: true });
    }
    if (options !== null) {
      // A datagram where the transport can, the reliable write otherwise.
      if (options.unreliable === true && typeof transport.writeUnreliable === 'function') {
        if (transport.writeUnreliable(text)) return true;
      }
      if (options.compress === false && typeof transport.writeWith === 'function') {
        return transport.writeWith(text, options);
      }
    }
    return transport.write(text);
  }

  /**
   * The fan-out seam. `message` is `{ text, frames, inner, compress }`
   * shared by every recipient of one broadcast: the text is serialized
   * once, and a transport with the prepared-frame path (`writeShared`)
   * encodes and deflates it once into `frames` for every recipient after
   * the first, instead of paying utf8 + deflate + framing per member.
   * `frames` belongs to the engine that filled it; `inner` is the
   * plaintext a sealed socket seals per recipient, built once. Transports
   * without the path write the text. Returns the backpressure signal.
   */
  sendShared(message, options = null) {
    const transport = this.#transport;
    if (!transport.connection) {
      throw new WrpcError(`Can't send wrpc event to http transport`, { code: 400, expose: true });
    }
    if (options !== null && options.unreliable === true && typeof transport.writeUnreliable === 'function') {
      if (transport.writeUnreliable(message.text)) return true;
    }
    if (typeof transport.writeShared === 'function') return transport.writeShared(message);
    if (message.compress === false && typeof transport.writeWith === 'function') {
      return transport.writeWith(message.text, message);
    }
    return transport.write(message.text);
  }

  /**
   * A call in the other direction: sends `{type:'event', name, data, id}`
   * and resolves with the answer the peer's responder returns (registered
   * client-side with `client.respond(name, fn)`). Rejects with 408 on
   * timeout, 503 when the connection drops first.
   */
  ask(name, data, options = {}) {
    if (!this.#transport.connection) {
      throw new WrpcError(`Can't send wrpc event to http transport`, { code: 400, expose: true });
    }
    // An ask expects an answer, and a datagram may never arrive.
    if (options.unreliable) throw new ArgumentError('ask() cannot be unreliable: an answer is expected');
    const id = this.generateId();
    const packet = { type: 'event', name, data, id };
    const serialized = this.#eventData(name, data);
    if (serialized === null) this.send(packet);
    else this.send(packet, { serialized });
    return this.expectAnswer(id, options.timeout, name);
  }

  /**
   * Registers a pending answer slot for `id`. The seam Broadcast.ask()
   * uses: the broadcast writes its own pre-serialized packet through
   * sendRaw and only needs the bookkeeping half of ask().
   */
  expectAnswer(id, timeout, name = null) {
    // The check of the answer its `emits` entry declares (`schema.returns`):
    // what the peer sends is input, refused with 400 like a call's.
    const check = name === null ? null : (this.#server?.router?.answerValidator?.(name) ?? null);
    return new Promise((resolve, reject) => {
      const wait = timeout > 0 ? timeout : DEFAULT_ASK_TIMEOUT;
      const timer = setTimeout(() => {
        this.#asks.delete(id);
        reject(new WrpcError('Ask timeout', { code: 408 }));
      }, wait);
      if (typeof timer.unref === 'function') timer.unref();
      this.#asks.set(id, { resolve, reject, timer, check, name });
    });
  }

  /** Routes an inbound `callback` to its pending ask; false when none. */
  settleAnswer(packet) {
    const pending = this.#asks.get(packet.id);
    if (!pending) return false;
    this.#asks.delete(packet.id);
    clearTimeout(pending.timer);
    if (packet.error) {
      const { error } = packet;
      pending.reject(new WrpcError(error.message ?? 'Ask failed', { code: error.code ?? 500, details: error.details }));
      return true;
    }
    let result = undefined;
    try {
      // Left as text where the host reads its messages raw: an answer is no
      // invocation of this end's, and passes no hook.
      result = payloadOf(packet, 'result');
      // An answer written by its `returns` schema (protocol.md#typed-payloads).
      if (packet[TYPED_IN] === true) {
        result = this.codec.payloads.read(`q:${pending.name}`, result);
      }
      pending.resolve(pending.check === null ? result : pending.check(result));
    } catch (error) {
      pending.reject(error.code === undefined ? new WrpcError('Invalid answer', { code: 400, cause: error }) : error);
    }
    return true;
  }

  // Rooms. The registry owns both directions, so this client keeps no room
  // state of its own that a missed leave could leave stale.

  // A client that is gone joins nothing — the registry asks `gone`.
  join(room) {
    // Joined for good: no identity's end takes it away any more.
    this.#memberships?.forget(room);
    return this.#rooms.join(this, room);
  }

  /**
   * True once the connection is gone (`destroy` ran): the registry takes it
   * into no room, and a stream opened on it is not swept.
   */
  get gone() {
    return this.#gone;
  }

  leave(room) {
    this.#memberships?.forget(room);
    return this.#rooms.leave(this, room);
  }

  /**
   * What `context.join(room)` calls: `room` joined for as long as the
   * identity `context` was admitted as lasts on this connection — left when
   * the watch of it (`watchIdentity`) aborts, once no other identity's call
   * keeps it, and the peer told so by a `system/rooms-left` event. A room
   * this client is in for good (`join`) stays so, and one joined with no
   * identity to follow — no gate, a connection that is nobody — is joined
   * for good. Answers whether the membership is new.
   */
  joinAs(context, room) {
    checkRoom(room);
    if (this.#gone) return false;
    const memberships = this.#memberships;
    if (this.in(room) && (memberships === null || !memberships.holds(room))) return false;
    const watch = this.#follow(context, null, false);
    if (watch.entry === null) {
      watch.release();
      return watch.signal.aborted ? false : this.join(room);
    }
    this.#memberships ??= new Memberships({
      enter: (name) => this.#rooms.join(this, name),
      exit: (name) => this.#rooms.leave(this, name),
      say: (rooms, refused) => this.#left(rooms, refused),
      max: this.maxSubscriptions,
    });
    return this.#memberships.join(watch, room);
  }

  // The peer is told which rooms it was taken out of, and why: it may renew
  // its credential and join them again. A connection that cannot carry an
  // event has nobody to tell.
  #left(rooms, refused) {
    const reason = refused.details?.reason;
    this.#log.debug({ event: 'rooms.left', count: rooms.length, code: refused.code, reason });
    if (this.#gone || !this.persistent) return;
    try {
      this.sendEvent(ROOMS_LEFT, { rooms, code: refused.code, reason });
    } catch (error) {
      this.#log.debug({ event: 'rooms.left', err: error });
    }
  }

  /** The rooms this client is in — a copy, safe to iterate while leaving. */
  get rooms() {
    return new Set(this.#rooms.roomsOf(this));
  }

  in(room) {
    return this.#rooms.members(room).has(this);
  }

  getStream(id) {
    if (!this.#transport.connection) {
      throw new WrpcError(`Can't receive stream from http transport`, { code: 400, expose: true });
    }
    if (!this.binary) {
      throw new WrpcError(`Can't receive stream over a text-only transport`, { code: 400, expose: true });
    }
    const stream = this.streams.get(id);
    if (stream) return stream;
    throw new ArgumentError(`Stream ${id} is not initialized`);
  }

  createStream(name, size) {
    if (!this.#transport.connection) {
      throw new WrpcError(`Can't send wrpc streams to http transport`, { code: 400, expose: true });
    }
    if (!this.binary) {
      throw new WrpcError(`Can't send wrpc streams over a text-only transport`, { code: 400, expose: true });
    }
    // Capped like the streams the peer announces (`maxStreams`), and with
    // the same answer: thrown here, it is what the call that asked for one
    // stream too many is answered with. Counted by what is OPEN — a writable
    // leaves `#writables` by itself at its end, its terminate, a cancel, the
    // transport's close.
    if (this.#writables.size >= this.maxOutboundStreams) {
      this.#otel.recordStream('send', 'refused', 429);
      this.#log.debug({ event: 'stream.capacity', code: 429, max: this.maxOutboundStreams, direction: 'send' });
      throw new WrpcError('Too many open streams', { code: 429 });
    }
    // The name and the size are the writable's to check (WrpcWritable): one
    // check for this end and for a client's. Zero is a size — an empty file
    // is a file.
    const id = this.generateId();
    if (typeof id !== 'string' || id.length === 0 || id.length > 255) {
      throw new ConfigError('createStream: generateId must return a string of at most 255 characters');
    }
    // Not registered in `streams`: that map holds what the PEER announced —
    // what getStream() answers, chunks are routed to and `maxStreams` caps.
    // A writable kept there was never removed, so every download stayed for
    // the connection's life and, past `maxStreams` of them, the peer's
    // uploads were answered 429. It watches the transport's 'close' itself
    // until it finishes, and is in `#writables` — its own registry, which
    // it leaves by itself — only while it is open.
    const stream = new WrpcWritable(id, name, size, this.#transport, this.#otel, this.#writables);
    // What its receiver holds back and says nothing about is not sent for
    // the connection's life.
    this.watchStreams();
    return stream;
  }

  /**
   * Arms the sweep of the connection's streams — what whoever registers one
   * calls. A timer per connection, and only while it holds streams of
   * either direction: each tick ends what the peer announced and has had no
   * reader and no byte since the tick before, or a reader that took nothing
   * of what waited for it (sweepStreams), and what this end sends to a
   * receiver that holds it back and went silent (sweepWritables) — and arms
   * the next while any are left. `streamIdleTimeout: Infinity` — or anything
   * a timer cannot count — turns both off.
   */
  watchStreams() {
    if (this.#sweeper !== null || this.#gone || !(this.streamIdleTimeout <= MAX_TIMER)) return;
    this.#sweeper = setTimeout(() => {
      this.#sweeper = null;
      sweepStreams(this.streams);
      const stopped = sweepWritables(this.#writables, this.streamHoldTimeout);
      if (stopped !== null) this.#stop(stopped);
      if (this.streams.size > 0 || this.#writables.size > 0) this.watchStreams();
    }, this.streamIdleTimeout);
    // Not a reason to keep a process alive.
    if (typeof this.#sweeper.unref === 'function') this.#sweeper.unref();
  }

  /**
   * The peer's word on a stream this end is sending: a `callback` error on
   * the stream's id — its reader let go of it (499), or it failed there.
   * The writable stops (WrpcWritable.cancel). Answers whether an open
   * stream was told. The error is the peer's: its message is kept bounded
   * and as text, its code as an integer, and nothing else of it.
   */
  cancelStream({ id, error }) {
    const stream = this.#writables.get(id);
    // One this end stopped itself, for a receiver that said nothing: what
    // that receiver says of it now is late, not lost.
    if (!stream) return this.#stopped.delete(id);
    const { message, code } = error;
    const reason = new WrpcError(typeof message === 'string' ? clip(message, 255) : 'Stream refused', {
      code: Number.isInteger(code) ? code : 400,
    });
    this.#log.debug({ event: 'stream.cancelled', id: clip(id), code: reason.code });
    stream.cancel(reason);
    return true;
  }

  /**
   * The peer's word on how far a stream this end is sending may go: a
   * `stream` packet of status `limit` on the stream's id, from a receiver
   * whose carrier cannot hold this end back any other way. The writable
   * keeps to it (WrpcWritable.pace). One for a stream that is over crossed
   * its end on the wire, and is nobody's.
   */
  paceStream({ id, limit }) {
    this.#writables.get(id)?.pace(limit);
  }

  // The streams the sweep just stopped sending, said and remembered.
  #stop(ids) {
    const stopped = this.#stopped;
    for (let i = 0; i < ids.length; i++) {
      const id = ids[i];
      this.#log.debug({ event: 'stream.stalled', id: clip(id), code: 408 });
      remember(stopped, id, MAX_STOPPED);
    }
  }

  /**
   * A watch of the identity `context` was admitted as, for what outlives the
   * invocation — a room it joined, state a handler keeps: `signal` aborts,
   * with the refusal that a feed would end with (401 or 403 and its
   * reason), once that identity is over on this connection — revoked,
   * signed out, expired, another user's sign-in, a right taken away at a
   * look — and with a ClosedError when the connection goes. A credential
   * renewed for the same caller does not abort it. An invocation the gate
   * did not admit follows the connection's session, where there is one;
   * without a gate only the close ends it. `onAdmitted(principal)` hears
   * every look that passed. `release()` when nothing needs it any more:
   * the connection holds `maxSubscriptions` of them at most, and
   * `maxHeldArgs` bytes of the args their rights are asked with (429).
   */
  watchIdentity(context, onAdmitted = null) {
    if (onAdmitted !== null && typeof onAdmitted !== 'function') {
      throw new ArgumentError('Context.watch: onAdmitted must be a function');
    }
    const { signal, release } = this.#follow(context, onAdmitted, true);
    return { signal, release };
  }

  // A watch, and the gate's entry of it — null where nothing follows the
  // identity but the close. Capped where an application holds it; the holds
  // of rooms are capped by themselves (Memberships).
  #follow(context, onAdmitted, capped) {
    const controller = new AbortController();
    const { signal } = controller;
    if (this.#gone) {
      controller.abort(new ClosedError('Client disconnected'));
      return { signal, release: noop, entry: null };
    }
    const watches = (this.#watches ??= new Set());
    if (capped && watches.size >= this.maxSubscriptions) throw tooManyWatches();
    const weight = context.hold(this.maxHeldArgs - this.#heldArgs);
    if (weight < 0) throw tooMuchHeld();
    this.#heldArgs += weight;
    watches.add(controller);
    const kind = capped ? 'watch' : 'room';
    this.#otel.recordWatch(1, kind);
    const release = () => {
      if (!watches.delete(controller)) return;
      this.#heldArgs -= context.letGo();
      this.#otel.recordWatch(-1, kind);
      this.gate?.unwatch(this, controller);
    };
    const ended = () => {
      // The identity's end — a refusal with a wire status; a ClosedError is
      // the connection's.
      const { reason } = signal;
      if (typeof reason?.code === 'number') this.#otel.recordIdentityEnd(kind, reason.details?.reason ?? 'error');
      release();
    };
    signal.addEventListener('abort', ended, { once: true });
    const { gate } = this;
    const policy = gate === null ? null : this.#policyOf(gate, context.procedure);
    const entry = gate === null ? null : gate.watch(this, controller, policy, context, onAdmitted, true);
    return { signal, release, entry };
  }

  // The policy the gate admitted an invocation of `procedure` under, or null
  // where it admitted none — the dispatcher's own choice.
  #policyOf(gate, procedure) {
    const router = this.#server?.router;
    if (procedure === null || procedure.access === 'public' || !router) return null;
    return gate.policyFor(router, procedure);
  }

  // A host with no session manager (a browser-side peer host, a standalone
  // Client) refuses the session calls with a coded error instead of a
  // TypeError from inside a handler.
  #requireSessions(method) {
    if (this.#sessions) return this.#sessions;
    throw new WrpcError(`${method}: sessions are not available on this host`, { code: 400, expose: true });
  }

  initializeSession(token, data = {}) {
    const sessions = this.#requireSessions('initializeSession');
    const { session } = this;
    this.holdSession(sessions.create(token, data));
    if (!session) return true;
    // Re-initializing the SAME token must not finalize it: with an async
    // store the fire-and-forget delete(token) could land after the new
    // set(token) and silently wipe the fresh session. Whoever else holds the
    // one before is told `expired`: a renewed credential helps them, where
    // `revoked` would sign them out.
    if (session.token !== token) void this.#retire(session, 'expired');
    return true;
  }

  /**
   * The connection's session from here on, as its SessionManager made it.
   * Whatever ends it — a logout on another connection of its token, a
   * revocation, a row that is gone — the feeds a per-call gate admitted
   * under it end with it.
   */
  holdSession(session) {
    this.session = session;
    this.sessionUnavailable = false;
    this.recovery = null;
    this.unknownToken = null;
    session.onEnd((reason) => {
      if (this.session === session) this.gate?.sessionEnded(this, reason);
    });
    // What the identity before admitted — a session's, or the token the
    // connection came with, which no store knew (a JWT) — goes on under this
    // one once a per-call gate finds it to be the same caller's: a token
    // renewed on a live connection is not a logout, and another user's
    // session is the end of it. Here, and not in initializeSession: a
    // `restoreSession` of another user's token used to leave the feeds, the
    // watches and the rooms of the one before running.
    this.gate?.sessionReplaced(this);
  }

  async finalizeSession() {
    const { session } = this;
    if (!session) return false;
    // The feeds a per-call gate admitted under it end with it, `revoked`.
    if (typeof session.end === 'function') session.end();
    else this.gate?.sessionEnded(this, 'revoked');
    this.session = null;
    await this.#retire(session, 'revoked');
    return true;
  }

  // A session of this connection that is over, for everyone who holds it.
  async #retire(session, reason) {
    const { token, state } = session;
    // A save queued in this turn must not land after the delete below.
    session.end?.(reason);
    // The other connections that hold the token end with it: a logout in
    // one tab used to leave the session working in the others until they
    // reconnected. Ended, not removed — a handler still running there keeps
    // its context — and refused from the next call on. A host with a
    // per-call gate says it to its instance and, under `revocation:
    // 'broadcast'`, to the cluster; without one it is this instance's
    // connections, and another learns it from the store.
    const told = this.#server?.sessionFinalized?.(token, reason) === true;
    if (!told) this.#endOthers(token, reason);
    // A session that never came from a store (a peer host's link identity)
    // has nothing to destroy.
    if (!this.#sessions) return;
    await this.#sessions.destroy(token, state);
    // Said once more when the row is gone: until then nobody restores it.
    if (told) this.#server.sessionFinalized(token, reason, true);
  }

  #endOthers(token, reason) {
    const others = this.#server?.clients;
    if (!others) return;
    for (const other of others) {
      if (other !== this && other.session?.token === token) other.session.end?.(reason);
    }
  }

  startSession(token, data = {}) {
    const sessions = this.#requireSessions('startSession');
    this.initializeSession(token, data);
    if (!this.#transport.connection) {
      // The carrier stamps the response when it can (a cookie); a bearer
      // carrier answers null and the handler returns tokens in its result.
      const header = sessions.transport.write(this.session.token);
      if (header) this.#transport.sendSessionCookie(header);
    }
    return true;
  }

  async restoreSession(token) {
    const session = await this.#requireSessions('restoreSession').restore(token);
    if (!session) return false;
    this.holdSession(session);
    return true;
  }

  close() {
    this.#transport.close();
  }

  // A dropped connection does NOT delete the session from the store —
  // that is what makes restoreSession after a reconnect possible.
  // Sessions end via finalizeSession or store-side expiry only.
  destroy() {
    const log = this.#log;
    // First: what runs below — a listener of the abort, of 'close' — may join
    // a room or open a stream on a client that is going.
    this.#gone = true;
    this.#rooms.leaveAll(this);
    // A gone peer cannot receive an answer, so everything still running on
    // its behalf is told to stop — this is what runs a subscription
    // handler's `finally`, releasing whatever it had open. The reason is
    // built only when there is someone to give it to: an Error captures a
    // stack, and an HTTP client is destroyed once per request with nothing
    // left in flight (bench/http-call.js).
    if (this.calls.size > 0 || this.subscriptions.size > 0) {
      const disconnected = new ClosedError('Client disconnected');
      for (const controller of this.calls.values()) controller.abort(disconnected);
      for (const controller of this.subscriptions.values()) controller.abort(disconnected);
      this.calls.clear();
      this.subscriptions.clear();
    }
    // Every watch: aborted, and so let go of by the gate. A copy — each
    // takes itself out of the set as it aborts.
    if (this.#watches !== null && this.#watches.size > 0) {
      const closed = new ClosedError('Client disconnected');
      const watches = Array.from(this.#watches);
      for (let i = 0; i < watches.length; i++) watches[i].abort(closed);
    }
    // An answer can no longer arrive: whoever asked is settled NOW instead
    // of waiting out the ask timeout on a peer that is gone.
    if (this.#asks.size > 0) {
      const gone = new WrpcError('Client disconnected', { code: 503 });
      for (const pending of this.#asks.values()) {
        clearTimeout(pending.timer);
        pending.reject(gone);
      }
      this.#asks.clear();
    }
    // Contained: destroy() runs from the transport's close handler, where a
    // throwing app listener would otherwise be an unhandled rejection.
    Promise.resolve(this.emit('close')).catch((error) => {
      log.error({ err: error, event: 'listener.close' });
    });
    for (const stream of this.streams.values()) {
      if (typeof stream.fail !== 'function') continue;
      // Nobody is left to tell that its reader is gone — and its reader is
      // told that the rest is not coming: a handler in the middle of an
      // upload is thrown a 503, where its loop used to stop as if the
      // stream had ended.
      stream.onCancel = null;
      stream.fail('Connection closed', 503);
    }
    this.streams.clear();
    clearTimeout(this.#sweeper);
    this.#sweeper = null;
    // Each writable leaves at the transport's 'close' by itself; a transport
    // that announces none is covered here.
    this.#writables.clear();
  }
}

module.exports = {
  DEFAULT_MAX_STREAMS,
  DEFAULT_MAX_STREAM_BUFFER,
  DEFAULT_STREAM_IDLE_TIMEOUT,
  DEFAULT_STREAM_HOLD_TIMEOUT,
  DEFAULT_MAX_SUBSCRIPTIONS,
  DEFAULT_MAX_CALLS,
  DEFAULT_MAX_HELD_ARGS,
  FROZEN_EMPTY,
  EMPTY_META,
  decodeWith,
  buildMeta,
  Context,
  Client,
};
