'use strict';

// The server half of a wrpc peer: a router, a dispatcher and one Client
// per attached peer transport — the browser-safe subset of RpcServer, and
// deliberately not RpcServer itself. Sessions, the HTTP/REST/SSE surfaces
// and the cluster are dead weight in a page and drag node:crypto along;
// what a peer needs is exactly what is composed here from the same
// modules the server uses: Client (rpc/client.js), handleMessage /
// handleBinary (rpc/dispatcher.js), RoomRegistry + Broadcast
// (rpc/rooms.js) and the router's introspection. The ~60 lines that
// mirror RpcServer's #addClient / #withIntrospection / #target are a
// conscious duplication (see the plan in docs/guide/webrtc.md).
//
// Trust: a peer's procedures default to access 'session' like every wrpc
// procedure, and there is no session manager here. With `trust: 'link'`
// (the default) every attached client carries a frozen pseudo-session
// whose token is the peer id — a link only exists after signaling through
// a server that admitted both peers, plus the local accept() hook, so the
// link IS the authentication and handlers see `context.session.data.peer`.
// `trust: 'assertion'` is the same session, but attach() REQUIRES the
// peer's verified assertion claims (WrpcPeer checks the server-signed
// token against the link's DTLS certificate) and exposes them as
// `context.session.data.claims`: the server vouched, cryptographically,
// for exactly this endpoint. `trust: 'none'` leaves session null: only
// access 'public' procedures answer, and authorization is the
// application's, in hooks, from `context.meta.data.peer`.

const { agreePayloads } = require('../rpc/payloads.js');
const { Emitter, isCodec, isNegotiatedCodec, resolveGenerateId, checkLimit } = require('../utils.js');
const { createLoggerWriter, emitterWarning } = require('../logging.js');
const { createServerTelemetry } = require('../telemetry/server.js');
const { defineRouter, procedure } = require('../rpc/router.js');
const { OBSERVER_TIMEOUT, runHooksSafe } = require('../lifecycle.js');
const { normalizeEventOrder } = require('../event-order.js');
const { settingsOf } = require('../rpc/settings.js');
const { NO_KEYS, checkKeys } = require('../options.js');
const { RoomRegistry, Broadcast } = require('../rpc/rooms.js');
const {
  Client,
  DEFAULT_MAX_SUBSCRIPTIONS,
  DEFAULT_MAX_HELD_ARGS,
  DEFAULT_MAX_CALLS,
  DEFAULT_MAX_STREAMS,
  DEFAULT_MAX_STREAM_BUFFER,
  DEFAULT_STREAM_IDLE_TIMEOUT,
  DEFAULT_STREAM_HOLD_TIMEOUT,
  buildMeta,
} = require('../rpc/client.js');
const { dispatchMessage, dispatchBinary } = require('../rpc/dispatcher.js');
const { DEFAULT_META_MAX } = require('../rpc/meta.js');
const { isInboundTransport } = require('../rpc/server-transport.js');
const { ConfigError, ArgumentError } = require('../errors.js');

const TRUST = ['link', 'assertion', 'none'];

// A per-call auth gate, checked structurally: it comes from
// `createAuthGate` of `@alexify/wrpc/auth/gate`, which this file must not require
// — a page that never sets `auth` does not pay for the checking.
const isGate = (value) =>
  Boolean(value) &&
  typeof value.check === 'function' &&
  typeof value.authorize === 'function' &&
  typeof value.policyFor === 'function' &&
  typeof value.prepare === 'function';
const ONCONNECT_STALL_MS = 5000;

class PeerHost extends Emitter {
  #otel;
  #router;
  #gate = null;
  #codec;
  // A codec the two ends of a link negotiate (@alexify/wrpc/protoarray), or null.
  #negotiated = null;
  #log;
  #roomsLog;
  #rooms = new RoomRegistry();
  #clients = new Set();
  #byId = new Map();
  #limits;
  #generateId;
  #metaMax;
  #trust;
  #instance;
  #attachments = true;

  constructor({
    router,
    codec = null,
    logger = false,
    generateId = null,
    introspection = true,
    maxBatch = undefined,
    maxSubscriptions = DEFAULT_MAX_SUBSCRIPTIONS,
    maxCalls = DEFAULT_MAX_CALLS,
    maxStreams = DEFAULT_MAX_STREAMS,
    maxOutboundStreams = DEFAULT_MAX_STREAMS,
    maxStreamBuffer = DEFAULT_MAX_STREAM_BUFFER,
    streamIdleTimeout = DEFAULT_STREAM_IDLE_TIMEOUT,
    streamHoldTimeout = DEFAULT_STREAM_HOLD_TIMEOUT,
    observerTimeout = OBSERVER_TIMEOUT,
    maxHeldArgs = DEFAULT_MAX_HELD_ARGS,
    metaMaxBytes = DEFAULT_META_MAX,
    trust = 'link',
    instanceId = null,
    telemetry = null,
    attachments = true,
    auth = null,
    hooks = null,
    validatorCompiler,
    serializerCompiler,
    validation,
    serializer,
    queueBefore,
    eventOrder,
    ...rest
  } = {}) {
    // `logger` is false unless given, so a host's listener warning is too.
    super({ warn: emitterWarning(logger) });
    checkKeys(rest, NO_KEYS, 'PeerHost: options');
    if (!router || typeof router.getProcedure !== 'function') {
      throw new ConfigError('PeerHost: options.router (a Router from defineRouter) is required');
    }
    if (codec !== null && !isCodec(codec) && !isNegotiatedCodec(codec)) {
      throw new ConfigError(
        'PeerHost: options.codec must provide encode(packet)/decode(text), or be a negotiated codec',
      );
    }
    if (!TRUST.includes(trust)) throw new ConfigError(`PeerHost: options.trust must be one of ${TRUST.join(', ')}`);
    if (instanceId !== null && (typeof instanceId !== 'string' || instanceId.includes('.') || instanceId === '')) {
      throw new ConfigError('PeerHost: options.instanceId must be a non-empty string without "."');
    }
    this.#log = createLoggerWriter(logger);
    // The same server-side writer RpcServer uses: spans for the calls this
    // peer answers, the connection gauge, and the rtc instruments.
    this.#otel = createServerTelemetry(telemetry);
    this.#roomsLog = this.#log.child({ component: 'rooms' });
    this.#negotiated = isNegotiatedCodec(codec) ? codec : null;
    this.#codec = codec && typeof codec.encode === 'function' && typeof codec.decode === 'function' ? codec : null;
    const ids = resolveGenerateId(generateId, 'PeerHost');
    this.#generateId = ids.generate;
    this.#metaMax = Number.isInteger(metaMaxBytes) && metaMaxBytes > 0 ? metaMaxBytes : DEFAULT_META_MAX;
    // Binary attachments, off under a packet codec (which owns the wire).
    this.#attachments = attachments !== false && !(codec && typeof codec.encode === 'function');
    this.#limits = {
      // Left to the dispatcher's own default when it is not given.
      maxBatch: maxBatch === undefined ? undefined : checkLimit('PeerHost', 'maxBatch', maxBatch),
      maxSubscriptions: checkLimit('PeerHost', 'maxSubscriptions', maxSubscriptions),
      maxCalls: checkLimit('PeerHost', 'maxCalls', maxCalls),
      maxStreams: checkLimit('PeerHost', 'maxStreams', maxStreams),
      maxOutboundStreams: checkLimit('PeerHost', 'maxOutboundStreams', maxOutboundStreams),
      maxStreamBuffer: checkLimit('PeerHost', 'maxStreamBuffer', maxStreamBuffer),
      streamIdleTimeout: checkLimit('PeerHost', 'streamIdleTimeout', streamIdleTimeout),
      streamHoldTimeout: checkLimit('PeerHost', 'streamHoldTimeout', streamHoldTimeout),
      observerTimeout: checkLimit('PeerHost', 'observerTimeout', observerTimeout),
      maxHeldArgs: checkLimit('PeerHost', 'maxHeldArgs', maxHeldArgs),
      attachments: this.#attachments,
      eventOrder: normalizeEventOrder(eventOrder, 'PeerHost: options', { out: false }),
    };
    this.#trust = trust;
    // The prefix of every client id here; a uuid has no '.', so the id
    // parses like a server's would (instanceOfClientId). Minted by the
    // generator, so an injected one owns this id like it owns the rest.
    this.#instance = instanceId ?? ids.first;
    if (this.#instance.includes('.')) {
      const source =
        instanceId === null || instanceId === undefined
          ? 'generateId must not return'
          : 'options.instanceId must not contain';
      throw new ConfigError(`PeerHost: ${source} "."`);
    }
    // The host's level of the validator and serializer settings and of the
    // hooks, under every router, unit and procedure (src/rpc/settings.js).
    const settings = settingsOf(
      { validatorCompiler, serializerCompiler, validation, serializer, queueBefore },
      'PeerHost: options',
      { codec: false },
    );
    this.#router = this.#withIntrospection(router, introspection).bindHost(
      { settings, hooks },
      'PeerHost: options.hooks',
    );
    const disabled = this.#router.disabledHooks();
    if (disabled.length > 0) this.#log.info({ event: 'hooks.disabled', procedures: disabled });
    // The per-call auth gate: injected, never built here. A router that
    // declares `auth` with none would be checked as 3.1 did — refused
    // instead, rather than looking enforced and not being.
    if (auth !== null && !isGate(auth)) {
      throw new ConfigError(
        'PeerHost: options.auth must be a gate — createAuthGate(policy) of @alexify/wrpc/auth/gate',
      );
    }
    if (auth === null && this.#router.hasAuth) {
      throw new ConfigError('PeerHost: the router declares auth — pass options.auth: createAuthGate(...)');
    }
    this.#gate = auth === null ? null : auth.prepare(this.#router);
  }

  get router() {
    return this.#router;
  }

  get rooms() {
    return this.#rooms;
  }

  /** A snapshot: safe to iterate while peers come and go. */
  get clients() {
    return new Set(this.#clients);
  }

  get instanceId() {
    return this.#instance;
  }

  get trust() {
    return this.#trust;
  }

  /** The telemetry writer (disabled-shaped when none was injected). */
  get otel() {
    return this.#otel;
  }

  getClient(id) {
    return this.#byId.get(id);
  }

  /**
   * Attaches one peer: a persistent transport that announces inbound
   * traffic as 'packet' (text) and 'chunk' (bytes) events —
   * RtcPeerTransport, or anything shaped like it. `peer` is the remote id;
   * `room` and `data` are what the peer said about itself at signaling
   * time, `claims` what its verified assertion says — all frozen into the
   * client's meta (and, under trust 'link'/'assertion', its session data).
   * `peer`, `room` and `claims` are written OVER the roster data: nothing
   * a peer said about itself can shadow who it is or what the server signed.
   */
  attach(transport, { peer, room = null, data = null, claims = null } = {}) {
    if (!isInboundTransport(transport)) {
      throw new ConfigError(
        'PeerHost.attach: a persistent transport (connection set) with write/send/error/close/on/once/off is required',
      );
    }
    if (typeof peer !== 'string' || peer.length === 0) {
      throw new ArgumentError('PeerHost.attach: peer must be a non-empty string');
    }
    if (claims !== null && (typeof claims !== 'object' || Array.isArray(claims))) {
      throw new ArgumentError('PeerHost.attach: claims must be an object');
    }
    if (this.#trust === 'assertion' && claims === null) {
      throw new ArgumentError("PeerHost.attach: trust 'assertion' requires the peer's verified claims");
    }
    if (this.#codec) transport.codec = this.#codec;
    // Fields, not setRevision: a transport here is structural (attach).
    if (!this.#attachments) {
      transport.revision = 1;
      transport.attachments = false;
    }
    // The roster data first — it is the peer's word — and the facts over it.
    // `delete`, not `claims: undefined`: the key must be absent when there
    // are none, whatever the roster data tried to put there.
    const plain = data !== null && typeof data === 'object' && !Array.isArray(data);
    const about = { __proto__: null, ...(plain ? data : {}), peer, room };
    if (claims === null) delete about.claims;
    else about.claims = Object.freeze({ ...claims });
    Object.freeze(about);
    const client = new Client(transport, {
      codec: this.#codec,
      sessions: null,
      rooms: this.#rooms,
      server: this,
      log: this.#log,
      otel: this.#otel,
      maxSubscriptions: this.#limits.maxSubscriptions,
      maxCalls: this.#limits.maxCalls,
      maxStreams: this.#limits.maxStreams,
      maxOutboundStreams: this.#limits.maxOutboundStreams,
      maxStreamBuffer: this.#limits.maxStreamBuffer,
      streamIdleTimeout: this.#limits.streamIdleTimeout,
      streamHoldTimeout: this.#limits.streamHoldTimeout,
      observerTimeout: this.#limits.observerTimeout,
      maxHeldArgs: this.#limits.maxHeldArgs,
      generateId: this.#generateId,
      meta: buildMeta({ data: about, remoteAddress: peer }),
      metaMax: this.#metaMax,
      gate: this.#gate,
    });
    // `state` is what a per-call gate takes for the principal: the link's
    // facts — the peer, the room, an assertion's claims.
    if (this.#trust !== 'none') client.session = Object.freeze({ token: peer, data: about, state: about });
    this.#clients.add(client);
    this.#byId.set(client.id, client);
    this.#otel.recordConnection(1, transport.kind, transport.revision);
    // Router-level connection hooks, ordered before dispatch exactly as
    // RpcServer does it: client.ready gates the access check.
    const { onConnect, onDisconnect } = this.#router.connectionHooks;
    if (onConnect.length > 0) {
      const hooks = runHooksSafe(onConnect, client, null, client, 'onConnect');
      client.ready = client.sessionReady.then(() => hooks);
      const stall = setTimeout(() => {
        this.#log.warn({ event: 'onConnect.stalled', peer, ms: ONCONNECT_STALL_MS });
      }, ONCONNECT_STALL_MS);
      if (typeof stall.unref === 'function') stall.unref();
      // Both ways: a session restore that failed rejects `ready` too — no
      // stall to report then, and no unhandled rejection of this branch.
      const unstall = () => clearTimeout(stall);
      void client.ready.then(unstall, unstall);
    }
    transport.on('packet', (text) => dispatchMessage(client, text, this.#router, this.#limits));
    transport.on('chunk', (bytes) => dispatchBinary(client, bytes, this.#router, this.#limits));
    transport.once('close', () => {
      const payload = onDisconnect.length > 0 ? { rooms: client.rooms } : null;
      client.destroy();
      this.#clients.delete(client);
      this.#byId.delete(client.id);
      this.#otel.recordConnection(-1, transport.kind, transport.revision);
      if (onDisconnect.length > 0) void runHooksSafe(onDisconnect, client, payload, client, 'onDisconnect');
      void this.emit('detach', client).catch((error) => this.#log.error({ err: error, event: 'listener.detach' }));
    });
    void this.emit('attach', client).catch((error) => this.#log.error({ err: error, event: 'listener.attach' }));
    return client;
  }

  #target() {
    return new Broadcast({
      registry: this.#rooms,
      clients: () => this.#clients,
      publish: null,
      cluster: null,
      log: this.#roomsLog,
      otel: this.#otel,
      codec: this.#codec,
      attachments: this.#attachments,
      serializer: (name) => this.#router.eventSerializer(name),
    });
  }

  /** The newest protocol revision this host speaks: 1 under `attachments: false` or a packet codec. */
  get revision() {
    return this.#attachments ? 2 : 1;
  }

  /** The negotiated packet codec (protocol.md#packet-codecs), or null. */
  get negotiatedCodec() {
    return this.#negotiated;
  }

  /** The payloads of a client's offer this link types from now on (protocol.md#typed-payloads). */
  agreePayloads(client, offer) {
    return agreePayloads(this.#negotiated, this.#router, client, offer);
  }

  /** Everyone in any of `rooms`, each client once. */
  to(...rooms) {
    return this.#target().to(...rooms);
  }

  /** Every attached peer, minus `clients`. */
  except(...clients) {
    return this.#target().except(...clients);
  }

  /** Every attached peer; returns the recipient count. */
  broadcast(name, data) {
    return this.#target().emit(name, data);
  }

  /** Closes every attached peer's link. */
  close() {
    // The snapshot: a close drops its client from the set on the spot.
    for (const client of this.clients) client.close();
  }

  // Mirrors RpcServer: system/introspect mounted public unless the router
  // brings its own; `introspection` is true | 'session' | false | { access, schemas }.
  #withIntrospection(router, mode) {
    const config = mode !== null && typeof mode === 'object' ? mode : { access: mode };
    const { access = true, schemas = true, snapshots = false } = config;
    if (access === false || mode === false) return router;
    if (router.getProcedure('system', '*', 'introspect')) return router;
    const system = defineRouter({
      system: {
        introspect: procedure({
          access: access === 'session' ? 'session' : 'public',
          handler: async (_context, units) =>
            this.#router.introspect(units, { schemas, snapshots: snapshots === true }),
        }),
      },
    });
    return router.merge(system);
  }
}

module.exports = { isInboundTransport, PeerHost };
