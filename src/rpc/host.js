'use strict';

// A host without a server under it: a router, a dispatcher and one Client
// per attached transport — the browser-safe subset of RpcServer, and
// deliberately not RpcServer itself. Sessions, the HTTP/REST/SSE surfaces
// and the cluster are dead weight in a page and drag node:crypto along;
// what is left is exactly what is composed here from the same modules the
// server uses: Client (client.js), handleMessage / handleBinary
// (dispatcher.js), RoomRegistry + Broadcast (rooms.js) and the router's
// introspection. The ~60 lines that mirror RpcServer's #addClient /
// #withIntrospection / #target are a conscious duplication, and the only one:
// what answers calls away from a server extends this class — a WebRTC peer
// (webrtc/host.js), the router of a worker (worker/router.js) — and says WHO
// is attached, which this file does not know.

const { agreePayloads } = require('./payloads.js');
const { Emitter, isCodec, isNegotiatedCodec, resolveGenerateId, checkLimit } = require('../utils.js');
const { createLoggerWriter, emitterWarning } = require('../logging.js');
const { createServerTelemetry } = require('../telemetry/server.js');
const { defineRouter, procedure } = require('./router.js');
const { OBSERVER_TIMEOUT, runHooksSafe } = require('../lifecycle.js');
const { normalizeEventOrder } = require('../event-order.js');
const { settingsOf } = require('./settings.js');
const { NO_KEYS, checkKeys } = require('../options.js');
const { RoomRegistry, Broadcast } = require('./rooms.js');
const {
  Client,
  DEFAULT_MAX_SUBSCRIPTIONS,
  DEFAULT_MAX_HELD_ARGS,
  DEFAULT_MAX_CALLS,
  DEFAULT_MAX_STREAMS,
  DEFAULT_MAX_STREAM_BUFFER,
  DEFAULT_STREAM_IDLE_TIMEOUT,
  DEFAULT_STREAM_HOLD_TIMEOUT,
} = require('./client.js');
const { dispatchMessage, dispatchBinary } = require('./dispatcher.js');
const { DEFAULT_META_MAX } = require('./meta.js');
const { isInboundTransport } = require('./server-transport.js');
const { ConfigError } = require('../errors.js');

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
// What a peer said of itself, where it is a bag at all: a peer's roster data,
// a page's `headers` and `meta` — anything else is nothing.
const plainOr = (value) => (value !== null && typeof value === 'object' && !Array.isArray(value) ? value : undefined);
// The method a host attaches a connection by: the extending class's to call,
// which says whose the connection is, and no part of its API.
const ATTACH = Symbol('wrpc.host.attach');

class RouterHost extends Emitter {
  #name;
  #otel;
  #router;
  #gate = null;
  #codec;
  // A codec the two ends of a connection negotiate (@alexify/wrpc/protoarray), or null.
  #negotiated = null;
  #log;
  #roomsLog;
  #rooms = new RoomRegistry();
  #clients = new Set();
  #byId = new Map();
  #limits;
  #generateId;
  #metaMax;
  #instance;
  #attachments = true;

  // `name`: whose options these are, for what is said of a wrong one.
  constructor(
    name,
    {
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
    },
  ) {
    // `logger` is false unless given, so a host's listener warning is too.
    super({ warn: emitterWarning(logger) });
    this.#name = name;
    checkKeys(rest, NO_KEYS, `${name}: options`);
    if (!router || typeof router.getProcedure !== 'function') {
      throw new ConfigError(`${name}: options.router (a Router from defineRouter) is required`);
    }
    if (codec !== null && !isCodec(codec) && !isNegotiatedCodec(codec)) {
      throw new ConfigError(
        `${name}: options.codec must provide encode(packet)/decode(text), or be a negotiated codec`,
      );
    }
    if (instanceId !== null && (typeof instanceId !== 'string' || instanceId.includes('.') || instanceId === '')) {
      throw new ConfigError(`${name}: options.instanceId must be a non-empty string without "."`);
    }
    this.#log = createLoggerWriter(logger);
    // The same server-side writer RpcServer uses: spans for the calls this
    // host answers, the connection gauge, and the rtc instruments.
    this.#otel = createServerTelemetry(telemetry);
    this.#roomsLog = this.#log.child({ component: 'rooms' });
    this.#negotiated = isNegotiatedCodec(codec) ? codec : null;
    this.#codec = codec && typeof codec.encode === 'function' && typeof codec.decode === 'function' ? codec : null;
    const ids = resolveGenerateId(generateId, name);
    this.#generateId = ids.generate;
    this.#metaMax = Number.isInteger(metaMaxBytes) && metaMaxBytes > 0 ? metaMaxBytes : DEFAULT_META_MAX;
    // Binary attachments, off under a packet codec (which owns the wire).
    this.#attachments = attachments !== false && !(codec && typeof codec.encode === 'function');
    this.#limits = {
      // Left to the dispatcher's own default when it is not given.
      maxBatch: maxBatch === undefined ? undefined : checkLimit(name, 'maxBatch', maxBatch),
      maxSubscriptions: checkLimit(name, 'maxSubscriptions', maxSubscriptions),
      maxCalls: checkLimit(name, 'maxCalls', maxCalls),
      maxStreams: checkLimit(name, 'maxStreams', maxStreams),
      maxOutboundStreams: checkLimit(name, 'maxOutboundStreams', maxOutboundStreams),
      maxStreamBuffer: checkLimit(name, 'maxStreamBuffer', maxStreamBuffer),
      streamIdleTimeout: checkLimit(name, 'streamIdleTimeout', streamIdleTimeout),
      streamHoldTimeout: checkLimit(name, 'streamHoldTimeout', streamHoldTimeout),
      observerTimeout: checkLimit(name, 'observerTimeout', observerTimeout),
      maxHeldArgs: checkLimit(name, 'maxHeldArgs', maxHeldArgs),
      attachments: this.#attachments,
      eventOrder: normalizeEventOrder(eventOrder, `${name}: options`, { out: false }),
    };
    // The prefix of every client id here; a uuid has no '.', so the id
    // parses like a server's would (instanceOfClientId). Minted by the
    // generator, so an injected one owns this id like it owns the rest.
    this.#instance = instanceId ?? ids.first;
    if (this.#instance.includes('.')) {
      const source =
        instanceId === null || instanceId === undefined
          ? 'generateId must not return'
          : 'options.instanceId must not contain';
      throw new ConfigError(`${name}: ${source} "."`);
    }
    // The host's level of the validator and serializer settings and of the
    // hooks, under every router, unit and procedure (src/rpc/settings.js).
    const settings = settingsOf(
      { validatorCompiler, serializerCompiler, validation, serializer, queueBefore },
      `${name}: options`,
      { codec: false },
    );
    this.#router = this.#withIntrospection(router, introspection).bindHost(
      { settings, hooks },
      `${name}: options.hooks`,
    );
    const disabled = this.#router.disabledHooks();
    if (disabled.length > 0) this.#log.info({ event: 'hooks.disabled', procedures: disabled });
    // The per-call auth gate: injected, never built here. A router that
    // declares `auth` with none would be checked as 3.1 did — refused
    // instead, rather than looking enforced and not being.
    if (auth !== null && !isGate(auth)) {
      throw new ConfigError(`${name}: options.auth must be a gate — createAuthGate(policy) of @alexify/wrpc/auth/gate`);
    }
    if (auth === null && this.#router.hasAuth) {
      throw new ConfigError(`${name}: the router declares auth — pass options.auth: createAuthGate(...)`);
    }
    this.#gate = auth === null ? null : auth.prepare(this.#router);
  }

  get router() {
    return this.#router;
  }

  get rooms() {
    return this.#rooms;
  }

  /** A snapshot: safe to iterate while clients come and go. */
  get clients() {
    return new Set(this.#clients);
  }

  get instanceId() {
    return this.#instance;
  }

  /** The telemetry writer (disabled-shaped when none was injected). */
  get otel() {
    return this.#otel;
  }

  getClient(id) {
    return this.#byId.get(id);
  }

  /**
   * Attaches one connection: a persistent transport that announces inbound
   * traffic as 'packet' (text) and 'chunk' (bytes) events. `meta` is a
   * buildMeta() result, `peer` what the lines about it call it, and
   * `sessionOf(client)` who it is — the pseudo-session the extending class
   * vouches for, assigned before a hook or a call sees the client; null, and
   * only access 'public' procedures answer.
   */
  [ATTACH](transport, { meta = null, peer = '', sessionOf = null } = {}) {
    if (!isInboundTransport(transport)) {
      throw new ConfigError(
        `${this.#name}.attach: a persistent transport (connection set) with write/send/error/close/on/once/off is required`,
      );
    }
    if (this.#codec) transport.codec = this.#codec;
    // Fields, not setRevision: a transport here is structural (attach).
    if (!this.#attachments) {
      transport.revision = 1;
      transport.attachments = false;
    }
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
      meta,
      metaMax: this.#metaMax,
      gate: this.#gate,
    });
    if (sessionOf !== null) client.session = sessionOf(client);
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

  /** The payloads of a client's offer its connection types from now on (protocol.md#typed-payloads). */
  agreePayloads(client, offer) {
    return agreePayloads(this.#negotiated, this.#router, client, offer);
  }

  /** Everyone in any of `rooms`, each client once. */
  to(...rooms) {
    return this.#target().to(...rooms);
  }

  /** Every attached client, minus `clients`. */
  except(...clients) {
    return this.#target().except(...clients);
  }

  /** Every attached client; returns the recipient count. */
  broadcast(name, data) {
    return this.#target().emit(name, data);
  }

  /** Closes every attached connection. */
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

module.exports = { plainOr, ATTACH, RouterHost };
