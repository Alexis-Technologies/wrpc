'use strict';

const { Emitter, isCodec, isNegotiatedCodec, codecOfType, resolveGenerateId, checkLimit } = require('../utils.js');
const { ServerTransport, buildHeaders, isOriginAllowed, readsFrames } = require('../transport.js');
const { hasTransportShape, isInboundTransport } = require('./server-transport.js');
const { SessionManager, hashToken, tokenHashOf, isRevoked } = require('./sessions.js');
const { defineRouter, procedure, isValidator, compileValue, runValidator } = require('./router.js');
const { readRaw, readMessage, Beside } = require('../raw.js');
const { Input, OBSERVER_TIMEOUT, plainExtra, runHooksSafe } = require('../lifecycle.js');
const { normalizeEventOrder } = require('../event-order.js');
const { settingsOf } = require('./settings.js');
const { checkKeys } = require('../options.js');
const { RoomRegistry, Broadcast, RoomsBackplane, BROADCAST_CHANNEL } = require('./rooms.js');
const { Cluster, instanceOfClientId } = require('./cluster.js');
const { SseChannels } = require('../sse/server.js');
const { normalizeCompression, addVary } = require('../content-encoding.js');
const {
  maxMessageOf,
  normalizeSyncCompression,
  decodeOrNull,
  createFailureReporter,
} = require('../compression/sync.js');
const { createEnvelope } = require('./envelope.js');
const { agreePayloads } = require('./payloads.js');
const { normalizeServerEncryption, wantsEncryption, SealedSocket } = require('../encryption/server.js');
const {
  FRAME_MARK,
  FRAME_ATTACHMENTS,
  FRAME_PACKET_COMPRESSED,
  FRAME_CHUNK_COMPRESSED,
  FRAME_PROTOARRAY,
  CODEC_PROTOCOL,
  CODEC_TOKEN,
  CODEC_TYPE,
  CODEC_PARAM,
  WRPC_V1,
  WRPC_V2,
  RAW_IN,
} = require('../wire.js');
const { isAttachmentsFrame, decodeAttachments } = require('../attachments.js');
// The channel header from the import-free constants module, NOT from
// sse/server.js: the string is shared, the implementation is not.
const { CHANNEL_HEADER } = require('../wire.js');
const { splitChannelRef } = require('../sse/constants.js');
const { isBackplane } = require('../scaling/index.js');
const {
  handleMessage,
  handleParsed,
  isPacketId,
  handleBinary,
  dispatchMessage,
  dispatchBinary,
  handleRpc,
  split,
  parseParams,
  DEFAULT_MAX_BATCH,
  UNKNOWN_TARGET,
  parseTarget,
} = require('./dispatcher.js');
const { checkHeader } = require('./rest.js');
const { createLoggerWriter, emitterWarning } = require('../logging.js');
const { createServerTelemetry } = require('../telemetry/server.js');
const { TRACEPARENT, TRACESTATE } = require('../telemetry/shared.js');
const {
  Context,
  Client,
  DEFAULT_MAX_SUBSCRIPTIONS,
  DEFAULT_MAX_HELD_ARGS,
  DEFAULT_MAX_CALLS,
  DEFAULT_MAX_STREAMS,
  DEFAULT_MAX_STREAM_BUFFER,
  DEFAULT_STREAM_IDLE_TIMEOUT,
  DEFAULT_STREAM_HOLD_TIMEOUT,
  buildMeta,
  decodeWith,
} = require('./client.js');
const { DEFAULT_META_MAX, declaredData } = require('./meta.js');
const { readDeclared, hostHeaders, normalizeDeclaredHeaders } = require('./handshake.js');
const { AMBIENT_HEADERS } = require('./reserved.js');
const { clip, lineLevels, levelFor, wireError } = require('./errors.js');
const { ConfigError, ArgumentError, WrpcError } = require('../errors.js');
const { createAuthGate, gateFor } = require('../auth/gate.js');
const { isInactive, sayInactive } = require('../auth/inactive.js');

// After this long an unsettled onConnect chain logs a warning: a hook that
// never resolves holds the client's dispatch (see #addClient), and the warn
// is the only trace that hang would leave.
const ONCONNECT_STALL_MS = 5_000;

// A store that was down when a connection came is asked for its session again
// by the calls that come, a growing wait apart.
const RECOVERY_BASE = 1_000;
const RECOVERY_MAX = 30_000;
// How many connections of one subject a recheck reads the rows of at once:
// a service account behind a thousand sockets is a thousand reads.
const RECHECK_CONCURRENCY = 32;

// What a connection whose session restore FAILED holds (`Client#recovery`)
// until the store answers: a session procedure is refused 503 meanwhile. It
// used to be 503 for as long as the connection lived, however soon the store
// was back. One attempt at a time, whoever asks; a sign-in made meanwhile
// stands.
const recoveryOf = (client, restore, log) => {
  let failures = 1;
  let retryAt = Date.now() + RECOVERY_BASE;
  let pending = null;
  const recovery = {
    attempt() {
      if (pending !== null) return pending;
      if (Date.now() < retryAt) return Promise.resolve();
      pending = restore().then(
        (session) => {
          if (client.recovery !== recovery) return;
          if (session !== null) return void client.holdSession(session);
          client.recovery = null;
          client.sessionUnavailable = false;
        },
        (error) => {
          pending = null;
          const retryIn = Math.min(RECOVERY_MAX, RECOVERY_BASE * 2 ** failures);
          failures++;
          retryAt = Date.now() + retryIn;
          log.debug({ err: error, event: 'session.restore', failures, retryIn });
        },
      );
      return pending;
    },
  };
  return recovery;
};

// A field of `revoke()`: absent, or a non-empty string.
const isRevokeText = (value) => value === undefined || (typeof value === 'string' && value.length > 0);

const ServerHttpTransport = ServerTransport.transport.http;
const ServerWsTransport = ServerTransport.transport.ws;
const ServerEventTransport = ServerTransport.transport.event;

// A capability refusal ("this transport cannot carry that") is part of the
// protocol conversation, not a server internal: 400-coded and exposed so
// the peer reads the actual reason instead of a masked 500.

const DEFAULT_BASE_PATH = '/api';

// The options the core owns. Every shell and adapter funnels its own option
// bag through here, so adding a core option cannot be silently dropped by
// one of the four places that construct an RpcServer.
// The keys `options.rooms` knows; anything else is a warning (see #initRooms).
// The keys `options.cors` knows. One of them is the origin allowlist, the
// only thing between a page anywhere and a WebSocket with the visitor's
// cookies on it — and a key this list does not hold is read by nothing:
// `cors: { origin: 'https://app.example' }`, the spelling of the `cors`
// package and of @fastify/cors, left the allowlist empty without a word.
const CORS_OPTION_KEYS = new Set(['origins', 'credentials', 'headers', 'metaHeaders', 'methods']);

const ROOMS_OPTION_KEYS = new Set(['epoch', 'linger', 'maxTracked', 'compression', 'encryption', 'maxMessage']);
const CLUSTER_OPTION_KEYS = new Set([
  'presenceInterval',
  'presenceTimeout',
  'requestTimeout',
  'rooms',
  'maxFetch',
  'secret',
  'identity',
  'replay',
  'maxSkew',
  'compression',
  'maxMessage',
  'encryption',
]);
const SESSIONS_OPTION_KEYS = new Set(['store', 'cookie', 'generateToken', 'transport']);
const COOKIE_OPTION_KEYS = new Set(['name', 'path', 'httpOnly', 'secure', 'sameSite', 'maxAge']);
const SSE_OPTION_KEYS = new Set([
  'retention',
  'replay',
  'heartbeat',
  'generateId',
  'retry',
  'replayBytes',
  'maxChannels',
  'maxChannelsPerAddress',
  'clientAddress',
  'compression',
]);
const HTTP_OPTION_KEYS = new Set(['compression', 'hsts']);
const INTROSPECTION_KEYS = new Set(['access', 'schemas', 'authz', 'snapshots']);
const RPC_OPTION_KEYS = new Set([
  'router',
  'sessions',
  'cors',
  'basePath',
  'logger',
  'telemetry',
  'backplane',
  'instanceId',
  'generateId',
  'introspection',
  'maxBatch',
  'maxSubscriptions',
  'maxCalls',
  'maxStreams',
  'maxOutboundStreams',
  'maxStreamBuffer',
  'streamIdleTimeout',
  'streamHoldTimeout',
  'observerTimeout',
  'maxHeldArgs',
  'sse',
  'http',
  'compression',
  'maxMessage',
  'attachments',
  'cluster',
  'rooms',
  'querystring',
  'codec',
  'metaMaxBytes',
  'declaredHeaders',
  'encryption',
  'auth',
  'hooks',
  'validatorCompiler',
  'serializerCompiler',
  'validation',
  'serializer',
  'queueBefore',
  'eventOrder',
  'acceptRpc',
  'workers',
]);

// The transport a socket attached with `meta.kind` gets: a registered
// ServerWsTransport subclass under that name ('wt' from @alexify/wrpc/wt,
// whose require registers it), the WebSocket one otherwise. hasOwn, and
// only a ws-shaped class: the table also holds http and event.
const socketTransportFor = (kind) => {
  if (typeof kind === 'string' && kind && Object.hasOwn(ServerTransport.transport, kind)) {
    const Transport = ServerTransport.transport[kind];
    if (Transport === ServerWsTransport || Transport.prototype instanceof ServerWsTransport) return Transport;
  }
  return ServerWsTransport;
};

// The REST leg's trace context arrives as REAL HTTP headers (the client's
// #restCall injects traceparent/tracestate — there is no packet on the wire
// to carry tp/ts). Mapped onto the synthetic packet's tp/ts fields, the
// ordinary extract path in the telemetry writer picks them up, so a REST
// call joins the caller's trace exactly like a packet call does.
const copyTraceHeaders = (headers, packet) => {
  const parent = headers?.traceparent;
  if (typeof parent !== 'string' || parent.length === 0) return;
  packet[TRACEPARENT] = parent;
  const state = headers.tracestate;
  if (typeof state === 'string' && state.length > 0) packet[TRACESTATE] = state;
};

const isStringList = (list) => {
  // A hole of a sparse list is skipped, as `every` skipped it.
  for (let i = 0; i < list.length; i++) if (i in list && typeof list[i] !== 'string') return false;
  return true;
};

const checkCors = (cors) => {
  if (cors === null || cors === undefined) return null;
  if (typeof cors !== 'object') throw new ConfigError('RpcServer: options.cors must be an object');
  if (Object.hasOwn(cors, 'origin')) {
    throw new ConfigError('RpcServer: options.cors.origin is not an option — the allowlist is `origins`');
  }
  const { origins } = cors;
  const valid =
    origins === undefined ||
    origins === null ||
    typeof origins === 'function' ||
    typeof origins === 'string' ||
    (Array.isArray(origins) && isStringList(origins));
  if (!valid) {
    throw new ConfigError('RpcServer: options.cors.origins must be an origin, an array of them or a function');
  }
  checkKeys(cors, CORS_OPTION_KEYS, 'RpcServer: options.cors');
  return cors;
};

/**
 * What of a shell's options is the core's; `own` are the shell's (a Set), and
 * a key that is neither's is refused in its name, `label`.
 */
const rpcOptions = (options, own, label) => {
  checkKeys(options, own.union(RPC_OPTION_KEYS), label);
  const picked = {};
  for (const key of RPC_OPTION_KEYS) {
    if (options[key] !== undefined) picked[key] = options[key];
  }
  return picked;
};

const normalizeBasePath = (basePath) => {
  if (!basePath) return '';
  let path = basePath.startsWith('/') ? basePath : `/${basePath}`;
  if (path.endsWith('/')) path = path.slice(0, -1);
  return path;
};

/**
 * The core an adapter stands on: the `rpc` it was given, or one made of its
 * options. Beside an `rpc` an option of the core's is refused — `auth` said
 * there guarded nothing — but for the ones the adapter reads itself, `reads`.
 */
const rpcOf = (options, own, reads, label) => {
  const picked = rpcOptions(options, own, label);
  const rpc = options.rpc ?? null;
  if (rpc === null) return new RpcServer(picked);
  // Read by the adapter alone, so checked here: a misspelled allowlist is an
  // open door.
  checkCors(picked.cors ?? null);
  const keys = Object.keys(picked);
  for (let i = 0; i < keys.length; i++) {
    if (reads.has(keys[i])) continue;
    throw new ConfigError(`${label}: '${keys[i]}' is an option of the RpcServer given as 'rpc': say it there`);
  }
  return rpc;
};

// `context.http` on a REST call: what the handler may read about the
// request and set on the response before it is written — the path's params
// and the query among it, for a hook that runs before the args are parsed.
const httpReply = (call, method, transport, params, query) => ({
  method,
  url: call.url ?? '/',
  headers: call.headers ?? {},
  params,
  query,
  setHeader: (name, value) => transport.setHeader(name, value),
  status: (code) => transport.setStatus(code),
});

// The credential of an endpoint's call, under the per-call auth: a request
// says in its Authorization header what a packet says in `auth`. Null where
// the session carrier read that very token: it is the caller's already.
const bearerOf = (client, headers) => {
  const value = client.gate ? headers?.authorization : undefined;
  if (typeof value !== 'string' || !/^bearer ./i.test(value)) return null;
  const token = value.slice('bearer '.length);
  return token === client.session?.token || token === client.unknownToken ? null : token;
};

// What the rights of an ask read its data by, as those of a call read args.
const askExtra = (data) => plainExtra({ transport: 'cluster', part: 'data', args: data });

// The check of one part of what a cluster ask carries: a validator as it is
// given, a JSON Schema by the server's compiler. A schema with nobody to
// compile it is refused where it is declared: a check that looks made and is
// not.
const ASK_PARTS = { __proto__: null, data: 'Invalid data', returns: 'Invalid answer' };
const askCheck = (compiler, name, part, schema) => {
  const label = `Cluster.respond('${name}')`;
  const what = `schema.${part}`;
  const named = ASK_PARTS[part];
  if (isValidator(schema)) {
    return async (value) => {
      try {
        return await runValidator(schema, value);
      } catch (error) {
        throw new WrpcError(`${named}: ${error?.message ?? error}`, {
          code: 400,
          details: error?.details,
          cause: error,
        });
      }
    };
  }
  if (typeof schema !== 'object' || schema === null) {
    throw new ConfigError(`${label}: ${what} must be a JSON Schema or a validator`);
  }
  if (typeof compiler !== 'function') {
    throw new ConfigError(`${label}: ${what} needs a validatorCompiler on the server`);
  }
  return compileValue(compiler, schema, { target: name, label, what, named });
};

const switchedOff = () => new WrpcError('RPC is switched off', { code: 503, expose: true });

// A query parameter that names one thing, where it was given twice.
const lastOf = (value) => (Array.isArray(value) ? value[value.length - 1] : value);

// What a route of a host's answers with, the host's own headers aside: CORS
// and the rest of the security headers are the application's there.
const ROUTE_HEADERS = Object.freeze({ 'Content-Type': 'application/json; charset=utf-8' });

// A body that says nothing is none: null for the hooks and the parse alike.
const rawBody = (body) => (body === undefined || body === null || body.length === 0 ? null : body);

// The payload of a route a host matched: the bytes it kept, the value it
// parsed — for which a hook that still asks is handed its JSON, or null
// where a parser of the host's read something that is none — or both.
// `decode`: what the value stands for under a body codec.
const givenInput = ({ body, source }, form, params, query, decode) => {
  if (body.format !== undefined && body.raw !== undefined) {
    const read = () => ({ params, query, body: decode(body.value) });
    const input = Input.read('body', form, rawBody(body.raw), read);
    input.source = source;
    return input;
  }
  if (body.format === undefined) {
    // One the host refused to read is refused here, whatever a hook answers.
    const refused = () => {
      throw body.refused;
    };
    const input = Input.raw('body', body.refused ? { ...form, parse: refused } : form, rawBody(body.raw));
    input.source = source;
    return input;
  }
  const args = { params, query, body: body.value };
  const shape = { ...form, format: body.format, encode: (value) => JSON.stringify(value.body) ?? null };
  const input = body.format === 'parsed' ? Input.absent('body', shape, args) : Input.parsed('body', shape, args);
  input.source = source;
  return input;
};

// `message`, which its host read out of `text`, with the text of each payload
// beside it (Beside in src/raw.js). One of another shape by now is the
// application's altogether: its payloads are written anew for whoever asks.
const besideOf = (message, text) => {
  const raw = readRaw(text);
  if (raw === undefined || Array.isArray(raw) !== Array.isArray(message)) return message;
  const packets = Array.isArray(message) ? message : [message];
  const texts = Array.isArray(raw) ? raw : [raw];
  if (packets.length !== texts.length) return message;
  for (let i = 0; i < packets.length; i++) {
    if (typeof packets[i] === 'object' && packets[i] !== null) packets[i][RAW_IN] = new Beside(texts[i][RAW_IN]);
  }
  return message;
};

// The args of a declared route whose body is JSON and came as it arrived:
// nearly every REST call, so its form is made once, not per request.
const JSON_ROUTE = Object.freeze({
  format: 'json',
  encode: null,
  parse: (raw, { params, query }) => ({
    params,
    query,
    // The literal `null` is a body like any other, and says nothing.
    body: raw === null || raw.length === 0 ? undefined : (JSON.parse(bodyText(raw)) ?? undefined),
  }),
});

// The payload of a REST call, `{ params, query, body }` for a declared route
// and one bag of the query and the body for the conventional one. Parsed in
// the call's Parsing stage, after routing and access (handleRpc): a caller
// the procedure refuses is not parsed for, and a preParsing hook sees the
// body as it arrived. One that does not parse — JSON or the rest codec's —
// is the caller's malformed input: 400 in REST shape, never a handler that
// runs on nothing.
const restInput = ({ route, given, body, params, query, typed, restCodec }) => {
  if (route && given === null && !restCodec) {
    const input = Input.raw('body', JSON_ROUTE, body);
    input.given = { params, query };
    return input;
  }
  const read = (raw) => {
    if (typed !== null) return typed.decode(JSON.parse(bodyText(raw)));
    return restCodec ? restCodec.decode(raw) : JSON.parse(bodyText(raw));
  };
  const decodeBody = (raw, fallback) => {
    if (raw === null || raw.length === 0) return fallback;
    const value = read(raw);
    return restCodec ? value : (value ?? fallback);
  };
  // What a host parsed of a body whose codec writes JSON is that codec's
  // still to read.
  const decode = (value) => (restCodec ? decodeBody(Buffer.from(JSON.stringify(value)), undefined) : value);
  let format = 'json';
  if (typed !== null) format = 'typed';
  else if (restCodec) format = 'codec';
  if (route) {
    const form = { format, encode: null, parse: (raw) => ({ params, query, body: decodeBody(raw, undefined) }) };
    return given === null ? Input.raw('body', form, body) : givenInput(given, form, params, query, decode);
  }
  const form = { format, encode: null, parse: (raw) => ({ ...query, ...decodeBody(raw, null) }) };
  if (given === null) return Input.raw('body', form, body);
  const { value } = given.body;
  if (body !== null) return Input.read('body', form, body, () => ({ ...query, ...decode(value) }));
  return Input.parsed('body', { ...form, encode: JSON.stringify }, { ...query, ...value });
};

// A body its host has parsed already (fastify's JSON), rather than read.
const isParsedBody = (body) => typeof body === 'object' && body !== null && !ArrayBuffer.isView(body);

// The text of a body: a Buffer's own toString — JSON.parse reaches it
// through ToPrimitive, ~100 ns slower on a call packet for the same string
// (bench/http-call.js) — and the bytes a hook may have answered.
const bodyText = (body) => {
  if (typeof body === 'string') return body;
  const bytes = Buffer.isBuffer(body) ? body : Buffer.from(body.buffer, body.byteOffset, body.byteLength);
  return bytes.toString();
};

// Engine-agnostic RPC core: no node:http imports on the request path.
// What a REST body's Content-Type names of a typed body — its schema's id
// (`application/x-protoarray; schema=<id>`) — or null; and whether an Accept
// asks for one (protocol.md#rest-bodies).
const SCHEMA_PARAM = /;\s*schema=([\w.-]+)/i;
const schemaOfType = (type) => {
  if (typeof type !== 'string' || !type.startsWith(CODEC_TYPE)) return null;
  const found = SCHEMA_PARAM.exec(type);
  return found === null ? null : found[1];
};
const acceptsCodec = (accept) => typeof accept === 'string' && accept.includes(CODEC_TYPE);

// Sockets come in through attachSocket (any WrpcSocket-shaped engine
// connection), HTTP calls through handleHttpCall (an abstract call
// description), worker ports through attachPort.
class RpcServer extends Emitter {
  #router;
  #sessions;
  #rooms;
  #backplane = null;
  #cluster = null;
  #instance;
  #cors;
  #basePath;
  #log;
  #roomsLog;
  #sseLog;
  #otel;
  #limits;
  #generateId;
  #sse = null;
  // The normalized `http.compression` option, or null (off, the default).
  #compression = null;
  // `http.hsts`: undefined (the default header), a value of the
  // application's, or false for none — passed to buildHeaders as it is.
  #hsts = undefined;
  #compressionFailed;
  #httpFailed;
  // The same for an answer of a batch nobody could write.
  #httpUnwritable;
  // The largest inflated client frame accepted on a socket (the Node ws
  // client's per-message compression, negotiated on ping/pong).
  #maxMessage;
  #querystring = null;
  #metaMax = DEFAULT_META_MAX;
  #declared = null;
  // Session encryption (@alexify/wrpc/encryption), normalized; null when off.
  #encryption = null;
  // Its per-request half: sealed HTTP calls unwrapped before routing.
  #sealing = null;
  #codec = null;
  // A codec the two ends negotiate per connection (@alexify/wrpc/protoarray),
  // or null: each connection opens its own (`openCodec`).
  #negotiated = null;
  #codecLists = null;
  #codecOption = null;
  #restCodec = null;
  // Binary attachments (src/attachments.js): on by default, `attachments:
  // false` sends every packet as JSON as revision 1 did.
  #attachments = true;
  // The connections turned away already (#turnAway).
  #turned = new WeakSet();
  // `revision.mismatch` is a configuration error, the same on every
  // connection: said once at warn, then at debug.
  #mismatchSaid = false;
  #draining = false;
  #clients = new Set();
  #byId = new Map();
  // The per-call auth gate (src/auth/gate.js): built when `auth` or any level
  // of the router's policy was set, null otherwise — the 3.1 path.
  #gate = null;
  // `introspection: { authz: true }`: introspection carries each method's
  // effective `auth.authz`, which the gate resolves.
  #introspectAuthz = false;
  #bareGate = null;
  // The level of a line about a cluster ask refused on this node: another
  // node can ask in a loop.
  #askLevels = lineLevels();
  // The server's own validatorCompiler: what a cluster responder's schema is
  // compiled by.
  #compiler = null;
  /**
   * The seams of a host framework with requests of its own (the fastify
   * plugin sets both; null elsewhere). `viewRequest(request, call)`: what
   * `context.request` shows of the host's request a call came with.
   * `handshake(info)`: a handshake that is no request of the host's — a
   * WebTransport session — run through its hooks.
   */
  viewRequest = null;
  /**
   * Set by whoever runs several servers behind one port — a group of worker
   * threads: `opened(id)` and `closed(id)` hear of this one's event streams,
   * and `forward(id, call)` has another one answer a POST for a stream of
   * its own, false where nobody holds it (src/worker/shared.js).
   */
  streamHost = null;
  handshake = null;
  // `acceptRpc`: whether packets are taken at all. Its declared REST routes
  // are not RPC, and answer either way.
  #acceptRpc = true;

  constructor(options = {}) {
    super({ warn: emitterWarning(options.logger) });
    checkKeys(options, RPC_OPTION_KEYS, 'RpcServer: options');
    checkKeys(options.sessions, SESSIONS_OPTION_KEYS, 'RpcServer: options.sessions');
    checkKeys(options.sessions?.cookie, COOKIE_OPTION_KEYS, 'RpcServer: options.sessions.cookie');
    checkKeys(options.cluster, CLUSTER_OPTION_KEYS, 'RpcServer: options.cluster');
    checkKeys(options.sse, SSE_OPTION_KEYS, 'RpcServer: options.sse');
    checkKeys(options.http, HTTP_OPTION_KEYS, 'RpcServer: options.http');
    checkKeys(options.introspection, INTROSPECTION_KEYS, 'RpcServer: options.introspection');
    const {
      router,
      sessions,
      cors = null,
      basePath = DEFAULT_BASE_PATH,
      logger = globalThis.console,
      telemetry = null,
      backplane = null,
      instanceId = null,
      generateId = null,
      introspection = true,
      maxBatch = DEFAULT_MAX_BATCH,
      maxSubscriptions = DEFAULT_MAX_SUBSCRIPTIONS,
      maxCalls = DEFAULT_MAX_CALLS,
      maxStreams = DEFAULT_MAX_STREAMS,
      maxOutboundStreams = DEFAULT_MAX_STREAMS,
      maxStreamBuffer = DEFAULT_MAX_STREAM_BUFFER,
      streamIdleTimeout = DEFAULT_STREAM_IDLE_TIMEOUT,
      streamHoldTimeout = DEFAULT_STREAM_HOLD_TIMEOUT,
      observerTimeout = OBSERVER_TIMEOUT,
      maxHeldArgs = DEFAULT_MAX_HELD_ARGS,
      sse = {},
      http = {},
      compression = null,
      maxMessage,
      attachments = true,
      cluster = {},
      rooms = {},
      querystring = null,
      codec = null,
      metaMaxBytes = DEFAULT_META_MAX,
      declaredHeaders = null,
      encryption,
      auth,
      hooks = null,
      validatorCompiler,
      serializerCompiler,
      validation,
      serializer,
      queueBefore,
      eventOrder,
      acceptRpc = true,
      workers = null,
    } = options;
    // The host's level of the validator and serializer settings and of the
    // hooks (src/rpc/settings.js): under every router, unit and procedure.
    // `codec` is this host's packet codec, not a setting.
    const hostSettings = settingsOf(
      { validatorCompiler, serializerCompiler, validation, serializer, queueBefore },
      'RpcServer: options',
      { codec: false },
    );
    this.#compiler = hostSettings?.validatorCompiler ?? null;
    if (typeof acceptRpc !== 'boolean' && typeof acceptRpc !== 'function') {
      throw new ConfigError('RpcServer: options.acceptRpc must be a boolean or a function that answers one');
    }
    this.#acceptRpc = acceptRpc;
    if (workers !== null && typeof workers.runner !== 'function') {
      throw new ConfigError('RpcServer: options.workers must come from createWorkers(), or be host.workers');
    }
    // The cap on peer-declared metadata (the ws wrpc_h query parameter and
    // the per-packet meta field), measured on the encoded input.
    this.#metaMax = Number.isInteger(metaMaxBytes) && metaMaxBytes > 0 ? metaMaxBytes : DEFAULT_META_MAX;
    // Opt-in allowlist of the names a ws handshake may DECLARE (beside the
    // deny list, which always applies): `['authorization']` for a deployment
    // whose handlers read nothing else from a declaration.
    this.#declared = normalizeDeclaredHeaders(declaredHeaders, 'RpcServer: options');
    this.#encryption = normalizeServerEncryption(encryption, 'RpcServer: options');
    if (!router || typeof router.getProcedure !== 'function') {
      throw new ConfigError('RpcServer: options.router (a Router from defineRouter) is required');
    }
    if (backplane && !isBackplane(backplane)) {
      throw new ConfigError('RpcServer: options.backplane does not implement the backplane contract');
    }
    // Pluggable query-string codec (qs and friends). Structural: anything
    // with parse(str) -> object. The default is the prototype-safe
    // URLSearchParams path in parseParams; an injected parser takes over
    // prototype-pollution responsibility (documented).
    if (querystring !== null && typeof querystring.parse !== 'function') {
      throw new ConfigError('RpcServer: options.querystring must provide a parse(text) function');
    }
    if (codec !== null && !isCodec(codec) && !isNegotiatedCodec(codec)) {
      throw new ConfigError(
        'RpcServer: options.codec must provide encode(packet)/decode(text), a rest section, or both — or be a negotiated codec (protoarrayCodec)',
      );
    }
    this.#log = createLoggerWriter(logger);
    this.#otel = createServerTelemetry(telemetry);
    if (this.#encryption !== null) {
      const log = this.#log.child({ component: 'encryption' });
      this.#sealing = this.#encryption.http({
        log,
        // What the connection says about the sender is not the sender's to
        // declare inside a sealed request (reserved.js; handed over because
        // src/encryption/ never requires src/rpc/).
        reserved: AMBIENT_HEADERS,
        // One bare status for every refusal; WHICH check it was is for the log.
        // `quiet`: the sealing already said it, rate-limited (a replay cache
        // full of live entries refuses a flood, and a line per request is
        // the flood's second victim).
        refuse: (call, headers, status, reason, quiet = false) => {
          if (!quiet) log.warn({ event: 'encryption.refused', reason, kind: 'http' });
          this.#otel.recordEncryption(reason, 'http');
          this.#otel.recordCall(UNKNOWN_TARGET, 'error', status);
          new ServerHttpTransport(call, { headers }).error(status);
        },
      });
    }
    // Built once here rather than per broadcast or per channel: Broadcast is
    // constructed on every to()/except()/broadcast().
    this.#roomsLog = this.#log.child({ component: 'rooms' });
    this.#sseLog = this.#log.child({ component: 'sse' });
    // One reporter for every carrier this core compresses on: a codec that
    // threw is counted each time and said once (see createFailureReporter).
    this.#compressionFailed = createFailureReporter(this.#log.child({ component: 'compression' }), this.#otel);
    this.#httpFailed = (coding, error) => this.#compressionFailed('http', 'encode', coding, error);
    this.#httpUnwritable = (id, error) => {
      this.#log[levelFor(this, 'answer.unwritable')]({ event: 'answer.unwritable', id: clip(id), err: error });
    };
    this.#sessions = new SessionManager(sessions, this.#log.child({ component: 'sessions' }), this.#otel);
    // Session encryption is for where TLS ends before the data does — and
    // there a cookie is the wrong credential: it stays on the OUTER request
    // by construction (script cannot set HttpOnly), on every transport, read
    // by the very terminator the encryption exists to keep out. Said once,
    // at construction; bearerTransport()/payloadTransport() carry the
    // credential inside the channel.
    if (this.#encryption !== null && this.#sessions.transport.ambient === true) {
      this.#log.warn({ event: 'encryption.ambient-session' });
    }
    this.#cors = checkCors(cors, this.#log);
    this.#basePath = normalizeBasePath(basePath);
    // Resolved before #instance, because an omitted instanceId is minted BY
    // the generator: a user who injected one gets it used for every id the
    // server mints, the routing prefix included, not for all of them but one.
    const ids = resolveGenerateId(generateId, 'RpcServer');
    this.#generateId = ids.generate;
    this.#instance = instanceId ?? ids.first;
    // The dot separates the instance prefix from the rest of a client id
    // (`<instanceId>.<generateId()>`), so an instance name carrying one
    // would make every one of its client ids parse to the wrong address.
    // Checked after the mint, so a generator that answers a dotted id is
    // refused by the same rule as a hand-passed one — and named as the
    // option that actually produced it.
    if (`${this.#instance}`.includes('.')) {
      const source = instanceId === null ? 'generateId must not return' : 'options.instanceId must not contain';
      throw new ConfigError(`RpcServer: ${source} "."`);
    }
    this.#querystring = querystring;
    if (typeof http !== 'object' || http === null) throw new ConfigError('RpcServer: options.http must be an object');
    // gzip on packet-mode and REST answers for peers that ask for it — off
    // unless the app turns it on; the SSE half has its own under `sse`.
    this.#compression = normalizeCompression(http.compression, 'RpcServer: options.http');
    if (http.hsts !== undefined && http.hsts !== false) {
      checkHeader('Strict-Transport-Security', http.hsts, 'RpcServer: options.http.hsts');
    }
    this.#hsts = http.hsts;
    // Two halves, two fields: #codec is the PACKET codec (ws/http/sse/worker
    // frames — a rest-only codec leaves packet mode JSON), #restCodec the
    // REST body codec. The raw option survives for the public getter.
    this.#codecOption = codec;
    this.#negotiated = isNegotiatedCodec(codec) ? codec : null;
    this.#codec =
      this.#negotiated === null && codec && typeof codec.encode === 'function' && typeof codec.decode === 'function'
        ? codec
        : null;
    this.#restCodec = codec?.rest ?? null;
    // `compression` here is the SOCKET side: accepting per-message
    // compressed frames from a Node ws client that negotiated them. Off by
    // default, like the http/sse/rooms/cluster halves; rides in the limits
    // bag so the dispatcher's ping handler sees it.
    this.#attachments = attachments !== false;
    // A static packet codec owns the wire: attachments are its business, not
    // ours. A negotiated one speaks revision 2 — its connections carry bytes
    // as attachments frames whose header is its own wire.
    if (this.#codec) this.#attachments = false;
    this.#limits = {
      maxBatch: checkLimit('RpcServer', 'maxBatch', maxBatch),
      maxSubscriptions: checkLimit('RpcServer', 'maxSubscriptions', maxSubscriptions),
      maxCalls: checkLimit('RpcServer', 'maxCalls', maxCalls),
      maxStreams: checkLimit('RpcServer', 'maxStreams', maxStreams),
      maxOutboundStreams: checkLimit('RpcServer', 'maxOutboundStreams', maxOutboundStreams),
      maxStreamBuffer: checkLimit('RpcServer', 'maxStreamBuffer', maxStreamBuffer),
      streamIdleTimeout: checkLimit('RpcServer', 'streamIdleTimeout', streamIdleTimeout),
      streamHoldTimeout: checkLimit('RpcServer', 'streamHoldTimeout', streamHoldTimeout),
      observerTimeout: checkLimit('RpcServer', 'observerTimeout', observerTimeout),
      maxHeldArgs: checkLimit('RpcServer', 'maxHeldArgs', maxHeldArgs),
      compression: normalizeSyncCompression(compression, 'RpcServer: options'),
      attachments: this.#attachments,
      // How the events of one connection wait for each other's hooks. What a
      // server sends has no hooks, so only the inbound half is an option.
      eventOrder: normalizeEventOrder(eventOrder, 'RpcServer: options', { out: false }),
    };
    this.#maxMessage = maxMessageOf(maxMessage, 'RpcServer');
    this.#router = this.#withIntrospection(router, introspection).bindHost(
      { settings: hostSettings, hooks, workers },
      'RpcServer: options.hooks',
    );
    const disabled = this.#router.disabledHooks();
    if (disabled.length > 0) this.#log.info({ event: 'hooks.disabled', procedures: disabled });
    this.#gate = gateFor(auth, this.#router, {
      level: 'server',
      label: 'RpcServer: options',
      sessions: this.#sessions,
    });
    if (this.#gate !== null) {
      const idle = [];
      for (const { label, levels } of this.#router.authLevels()) {
        if (isInactive(levels, this.#gate.levels)) idle.push(label);
      }
      sayInactive(this.#log, idle);
    }
    // Checked now rather than on the first introspect: a policy that cannot
    // travel as JSON is a definition error, named here.
    if (this.#introspectAuthz && this.#gate !== null) this.#gate.checkAuthz(this.#router);
    this.#initRooms(backplane, cluster, rooms);
    // A channel's client is built from the GET that opened the stream, so it
    // restores the session from that request's cookie the way attachSocket
    // does — otherwise a browser holding a valid cookie starts the channel
    // anonymous and every `access: 'session'` procedure on it answers 403.
    const addClient = (transport, call) => {
      const { restore, meta } = this.#identify(call, false, this.#sseLog);
      const client = this.#addClient(transport, restore, meta);
      client.hostRequest = call.hostRequest ?? null;
      return client;
    };
    // The identity a request presents, bound to a channel at creation and
    // required again on every re-attach and channel POST — the id alone
    // must never be enough to act as the channel's session.
    const channelKey = (headers) => this.#requestKey(headers);
    this.#sse =
      sse === false
        ? null
        : new SseChannels({
            generateId: this.#generateId,
            ...sse,
            log: this.#sseLog,
            otel: this.#otel,
            addClient,
            channelKey,
            observe: (id, isOpen) => (isOpen ? this.streamHost?.opened(id) : this.streamHost?.closed(id)),
          });
  }

  #initRooms(backplane, clusterOptions, roomsOptions = {}) {
    // The cluster exists with or without a backplane — without one every
    // operation degrades to its local half, so application code written
    // against `server.cluster` never branches on the deployment.
    // `cluster: false` opts out of the cluster layer HONESTLY (it used to
    // be silently ignored): the Cluster is built without the backplane, so
    // presence replication, commands and asks degrade to their local
    // halves, while the rooms backplane below is untouched.
    const enabled = clusterOptions !== false;
    // Envelope compression on the backplane, per layer and off by default:
    // a string carrier, so a compressed envelope rides as base64 under a
    // marker — and unlike the socket carriers there is no negotiation, so
    // every instance must run it (documented as a two-step rollout).
    const clusterLog = this.#log.child({ component: 'cluster' });
    // `encryption` seals what compression left, per layer as well, under a
    // shared keyring (./envelope.js): Redis and whoever operates it then
    // carry ciphertext. Off by default; the rollout is three deploys.
    const clusterEnvelope = enabled
      ? createEnvelope({
          compression: clusterOptions?.compression,
          encryption: clusterOptions?.encryption,
          maxMessage: maxMessageOf(clusterOptions?.maxMessage, 'RpcServer: options.cluster'),
          name: 'RpcServer: options.cluster',
          layer: 'cluster',
          event: 'cluster',
          log: clusterLog,
          failed: (direction, codec, error) => this.#compressionFailed('cluster', direction, codec, error),
        })
      : null;
    const cluster = new Cluster({
      backplane: enabled ? backplane : null,
      instance: this.#instance,
      local: this.#clusterOps(),
      log: clusterLog,
      otel: this.#otel,
      generateId: this.#generateId,
      options: enabled ? { ...clusterOptions, envelope: clusterEnvelope, attachments: this.#attachments } : {},
    });
    this.#cluster = cluster;
    // `onSubscribe`/`onUnsubscribe` fire on a room's FIRST member and its
    // last, which is exactly where a live-room gauge moves — so the
    // instrument rides the callbacks that already exist rather than costing
    // the hot join/leave path anything.
    const countRoom = (delta) => this.#otel.recordRooms(delta);
    // `rooms.backplane` has a word of its own: the one spelling that reads as
    // if it worked (the backplane is a top-level option) and did nothing.
    if (roomsOptions !== null && typeof roomsOptions === 'object') {
      if (roomsOptions.backplane !== undefined) {
        throw new ConfigError(
          'RpcServer: options.rooms.backplane is not an option — pass the backplane as options.backplane',
        );
      }
      checkKeys(roomsOptions, ROOMS_OPTION_KEYS, 'RpcServer: options.rooms');
    }
    // Built before the no-backplane return, so `rooms.compression` and
    // `rooms.encryption` are validated where they are written even on an
    // instance that has no backplane to use them on (a codec name the
    // platform lacks, a keyring that is not one) — the cluster options were
    // already checked that way.
    const envelope = createEnvelope({
      compression: roomsOptions?.compression,
      encryption: roomsOptions?.encryption,
      maxMessage: maxMessageOf(roomsOptions?.maxMessage, 'RpcServer: options.rooms'),
      name: 'RpcServer: options.rooms',
      layer: 'rooms',
      event: 'backplane',
      log: this.#roomsLog,
      failed: (direction, codec, error) => this.#compressionFailed('rooms', direction, codec, error),
    });
    if (!backplane) {
      this.#rooms = new RoomRegistry({
        onSubscribe: () => countRoom(1),
        onUnsubscribe: () => countRoom(-1),
      });
      return;
    }
    const broadcast = this.#negotiated?.broadcast ?? null;
    const binder = new RoomsBackplane({
      backplane,
      instance: this.#instance,
      log: this.#roomsLog,
      linger: roomsOptions?.linger,
      maxTracked: roomsOptions?.maxTracked,
      envelope,
      pack: broadcast === null ? null : (event) => this.#packBroadcast(broadcast, event),
      unpack: broadcast === null ? null : (message) => this.#unpackBroadcast(broadcast, message),
      // The producer-restart marker a resume cursor is validated against.
      // Accepted by RoomsBackplane all along; forwarded (and declared) only
      // now, so a deployment that pins it across restarts finally can.
      epoch: roomsOptions?.epoch,
      // Loss made visible: a jump in a publisher's sequence is logged and
      // counted, so a broker that drops envelopes shows up in dashboards
      // instead of in a bug report about a message nobody received.
      // The log line names the channel; the metric carries only its KIND
      // — a room name is peer-chosen and unbounded, and a label with an
      // unbounded set of values is a cardinality bomb in any metrics
      // backend. Computed here, in the Node-only core: the writer is
      // bundled into the webrtc browser entry.
      onGap: ({ channel, instance, missed }) => {
        this.#roomsLog.warn({ event: 'backplane.gap', channel, instance, missed });
        this.#otel.recordBackplaneGap(channel === BROADCAST_CHANNEL ? 'broadcast' : 'room', missed);
      },
      // A replayed event is delivered LOCALLY: publishing it again would
      // bounce it between instances forever.
      deliver: (rooms, name, data, unreliable = false) => {
        const target = rooms ? this.#target().to(...rooms) : this.#target();
        target.local().emit(name, data, unreliable ? { unreliable: true } : null);
      },
    });
    this.#backplane = binder;
    this.#rooms = new RoomRegistry({
      onSubscribe: (room) => {
        countRoom(1);
        binder.joinRoom(room);
      },
      onUnsubscribe: (room) => {
        countRoom(-1);
        binder.leaveRoom(room);
      },
      // Every membership change is a presence delta; the periodic snapshot
      // corrects whatever the broker drops.
      onJoin: (room) => cluster.delta(room, 1),
      onLeave: (room) => cluster.delta(room, -1),
    });
    binder.start();
    cluster.start();
  }

  // The seam the cluster reaches this node's clients through: selectors and
  // descriptors here, correlation and channels there.
  #clusterOps() {
    const select = (selector = {}) => {
      if (typeof selector.id === 'string') {
        const client = this.#byId.get(selector.id);
        if (!client) return [];
        // id AND room: the room is a condition on that one client, not a
        // second population — an addressed relay bounded by a membership.
        if (typeof selector.room === 'string' && !client.in(selector.room)) return [];
        return [client];
      }
      if (typeof selector.room === 'string') return Array.from(this.#rooms.members(selector.room));
      // Persistent connections only: a per-request HTTP client is not a
      // peer anyone means to enumerate, join or disconnect. Filtered while
      // collecting — Array.from().filter() built the whole client list first
      // and then threw most of it away.
      const persistent = [];
      for (const client of this.#clients) if (client.persistent) persistent.push(client);
      return persistent;
    };
    return {
      count: (room) => this.#rooms.count(room),
      snapshot: () => {
        // No prototype: a room is named by whoever joins it, and on a plain
        // object `rooms['__proto__'] = 1` sets nothing — the room was missing
        // from every other node's count.
        const rooms = { __proto__: null };
        const names = this.#rooms.list();
        for (let i = 0; i < names.length; i++) rooms[names[i]] = this.#rooms.count(names[i]);
        let clients = 0;
        for (const client of this.#clients) if (client.persistent) clients++;
        return { rooms, clients };
      },
      // One pass: the filter+map chain allocated an intermediate array on top
      // of the one select() already built.
      descriptors: (selector) => {
        const selected = select(selector);
        const out = [];
        for (let i = 0; i < selected.length; i++) {
          const client = selected[i];
          if (!client.persistent) continue;
          const rooms = [];
          for (const room of client.rooms) rooms.push(room);
          out.push({
            id: client.id,
            instance: this.#instance,
            rooms,
            data: client.data,
            transport: client.transportKind,
            session: Boolean(client.session),
          });
        }
        return out;
      },
      join: (selector, rooms) => {
        if (!Array.isArray(rooms)) return;
        const selected = select(selector);
        for (let i = 0; i < selected.length; i++) {
          for (let j = 0; j < rooms.length; j++) selected[i].join(rooms[j]);
        }
      },
      leave: (selector, rooms) => {
        if (!Array.isArray(rooms)) return;
        const selected = select(selector);
        for (let i = 0; i < selected.length; i++) {
          for (let j = 0; j < rooms.length; j++) selected[i].leave(rooms[j]);
        }
      },
      disconnect: (selector) => {
        const selected = select(selector);
        for (let i = 0; i < selected.length; i++) selected[i].close();
      },
      // The local leg of a revocation (Cluster#revoke): the hashes and the
      // subject it names, ended on this instance's connections.
      revoke: (spec) => this.#revokeHere(spec),
      // The local leg of a recheck (Cluster#recheck): never rejects.
      recheck: (spec) => this.#recheckHere(spec),
      // The local leg of Cluster.send / RpcServer.sendTo: a per-request HTTP
      // client cannot receive one, and is skipped the way Broadcast skips it.
      event: (selector, name, data) => {
        const selected = select(selector);
        for (let i = 0; i < selected.length; i++) if (selected[i].persistent) selected[i].sendEvent(name, data);
      },
      // The remote leg of a broadcast ask: LOCAL delivery only — the
      // question already reached every other node as its own request. An
      // ARRAY of rooms is a narrowing even when empty (to() with no rooms
      // reaches nobody); only null means "everyone" — collapsing [] into
      // the all-clients target would resurrect the WHERE-id-IN-() mistake
      // for any envelope arriving with rooms: [] on the wire.
      ask: (rooms, name, data, timeout, onCount) => {
        const target = Array.isArray(rooms) ? this.#target().to(...rooms) : this.#target();
        return target.local().ask(name, data, { timeout, onCount });
      },
      // On behalf of a caller (Cluster#respond under identity 'principal'):
      // the principal an ask carried, checked by this instance's gate.
      admit: (name, principal, auth, from, data) => this.#admitPrincipal(name, principal, auth, from, data),
      authorize: (admitted, auth, from, data) => this.#authorizePrincipal(admitted, auth, from, data),
      // The check of one part of a responder's schema, by this server's
      // level of the settings.
      check: (name, part, schema) => askCheck(this.#compiler, name, part, schema),
    };
  }

  // The gate of the asks of other nodes: the server's, or — where it has none
  // and a responder asks a right all the same — one with no level of its own.
  get #askGate() {
    this.#bareGate ??= this.#gate ?? createAuthGate(undefined);
    return this.#bareGate;
  }

  // A principal another node asserted, under this server's level of the auth
  // policy and the responder's: the gate's own admission, whose functions are
  // handed `{ method, cluster: true, from, principal, state }` where a call
  // hands its Context — `state` made here, never read off the wire, so that a
  // function which leaves what it loaded there serves an ask as it is. What a
  // function threw stays in this node's log.
  async #admitPrincipal(name, principal, auth, from, data) {
    const asserted =
      principal !== null && typeof principal === 'object' && !Array.isArray(principal) ? principal : null;
    const context = { method: name, cluster: true, from, principal: asserted, state: {} };
    const host = { log: this.#log, otel: this.#otel };
    const refused = () => this.#askGate.admitPrincipal(host, context, asserted, auth, askExtra(data));
    return { context, error: await this.#refusedAsk(name, from, refused) };
  }

  // The second half of it, once the ask's data is checked.
  async #authorizePrincipal({ context }, auth, from, data) {
    const host = { log: this.#log, otel: this.#otel };
    const refused = () => this.#askGate.authorizePrincipal(host, context, auth, data, askExtra(data));
    return await this.#refusedAsk(context.method, from, refused);
  }

  // What the asking node is told of a refusal — `<code> <reason>` — or null
  // for an ask that may go on.
  async #refusedAsk(name, from, ask) {
    const entry = { event: 'cluster.ask.refused', name: clip(name), from: clip(from) };
    let refused = null;
    try {
      refused = await ask();
    } catch (error) {
      this.#log.warn({ ...entry, err: error, code: 500 });
      return '500 authentication failed';
    }
    if (refused === null) return null;
    const { code, message, details } = refused;
    this.#log[this.#askLevels(`${code}`)]({ ...entry, code, reason: details?.reason });
    return `${code} ${details?.reason ?? message}`;
  }

  /** Cluster-wide presence, introspection and node-to-node messaging. */
  get cluster() {
    return this.#cluster;
  }

  /** The local client with this id; undefined when not on this instance. */
  getClient(id) {
    return this.#byId.get(id);
  }

  /**
   * One event to one client by id, on this instance or — through the
   * cluster's addressed command — on the instance its id names. `room`
   * narrows delivery to a client still in that room. Returns true when
   * the event was delivered locally or handed to the backplane, false when
   * it is known not to be deliverable (unknown local id, non-persistent
   * client, not in `room`, or a foreign id with no backplane). Bytes in
   * `data` cross to the other instance as bytes — a binary envelope, as a
   * room event's do.
   */
  sendTo(clientId, name, data, options = {}) {
    if (typeof clientId !== 'string' || clientId.length === 0) {
      throw new ArgumentError('sendTo: clientId must be a non-empty string');
    }
    if (typeof name !== 'string' || name.length === 0) {
      throw new ArgumentError('Event name must be a non-empty string');
    }
    const room = typeof options.room === 'string' ? options.room : undefined;
    const client = this.#byId.get(clientId);
    if (client) {
      if (!client.persistent || (room !== undefined && !client.in(room))) return false;
      client.sendEvent(name, data);
      return true;
    }
    const instance = instanceOfClientId(clientId);
    if (instance === null || instance === this.#instance || !this.#backplane) return false;
    return this.#cluster.send(clientId, name, data, { room });
  }

  get router() {
    return this.#router;
  }

  get sessions() {
    return this.#sessions;
  }

  get rooms() {
    return this.#rooms;
  }

  /** Identifies this instance on the backplane (echo suppression). */
  get instanceId() {
    return this.#instance;
  }

  get basePath() {
    return this.#basePath;
  }

  /** The per-connection caps every attached client gets — frozen. */
  get limits() {
    return Object.freeze({ ...this.#limits });
  }

  /**
   * Whether `encryption.required` is on: what a binding built on `attach`
   * (the broker consumers, a raw data channel) reads to vouch for its
   * transport — or refuse to attach at all — before a delivery arrives.
   */
  get encryptionRequired() {
    return this.#encryption?.required === true;
  }

  /** The injected codec option, verbatim — how an adapter inspects codec.rest. */
  get codec() {
    return this.#codecOption;
  }

  /**
   * The newest protocol revision this server speaks (protocol.md#versioning):
   * 2, or 1 when it sends and reads no framed messages (`attachments: false`,
   * a packet codec). What a shell composing an engine reads to narrow the
   * WebSocket negotiation, and what `wrpc-version` answers on HTTP.
   */
  get revision() {
    return this.#attachments ? 2 : 1;
  }

  /**
   * The negotiated packet codec (protocol.md#packet-codecs) — what a shell
   * asks to have its WebSocket engine select a codec's token — or null.
   */
  get negotiatedCodec() {
    return this.#negotiated;
  }

  /**
   * The subprotocol a WebSocket upgrade is answered with, from what the
   * client offered (carrier tokens already dropped): a codec token this
   * server's codec picks, else the newest revision offered. What a shell
   * hands its engine as `selectProtocol` when the application configured
   * no negotiation of its own (revisionProtocols in src/adapters/common.js).
   */
  selectProtocol(offered) {
    if (this.#negotiated !== null && this.#attachments) {
      const tokens = [];
      for (let i = 0; i < offered.length; i++) {
        if (CODEC_TOKEN.test(offered[i])) tokens.push(offered[i].slice(CODEC_PROTOCOL.length));
      }
      const token = this.selectCodec(tokens, 'ws');
      if (token !== null) return `${CODEC_PROTOCOL}${token}`;
    }
    if (this.#attachments && offered.includes(WRPC_V2)) return WRPC_V2;
    if (offered.includes(WRPC_V1)) return WRPC_V1;
    return '';
  }

  /**
   * The token this server's negotiated codec picks from what a client
   * offered on `carrier` — a list, or the comma-joined text a header, a
   * query or a field carries — or null, for JSON: no such codec, a server
   * that speaks revision 1 (`attachments: false`; a codec connection
   * speaks revision 2), nothing in common. The ONE place a carrier asks:
   * the WebSocket's subprotocol, SSE's query, a port's first ping,
   * WebTransport's capabilities, a broker session's hello.
   */
  selectCodec(offered, carrier) {
    if (this.#negotiated === null || !this.#attachments) return null;
    let tokens = offered;
    if (typeof offered === 'string') {
      tokens = offered.split(',');
      for (let i = 0; i < tokens.length; i++) tokens[i] = tokens[i].trim();
    }
    return Array.isArray(tokens) ? this.#negotiated.select(tokens, carrier) : null;
  }

  /**
   * The codec of a connection that agreed on `token`, or null for JSON: a
   * token this server does not speak — an engine composed by hand that
   * selected one anyway, an HTTP body written for another instance, a
   * server that speaks revision 1 — is said (`codec.refused`, aloud once in
   * a while: on HTTP it is a line a request) and spoken to in JSON.
   * `stateless`: a request/response carrier's, which agrees on no payload
   * and is handed the one codec every request of the token shares.
   */
  openCodec(token, carrier, stateless = false) {
    const codec = this.#negotiated;
    if (codec === null || !this.#attachments || typeof token !== 'string' || !codec.speaks(token)) {
      if (typeof token === 'string' && token.length > 0) {
        this.#log[levelFor(this, 'codec.refused')]({ event: 'codec.refused', carrier, token: clip(token, 64) });
      }
      return null;
    }
    if (stateless) return codec.open(token, null);
    // Which connections speak the codec, and in which form: a debug line a
    // connection, and a count by carrier and form beside the connections'.
    const form = token.slice(0, token.lastIndexOf('.'));
    if (this.#log.debugEnabled) {
      this.#log.debug({ event: 'codec.agreed', carrier, codec: form, token: clip(token, 64) });
    }
    this.#otel.recordCodec(carrier, form);
    return codec.open(token);
  }

  // How a REST call's bodies are typed (protocol.md#rest-bodies): `input`,
  // the schema a conventional call's body is read by — named by the
  // request's Content-Type, `schema=<id>` — and `output`, the one a declared
  // route's result is written by, where the request's Accept asks for the
  // codec's type; `refused` for a body that names a schema this server does
  // not read it by, `vary` where the answer depends on Accept.
  #restTyping(route, rest, headers) {
    const none = { input: null, output: null, refused: false, vary: false };
    const named = schemaOfType(headers?.['content-type']);
    const codec = this.#negotiated;
    const compile = codec?.compile;
    if (typeof compile !== 'function') return named === null ? none : { ...none, refused: true };
    let proc = route ? route.proc : null;
    if (proc === null) {
      const target = parseTarget(rest);
      proc = this.#router.getProcedure(target.unit, target.version, target.name);
    }
    if (proc === null || !this.#router.settingsFor(proc).codec.rest) {
      return named === null ? none : { ...none, refused: true };
    }
    const typing = { ...none };
    if (named !== null) {
      const input = route ? null : compile(proc.input);
      if (input === null || input.id !== named) return { ...none, refused: true };
      typing.input = input;
    }
    if (route) {
      const output = compile(proc.output);
      typing.vary = output !== null;
      if (output !== null && acceptsCodec(headers?.accept)) typing.output = output;
    }
    return typing;
  }

  // A room's event in the codec's backplane envelope, where its `emits`
  // entry's `codec.backplane` is on — its data written by the entry's schema
  // where it has one protoarray reads (protocol.md#backplane) — or null.
  #packBroadcast(broadcast, envelope) {
    if (!this.#router.eventCodec(envelope.name).backplane) return null;
    const compiled = this.#eventSchema(envelope.name);
    const packed = compiled === null ? envelope : { ...envelope, data: compiled.encode(envelope.data), typed: true };
    return broadcast.encode(packed);
  }

  // The envelope of a message the codec wrote — or, as a word, why this
  // instance cannot read it: `envelope` (a version it does not know, or
  // text that is not one), `schema` (the event's data was written by a
  // schema this instance holds none of), `data` (it does not read by it).
  #unpackBroadcast(broadcast, message) {
    const envelope = broadcast.decode(message);
    if (envelope === null) return 'envelope';
    if (envelope.typed !== true) return envelope;
    const compiled = this.#eventSchema(envelope.name);
    if (compiled === null) return 'schema';
    try {
      envelope.data = compiled.decode(envelope.data);
    } catch {
      return 'data';
    }
    return envelope;
  }

  // The compiled schema of an outbound event's data, or null.
  #eventSchema(name) {
    const found = this.#router.payloadSource(`e:${name}`);
    return found === null ? null : this.#negotiated.compile(found.source);
  }

  // A declared route's result its schema does not describe left as JSON
  // (`#typedResult` in src/transport.js): said like a packet's
  // (`writeTyped` in src/rpc/payloads.js), once in a while per key.
  #untyped(route, error) {
    const key = `r:${route.unitKey}/${route.methodName}`;
    this.#log[levelFor(this, `payload.untyped ${key}`)]({ event: 'payload.untyped', key, err: error });
  }

  // The tokens this server's negotiated codec speaks on `carrier`, as the
  // `wrpc-codec` header writes them — null without one, or under
  // `attachments: false` (a codec connection speaks revision 2).
  #codecsOn(carrier) {
    if (this.#negotiated === null || !this.#attachments) return null;
    this.#codecLists ??= new Map();
    let list = this.#codecLists.get(carrier);
    if (list === undefined) {
      list = this.#negotiated.offers(carrier).join(', ');
      this.#codecLists.set(carrier, list);
    }
    return list.length === 0 ? null : list;
  }

  /**
   * The payloads of a client's offer this connection types from now on
   * (protocol.md#typed-payloads), by the bound router and this server's
   * negotiated codec: the indices of the offer taken.
   */
  agreePayloads(client, offer) {
    return agreePayloads(this.#negotiated, this.#router, client, offer);
  }

  get clients() {
    return new Set(this.#clients);
  }

  // The telemetry writer, for whoever stands on the core from outside — a
  // broker binding counts its deliveries by it. Its shape is @experimental,
  // like the telemetry option it reflects.
  get otel() {
    return this.#otel;
  }

  // The same seam for a codec that failed on a carrier attached from
  // outside (a WebTransport session, a broker binding):
  // `(carrier, direction, codec id, error)` — counted every time, said once
  // per carrier, direction and codec.
  get compressionFailed() {
    return this.#compressionFailed;
  }

  // The logging half of the same seam, and for the same reason: a framework
  // adapter or an external attacher (a WebTransport session, an express
  // handler) has somewhere to report a failure that never reaches a Client,
  // rather than emitting an 'error' nobody listens for. This is the
  // NORMALIZED writer, not the `logger` that was passed — re-wrapping one is
  // free, so handing it straight back into another component's `logger`
  // option is the intended use.
  get log() {
    return this.#log;
  }

  /**
   * Ends sessions on this instance and — under `auth.revocation: 'broadcast'`
   * (the default), over the cluster — on every other: `{ token }` the
   * sessions of that token, whose row is deleted from the store too (a
   * logout made from elsewhere: an administrator's, a stolen device's);
   * `{ subject, except }` every session whose principal `id` is `subject`
   * ("sign out everywhere"), but the one of the token `except` ("sign out
   * the other devices") — those rows stay: delete them in the store, or a
   * device that reconnects restores its session. A live connection of an
   * ended session is answered `401 revoked` from its next call, and its
   * feeds end; a packet credential that matches is refused the same way.
   */
  async revoke(spec = {}) {
    const { token, subject, except } = spec;
    const named = (token === undefined) !== (subject === undefined);
    if (!named || !isRevokeText(token) || !isRevokeText(subject) || !isRevokeText(except)) {
      throw new ArgumentError('RpcServer.revoke: { token } or { subject, except? }, as non-empty strings');
    }
    const hashed = {};
    if (token !== undefined) hashed.token = hashToken(token);
    if (subject !== undefined) hashed.subject = subject;
    if (except !== undefined) hashed.except = hashToken(except);
    this.#revoke(hashed);
    // Said first, because a store that hangs must not keep a session alive,
    // and once more when the rows are gone: in between, no instance restores
    // what it names.
    let rows = null;
    if (subject !== undefined) rows = await this.#sessions.destroySubject(subject, except);
    else if (await this.#sessions.destroy(token)) rows = 1;
    this.#revoke(hashed, true);
    return { rows };
  }

  /**
   * Asks about every identity of `subject` now — on this instance and,
   * under `auth.revocation: 'broadcast'`, on every other — rather than at
   * their next `revalidate` (`0` included): the session rows are read again,
   * and every feed and watch they admitted takes its admission at once. A
   * right taken away ends them with a 403; a role changed is the principal
   * from here on, and a watch's `onAdmitted` hears it. No session ends for
   * it, and a store that fails ends nothing. Settles once this instance has
   * asked, with how many identities that was.
   */
  async recheck(spec = {}) {
    const { subject } = spec;
    if (subject === undefined || !isRevokeText(subject)) {
      throw new ArgumentError('RpcServer.recheck: { subject }, as a non-empty string');
    }
    const broadcast = (this.#gate?.revocation ?? 'broadcast') === 'broadcast';
    const checked = broadcast ? await this.#cluster.recheck({ subject }) : await this.#recheckHere({ subject });
    return { checked };
  }

  // The identities of a subject this instance holds, asked about now. Every
  // client with a gate, as a revocation reaches them — a broker binding's
  // too, whose clients are not persistent and were left out — found by a
  // synchronous look that allocates nothing, so a subject no connection here
  // is costs a walk; and no more than RECHECK_CONCURRENCY of its connections
  // read their rows at once.
  async #recheckHere({ subject }) {
    const held = [];
    for (const client of this.#clients) {
      // The client's own gate: a broker binding's stands in for the server's.
      if (client.gate && client.gate.holds(client, subject)) held.push(client);
    }
    let checked = 0;
    let failed = 0;
    let next = 0;
    const work = async () => {
      while (next < held.length) {
        const client = held[next++];
        try {
          checked += await client.gate.recheck(client, subject);
        } catch (error) {
          failed++;
          this.#log.error({ event: 'session.recheck', err: error });
        }
      }
    };
    const workers = [];
    const count = Math.min(RECHECK_CONCURRENCY, held.length);
    for (let i = 0; i < count; i++) workers.push(work());
    await Promise.all(workers);
    this.#otel.recordSession('recheck', failed === 0 ? 'ok' : 'error');
    // Every instance says it of every recheck: aloud only where it found
    // somebody. The subject may have come over the backplane.
    this.#log[checked > 0 ? 'info' : 'debug']({ event: 'session.rechecked', subject: clip(subject), checked });
    return checked;
  }

  // To every instance, or to this one alone (`revocation: 'local'`).
  #revoke(hashed, done = false) {
    const spec = done ? { ...hashed, done } : hashed;
    if ((this.#gate?.revocation ?? 'broadcast') === 'broadcast') this.#cluster.revoke(spec);
    else this.#revokeHere(spec);
  }

  /**
   * What `Client#finalizeSession` tells its host of a logout: every other
   * holder of that token ends with it — the connections, the packet
   * credentials, and under `revocation: 'broadcast'` those of the cluster's
   * other instances — and only of that token: another device of the same
   * user keeps its own. False without a per-call auth gate: a logout is then
   * the connection's own to spread over this instance, as in 3.1.
   */
  sessionFinalized(token, reason = 'revoked', done = false) {
    if (this.#gate === null || typeof token !== 'string') return false;
    const spec = { token: hashToken(token) };
    // A token that was renewed: whoever holds it needs the new one, and is
    // not signed out.
    if (reason === 'expired') spec.reason = reason;
    this.#revoke(spec, done);
    return true;
  }

  // The sessions this instance holds that a revocation names, ended — the
  // connections' and the packet credentials the gate remembers.
  #revokeHere(spec) {
    // The reads of a row are held against it too, until its rows are gone —
    // and who holds it was told with the first word.
    this.#sessions.revoked(spec, spec.done === true);
    if (spec.done === true) return;
    const reason = spec.reason === 'expired' ? 'expired' : 'revoked';
    const names = (holder, token, id) => isRevoked(spec, () => tokenHashOf(holder, token), id);
    let ended = 0;
    for (const client of this.#clients) {
      const { gate, session } = client;
      // The client's own gate: a broker binding's stands in for the server's.
      if (gate) ended += gate.revoke(client, names, reason);
      else if (session && session.ended !== true && names(session, session.token, session.state?.id)) {
        session.end?.(reason);
        ended++;
      }
    }
    if (reason === 'expired') return;
    this.#otel.recordSession('revoke', 'ok');
    // Who was signed out, and how many holders heard it here; never a token.
    const { subject } = spec;
    this.#log.info({ event: 'session.revoked', by: subject === undefined ? 'token' : 'subject', subject, ended });
  }

  /**
   * The per-call auth gate (`auth`), or null where none runs and a session
   * is checked the way 3.1 did. What a binding with a policy of its own
   * (the broker consumers) puts its levels under.
   */
  get authGate() {
    return this.#gate;
  }

  // One line and one metric for every plaintext request refused under
  // `encryption.required`, whichever surface it arrived on.
  #refusePlaintext(kind) {
    this.#log.warn({ event: 'encryption.refused', reason: 'plaintext', kind });
    this.#otel.recordCall(UNKNOWN_TARGET, 'error', 426);
  }

  #target() {
    return new Broadcast({
      registry: this.#rooms,
      clients: () => this.#clients,
      publish: this.#backplane ? (envelope) => this.#backplane.publish(envelope) : null,
      cluster: this.#backplane ? this.#cluster : null,
      log: this.#roomsLog,
      otel: this.#otel,
      codec: this.#codec,
      attachments: this.#attachments,
      serializer: (name) => this.#router.eventSerializer(name),
    });
  }

  /** Everyone in any of `rooms`, each client once. */
  to(...rooms) {
    return this.#target().to(...rooms);
  }

  /** Everyone connected, minus `clients`. */
  except(...clients) {
    return this.#target().except(...clients);
  }

  /** Everyone connected; returns the number of LOCAL recipients. */
  broadcast(name, data) {
    return this.#target().emit(name, data);
  }

  // `mode`: true mounts system/introspect as public (the default the typed
  // client and the codegen CLI rely on), 'session' gates it behind a
  // session, false leaves the API surface unadvertised entirely. A router
  // that already defines its own introspect always wins.
  // `introspection` is a boolean, 'session', or the object form
  // { access?: true | 'session' | false, schemas?: boolean } — the latter
  // controls whether input schema parts travel to clients.
  #withIntrospection(router, mode) {
    const config = mode !== null && typeof mode === 'object' ? mode : { access: mode };
    const { access = true, schemas = true, authz = false, snapshots = false } = config;
    if (access === false || mode === false) return router;
    if (router.getProcedure('system', '*', 'introspect')) return router;
    this.#introspectAuthz = authz === true;
    // `snapshots: true`: the metaschema snapshots of the schemas typed
    // payloads are written by, for a client with protoarray injected to
    // compile (protocol.md#typed-payloads). Opt-in, like `authz`.
    const shown = { schemas, snapshots: snapshots === true };
    const system = defineRouter({
      system: {
        introspect: procedure({
          access: access === 'session' ? 'session' : 'public',
          handler: async (_context, units) =>
            this.#router.introspect(units, { ...shown, authz: this.#authzResolver() }),
        }),
      },
    });
    return router.merge(system);
  }

  // A connection or a request whose peer said nothing of revision 2: no
  // framed message is sent to it. The per-transport flag is the one
  // `attachments: false` sets server-wide, so the send paths check nothing
  // new.
  #speakRevision1(transport) {
    transport.setRevision(1);
  }

  // What introspection asks for each method's `authz` — the gate resolves a
  // procedure's levels — or null when it is not to carry them.
  #authzResolver() {
    if (!this.#introspectAuthz || this.#gate === null) return null;
    return (proc) => this.#gate.authzOf(this.#router, proc);
  }

  #addClient(transport, restore = null, meta = null) {
    // The transport encodes outbound packets; the Client decodes inbound
    // ones. One server-wide codec — which is what keeps the broadcast
    // fan-out single-encode.
    if (this.#codec) transport.codec = this.#codec;
    if (!this.#attachments) transport.attachments = false;
    const options = {
      codec: this.#codec,
      sessions: this.#sessions,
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
    };
    // A 401 over HTTP names the scheme to answer it with (RFC 9110 §15.5.2).
    if (this.#gate?.challenge && transport.kind === 'http') transport.challenge = this.#gate.challenge;
    const client = new Client(transport, options);
    this.#clients.add(client);
    this.#byId.set(client.id, client);
    this.#otel.recordConnection(1, transport.kind, transport.revision);
    // A revision settled after attach (a port's ping, a WebTransport peer's
    // capabilities) moves the connection between the two series.
    transport.on('revision', (from) => {
      this.#otel.recordConnection(-1, transport.kind, from);
      this.#otel.recordConnection(1, transport.kind, transport.revision);
    });
    // Assigned BEFORE the hooks run: the documented recipe is
    // `onConnect: async (client) => { await client.sessionReady; ... }`, and
    // a hook that ran ahead of this assignment awaited the constructor's
    // resolved default and saw session === null. A thunk, not a promise —
    // the restore needs the client this method is what creates.
    if (restore) {
      try {
        client.sessionReady = restore(client);
      } catch (error) {
        // The thunk reads the request's token synchronously, through a
        // transport the application may have injected (`sessions.transport`),
        // and its `read` threw — on a header it could not parse, say. The
        // request is answered by whoever called this (a 500), but the client
        // was registered three lines up and nothing has subscribed to its
        // transport's 'close' yet: it used to stay in `clients` for the life
        // of the process, one for every such request.
        this.#clients.delete(client);
        this.#byId.delete(client.id);
        this.#otel.recordConnection(-1, transport.kind, transport.revision);
        client.destroy();
        throw error;
      }
    }
    // Router-level connection lifecycle hooks. Contained (a throwing hook is
    // logged, never fatal — refusing a connection is verifyClient's job) but
    // ORDERED for dispatch: `client.ready` is session restore plus settled
    // hooks, and the dispatcher awaits it before the access check, so a
    // subscribe racing the hooks can no longer miss a room broadcast the
    // hook's re-join was about to earn it. Fires for every attached client —
    // the per-request HTTP ones included.
    const { onConnect, onDisconnect } = this.#router.connectionHooks;
    if (onConnect.length > 0) {
      const hooks = runHooksSafe(onConnect, client, null, client, 'onConnect');
      client.ready = client.sessionReady.then(() => hooks);
      // A hook that never settles now holds this client's dispatch (before,
      // it silently ran late and lost broadcasts) — a stall leaves a trace.
      const stall = setTimeout(() => {
        this.#log.warn({ event: 'onConnect.stalled', peer: client.source, ms: ONCONNECT_STALL_MS });
      }, ONCONNECT_STALL_MS);
      if (typeof stall.unref === 'function') stall.unref();
      // Both ways: a session restore that failed rejects `ready` too — no
      // stall to report then, and no unhandled rejection of this branch.
      const unstall = () => clearTimeout(stall);
      void client.ready.then(unstall, unstall);
    }
    // `on` and a flag, not `once`: a transport may say 'close' twice (an
    // HTTP answer, then its response's own close), and a once-listener
    // sends every emit down the Emitter's snapshot path — ~315 against ~75
    // ns, paid once per HTTP request (bench/http-call.js).
    let closed = false;
    transport.on('close', () => {
      if (closed) return;
      closed = true;
      // Snapshotted BEFORE destroy(): its first act is rooms.leaveAll(), so
      // by hook time the registry is empty — the payload is the only way a
      // disconnect hook learns which rooms the client was in. (client.rooms
      // already returns a fresh Set copy.) Not reordered: the hooks run
      // fire-and-forget, so ordering would not guarantee visibility anyway.
      const payload = onDisconnect.length > 0 ? { rooms: client.rooms } : null;
      client.destroy();
      this.#clients.delete(client);
      this.#byId.delete(client.id);
      this.#otel.recordConnection(-1, transport.kind, transport.revision);
      if (onDisconnect.length > 0) void runHooksSafe(onDisconnect, client, payload, client, 'onDisconnect');
    });
    return client;
  }

  // Who a request says it is — the three steps every request-shaped entry
  // point takes (an SSE channel's GET, a packet POST, a REST call, a
  // host-delegated route, `attach({ request })`), in ONE place: the declared
  // connection data, the thunk that restores a session from the request's
  // token, and the client's meta. They were five copies, and a field added
  // to what a token carrier reads in four of them is a session restored
  // differently on the fifth. (attachSocket is not one of them: a WebSocket
  // handshake brings its declarations on other carriers — readDeclared.)
  //
  // `safeMethod`: the CSRF rule for a GET/HEAD. It guards AMBIENT authority
  // (a browser cookie attached without script) and lives only here: such a
  // request restores no session unless the browser says it is same-origin
  // (#isSameOriginFetch). A non-ambient carrier — a bearer header the
  // page's own code must set — has nothing to guard, so it restores on safe
  // methods too.
  #identify({ headers, url, remoteAddress }, safeMethod = false, log = this.#log) {
    const data = declaredData(headers, split(url ?? '', '?')[1], this.#metaMax, log);
    const guarded = safeMethod && this.#sessions.transport.ambient === true && !this.#isSameOriginFetch(headers);
    return {
      data,
      restore: guarded ? null : (client) => this.#restoreToken(client, { headers, url, declared: headers, meta: data }),
      meta: buildMeta({ headers, data, url, remoteAddress }),
    };
  }

  // The injected token carrier decides what "this request presents a
  // session" means: a cookie by default, an Authorization header or a
  // payload field when the app swapped the strategy (sessions.transport).
  // Besides the raw { headers, url }, read() receives what the core already
  // parsed — `declared` (the merged declared+observed header bag, wrpc_h
  // included and capped on the configurable metaMaxBytes) and `meta` (the
  // sanitized connection-metadata bag, both spellings merged) — so a
  // strategy never re-implements the wire parsing and cannot drift from it.
  #restoreToken(client, request) {
    const token = this.#sessions.transport.read(request);
    if (!token) return Promise.resolve(false);
    client.presentedToken = true;
    return client.restoreSession(token).then(
      (restored) => {
        this.#otel.recordSession('restore', restored ? 'hit' : 'miss');
        if (!restored) client.unknownToken = token;
        return restored;
      },
      (error) => {
        this.#log.error({ err: error, event: 'session.restore' });
        this.#otel.recordSession('restore', 'error');
        // Not "no session": the store could not be asked. A session
        // procedure is then refused 503 — what a broker consumer retries —
        // where a 403 sent the delivery straight to its dead-letter queue.
        client.sessionUnavailable = true;
        client.unknownToken = token;
        // A connection outlives the outage, a request does not.
        if (client.persistent) client.recovery = recoveryOf(client, () => this.#sessions.lookup(token), this.#log);
        return false;
      },
    );
  }

  #isKeyPath(url) {
    return split(url ?? '/', '?')[0] === `${this.#basePath}/encryption-key`;
  }

  // The socket a connection is attached through: a SealedSocket when the
  // peer announced encryption, one that refuses when `required` and it did
  // not, null for a plaintext connection that is allowed to be one.
  #sealSocket(socket, meta) {
    const encryption = this.#encryption;
    if (encryption === null) return null;
    // The peer rides the child bindings: a refused handshake names WHO, on
    // a socket transport (an http refusal has the proxy's address instead,
    // and carries none). The counter is the core's, handed in as a callback
    // so src/encryption/ imports no telemetry.
    const kind = typeof meta.kind === 'string' && meta.kind ? meta.kind : 'ws';
    const peer = meta.remoteAddress ?? socket.remoteAddress;
    const log = this.#log.child(
      typeof peer === 'string' && peer ? { component: 'encryption', peer } : { component: 'encryption' },
    );
    const record = (outcome) => this.#otel.recordEncryption(outcome, kind);
    if (wantsEncryption(meta.url)) return new SealedSocket(socket, { encryption, kind, log, record });
    return encryption.required
      ? new SealedSocket(socket, { encryption, kind, log, record, refuse: 'plaintext' })
      : null;
  }

  /** A handshake's headers as a host's own hooks are to read them (`hostHeaders` in src/rpc/handshake.js). */
  handshakeHeaders(headers, url) {
    return hostHeaders(headers, url, this.#metaMax, this.#declared);
  }

  /**
   * The public key bundle of the current encryption key — what a client
   * pins as `serverKey`. Safe to publish; null when encryption is off.
   */
  encryptionKey() {
    return this.#encryption === null ? Promise.resolve(null) : this.#encryption.bundle();
  }

  attachSocket(socket, meta = {}) {
    // Session encryption: a client announces it in the connect URL, because
    // the server may be the first to send (an onConnect hook, a broadcast)
    // and has to know the mode before any frame. The socket is then a
    // SealedSocket — the handshake, and every message after it decrypted and
    // re-announced as an engine socket would — and nothing below this line
    // changes. The flag is not a secret and stripping it buys an attacker a
    // refusal: a client configured to encrypt never accepts plaintext, and
    // under `required` neither does this server.
    const raw = socket;
    // Asked of the engine's own socket: a SealedSocket always has a pause().
    const paced = typeof socket.pause === 'function';
    const sealed = this.#sealSocket(socket, meta);
    if (sealed !== null) socket = sealed;
    const transport = new (socketTransportFor(meta.kind))(socket, meta);
    // The revision this connection speaks (protocol.md#versioning). A
    // WebSocket says it in the subprotocol the engine selected: a 1.0 client
    // offers `wrpc.v1` alone, and is then sent no framed message — its bytes
    // travel as the JSON 1.0 made of them, through the same per-transport
    // flag `attachments: false` sets for everyone. WebTransport says it in
    // the capabilities each end sends first (`f`): revision 1 until the
    // client's arrive and say it reads frames — two 2.x ends whose
    // `attachments` disagree used to send each other frames the other
    // refused.
    if (meta.kind === 'wt') {
      this.#speakRevision1(transport);
      const raise = (reads) => {
        if (!reads) return void this.#log.debug({ event: 'revision.peer', transport: 'wt', peer: meta.remoteAddress });
        if (this.#attachments) transport.setRevision(2);
      };
      if (typeof raw.peerFrames === 'boolean') raise(raw.peerFrames);
      else raw.once?.('frames', raise);
      // And the codec, from the tokens the client announced: JSON until they
      // arrive, the codec this server picks after (protocol.md#packet-codecs).
      const pick = (tokens) => {
        const token = this.selectCodec(tokens, 'wt');
        if (token !== null) transport.codec = this.openCodec(token, 'wt');
      };
      if (Array.isArray(raw.peerCodecs)) pick(raw.peerCodecs);
      else raw.once?.('codecs', pick);
    } else if (typeof socket.protocol === 'string' && CODEC_TOKEN.test(socket.protocol)) {
      // A codec's token (protocol.md#packet-codecs): revision 2, its packets
      // in the codec's form from the first one.
      transport.codec = this.openCodec(socket.protocol.slice(CODEC_PROTOCOL.length), 'ws');
      if (!this.#attachments) this.#speakRevision1(transport);
    } else if (socket.protocol !== WRPC_V2) {
      this.#speakRevision1(transport);
      // Who is still on 1.0 during an upgrade: per connection, at debug.
      this.#log.debug({
        event: 'revision.peer',
        transport: meta.kind ?? 'ws',
        protocol: socket.protocol || null,
        peer: meta.remoteAddress,
      });
    } else if (!this.#attachments) {
      // An engine composed by hand selected `wrpc.v2` for a server that
      // sends no frames and reads none: the client will send one. The
      // built-in shells narrow the engine to `wrpc.v1` (see `revision`).
      const level = this.#mismatchSaid ? 'debug' : 'warn';
      this.#mismatchSaid = true;
      this.#log[level]({ event: 'revision.mismatch', protocol: socket.protocol });
    }
    // Declared-then-observed: whichever carrier brought the bags (subprotocol
    // offers, the query, real headers), a declaration can only add names the
    // upgrade request did not carry — see rpc/handshake.js, which a
    // verifyClient gate reads through as well (readHandshake).
    const {
      headers: merged,
      meta: data,
      declared,
    } = readDeclared(meta.headers, meta.url, this.#metaMax, this.#log, this.#declared);
    const client = this.#addClient(
      transport,
      // The session is restored once the handshake is done: the dispatcher
      // awaits `client.ready`, so no call runs on a channel still in the
      // clear, and an onConnect hook that awaits `client.sessionReady` reads
      // `client.encryption` — the peer's static key under XX, the handshake
      // hash to bind a credential to.
      (c) => {
        const restore = () =>
          this.#restoreToken(c, { headers: meta.headers, url: meta.url, declared: merged, meta: data });
        if (sealed === null) return restore();
        return sealed.ready.then((info) => {
          if (info === null) return false;
          c.encryption = info;
          return restore();
        });
      },
      buildMeta({
        headers: merged,
        declared,
        data,
        url: meta.url,
        remoteAddress: meta.remoteAddress ?? socket.remoteAddress,
        protocol: socket.protocol,
      }),
    );

    // Receive-side flow control: while binary chunks are being consumed
    // (WrpcReadable.push applies its high-water mark), stop reading from
    // the socket so the pressure reaches the peer through TCP. An engine
    // whose socket has no pause() (uWebSockets.js) cannot: there a reader
    // that is behind is held to `maxStreamBuffer` instead (handleBinary).
    client.paced = paced;
    client.hostRequest = meta.hostRequest ?? null;
    let inflight = 0;
    const done = () => {
      inflight--;
      if (inflight === 0 && typeof socket.resume === 'function') socket.resume();
    };
    socket.on('message', (message, isBinary) => {
      if (this.#acceptRpc !== true && !this.acceptsRpc) {
        const close = () => socket.close(1013, 'RPC is switched off');
        return void this.#turnAway(client, isBinary ? null : message, close);
      }
      if (!isBinary) return void handleMessage(client, message, this.#router, this.#limits);
      let bytes = new Uint8Array(message);
      // A framed message (wire.js): a compressed packet is dispatched from
      // here, a compressed chunk falls through to the chunk path inflated;
      // an attachments frame is the chunk path's to dispatch (handleBinary).
      if (bytes[0] === FRAME_MARK && bytes[1] !== FRAME_ATTACHMENTS && bytes[1] !== FRAME_PROTOARRAY) {
        bytes = this.#inflateFrame(client, bytes);
        if (bytes === null) return;
      }
      inflight++;
      if (inflight === 1 && typeof socket.pause === 'function') socket.pause();
      // `done` on both paths on purpose: the count goes down however the chunk settled.
      // oxlint-disable-next-line promise/no-callback-in-promise
      handleBinary(client, bytes, this.#router, this.#limits).then(done, done);
    });
    // Debug, not warn: the built-in Connection already wrote its own line
    // for what it saw; this is the client's side of the same event.
    socket.on('error', (error) => {
      client.log.debug({ event: 'socket.error', err: error });
      transport.emit('close');
    });
    return client;
  }

  // A 0x00-marked binary frame from a socket peer: inflated with the codec
  // the peer negotiated on ping/pong. Anything else — a frame before the
  // negotiation, an unknown kind, a body that does not inflate under
  // `maxMessage` — is answered with an id-less 400 and logged, never a
  // hang-up: the connection itself is fine. Answers the inflated chunk for
  // kind 4, null otherwise (a packet was dispatched, or the frame refused).
  #inflateFrame(client, bytes) {
    const kind = bytes[1];
    const active = client.compression;
    if (active === null || (kind !== FRAME_PACKET_COMPRESSED && kind !== FRAME_CHUNK_COMPRESSED)) {
      client.log[levelFor(client, 'frame.refused')]({ event: 'frame.refused', kind, negotiated: active !== null });
      client.error(400, { error: new WrpcError('Unexpected framed message', { code: 400 }), level: 'debug' });
      return null;
    }
    // Why it did not inflate goes on the line: ERR_BUFFER_TOO_LARGE is the
    // `maxMessage` cap, anything else the bytes — garbage, or a dictionary
    // the two ends do not share.
    let cause = null;
    const out = decodeOrNull(active, bytes.subarray(2), this.#maxMessage, (error) => void (cause = error));
    if (out === null) {
      this.#otel.recordCompressionFailure(client.transportKind, 'decode');
      const level = levelFor(client, 'frame.refused');
      client.log[level]({ event: 'frame.refused', kind, reason: 'inflate', codec: active.id, code: cause?.code });
      client.error(400, { error: new WrpcError('Framed message does not inflate', { code: 400 }), level: 'debug' });
      return null;
    }
    if (kind === FRAME_CHUNK_COMPRESSED) return new Uint8Array(out.buffer, out.byteOffset, out.byteLength);
    handleMessage(client, out, this.#router, this.#limits);
    return null;
  }

  /**
   * Any persistent inbound transport announcing its traffic as 'packet'
   * (text) and 'chunk' (bytes) events — the seam a wire this core never
   * heard of plugs into (a WebRTC data channel does, through
   * attachChannel in @alexify/wrpc/webrtc: the core knows no framing).
   * `meta` is a buildMeta() result (rpc/client.js) or null: a transport
   * carries no request, so whatever the application observed about the
   * connection is handed over.
   *
   * Two ways to give the client an identity, mutually exclusive:
   * - `session`: a pseudo-session object the host vouches for (a broker
   *   binding's service identity, the PeerHost `trust` pattern). Assigned
   *   before the onConnect hooks run, so a hook already sees it. Its
   *   `token` is the client's id unless it brings one.
   * - `request: { headers, url, remoteAddress }`: what the peer presented,
   *   restored through the configured token carrier exactly as
   *   attachSocket does — a bearer token riding a broker header restores a
   *   real session.
   *
   * `persistent: false` attaches a request/response carrier instead — a
   * broker consumer binding, whose client runs calls but carries no events,
   * streams or subscriptions and is not one of the "connected clients"
   * broadcasts, presence and fetchClients count. Its transport's
   * `connection` is cleared, which is exactly what Client.persistent reads.
   *
   * `hostRequest`: what `context.request` stands on for the calls of this
   * client — the request a peer was signalled over, say; none by default.
   */
  attach(transport, options = {}) {
    const { meta: given = null, session = null, request = null, persistent = true, encrypted = false } = options;
    // Under `encryption.required` a wire this core cannot see into has to
    // be vouched for: a WebRTC data channel is (DTLS, end to end), a broker
    // binding is when it seals its own frames.
    if (this.#encryption?.required && encrypted !== true) {
      throw new ConfigError('RpcServer.attach: encryption is required, and this transport was not declared encrypted');
    }
    if (persistent === false) {
      if (!hasTransportShape(transport)) {
        throw new ConfigError('RpcServer.attach: a transport with write/send/error/close/on/once/off is required');
      }
      transport.connection = null;
    } else if (!isInboundTransport(transport)) {
      throw new ConfigError(
        'RpcServer.attach: a persistent transport (connection set) with write/send/error/close/on/once/off is required',
      );
    }
    if (session !== null && (typeof session !== 'object' || Array.isArray(session))) {
      throw new ConfigError('RpcServer.attach: options.session must be an object');
    }
    if (session !== null && request !== null) {
      throw new ConfigError('RpcServer.attach: options.session and options.request are mutually exclusive');
    }
    if (given !== null && (typeof given !== 'object' || Array.isArray(given))) {
      throw new ConfigError('RpcServer.attach: options.meta must be an object');
    }
    // What the application observed is normalized like every other entry
    // point's meta — frozen, its headers a null-prototype bag — whether it
    // was built with buildMeta() or written by hand.
    let meta = given === null ? null : buildMeta(given);
    let restore = null;
    if (session !== null) {
      restore = (client) => {
        // Vouched for without a token, it goes by the connection: a sign-out
        // and a revocation look sessions up by theirs, and one that several
        // peers share is the end of all of them.
        client.session = session.token === undefined ? { ...session, token: client.id } : session;
        return Promise.resolve(true);
      };
    } else if (request !== null) {
      if (typeof request !== 'object') throw new ConfigError('RpcServer.attach: options.request must be an object');
      const identity = this.#identify({
        headers: request.headers ?? {},
        url: request.url ?? '',
        remoteAddress: request.remoteAddress,
      });
      restore = identity.restore;
      meta ??= identity.meta;
    }
    const client = this.#addClient(transport, restore, meta);
    client.hostRequest = options.hostRequest ?? null;
    // Contained: a listener that threw would reject the transport's emit()
    // — an unhandled rejection for whoever announced the packet.
    transport.on('packet', (text) => {
      if (this.#acceptRpc !== true && !this.acceptsRpc) return this.#turnAway(client, text, () => client.close());
      dispatchMessage(client, text, this.#router, this.#limits);
    });
    transport.on('chunk', (bytes) => dispatchBinary(client, bytes, this.#router, this.#limits));
    return client;
  }

  attachPort(port, meta = null) {
    const transport = new ServerEventTransport(port);
    // A MessagePort carries no request, so there is nothing to observe; a
    // consumer that received declared headers in the 'wrpc:connect' message
    // may hand them over here.
    const client = this.#addClient(transport, null, meta?.headers ? buildMeta({ headers: meta.headers }) : null);
    // The revision is the page's to name: on its first ping, or — for a
    // consumer that hands the connect message over — in `meta.v`. Until
    // then the port is sent no framed message, and a server that sends
    // none itself never raises it.
    client.hostRequest = meta?.hostRequest ?? null;
    if (!this.#attachments) transport.max = 1;
    if (meta?.v !== undefined) transport.negotiate(meta.v);
    port.on('message', (data) => {
      // Same rule as the socket path: text is a packet, bytes are a stream
      // chunk. A Buffer IS a Uint8Array, and checking Buffer.isBuffer first
      // used to hand a binary chunk to the JSON parser. Anything else
      // (a structured-clone of an object) is not on the wire and is dropped.
      if (typeof data === 'string') {
        if (this.#acceptRpc !== true && !this.acceptsRpc) return this.#turnAway(client, data, () => client.close());
        dispatchMessage(client, data, this.#router, this.#limits);
      } else if (ArrayBuffer.isView(data)) {
        dispatchBinary(
          client,
          new Uint8Array(data.buffer, data.byteOffset, data.byteLength),
          this.#router,
          this.#limits,
        );
      }
    });
    return client;
  }

  // Path contract under basePath (default '/api'):
  //   POST <basePath>            — a JSON call packet in the body
  //   ANY  <basePath>/unit/method?args — REST mode, args from query + body
  matchPath(pathname) {
    const base = this.#basePath || '';
    if (pathname === (base || '/')) return { mode: 'packet' };
    const prefix = `${base}/`;
    if (base && pathname.startsWith(prefix)) {
      return { mode: 'rest', rest: pathname.slice(prefix.length) };
    }
    if (!base && pathname.length > 1) return { mode: 'rest', rest: pathname.slice(1) };
    return null;
  }

  // Packet-mode bodies speak the codec when one is configured; REST-mode
  // bodies stay JSON on purpose (curl and browsers are that mode's
  // audience). Malformed input answers null either way. The body is parsed
  // ONCE, here, and the same value is dispatched (handleParsed) — so this
  // reads it exactly as handleMessage would: the frame checked before the
  // codec seam, refused when the server sends none.
  // Under a router with a preParsing hook each payload is left as it came
  // (src/raw.js), as a socket's messages are.
  // `text`: what a body its host parsed arrived as, kept for such a hook.
  #decodeBody(body, codec = null, text = null) {
    const raw = this.#router.parsesRaw;
    // A body a negotiated codec wrote: its own text and frames alike.
    if (codec !== null) return decodeWith(codec, body, raw);
    if (body === null || body === undefined) return null;
    // What a host that parses JSON made of it — for a static codec, whose
    // text it was, written again.
    if (isParsedBody(body)) {
      if (this.#codec !== null) return this.#decodeBody(JSON.stringify(body));
      return raw && text !== null ? besideOf(body, bodyText(text)) : body;
    }
    if (typeof body !== 'string' && isAttachmentsFrame(body)) {
      if (!this.#attachments) return null;
      try {
        return decodeAttachments(body);
      } catch {
        return null;
      }
    }
    if (!this.#codec) return readMessage(bodyText(body), raw);
    try {
      return this.#codec.decode(typeof body === 'string' ? body : `${body}`);
    } catch {
      return null;
    }
  }

  // A batch frame needs to be recognized BEFORE the transport exists: the
  // transport has to know how many answers to collect and in which order to
  // emit them, which only the request's own id list can tell it.
  #batchIds(packet) {
    if (!Array.isArray(packet)) return null;
    if (packet.length === 0 || packet.length > this.#limits.maxBatch) return null;
    const ids = [];
    for (let i = 0; i < packet.length; i++) {
      const item = packet[i];
      ids.push(item && typeof item === 'object' ? item.id : undefined);
    }
    return ids;
  }

  get sse() {
    return this.#sse;
  }

  // The SSE endpoint sits just under basePath so it moves with it, and it is
  // the one route whose response is a stream rather than a body.
  get eventsPath() {
    return `${this.#basePath}/events`;
  }

  // The identity an HTTP request presents: its cookie's session token, or
  // '' when it carries none. What SSE channels are keyed by.
  #requestKey(headers = {}) {
    // The identity a request presents, whatever the injected carrier is —
    // the cookie token by default, the Authorization header under a bearer
    // strategy. An SSE channel is keyed on it at creation and must present
    // the same one on every re-attach and POST.
    return this.#sessions.transport.read({ headers, url: '' }) ?? '';
  }

  // A POST carrying a live channel id belongs to that channel's client, not
  // to a fresh request/response one: that is what lets a subscription opened
  // by a POST deliver its values down the peer's event stream. The POST
  // itself answers 202 — every reply travels on the stream.
  //
  // The channel id alone is NOT enough: the POST must present the channel's
  // secret (the `ready` frame's, after the id in the header) — the id is
  // whatever the application's generator makes of it, a counter included —
  // and, on top, the cookie identity the channel was created under, or
  // knowing an id would be a bearer token for someone else's
  // session-carrying client.
  //
  // `headers` are the same CORS-bearing response headers every other HTTP
  // answer carries: without them a browser on another origin cannot read
  // this response at all, which makes cross-origin SSE impossible.
  #handleChannelPost(call, channelRef, headers, isForwarded = false) {
    // Channel POSTs answer packet-mode bodies, so the packet codec's type.
    if (this.#codec?.contentType) headers = { ...headers, 'Content-Type': this.#codec.contentType };
    const ref = splitChannelRef(channelRef);
    const channel = ref === null ? null : this.#sse.get(ref.id);
    const respond = (status, packet) => {
      const body = Buffer.from(this.#codec ? this.#codec.encode(packet) : JSON.stringify(packet));
      call.respond({ status, headers: { ...headers, 'Content-Length': body.length }, body });
    };
    // Not this server's, where several stand behind one port: the one that
    // holds the channel reads the secret and the cookie, and answers.
    if (channel === null && ref !== null && this.streamHost !== null && !isForwarded) {
      const answer = () => this.#handleChannelPost(call, channelRef, headers, true);
      this.streamHost.forward(ref.id, call).then((isAnswered) => isAnswered || answer(), answer);
      return;
    }
    if (!channel || !this.#sse.holds(channel, ref.secret)) {
      // 409, matching the events endpoint: "this channel is gone" is the
      // signal the client recovers from by starting a fresh channel — and
      // the same answer for a live channel whose secret was not presented,
      // so a guessed id learns nothing.
      return void respond(409, { type: 'callback', id: '', error: { message: 'Unknown channel', code: 409 } });
    }
    if (!this.#sse.authorized(channel, call.headers)) {
      const error = { message: 'Channel belongs to another session', code: 403 };
      return void respond(403, { type: 'callback', id: '', error });
    }
    // An attachments frame on a channel POST: SSE is text-only in both
    // directions, and the refusal is explicit rather than a corrupt value.
    if (ArrayBuffer.isView(call.body) && isAttachmentsFrame(call.body)) {
      const error = { message: 'Binary attachments need a WebSocket', code: 415 };
      return void respond(415, { type: 'callback', id: '', error });
    }
    // The calls of this POST came with it, whatever the channel was opened by.
    const { client } = channel;
    const { hostRequest } = client;
    client.hostRequest = call.hostRequest ?? null;
    client.hostShared = false;
    if (isParsedBody(call.body)) {
      const packet = this.#decodeBody(call.body, null, call.raw ?? null);
      const length = Number(call.headers?.['content-length']) || 0;
      handleParsed(client, packet, call.raw ?? { length }, this.#router, this.#limits);
    } else handleMessage(client, call.body, this.#router, this.#limits);
    client.hostRequest = hostRequest;
    client.hostShared = true;
    call.respond({ status: 202, headers: { ...headers, 'Content-Length': 0 } });
  }

  // Every host hands a request here without a catch of its own (`void
  // rpc.handleHttpCall(call)`), so whatever escapes the routing below — a
  // peer's input no refusal anticipated — was an unhandled rejection and a
  // request nobody answered. Caught once, here: logged, counted, answered 500
  // unless something already answered or started a stream. The call is
  // copied so the answer can be known; one object per request, against an
  // HTTP parse.
  async handleHttpCall(call) {
    let answered = false;
    const { respond, stream } = call;
    const guarded = {
      ...call,
      respond: (response) => {
        answered = true;
        return respond(response);
      },
      stream:
        typeof stream === 'function'
          ? (options) => {
              answered = true;
              return stream(options);
            }
          : stream,
    };
    try {
      return await this.#routeHttpCall(guarded);
    } catch (error) {
      this.#log.error({ err: error, event: 'http.failed' });
      this.#otel.recordCall(UNKNOWN_TARGET, 'error', 500);
      if (answered) return;
      try {
        const headers = buildHeaders(this.#cors, call.headers?.origin, 1, this.#hsts);
        new ServerHttpTransport(guarded, { headers }).error(500);
      } catch {
        // The host cannot write either: nothing more to say.
      }
    }
  }

  async #routeHttpCall(call) {
    const headers = buildHeaders(this.#cors, call.headers?.origin, this.revision, this.#hsts, this.#codecsOn('http'));
    if (call.method === 'OPTIONS') {
      return void call.respond({ status: 200, headers });
    }
    // With cors.origins configured, a browser request from a disallowed
    // origin is refused outright, not merely denied the response headers:
    // the page could not read the answer either way, but the call itself
    // would still have RUN — with the cookie session restored — which is
    // exactly the cross-site request an origin allowlist exists to stop.
    if (!isOriginAllowed(this.#cors, call.headers?.origin)) {
      // A configuration error, not routine traffic: the offending origin is
      // the one fact the operator needs. Counted on the calls series with
      // UNKNOWN_TARGET so refused traffic shows up next to answered traffic
      // without new cardinality — the rule every early refusal below shares
      // (these paths run before any Client exists, so nothing else records).
      this.#log.warn({ event: 'cors.refused', origin: call.headers?.origin });
      this.#otel.recordCall(UNKNOWN_TARGET, 'error', 403);
      return void new ServerHttpTransport(call, { headers }).error(403);
    }
    if (this.#encryption !== null) {
      // The public key bundle a client pins, for whoever has no other way
      // to learn it. Trust on first use: what travels here is only as
      // trustworthy as the connection it travelled over.
      if (this.#encryption.discovery && call.method === 'GET' && this.#isKeyPath(call.url)) {
        const body = Buffer.from(JSON.stringify({ key: await this.#encryption.bundle() }));
        const type = { 'Content-Type': 'application/json', 'Cache-Control': 'no-store', 'Content-Length': body.length };
        return void call.respond({ status: 200, headers: { ...headers, ...type }, body });
      }
      // A sealed request: the real one is inside. Unwrapped here, before
      // anything is routed — from this line on it is an ordinary call,
      // marked `encrypted`, whose respond() seals the answer.
      if (this.#sealing.isSealed(call)) {
        // unwrap refuses everything it recognizes itself; what it does not
        // (a primitive that threw) is one request answered 500, not a
        // rejection the transport never hears of.
        try {
          call = await this.#sealing.unwrap(call, headers);
        } catch (error) {
          this.#log.error({ err: error, event: 'encryption.unwrap' });
          this.#otel.recordCall(UNKNOWN_TARGET, 'error', 500);
          return void new ServerHttpTransport(call, { headers }).error(500);
        }
        if (!call) return;
      }
    }
    // Under `encryption.required` nothing plaintext is answered.
    if (this.#encryption?.required && call.encrypted !== true) {
      this.#refusePlaintext('http');
      return void new ServerHttpTransport(call, { headers }).error(426);
    }
    // No Content-Type override here: which codec's type applies depends on
    // the MODE (packet vs REST), decided below — a blanket header would
    // advertise the packet framing on REST bodies it never framed.
    const target = split(call.url ?? '/', '?');
    const pathname = target[0];
    const params = target[1];
    const match = this.matchPath(pathname);
    const isOff = this.#acceptRpc !== true && !this.acceptsRpc;
    if (isOff && (match?.mode === 'packet' || pathname === this.eventsPath)) return this.#turnAwayCall(call, headers);
    if (this.#sse) {
      if (pathname === this.eventsPath && (call.method ?? 'GET').toUpperCase() === 'GET') {
        return void this.#handleSseOpen(call, params, headers);
      }
      const channelId = call.headers?.[CHANNEL_HEADER];
      if (channelId && call.method === 'POST' && match?.mode === 'packet') {
        return void this.#handleChannelPost(call, channelId, headers);
      }
    }
    if (!match) {
      this.#log.warn({ event: 'http.refused', code: 404, path: pathname });
      this.#otel.recordCall(UNKNOWN_TARGET, 'error', 404);
      return void new ServerHttpTransport(call, { headers }).error(404);
    }
    if (match.mode === 'packet') return this.#handlePacketPost(call, headers);
    return this.#handleRest(call, match.rest, params, headers, isOff);
  }

  // The one query-string seam: the injected parser (qs and friends) when
  // configured, the prototype-safe URLSearchParams default otherwise.
  #parseQuery(params) {
    return this.#querystring ? this.#querystring.parse(params ?? '') : parseParams(params);
  }

  // GET {basePath}/events — opens (or re-attaches) an SSE channel. The id
  // may arrive by header (preferred — URLs end up in logs) or query param.
  #handleSseOpen(call, params, headers) {
    const query = this.#parseQuery(params);
    // `<id>.<secret>` — the header, else the query (URLs end up in logs).
    const ref = splitChannelRef(call.headers?.[CHANNEL_HEADER] || lastOf(query.channel) || '');
    const lastEventId = call.headers?.['last-event-id'] ?? lastOf(query.lastEventId) ?? null;
    // A new channel's codec, from the tokens in the query: its text form —
    // a data line is text. A re-attach keeps the channel's own.
    const offered = this.selectCodec(query[CODEC_PARAM], 'sse');
    const codec = offered === null ? null : this.openCodec(offered, 'sse');
    this.#sse.open(call, { channelId: ref?.id ?? null, secret: ref?.secret ?? '', lastEventId, headers, codec });
  }

  // POST {basePath} — a JSON call packet (or a batch array) in the body.
  async #handlePacketPost(call, headers) {
    // A body a negotiated codec wrote names its token (protocol.md#packet-codecs):
    // read with it, and answered with it. One this server does not speak — an
    // instance of a fleet that knows another envelope version — is a 415 its
    // `wrpc-codec` header says what to pick instead of; nothing was read.
    const token = codecOfType(call.headers?.['content-type']);
    const codec = token === null ? null : this.openCodec(token, 'http', true);
    if (token !== null && codec === null) {
      this.#otel.recordCall(UNKNOWN_TARGET, 'error', 415);
      const error = new WrpcError('Unsupported packet codec', { code: 415, expose: true });
      return void new ServerHttpTransport(call, { headers }).error(415, { error });
    }
    // Mode-aware: only packet-mode responses carry the packet codec's type.
    if (codec !== null) headers['Content-Type'] = `${CODEC_TYPE}; codec=${token}`;
    else if (this.#codec?.contentType) headers['Content-Type'] = this.#codec.contentType;
    const packet = call.method === 'POST' ? this.#decodeBody(call.body, codec, call.raw ?? null) : null;
    const batch = this.#batchIds(packet);
    const transport = new ServerHttpTransport(call, {
      headers,
      batch,
      compression: this.#compression,
      failed: this.#httpFailed,
      unwritable: this.#httpUnwritable,
    });
    if (codec !== null) transport.codec = codec;
    if (call.method !== 'POST') {
      this.#log.warn({ event: 'http.refused', code: 403, method: call.method });
      this.#otel.recordCall(UNKNOWN_TARGET, 'error', 403);
      return void transport.error(403);
    }
    // Revision 1 unless the caller asked for a framed answer: a 1.0 client
    // reads the body as JSON whatever its type says (protocol.md#versioning).
    // The same call is a frame or JSON by its `Accept`, which a shared cache
    // must therefore key on. Settled before the client exists, which counts
    // the connection under its revision.
    if (this.#attachments) addVary(headers, 'Accept');
    if (!readsFrames(call.headers)) this.#speakRevision1(transport);
    const { restore, meta } = this.#identify(call);
    const client = this.#addClient(transport, restore, meta);
    client.hostRequest = call.hostRequest ?? null;
    client.hostShared = batch !== null;
    // An aborted or never-answered request must still evict the client:
    // the transport only self-closes when it writes a response.
    if (typeof call.onAbort === 'function') call.onAbort(() => transport.emit('close'));
    await client.ready;
    return void handleParsed(client, packet, call.body, this.#router, this.#limits);
  }

  // ANY {basePath}/unit/method?args — REST mode, args from query + body.
  //
  // A cross-site GET/HEAD carries the SameSite=Lax session cookie on
  // top-level navigation, so ambient-authority dispatch of session
  // procedures would be a CSRF hole. Safe methods therefore run WITHOUT the
  // cookie-restored session (public procedures only) unless the request
  // proves intent with a same-origin fetch header.
  async #handleRest(call, rest, params, headers, isOff = false) {
    const method = (call.method ?? 'GET').toUpperCase();
    // The REST body codec (codec.rest), when configured, re-frames every
    // REST body — declared and conventional, results, errors and requests.
    // The PACKET codec never applies here: REST's default audience is curl
    // and browsers, and its bodies are values, not packet frames.
    const restCodec = this.#restCodec;
    if (restCodec?.contentType) headers['Content-Type'] = restCodec.contentType;
    // Declarative routes first: a procedure that mapped itself onto a verb
    // and path owns that path. The conventional /:unit/:method mode stays
    // as the fallback, so introspection-driven callers keep working.
    const route = this.#router.hasRestRoutes ? this.#matchDeclaredRoute(method, rest) : null;
    if (route === null && isOff) return this.#turnAwayCall({ ...call, body: null }, headers);
    // Declarative-route refusals answer in REST shape too (a plain wire
    // error object), not as callback envelopes — same contract as a hit.
    if (route?.malformed) {
      this.#log.warn({ event: 'http.refused', code: 400, path: rest });
      this.#otel.recordCall(UNKNOWN_TARGET, 'error', 400);
      return void new ServerHttpTransport(call, { headers, rest: { codec: restCodec } }).error(400);
    }
    if (route?.allowed) {
      this.#log.warn({ event: 'http.refused', code: 405, method, path: rest });
      this.#otel.recordCall(UNKNOWN_TARGET, 'error', 405);
      const headersWithAllow = { ...headers, Allow: route.allowed.join(', ') };
      return void new ServerHttpTransport(call, { headers: headersWithAllow, rest: { codec: restCodec } }).error(405);
    }
    return this.#runRest(call, { method, route, rest, query: this.#parseQuery(params), headers });
  }

  /**
   * A REST call whose route its host matched itself — the fastify adapter's
   * native routes: the host owns the listener, the routing and the reading
   * of the body, and the call runs the lifecycle it runs everywhere. `route`
   * is one of `router.restRoutes()`; `given`:
   *
   * - `params`, `query`: as the host parsed them;
   * - `body`: `{ raw }`, the bytes or text that arrived, or null — with
   *   `refused`, the error of a host whose own parser would not read it, the
   *   call answers 400 and runs nothing; or `{ value, format }`, a body the host has parsed — `'parsed'` where a
   *   parser of the host's own did, whose text is not to be had;
   * - `source`: what the host's hooks know the request as (`extra.source`);
   * - `router`: a view of the bound router with a plan of the host's
   *   (`viewOf` in src/rpc/router.js), the bound router otherwise;
   * - `fail(error, code)`: takes an error in the place of the wire answer.
   *
   * Answered through `call.respond`, like every HTTP call.
   */
  async handleRoute(call, route, given) {
    // A route of the host's is a plaintext request by construction — a sealed
    // one is unwrapped by handleHttpCall and answered by the core's own REST.
    if (this.#encryption?.required && call.encrypted !== true) {
      this.#refusePlaintext('http');
      const rest = { codec: this.#restCodec, fail: given.fail };
      return void new ServerHttpTransport(call, { headers: { ...ROUTE_HEADERS }, rest }).error(426);
    }
    const method = (call.method ?? 'GET').toUpperCase();
    return this.#runRest(call, { method, route, rest: null, query: given.query, headers: { ...ROUTE_HEADERS }, given });
  }

  // One REST call past its routing. `given` is null for a request this core
  // read itself (handleRoute says what it holds).
  async #runRest(call, { method, route, rest, query, headers, given = null }) {
    const restCodec = this.#restCodec;
    if (restCodec?.contentType) headers['Content-Type'] = restCodec.contentType;
    const params = given === null ? (route?.params ?? {}) : given.params;
    const router = given?.router ?? this.#router;
    // A body written by the procedure's schema (protocol.md#rest-bodies),
    // where a level's `codec.rest` turns it on: the body that IS the value
    // a schema describes — a conventional call's args, a declared route's
    // result. One that names a schema this server does not read it with is
    // a 415 that read nothing.
    const typing = this.#restTyping(route, rest, call.headers);
    if (typing.refused) {
      this.#otel.recordCall(UNKNOWN_TARGET, 'error', 415);
      const shape = route ? { codec: restCodec, fail: given?.fail } : null;
      const refusal = new ServerHttpTransport(call, { headers, rest: shape });
      return void refusal.error(415, { error: new WrpcError('Unsupported Media Type', { code: 415, expose: true }) });
    }
    if (typing.vary) addVary(headers, 'Accept');
    const transport = new ServerHttpTransport(call, {
      headers,
      // A host that matched the route compresses what it answers itself.
      compression: given === null ? this.#compression : null,
      failed: this.#httpFailed,
      rest: route
        ? {
            fail: given?.fail,
            isHosted: given !== null,
            status: route.http.status,
            codec: restCodec,
            typed: typing.output,
            untyped: typing.output === null ? null : (error) => this.#untyped(route, error),
            headers: route.http.headers,
            cache: route.http.cache,
            access: route.proc.access,
            hasSession: () => Boolean(client?.session),
          }
        : null,
    });
    const safeMethod = method === 'GET' || method === 'HEAD';
    // The conventional mode answers a callback envelope, as packet mode
    // does: a framed one only for a caller that asked for it — to curl, a
    // 1.0 client or a browser's fetch it stays the JSON 1.0 answered. A
    // declared route's body is a plain value and has no frame either way.
    // Settled before the client exists, which counts it under its revision.
    if (route === null && this.#attachments) addVary(headers, 'Accept');
    if (route === null && !readsFrames(call.headers)) this.#speakRevision1(transport);
    // For a per-request client the connection IS the call, so the declared
    // data doubles as this call's meta: a curl caller passes x-wrpc-meta and
    // a hook reads context.callMeta, same as on ws.
    const { data, restore, meta } = this.#identify(call, safeMethod);
    const client = this.#addClient(transport, restore, meta);
    // #addClient assigned the packet codec; REST bodies are not packet
    // frames, so it comes back off. The conventional mode's callback
    // envelope IS the body value, so the rest codec (when configured)
    // takes the packet codec's slot on the transport.
    transport.codec = restCodec;
    // The response seam a REST handler reaches as `context.http`: the
    // request line, and setHeader()/status() onto this very response.
    // Null on every other transport, and on packet-mode HTTP, where one
    // response answers a whole batch.
    client.http = httpReply(call, method, transport, params, query);
    client.hostRequest = call.hostRequest ?? null;
    client.hostShared = false;
    if (typeof call.onAbort === 'function') call.onAbort(() => transport.emit('close'));
    await client.ready;
    const id = this.#generateId();
    const credential = bearerOf(client, call.headers);
    if (given === null && isParsedBody(call.body)) {
      given = { body: { value: call.body, format: 'json', raw: call.raw ?? undefined } };
    }
    const body = rawBody(given === null ? call.body : given.body.raw);
    const input = restInput({ route, given, body, params, query, typed: typing.input, restCodec });
    if (route) {
      // REST semantics: the request arrives structured, and the SAME shape
      // is what a ws caller passes by hand — the mapping only defines how
      // an HTTP request is unpacked into args.
      const args = { params, query, body };
      const packet = { type: 'call', id, method: `${route.unitKey}/${route.methodName}`, args };
      if (data) packet.meta = data;
      if (credential !== null) packet.auth = credential;
      copyTraceHeaders(call.headers, packet);
      // Returned, not let go of: what escapes it is answered by whoever
      // called (handleHttpCall, a host's route) — unheard, it was an
      // unhandled rejection, which ends the process.
      return handleRpc(client, packet, router, input, 'rest');
    }
    const parts = split(rest, '/');
    const unit = parts[0];
    const name = parts[1];
    // The conventional mode merges the query and the body into one bag of
    // args; until it is parsed, the two are apart.
    const packet = { type: 'call', id, method: `${unit}/${name}`, args: { query, body } };
    if (data) packet.meta = data;
    if (credential !== null) packet.auth = credential;
    copyTraceHeaders(call.headers, packet);
    return handleRpc(client, packet, this.#router, input, 'rest');
  }

  // Splits and percent-decodes the path, then consults the router's trie.
  //
  // (httpReply lives below the class — see the module tail.)
  // A malformed escape answers 400 rather than throwing into the host.
  #matchDeclaredRoute(method, rest) {
    const raw = rest.split('/');
    // Nothing escaped: decodeURIComponent would hand every segment back
    // unchanged, and never throws — ~380 -> ~35 ns on a three-segment path
    // (bench/http-call.js).
    if (!rest.includes('%')) return this.#router.matchRest(method, raw);
    // The decode loop bench/http-call.js measures (decodeEach).
    // oxlint-disable-next-line unicorn/no-new-array
    const segments = new Array(raw.length);
    for (let i = 0; i < raw.length; i++) {
      try {
        segments[i] = decodeURIComponent(raw[i]);
      } catch {
        return { malformed: true };
      }
    }
    return this.#router.matchRest(method, segments);
  }

  // Fetch metadata (sent by every modern browser, absent for non-browser
  // peers): a cross-site top-level navigation is exactly what CSRF uses.
  #isSameOriginFetch(headers = {}) {
    const site = headers['sec-fetch-site'];
    if (!site) return true; // curl, server-to-server, older clients
    return site === 'same-origin' || site === 'none';
  }

  /** The `cors` it was built with: the origins a host's upgrade gate asks about as well. */
  get cors() {
    return this.#cors;
  }

  /**
   * Whether RPC is on (`acceptRpc`): off, packets, `/unit/method` calls and
   * new connections are answered 503, and a live connection is once more
   * and then closed (1013) — so its client moves to the declared REST
   * routes. A switch that throws is on.
   */
  get acceptsRpc() {
    if (typeof this.#acceptRpc === 'boolean') return this.#acceptRpc;
    try {
      return this.#acceptRpc() !== false;
    } catch (error) {
      this.#log[levelFor(this, 'rpc.off.failed')]({ event: 'rpc.off', err: error });
      return true;
    }
  }

  // A message to a host whose RPC is switched off: every packet of it that
  // waits for an answer gets one, a heartbeat is answered with the refusal,
  // and the connection ends. Once: what comes after it is not read.
  #turnAway(client, data, close) {
    if (this.#turned.has(client)) return;
    this.#turned.add(client);
    this.#log[levelFor(this, 'rpc.off')]({ event: 'rpc.off', transport: client.transportKind, peer: client.source });
    const error = switchedOff();
    const packets = data === null ? null : client.decodePacket(data);
    const list = Array.isArray(packets) ? packets : [packets];
    for (let i = 0; i < list.length; i++) {
      const id = isPacketId(list[i]?.id) ? list[i].id : '';
      if (list[i]?.type === 'call' || list[i]?.type === 'subscribe') {
        this.#otel.recordCall(UNKNOWN_TARGET, 'error', 503);
      }
      if (list[i]?.type === 'subscribe') client.send({ type: 'end', id, error: wireError(503, error) });
      else client.error(503, { id, error, level: 'debug' });
    }
    close();
  }

  // The same for a request: every call of its body answered 503, and the
  // event stream it was sent beside ends as a socket does.
  #turnAwayCall(call, headers) {
    this.#log[levelFor(this, 'rpc.off')]({ event: 'rpc.off', transport: 'http' });
    const packet = call.method === 'POST' ? this.#decodeBody(call.body) : null;
    const batch = this.#batchIds(packet);
    const transport = new ServerHttpTransport(call, { headers, batch });
    const ids = batch ?? [packet?.id];
    const error = switchedOff();
    for (let i = 0; i < ids.length; i++) {
      this.#otel.recordCall(UNKNOWN_TARGET, 'error', 503);
      transport.error(503, { id: isPacketId(ids[i]) ? ids[i] : '', error });
    }
    if (this.#sse === null || call.method !== 'POST') return;
    const ref = splitChannelRef(call.headers?.[CHANNEL_HEADER] || '');
    const channel = ref === null ? null : this.#sse.get(ref.id);
    if (channel && this.#sse.holds(channel, ref.secret)) channel.client.close();
  }

  /** True while drain() runs: new calls are refused with 503. */
  get draining() {
    return this.#draining;
  }

  /**
   * False while a backplane channel subscribe is failing and being retried
   * (rooms or cluster): the node can publish but cannot HEAR — the
   * half-connected state a readiness probe should drain it on. Always true
   * without a backplane.
   */
  get healthy() {
    return (this.#backplane === null || this.#backplane.healthy) && this.#cluster.healthy;
  }

  /**
   * The graceful half of a shutdown: stop taking new calls (they answer
   * 503) and wait up to `timeout` ms for the in-flight ones to settle.
   * Subscriptions are deliberately NOT waited for — a live feed has no
   * natural end; it is ended by the close that follows. Resolves early the
   * moment nothing is in flight; a 0/absent timeout is a no-op.
   */
  async drain(timeout = 0) {
    if (!(timeout > 0)) return;
    // Announced once: a binding that pulls work on its own (a broker
    // consumer) stops fetching here instead of taking messages only to
    // answer them 503.
    if (!this.#draining) {
      this.#draining = true;
      this.emit('draining').catch((error) => this.#log.error({ err: error, event: 'listener.draining' }));
    }
    const deadline = Date.now() + timeout;
    while (Date.now() < deadline) {
      let busy = 0;
      for (const client of this.#clients) busy += client.calls.size;
      if (busy === 0) return;
      await new Promise((resolve) => setTimeout(resolve, 25));
    }
  }

  async close() {
    // Announced first, while everything still works: a binding that pulls
    // work on its own (a broker consumer) stops fetching before its client
    // is torn down under it. Awaited last, below.
    const closing = this.emit('close');
    if (this.#sse) this.#sse.close();
    for (const client of this.#clients) client.close();
    this.#clients.clear();
    this.#byId.clear();
    // The goodbye goes out first, while the backplane binder still works:
    // other nodes evict this instance immediately instead of waiting out
    // the presence timeout.
    this.#cluster.close();
    // Unsubscribe before dropping the rooms, so the registry's last-member
    // callbacks have nothing left to do. The injected backplane itself is
    // never closed here: its lifetime belongs to whoever created it.
    if (this.#backplane) this.#backplane.close();
    this.#rooms.clear();
    // The listeners had the whole teardown to run; a shutdown that awaits
    // close() ends once they are done — a broker binding's consumers
    // stopped, not merely asked to. A listener that throws is a line, never
    // a close that fails.
    await closing.catch((error) => this.#log.error({ err: error, event: 'listener.close' }));
  }
}

module.exports = {
  Client,
  Context,
  DEFAULT_MAX_SUBSCRIPTIONS,
  DEFAULT_MAX_CALLS,
  copyTraceHeaders,
  rpcOptions,
  rpcOf,
  RpcServer,
};
