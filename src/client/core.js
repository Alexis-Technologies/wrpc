'use strict';

// The client core: the ClientTransport base and WrpcClient itself
// (WrpcError, re-exported here, is src/errors.js's). It knows no transport
// of its own: the two a url's scheme picks are in ./transports.js and are
// handed to it by ../client.js (SCHEMES), every other one is a class an
// application imports from its subpath and hands to connect().

const {
  Emitter,
  jsonParse,
  isCodec,
  isNegotiatedCodec,
  toKebab,
  backoffDelay,
  createEventStream,
  resolveGenerateId,
  checkLimit,
  remember,
} = require('../utils.js');
const { ConfigError, ArgumentError, WrpcError, ClosedError, ProtocolError, statusIn } = require('../errors.js');
const { generateUUID } = require('../runtime/node.js');
const { chunkDecode } = require('../chunks.js');
const { hasBytes, encodeAttachments, decodeAttachments, isAttachmentsFrame } = require('../attachments.js');
const {
  WrpcReadable,
  WrpcWritable,
  shown,
  overCap,
  sweepStreams,
  sweepWritables,
  paceReader,
  STREAM_IDLE_TIMEOUT,
  STREAM_HOLD_TIMEOUT,
  MAX_STREAMS,
  MAX_STREAM_BUFFER,
} = require('../streams.js');
const { createLoggerWriter, emitterWarning } = require('../logging.js');
const { pause, Renewal } = require('./renewal.js');
const { ClientHooks, OVER } = require('./hooks.js');
const { JSON_FORM, Input, arrivedAs, formOf } = require('../lifecycle.js');
const { readMessage, payloadOf } = require('../raw.js');
const {
  META_HEADER,
  META_PREFIX,
  HEADERS_PARAM,
  META_PARAM,
  WRPC_V1,
  WRPC_V2,
  FRAME_MARK,
  FRAME_ATTACHMENTS,
  FRAME_PROTOARRAY,
  TYPED_IN,
  TYPED_OUT,
  CODEC_TYPE,
  ROOMS_LEFT,
} = require('../wire.js');

// What a client without telemetry reports to. The writer is
// @alexify/wrpc/telemetry's, handed over as a value (createTelemetry).
const noop = () => {};
const NO_TELEMETRY = Object.freeze({
  enabled: false,
  recordConnection: noop,
  recordReconnect: noop,
  recordHeartbeat: noop,
  recordRefresh: noop,
  inject: noop,
});
const telemetryOf = (telemetry) => {
  if (!telemetry) return NO_TELEMETRY;
  if (typeof telemetry.client === 'function') return telemetry.client();
  throw new ConfigError("WrpcClient: options.telemetry takes createTelemetry({ api }) ('@alexify/wrpc/telemetry')");
};

// What a client whose codec types no payloads asks (protocol.md#typed-payloads):
// every payload is as it is. The other half comes with the codec that has one
// (`clientPayloads` of @alexify/wrpc/protoarray's).
const asItIs = (packet, part, target, value) => value;
const NO_PAYLOADS = Object.freeze({
  table: null,
  schemaOf: noop,
  learnUnit: noop,
  opened: noop,
  agreed: noop,
  typed: (packet) => packet,
  projected: asItIs,
  untyped: asItIs,
});

// How many cancelled calls a client remembers the ids of (see #cancel).
const MAX_CANCELLED = 1024;

// The Emitter's own methods, for the one place that must not read them off a
// unit (see #handleEvent).
const UNIT = Emitter.prototype;

const CALL_TIMEOUT = 7 * 1000;

// Cap on the transport handshake. Connection setup is the one phase with no
// liveness signal at all: the heartbeat starts after 'open', and nothing
// schedules the next reconnect attempt while open() is pending — so a
// handshake that neither opens nor errors (a mobile network that swallows
// SYNs, a proxy that accepts and stalls) would park the whole ladder.
const CONNECT_TIMEOUT = 30 * 1000;
const CONNECT_TIMEOUT_ERROR = { message: 'Connect timeout', code: 408 };

// What a call that outlived callTimeout rejects with: 408, coded like every
// other client-produced refusal, so `error.code` checks work here too.
const REQUEST_TIMEOUT_ERROR = { message: 'Request timeout', code: 408 };
const RECONNECT_TIMEOUT = 2 * 1000;

// 499, nginx's "client closed request": the caller took the call back, so
// it is neither a server fault nor a success.
const CANCELLED_ERROR = { message: 'Cancelled by the caller', code: 499 };

// What every in-flight call is rejected with the moment the connection is
// gone: an answer can no longer arrive, and waiting out callTimeout would
// just park the caller on a corpse.
const CONNECTION_CLOSED_ERROR = { message: 'Connection closed', code: 503 };

const RECONNECT = {
  minDelay: RECONNECT_TIMEOUT,
  maxDelay: 30 * 1000,
  factor: 2,
  jitter: true,
  retries: Infinity,
};

// App-level heartbeat. A browser WebSocket exposes no protocol-level ping,
// so a connection that died without a close frame (dropped NAT mapping,
// suspended laptop, a proxy that stopped forwarding) looks perfectly open
// from JavaScript until the first call times out. Sending `{type:'ping'}`
// and expecting `{type:'pong'}` is the only liveness signal available.
const HEARTBEAT = { interval: 30 * 1000, timeout: 10 * 1000 };

// Call batching. Several calls issued in the same tick travel as ONE frame
// (a JSON array), which on HTTP is one request instead of N and on a
// WebSocket is one frame instead of N. Only `call` packets batch: a ping, a
// cancel or an unsubscribe is a control packet whose whole point is to
// arrive now.
const BATCH = { flush: 'microtask', maxSize: 16, maxBytes: 64 * 1024 };

// Client-side pre-validation: the introspected input schema parts compiled
// by an app-injected `validatorCompiler` (ajv), so a doomed call rejects
// locally with the SAME 400 + details it would earn from the server —
// without the round trip. wrpc imports no schema library; without the
// injection this costs nothing.
const PREVALIDATE_PARTS = [
  ['params', 'params'],
  ['querystring', 'query'],
  ['body', 'body'],
];

// A header value must stay latin-1 or fetch throws a TypeError deep inside
// the transport, long after the mistake was made.
const HEADER_SAFE = /^[ -~]*$/;

// Mirrors the server's metaMaxBytes default: past it the server drops the
// entire declared bag, so refusing here is the difference between a visible
// warning and a label that silently stopped arriving.
const META_MAX = 2048;

// A timeout as a timer takes it: a number of milliseconds, up to 2^31 - 1.
// `callTimeout: '300'` — a value straight out of an environment variable —
// used to be added to Date.now() as a string: a deadline a quadrillion
// milliseconds away, so no call ever timed out, and a one-millisecond timer
// re-armed eight hundred times a second with a TimeoutOverflowWarning each.
const timeoutOf = (name, value) => {
  if (typeof value === 'number' && value > 0 && value < 2 ** 31) return value;
  throw new ConfigError(`WrpcClient: ${name} must be a number of milliseconds from 1 to 2^31 - 1`);
};

// Monotonic where available; Date.now is the fallback for a host without it.
const now = () => (typeof performance === 'object' ? performance.now() : Date.now());

// Heartbeat timers are unref'd so the beat itself never keeps a process
// alive — the live socket is already a ref'd handle, so an idle-but-connected
// client still holds the loop open. The RECONNECT timer is deliberately NOT
// unref'd: during an outage there is no socket left to hold the loop, and a
// process whose only work is a wrpc client must not exit mid-reconnect.
// (In a browser setTimeout returns a number and there is nothing to unref.)
const unref = (timer) => {
  if (timer && typeof timer.unref === 'function') timer.unref();
  return timer;
};

const normalizeReconnect = (options) => {
  const { reconnect, reconnectTimeout } = options;
  if (reconnect === false) return { ...RECONNECT, retries: 0 };
  const base = reconnectTimeout ? { ...RECONNECT, minDelay: reconnectTimeout } : RECONNECT;
  // Both paths share the invariants: a `reconnectTimeout` above the default
  // cap would otherwise silently reconnect FASTER than asked, since the cap
  // wins inside backoffDelay.
  const merged = reconnect ? { ...base, ...reconnect } : { ...base };
  if (!(merged.minDelay > 0)) merged.minDelay = RECONNECT.minDelay;
  if (!(merged.maxDelay >= merged.minDelay)) merged.maxDelay = merged.minDelay;
  // How long an open connection must SURVIVE before the attempt counter
  // resets (see the 'open' handler). Defaults to minDelay; 0 restores the
  // old reset-on-open behavior.
  if (!(merged.stableAfter >= 0)) merged.stableAfter = merged.minDelay;
  return merged;
};

const normalizeBatch = (options) => {
  const { batch } = options;
  if (!batch) return null;
  const merged = { ...BATCH, ...(batch === true ? {} : batch) };
  const timed = typeof merged.flush === 'number' && merged.flush >= 0;
  if (!timed && merged.flush !== 'microtask') merged.flush = BATCH.flush;
  if (!(merged.maxSize > 1)) merged.maxSize = BATCH.maxSize;
  if (!(merged.maxBytes > 0)) merged.maxBytes = BATCH.maxBytes;
  return merged;
};

const normalizeHeartbeat = (options) => {
  const { heartbeat } = options;
  if (heartbeat === false || heartbeat === 0) return null;
  if (!heartbeat) return HEARTBEAT;
  const merged = { ...HEARTBEAT, ...heartbeat };
  if (!(merged.interval > 0) || !(merged.timeout > 0)) return null;
  return merged;
};

// A REST answer's body through codec.rest. Error statuses decode through
// the same codec — the wire error object arrives codec-framed exactly like
// a result.
const decodeRest = (rest, body) => {
  try {
    return body.length === 0 ? undefined : rest.decode(body);
  } catch {
    return null;
  }
};

// An endpoint's query as the server reads it back (parseParams): a list is
// its key repeated, and what is undefined was not given.
const searchOf = (query) => {
  const search = new URLSearchParams();
  for (const key of Object.keys(query)) {
    const values = Array.isArray(query[key]) ? query[key] : [query[key]];
    for (const value of values) if (value !== undefined) search.append(key, value);
  }
  return `${search}`;
};

// A message's bytes as a view, or null for what is not bytes (the proxy's
// ports read them the same way).
const viewOf = (data) => {
  if (data instanceof Uint8Array) return data;
  return data instanceof ArrayBuffer ? new Uint8Array(data) : null;
};

const toByteView = async (input) => {
  if (typeof input.arrayBuffer === 'function') {
    const buffer = await input.arrayBuffer();
    return new Uint8Array(buffer);
  }
  return new Uint8Array(input);
};

// A wire error ({ message, code, details }) as the WrpcError a call rejects
// with: the server's answer, or one of the client's own refusals above.
// `details` is the optional wire field, absent on most errors.
const toWrpcError = (wire) => new WrpcError(wire.message, { code: wire.code, details: wire.details });

// The args of one attempt: a copy, so that a field a hook puts there is not
// in the caller's own object — nor there twice after a retry.
const ownArgs = (args) => {
  const isPlain = typeof args === 'object' && args !== null && Object.getPrototypeOf(args) === Object.prototype;
  return isPlain ? { ...args } : args;
};

// How an endpoint's answer is read by the attempt that waits for it.
const formOfRest = (format, parse) => ({ format, encode: null, parse });

const noResponder = (name) => ({ message: `No responder for '${name}'`, code: 501 });

// What a responder failed with, as it is said to whoever asked. Same
// exposure rule the server applies, to the message as to the details: a 4xx
// is part of the conversation, a 5xx's internals stay here unless the error
// opts in. The message used to travel whatever the code — `Cannot read
// properties of null (reading 'secretField')` to whoever asked, which over
// a mesh is another peer.
const wireOf = (error) => {
  const code = statusIn(error) ?? 500;
  const said = code < 500 || error?.expose === true;
  const wire = { message: (said && error?.message) || 'Responder failed', code };
  if (said && error?.details !== undefined) wire.details = error.details;
  return wire;
};

// What the client's own rights answer for a method the introspected `authz`
// says it may not call: the server's refusal, said locally — nothing
// went on the wire, and no refresh helps it.
const LOCAL_FORBIDDEN = Object.freeze({
  message: 'Forbidden',
  code: 403,
  details: { reason: 'forbidden', local: true },
});

const RIGHTS = ['preAuthorize', 'authorize'];
const rightsOf = (options) => {
  const rights = { preAuthorize: options.preAuthorize ?? null, authorize: options.authorize ?? null };
  for (const name of RIGHTS) {
    if (rights[name] === null || typeof rights[name] === 'function') continue;
    throw new ConfigError(`WrpcClient: options.${name} must be a function`);
  }
  return rights.preAuthorize === null && rights.authorize === null ? null : rights;
};

// A compiled validator's issues, in either of fastify's spellings: ajv's
// (a boolean, the issues on `.errors`) or { error } — null when it holds.
const issuesOf = (validate, value) => {
  const verdict = validate(value);
  if (verdict === true) return null;
  if (verdict !== null && typeof verdict === 'object') {
    // A promise is no verdict this end waits for — the server checks what a
    // client sends in any case — and read as one it let every value through.
    if (typeof verdict.then === 'function') {
      verdict.then(null, () => null);
      return [{ message: 'a client validator must answer synchronously', instancePath: '' }];
    }
    if (!verdict.error) return null;
    return verdict.error.validation ?? [{ message: verdict.error.message, instancePath: '' }];
  }
  return verdict ? null : (validate.errors ?? []);
};

// A compiler of either spelling — fastify's ({ schema, ... }) => fn, or an
// object with compile(schema) — as the function, or null for none.
const compilerOf = (value, name) => {
  if (value === undefined || value === null) return null;
  if (typeof value === 'function') return value;
  if (typeof value.compile === 'function') return ({ schema }) => value.compile(schema);
  throw new ConfigError(`WrpcClient: options.${name} must be a function or an object with compile(schema)`);
};

// The client's switches: `input` — a call is checked before it is sent —
// and `output` — an ask's answer is checked before it is. 3.x spelled the
// compiler here.
const checksOf = (validation) => {
  if (validation === undefined) return { input: true, output: false };
  if (typeof validation !== 'object' || validation === null || validation.ajv !== undefined) {
    throw new ConfigError(
      'WrpcClient: options.validation takes the switches { input?, output? } since 4.0 — the ajv is validatorCompiler',
    );
  }
  return { input: validation.input !== false, output: validation.output === true };
};

const compilePrevalidate = (compile, schema) => {
  const parts = [];
  for (const entry of PREVALIDATE_PARTS) {
    const part = entry[0];
    if (schema[part] === undefined) continue;
    parts.push([part, entry[1], compile({ schema: schema[part], httpPart: part })]);
  }
  if (parts.length === 0) return null;
  return (args) => {
    const value = args && typeof args === 'object' ? args : {};
    let issues = null;
    for (const entry of parts) {
      const found = issuesOf(entry[2], value[entry[1]] ?? {});
      if (found === null) continue;
      issues ??= [];
      for (const item of found) {
        issues.push({ message: item.message, path: `/${entry[0]}${item.instancePath ?? ''}` });
      }
    }
    if (issues) {
      const messages = [];
      for (const issue of issues) messages.push(`${issue.path} ${issue.message}`);
      throw new WrpcError(messages.join('; '), { code: 400, details: { issues } });
    }
    return value;
  };
};

// A declared value has to survive being a header value on http/sse, so one
// rule produces it everywhere — including the ws query, which could carry
// richer JSON but must not, or the two transports would disagree on shape.
// null/undefined DROP the key rather than sending the string 'null': a
// header cannot say "absent", and a lie the server cannot undo is worse
// than an omission it can.
const toHeaderValue = (value) => {
  if (typeof value === 'string') return value;
  if (value === null || value === undefined) return null;
  if (typeof value === 'object') return JSON.stringify(value);
  return String(value);
};

// Normalizes one declared bag: keys to kebab, and — when the values will
// become header values — through toHeaderValue. Refusal-style like the
// server's half: a value that cannot ride drops with a warning rather than
// failing the connection it was only labelling.
const normalizeDeclared = (value, stringify, log) => {
  if (!value) return null;
  let out = null;
  for (const key in value) {
    if (key === '__proto__') continue;
    const name = toKebab(key);
    if (name.length === 0) continue;
    let entry = value[key];
    if (stringify) {
      entry = toHeaderValue(entry);
      if (entry === null) continue;
      if (!HEADER_SAFE.test(entry)) {
        log.warn({ event: 'declared.unsendable', key: name });
        continue;
      }
    }
    (out ??= {})[name] = entry;
  }
  return out;
};

// The declared-meta header block for one request, built once per open (or
// per request, when a call brings its own). Two spellings of the same bag:
// the canonical single header is type-faithful and needs one CORS entry;
// the prefixed one is what a gateway can route on, strip or inject, at the
// cost of string-only values and a CORS entry per key.
const metaHeaders = (meta, prefixed) => {
  if (!prefixed) return { [META_HEADER]: encodeURIComponent(JSON.stringify(meta)) };
  const out = {};
  for (const key in meta) {
    // Flattened like the connection bag (normalizeDeclared): a per-call bag
    // reaches this branch with its JSON types intact, and a non-string
    // value used to ride as-is — poisoning the byte accounting downstream
    // (undefined.length -> NaN) and silently dropping the whole block.
    const value = toHeaderValue(meta[key]);
    if (value !== null) out[META_PREFIX + key] = value;
  }
  return out;
};

// The connect URL of a transport whose constructor cannot set real headers
// — the WHATWG WebSocket by spec, a browser WebTransport too: connection-
// phase headers and metadata ride as ONE query parameter each. WebTransport
// has nothing else; ws uses it only by `carrier: 'query'` or under an empty
// offer (ws-handshake.browser.js). The server reads observed request headers
// first and these parameters only for names they do not carry. Loud caveat: the connect URL lands in proxy access logs — a
// device id belongs here, a secret does not.
const connectUrl = (url, headers, meta, log) => {
  const at = url.indexOf('?');
  // ONE budget for the whole query, as the server measures it (the length
  // of everything after '?', against metaMaxBytes — past it the server
  // drops the ENTIRE bag): what the url already carries counts, and so does
  // every separator. Two bags each within the cap used to be sent and
  // dropped together on the side that could not see it. Headers first,
  // meta after; what does not fit is refused loudly, and the connection
  // works un-labelled.
  let spent = at < 0 ? 0 : url.length - at - 1;
  const params = [];
  const declare = (param, bag) => {
    const value = encodeURIComponent(JSON.stringify(bag));
    const bytes = (spent > 0 ? 1 : 0) + param.length + 1 + value.length;
    if (spent + bytes > META_MAX) {
      return void log?.warn({ event: 'meta.oversize', carrier: 'query', param, bytes: spent + bytes });
    }
    spent += bytes;
    params.push(`${param}=${value}`);
  };
  if (headers) {
    declare(HEADERS_PARAM, headers);
    // Loud on purpose: the connect URL is what access logs keep.
    for (const key in headers) {
      if (key.toLowerCase() !== 'authorization') continue;
      log?.warn({ event: 'declared.exposed', key: 'authorization', carrier: 'query' });
      break;
    }
  }
  if (meta) declare(META_PARAM, meta);
  return params.length > 0 ? `${url}${at < 0 ? '?' : '&'}${params.join('&')}` : url;
};

// The transports a url's scheme picks where connect() is given none: filled
// by ../client.js. Not required here — they extend this module's
// ClientTransport, and an entry that dials neither (./webrtc) would carry both.
const SCHEMES = { __proto__: null };

// The scheme of a url; a relative one has none, and is a WebSocket's, which
// resolves it against the page.
const schemeOf = (url) => /^([a-z][a-z\d+.-]*):/i.exec(url)?.[1].toLowerCase() ?? 'ws';

// The class behind each name a transport went by before 5.0, and behind the
// schemes no built-in transport reads: a name and a transport nobody gave are
// refused with the import that mends it.
const TRANSPORTS = {
  __proto__: null,
  ws: "ClientWsTransport ('@alexify/wrpc')",
  http: "ClientHttpTransport ('@alexify/wrpc')",
  sse: "ClientSseTransport ('@alexify/wrpc/sse')",
  wt: "ClientWtTransport ('@alexify/wrpc/wt')",
  event: "ClientEventTransport ('@alexify/wrpc/worker')",
  webrtc: "ClientRtcTransport ('@alexify/wrpc/webrtc')",
  broker: "ClientBrokerTransport ('@alexify/wrpc/broker')",
  worker: "ClientWorkerTransport ('@alexify/wrpc/worker')",
};

// What a transport is called where one is named — a log line, a fallback's
// `from` and `to`, `extra.transport` of a hook: its class says so.
const kindOf = (Transport) => Transport.kind ?? 'custom';

// ws and http spell the same endpoint with different schemes; a fallback
// list crosses that line, so the URL is re-spelled per candidate.
const mapScheme = (url, Transport) => {
  if (Transport.kind === 'ws') return url.replace(/^https:/, 'wss:').replace(/^http:/, 'ws:');
  return url.replace(/^wss:/, 'https:').replace(/^ws:/, 'http:');
};

// The structural check every transport handed to connect() must pass, wrpc's
// own and an application's alike. Prototype-level: what connect() constructs
// is the class, so the class's prototype is what can answer for every future
// instance.
const isClientTransport = (Transport) => {
  if (typeof Transport !== 'function') return false;
  const proto = Transport.prototype;
  return (
    Boolean(proto) &&
    typeof proto.open === 'function' &&
    typeof proto.close === 'function' &&
    typeof proto.write === 'function' &&
    typeof proto.on === 'function'
  );
};

// The status a transport hands the calls a refused SEALED request carried
// (src/encryption/http.js throws EncryptionRefusedError): only the closed
// set the sealing layer vouches for — a retired key, a clock, a required
// mode — because the outer status of anything else is unauthenticated.
// Here and not in encryption/http.js: the transports must not load HPKE.
const refusedStatus = (error) =>
  error?.code === 'ALX_ERR_ENCRYPTION_REFUSED' &&
  (error.statusCode === 400 || error.statusCode === 409 || error.statusCode === 426)
    ? error.statusCode
    : 503;

class ClientTransport extends Emitter {
  active = false;
  // Whether the connection stays open: only a persistent one can carry a
  // cancel, an unsubscribe or a subscription's values.
  persistent = true;
  // Opt-in: only a transport that can silently die needs an app-level
  // heartbeat. A request/response transport has nothing to keep alive.
  heartbeat = false;
  // The protocol revision this connection speaks (protocol.md#versioning).
  // 2 on the carriers 1.0 never had; a transport a 1.0 peer can be behind
  // starts at 1 and raises it once its peer said 2 — only then does a
  // packet with bytes leave as a frame.
  revision = 2;
  // The packet codec and whether bytes leave as a frame, which WrpcClient
  // hands over at bind time: declared so every transport has both from
  // birth, read on every send and message.
  codec = null;
  attachments = true;
  // Whether the far end carries a stream's limit (protocol.md, `pace`): a
  // stream this client sends asks to be told one, and one it receives is
  // told one, only where this is true. Every carrier that reaches a wRPC
  // end directly does — one that reads neither ignores the field and says
  // nothing. A worker's port finds out from its first pong.
  pacing = true;

  constructor(url) {
    super();
    this.url = url;
  }

  send(packet) {
    // The codec is handed to the transport at bind time (client core).
    // `packet.meta` rides along so a transport with a header block can mirror
    // it; a control packet has none, and ws/worker ignore the argument. A
    // packet holding bytes leaves as an attachments frame (attachments.js)
    // unless the client opted out or the peer speaks revision 1, where the
    // bytes are the JSON 1.0 made of them; a codec owns the wire and skips it.
    const { codec } = this;
    if (codec) {
      // A negotiated codec frames bytes in its own wire, on revision 2.
      if (codec.negotiated === true) {
        const framed = this.attachments !== false && this.revision === 2;
        return void this.write(codec.encode(packet, null, framed), packet?.meta);
      }
      return void this.write(codec.encode(packet), packet?.meta);
    }
    const framed = this.attachments !== false && this.revision === 2 && hasBytes(packet);
    this.write(framed ? encodeAttachments(packet) : JSON.stringify(packet), packet?.meta);
  }

  // Drop the connection without waiting for a close handshake. The default
  // is a graceful close; transports that can hang on an unresponsive peer
  // override it.
  terminate() {
    this.close();
  }

  online() {}

  offline() {}

  // Synthesizes an error callback for every CALL packet a failed
  // request/response frame carried — the transport is the only party that
  // knows which ids just died with it, and without an answer each would
  // wait out its whole callTimeout. Shared by the http and sse legs; both
  // directions speak the codec when one is configured. Only `call` packets
  // are answered: a control packet has no caller parked on it, and a
  // subscribe's terminal signal is an `end`, not a callback.
  failPackets(data, status) {
    let parsed = null;
    try {
      if (this.codec) parsed = this.codec.decode(data);
      // A request with bytes left as an attachments frame: its calls are
      // parked on their ids like any other's.
      else if (typeof data === 'string') parsed = jsonParse(data);
      else if (isAttachmentsFrame(data)) parsed = decodeAttachments(data);
    } catch {
      parsed = null;
    }
    if (!parsed) return;
    const packets = Array.isArray(parsed) ? parsed : [parsed];
    const answers = [];
    for (const packet of packets) {
      if (!packet || typeof packet !== 'object' || packet.type !== 'call' || typeof packet.id !== 'string') continue;
      answers.push({
        type: 'callback',
        id: packet.id,
        error: { message: `HTTP request failed (${status})`, code: status },
      });
    }
    if (answers.length === 0) return;
    const frame = Array.isArray(parsed) ? answers : answers[0];
    this.emit('message', this.codec ? this.codec.encode(frame) : JSON.stringify(frame));
  }
}

class WrpcClient extends Emitter {
  static connections = new Set();
  static isOnline = true;

  static online() {
    WrpcClient.isOnline = true;
    for (const connection of WrpcClient.connections) {
      connection.#transport.online();
      if (!connection.active) {
        // #escalate, not emit('error'): Emitter throws for an unlistened
        // 'error', and a throw inside this loop would abandon the re-open
        // of every connection after this one.
        connection.open().catch((error) => connection.#escalate(error, 'online.open'));
      }
    }
  }

  static offline() {
    WrpcClient.isOnline = false;
    for (const connection of WrpcClient.connections) {
      connection.#transport.offline();
    }
  }

  static initialize() {
    if (typeof window !== 'undefined') {
      window.addEventListener('online', WrpcClient.online);
      return void window.addEventListener('offline', WrpcClient.offline);
    }
    if (typeof self !== 'undefined') {
      self.addEventListener('online', WrpcClient.online);
      self.addEventListener('offline', WrpcClient.offline);
    }
  }

  api = {};
  #log = null;
  #otel = null;
  #transport = null;
  #calls = new Map();
  #cancelled = new Set();
  #subscriptions = new Map();
  #batch = null;
  #pending = [];
  #pendingBytes = 0;
  // A flush is scheduled: on a microtask, or with the timer below. One kind
  // per field — the timer field held a string, a Timeout or null.
  #flushQueued = false;
  #flushTimer = null;
  #streams = new Map();
  // The streams this client SENDS, by id, while they are open — #streams
  // holds what the server announced. Where an answer on a stream's id finds
  // its writable (#unmatched); each takes itself out (WrpcWritable).
  #writables = new Map();
  // The last chunk that arrived as something other than bytes, converting.
  #converting = null;
  // How long a stream of the server's may go without a reader and without a
  // byte before it is failed and forgotten, and the timer of the next sweep
  // (#watchStreams).
  #streamIdleTimeout = STREAM_IDLE_TIMEOUT;
  // And how long an upload may stand at one limit of the server's before
  // the same sweep stops it (sweepWritables).
  #streamHoldTimeout = STREAM_HOLD_TIMEOUT;
  #sweeper = null;
  // What this client lets its server hold here: how many streams at once,
  // and the bytes of them no reader has taken (see #handleStream and
  // #handleBinary). A server's own limits, for the other direction — what
  // sends the streams may be a peer nobody vouches for (a WebRTC mesh).
  #maxStreams = MAX_STREAMS;
  #maxStreamBuffer = MAX_STREAM_BUFFER;
  // And how many streams this client may have open towards its server at
  // once (createStream): each is held by its receiver for as long as that
  // likes, with whatever feeds it.
  #maxOutboundStreams = MAX_STREAMS;
  // Behind a worker proxy this client is one page of several, and a server
  // stream reaches every one of them (see #handleStream).
  #shared = false;
  #callTimeout = CALL_TIMEOUT;
  #connectTimeout = CONNECT_TIMEOUT;
  #querystring = null;
  #validation = null;
  #serializer = null;
  #checks = { input: true, output: false };
  // An ask's answer by the name of its event: `emits.<e>.schema.returns` as
  // introspection carried it, and what the compilers made of it.
  #answerSchemas = new Map();
  #answerShapes = new Map();
  // The ordered fallback list (null without one) and the live candidate.
  #transports = null;
  #transportIndex = 0;
  #boundHandlers = null;
  #codec = null;
  // A codec negotiated per connection (@alexify/wrpc/protoarray), or null:
  // each transport offers its tokens and opens the one the server picked.
  #negotiated = null;
  // Typed payloads (protocol.md#typed-payloads), the codec's own: the schemas
  // this client holds, their offer and what the connection agreed on. It is
  // handed what only the client knows of its connection.
  #payloads = NO_PAYLOADS;
  // Binary attachments (attachments.js): on by default, `attachments:
  // false` sends every packet as JSON as revision 1 did.
  #attachments = true;
  #codecRest = null;
  #reconnect = RECONNECT;
  #reconnectTimer = null;
  // Arms on 'open', zeroes #attempt when it fires: the counter resets on a
  // connection that PROVED itself, not on the TCP open (see bind('open')).
  #stableTimer = null;
  #attempt = 0;
  #connected = false;
  // The authenticate hook and the settling of the first connect's afterOpen
  // run — open() awaits it so connect() returns an authenticated client.
  #authenticate = null;
  #authenticating = false;
  #opened = null;
  // What keeps the credential good (renewal.js): the refresh hook and its
  // schedule, the per-packet credential, the sign-out.
  #renewal;
  // The advisory rights (`preAuthorize`, `authorize`), asked of a method that
  // introspection brought an `authz` of, or null for a client that has none:
  // the server asks its own regardless.
  #rights = null;
  // Opt-in retry policy of calls and feeds (attempts, coded triggers, backoff).
  #retry = null;
  // The hooks of this client (hooks.js): asked `isOn` before anything of an
  // attempt is made, and out of every path where it is not.
  #hooks;
  // Connection-phase headers and metadata: objects, or functions
  // re-evaluated on every open so a reconnect presents fresh values.
  #headers = null;
  #meta = null;
  #metaFormat = 'json';
  #random = Math.random;
  #generateId = generateUUID;
  #pingSentAt = 0;
  #heartbeat = null;
  #pingTimer = null;
  #pongTimer = null;
  #loaded = new Set();
  // Units scaffolded from a static introspection artifact via use(). Kept
  // apart from #loaded: they are never re-introspected on reconnect — the
  // artifact is the contract, exactly as a generated .d.ts would be.
  #static = new Set();
  #unitMethods = new Map();
  #responders = new Map();
  #proxyPacket = null;
  #options = {};

  get active() {
    return this.#transport.active;
  }

  /** How many reconnect attempts have been made since the last open. */
  get attempt() {
    return this.#attempt;
  }

  /**
   * The facts of this connection's encrypted session — `{ protocol, pattern,
   * cipher, kid, remoteStatic, handshakeHash }` — or null when it is not
   * one. `handshakeHash` is unique to the handshake and the same on both
   * ends: what an `authenticate` hook binds a credential to.
   */
  get encryption() {
    return this.#transport.encryption ?? null;
  }

  /**
   * The protocol revision of the current connection: 2 when the peer reads
   * framed messages (bytes travel as bytes), 1 when it is a 1.0 peer — or
   * this client opted out with `attachments: false` — and bytes travel as
   * the JSON 1.0 made of them.
   */
  get revision() {
    return this.#transport.revision;
  }

  /**
   * The packet codec of the current connection: a static one, the codec a
   * negotiated one opened for this connection (`token`, `form`), or null
   * for JSON — what the server picked, or nothing in common.
   */
  get codec() {
    return this.#transport.codec ?? null;
  }

  constructor(url, transport, options = {}) {
    super({ warn: emitterWarning(options.logger) });
    this.#onDeadline = () => this.#expire();
    const {
      callTimeout,
      proxy,
      random,
      generateId,
      logger,
      telemetry,
      querystring,
      validation,
      validatorCompiler,
      codec,
    } = options;
    const { authenticate } = options;
    // Presents this connection's credential: awaited inside open() on the
    // first connect, and again on every reconnect BEFORE the subscriptions
    // are re-opened and the units re-loaded — the window an 'open' listener
    // structurally cannot reach (see #afterOpen).
    if (typeof authenticate === 'function') this.#authenticate = authenticate;
    this.#rights = rightsOf(options);
    const { retry } = options;
    // Opt-in, and NEVER buffering: a call that failed with a listed code is
    // re-issued (fresh packet id) after a jittered backoff, up to
    // `attempts` extra tries. Off by default — silent auto-retry surprises
    // exactly the calls that are not idempotent, so the application opts
    // whole-client and scopes non-idempotent procedures away from the
    // trigger codes (503 by default: the coded "connection closed /
    // draining" refusals a reconnect heals). A feed that ended with a
    // listed code is opened again by the same policy (#retryFeed).
    if (retry !== undefined && retry !== null && retry !== false) {
      const merged = {
        attempts: 2,
        on: [503],
        minDelay: 200,
        maxDelay: 2_000,
        factor: 2,
        jitter: true,
        ...(retry === true ? {} : retry),
      };
      if (!(merged.attempts > 0) || !Array.isArray(merged.on) || merged.on.length === 0) {
        throw new ConfigError('WrpcClient: options.retry needs attempts > 0 and a non-empty `on` code list');
      }
      this.#retry = merged;
    }
    const { headers } = options;
    // Connection-phase headers, distinct from per-call `meta`: they ride as
    // REAL request headers on http/sse (and any transport that can send
    // them), and as ONE query parameter on the browser ws connect URL —
    // the WHATWG WebSocket constructor takes no headers. Validated when the
    // server's procedure declares `schema.headers`.
    if (headers !== undefined && headers !== null) {
      const valid = typeof headers === 'function' || (typeof headers === 'object' && !Array.isArray(headers));
      if (!valid) throw new ConfigError('WrpcClient: options.headers must be an object or a function returning one');
      this.#headers = headers;
    }
    const { meta } = options;
    // Connection-phase metadata — headers' unvalidated sibling: never runs
    // through schema validation, lands on client.meta.data server-side, and
    // has a per-call twin (the packet `meta` field / context.callMeta).
    if (meta !== undefined && meta !== null) {
      const valid = typeof meta === 'function' || (typeof meta === 'object' && !Array.isArray(meta));
      if (!valid) throw new ConfigError('WrpcClient: options.meta must be an object or a function returning one');
      this.#meta = meta;
    }
    const { metaFormat } = options;
    // A sibling option rather than a descriptor on `meta`: that option
    // already means "an object OR a function returning one", so making the
    // object form ALSO mean a descriptor would be genuinely ambiguous —
    // { value, carrier } is a legitimate meta bag today. And not inferred
    // from the data either: "prefixed when every value is a string" would
    // make the wire shape depend on the payload, so one numeric field would
    // silently flip the connection and change what CORS has to allow.
    if (metaFormat !== undefined) {
      if (metaFormat !== 'json' && metaFormat !== 'prefixed') {
        throw new ConfigError("WrpcClient: options.metaFormat must be 'json' or 'prefixed'");
      }
      this.#metaFormat = metaFormat;
    }
    const { carrier } = options;
    // How the declared bags leave on the ws handshake. 'auto': real request
    // headers where the platform's WebSocket can set them (Node), subprotocol
    // carrier tokens where it cannot (a browser). 'protocol' forces the
    // tokens, 'query' the connect-URL parameters — for an intermediary that
    // mangles Sec-WebSocket-Protocol, at the price of labels in access logs.
    if (carrier !== undefined) {
      if (carrier !== 'auto' && carrier !== 'protocol' && carrier !== 'query') {
        throw new ConfigError("WrpcClient: options.carrier must be 'auto', 'protocol' or 'query'");
      }
      // A token needs an offer the server can answer next to it.
      if (carrier === 'protocol' && options.protocols?.length === 0) {
        throw new ConfigError("WrpcClient: carrier 'protocol' cannot ride an empty `protocols` offer");
      }
    }
    // Off by default, unlike the server: a client that printed on every
    // reconnect would be noise in a browser console nobody asked for.
    this.#log = createLoggerWriter(logger);
    this.#otel = telemetryOf(telemetry);
    if (callTimeout) this.#callTimeout = timeoutOf('callTimeout', callTimeout);
    const { streamIdleTimeout, streamHoldTimeout, maxStreams, maxStreamBuffer, maxOutboundStreams } = options;
    if (maxOutboundStreams !== undefined) {
      this.#maxOutboundStreams = checkLimit('WrpcClient', 'maxOutboundStreams', maxOutboundStreams);
    }
    if (streamIdleTimeout !== undefined) {
      this.#streamIdleTimeout = checkLimit('WrpcClient', 'streamIdleTimeout', streamIdleTimeout);
    }
    if (streamHoldTimeout !== undefined) {
      this.#streamHoldTimeout = checkLimit('WrpcClient', 'streamHoldTimeout', streamHoldTimeout);
    }
    if (maxStreams !== undefined) this.#maxStreams = checkLimit('WrpcClient', 'maxStreams', maxStreams);
    if (maxStreamBuffer !== undefined) {
      this.#maxStreamBuffer = checkLimit('WrpcClient', 'maxStreamBuffer', maxStreamBuffer);
    }
    this.#shared = Boolean(options.worker);
    const { connectTimeout } = options;
    // 0/false disables — for hosts that own their timeouts (tests, tooling).
    if (connectTimeout !== undefined) this.#connectTimeout = connectTimeout > 0 ? connectTimeout : 0;
    // Pluggable query-string serializer (qs and friends) for mapped REST
    // requests — the mirror of the server's `querystring` option, so array
    // encodings agree end to end.
    if (querystring && typeof querystring.stringify === 'function') this.#querystring = querystring;
    // fastify's validatorCompiler, ({ schema, httpPart }) => validate, and
    // serializerCompiler, ({ schema }) => serialize, or — structural, like
    // every injection — anything with compile(schema): ajv itself. The
    // first checks a call before it is sent (`validation.input`, on) and an
    // ask's answer (`validation.output`, off); the second writes the answer
    // by its `emits` entry's `schema.returns`.
    this.#checks = checksOf(validation);
    this.#validation = compilerOf(validatorCompiler, 'validatorCompiler');
    this.#serializer = compilerOf(options.serializerCompiler, 'serializerCompiler');
    if (Array.isArray(options.transport)) this.#transports = options.transport.slice();
    // The wire codec — the client half of the server's `codec` option. The
    // packet half must produce single-line text (SSE frames by line); the
    // optional `rest` section frames REST-leg bodies and may be binary.
    // Structural check shared with the server (isCodec).
    if (codec !== undefined && codec !== null) {
      if (isNegotiatedCodec(codec)) {
        this.#negotiated = codec;
        if (typeof codec.clientPayloads === 'function') {
          this.#payloads = codec.clientPayloads({
            table: () => this.#transport?.codec?.payloads ?? null,
            offers: () => !this.#proxyPacket && Boolean(this.#transport.persistent),
            send: (packet) => this.send(packet),
            debug: (entry) => this.#log.debug(entry),
          });
        }
      } else if (!isCodec(codec)) {
        throw new ConfigError(
          'WrpcClient: options.codec must provide encode(packet)/decode(text), a rest section, or both — or be a negotiated codec (protoarrayCodec)',
        );
      } else this.#codec = typeof codec.encode === 'function' && typeof codec.decode === 'function' ? codec : null;
      this.#codecRest = codec.rest ?? null;
    }
    if (proxy) this.#proxyPacket = proxy;
    // A packet codec owns the wire, so attachments are off under one.
    this.#attachments = options.attachments !== false && this.#codec === null;
    if (random) this.#random = random; // deterministic jitter in tests
    // Packet, subscription and stream ids; uuid v4 unless the app brings
    // its own (cuid/ulid/a test counter). Correlation ids, not secrets. A
    // bad generator is a TypeError here, as on every other option since 2.0.
    if (generateId !== undefined && generateId !== null) {
      this.#generateId = resolveGenerateId(generateId, 'WrpcClient').generate;
    }
    this.#reconnect = normalizeReconnect(options);
    this.#heartbeat = normalizeHeartbeat(options);
    this.#batch = normalizeBatch(options);
    this.url = url;
    this.#transport = transport;
    this.#options = options;
    this.#renewal = new Renewal(options, {
      client: this,
      log: this.#log,
      otel: this.#otel,
      random: this.#random,
      callTimeout: this.#callTimeout,
      active: () => this.active,
      authenticating: () => this.#authenticating,
      within: (pending) => this.#within(pending),
      isOwn: (error) => this.#hooks.isOwn(error),
      redeclare: () => this.#redeclare(),
      escalate: (error, source) => this.#escalate(error, source),
      isLive: ({ id }) => this.#subscriptions.has(id),
      reopen: (record) => this.#openSubscription(record),
      fail: (record, error) => {
        if (this.#subscriptions.delete(record.id)) this.#failSubscription(record, error);
      },
    });
    this.#hooks = new ClientHooks(options, {
      client: this,
      log: this.#log,
      transport: () => this.#transportKind(),
      within: (pending) => this.#within(pending),
    });
    this.#bindTransport();
  }

  /**
   * Adds a hook after construction: `phase` is one of the lifecycle's, or
   * `onConnect`/`onDisconnect`. It runs for what starts from here on.
   */
  addHook(phase, hook) {
    this.#hooks.add(phase, hook);
    return this;
  }

  // The name of the transport in use, as a server's hooks are told it.
  #transportKind() {
    return kindOf(this.#transport.constructor);
  }

  // The transports connect() is to try, in their order: what it was given —
  // a class, or a list of them — or the one its url's scheme picks. All of
  // them are checked UP FRONT: a fallback that fails at fall-back time is a
  // fallback nobody tested.
  static #candidates(url, { transport, worker, wt }) {
    if (transport === undefined || transport === null) {
      const scheme = schemeOf(url);
      transport = SCHEMES[scheme];
      if (transport === undefined) {
        throw new ConfigError(`A ${scheme}: url needs options.transport: ${TRANSPORTS[scheme] ?? 'a transport class'}`);
      }
    }
    const candidates = Array.isArray(transport) ? transport.slice() : [transport];
    if (candidates.length === 0) throw new ConfigError('transport list must not be empty');
    // Behind a worker there is one way, its port, and nothing to fall back to.
    const isPort = candidates.length === 1 && candidates[0]?.kind === 'event';
    let hasWt = false;
    for (const Transport of candidates) {
      if (typeof Transport === 'string') {
        const instead = TRANSPORTS[Transport] ?? 'see @alexify/wrpc and its subpaths';
        throw new ConfigError(`options.transport is a class since 5.0, not '${Transport}': ${instead}`);
      }
      if (!isClientTransport(Transport)) {
        throw new ConfigError('options.transport does not satisfy the ClientTransport contract');
      }
      if (isPort !== Boolean(worker) || (Transport.kind === 'event') !== isPort) {
        throw new ConfigError(`options.worker and transport: ${TRANSPORTS.event} go together, never in a list`);
      }
      if (Transport.kind === 'wt') hasWt = true;
    }
    if (wt && !hasWt) throw new ConfigError(`options.wt needs transport: ${TRANSPORTS.wt}`);
    return candidates;
  }

  // A rejected open (an authenticate hook that failed, a refused socket)
  // must not leave a half-born client behind: open() registered it in
  // WrpcClient.connections before the transport was reached, and a failing
  // authenticate arms the reconnect timer — close() undoes both, so the
  // caller who never received the client has nothing running for it.
  // The first connect walks the fallback list on its own: a candidate whose
  // open() rejects outright — no WebTransport in this runtime, a refused
  // upgrade — hands over to the next one at once, with no reconnect budget
  // to burn first, because nothing was ever connected to recover. Only the
  // last candidate's rejection is connect()'s.
  static async #openOrClose(client) {
    for (;;) {
      try {
        await client.open();
        return client;
      } catch (error) {
        // A candidate that never opened hands over to the next. A hook that
        // refused AFTER the transport opened is the application's verdict
        // on the connection, not the transport's failure: connect() rejects
        // — it used to advance with `#connected` still set from the first
        // candidate, so the next one opened as a "reconnect", the hook ran
        // unawaited, and connect() resolved unauthenticated.
        const beforeOpen = !client.#connected;
        client.#resetSession();
        if (beforeOpen && client.#advanceTransport()) continue;
        client.close();
        throw error;
      }
    }
  }

  // A client that was handed `encryption` never speaks plaintext: every
  // transport it may use — the fallback candidates included, checked up
  // front like their names — must be one that carries it (`static encrypts`).
  static #checkEncryption(options, Transport) {
    const { encryption } = options;
    if (encryption === undefined || encryption === null) return;
    // A transport over a shared carrier (the broker binding) seals under a
    // keyring instead of a handshake, and says so: `encrypts = 'keys'`.
    if (Transport.encrypts === 'keys' && typeof encryption === 'object' && encryption.keys !== undefined) return;
    if (typeof encryption !== 'object' || typeof encryption.secure !== 'function') {
      throw new ConfigError("options.encryption must come from createEncryption() ('@alexify/wrpc/encryption')");
    }
    // A transport that seals each request (http, sse) needs the server's
    // key before the first one, which only some patterns have: said here,
    // for every fallback candidate, not on the day ws is unreachable.
    if (Transport.encrypts === 'request') {
      if (typeof encryption.fetch === 'function') return;
      throw new ConfigError(
        `options.encryption has no serverKey to seal a request to — the ${kindOf(Transport)} transport needs one`,
      );
    }
    if (Transport.encrypts !== true) {
      throw new ConfigError(
        `Transport '${kindOf(Transport)}' cannot carry options.encryption — and plaintext is not a fallback`,
      );
    }
  }

  // The other half of `static encrypts = true`, checked by deed: a session
  // transport asked to encrypt has `encryption` set by the time it says
  // 'open'. A static is inherited, so a subclass with an open() of its own
  // passes the check above and may still open a session nobody sealed —
  // refused here, before 'open' is announced, a hook presents a credential
  // or a packet leaves. Terminal (out of the reconnect cycle before the
  // terminate reports its close): the next attempt would be the same. The
  // connection is counted in so the close handler's count out balances, and
  // the rejection is what open() re-raises — it awaits #opened.
  #refuseUnsealed() {
    const transport = this.#transport;
    if (typeof this.#options.encryption?.secure !== 'function') return false;
    if (transport.constructor.encrypts !== true || transport.encryption) return false;
    WrpcClient.connections.delete(this);
    this.#otel.recordConnection(1);
    try {
      transport.terminate();
    } catch {
      // Already dead.
    }
    this.#resetSession();
    this.#opened = Promise.reject(new TypeError('The transport opened a session it did not encrypt'));
    // Handled from birth: it is whoever awaits open() that is told.
    this.#opened.catch(() => {});
    return true;
  }

  static async connect(url, options = {}) {
    // The port to a worker is in-process; the hop that leaves the machine
    // is the one WrpcClientProxy opens, and that is where the option goes.
    if (options.worker && options.encryption) {
      throw new ConfigError('options.encryption belongs to the WrpcClientProxy in the worker, not to its page');
    }
    // A list is an ordered fallback: candidates are tried in the given order,
    // each with its own reconnect budget — there is deliberately no default
    // order, the application gives its own.
    const candidates = WrpcClient.#candidates(url, options);
    for (const Transport of candidates) WrpcClient.#checkEncryption(options, Transport);
    const Transport = candidates[0];
    const client = new WrpcClient(url, new Transport(mapScheme(url, Transport)), options);
    return WrpcClient.#openOrClose(client);
  }

  // An 'error' with no listener throws by design (see Emitter), which is
  // right for a synchronous mistake and wrong for a background failure: a
  // throw out of a timer or a promise chain would take the process down for
  // a reconnect that is about to be retried anyway.
  #escalate(error, event = 'client.error') {
    // A logger observes; a listener handles. Both run — the log line is not
    // a fallback for a missing listener.
    this.#log.error({ err: error, event });
    if (this.listenerCount('error') > 0) {
      // The application's listener is an observer too: one that throws or
      // rejects is a line, not an unhandled rejection of the client's.
      return void this.emit('error', error).catch((thrown) =>
        this.#log.error({ err: thrown, event: 'listener.error' }),
      );
    }
    globalThis.console?.error?.(error);
  }

  // The connection died: every pending call is settled NOW with a coded
  // rejection (503) instead of waiting out callTimeout on a corpse, its
  // timer cleared and its abort listener released.
  #failCalls() {
    if (this.#calls.size === 0 && this.#pending.length === 0) return;
    const entries = Array.from(this.#calls.values());
    this.#calls.clear();
    this.#lanes.clear();
    if (this.#deadlineTimer !== null) {
      clearTimeout(this.#deadlineTimer);
      this.#deadlineTimer = null;
    }
    this.#pending.length = 0;
    this.#pendingBytes = 0;
    this.#cancelled.clear();
    for (const entry of entries) {
      entry.release?.();
      entry.reject(toWrpcError(CONNECTION_CLOSED_ERROR));
    }
  }

  // The single-call form of #failCalls, for the path that knows exactly
  // which ids just died: a batch frame whose write threw was already spliced
  // out of #pending, and the socket was gone before the throw — so neither
  // #failCalls nor a 'close' will ever settle its calls.
  #failCall(id) {
    const entry = this.#calls.get(id);
    if (!entry) return;
    this.#forget(entry, id);
    entry.reject(toWrpcError(CONNECTION_CLOSED_ERROR));
  }

  // Mirror of the server-side Client.destroy(): an inbound stream mid-
  // transfer is terminated so its consumer's `for await` ends instead of
  // parking forever on a connection that no longer exists.
  #failStreams() {
    clearTimeout(this.#sweeper);
    this.#sweeper = null;
    if (this.#streams.size === 0) return;
    const streams = Array.from(this.#streams.values());
    this.#streams.clear();
    for (const stream of streams) {
      // Nobody is left to tell that its reader is gone — and its reader is
      // told that the rest is not coming, as a call in flight is.
      stream.onCancel = null;
      stream.fail(CONNECTION_CLOSED_ERROR.message, CONNECTION_CLOSED_ERROR.code);
    }
  }

  // The handlers are kept so #unbindTransport can take them OFF a
  // transport being abandoned by a fallback swap — a late 'close' from the
  // old socket would otherwise double-schedule reconnects on the new one.
  #unbindTransport() {
    if (!this.#boundHandlers) return;
    for (const pair of this.#boundHandlers) this.#transport.off(pair[0], pair[1]);
    this.#boundHandlers = null;
  }

  #bindTransport() {
    // The transport owns the outbound write, so it carries the codec; a
    // fallback swap re-binds and re-hands it here. The logger rides the same
    // seam: a transport that refuses something (an oversize meta block) has
    // to be able to say so where the application can see it.
    if (this.#codec) this.#transport.codec = this.#codec;
    // A negotiated codec is the transport's to offer and to open: it sets
    // its own `codec` once the server answered (protocol.md#packet-codecs).
    this.#transport.negotiated = this.#negotiated;
    if (!this.#attachments) this.#transport.attachments = false;
    this.#transport.log = this.#log;
    // A transport that mints ids of its own (the broker transport's session
    // and correlation ids) gets the generator this client already resolved,
    // rather than re-resolving the same option in a stricter mode and
    // disagreeing with it about what a bad value means.
    this.#transport.generateId = this.#generateId;
    const bind = (event, handler) => {
      this.#boundHandlers ??= [];
      this.#boundHandlers.push([event, handler]);
      this.#transport.on(event, handler);
    };
    bind('open', () => {
      if (this.#refuseUnsealed()) return;
      clearTimeout(this.#reconnectTimer);
      this.#reconnectTimer = null;
      const attempts = this.#attempt;
      // NOT zeroed on open: a TCP/WS open proves nothing yet. An
      // accept-then-drop peer (a server shedding load mid-restart, a proxy
      // that resets right after the upgrade) used to re-zero the counter on
      // every open — the window pinned at minDelay forever, retries never
      // exhausting, the fallback transport never reached. The counter resets
      // only once the connection has survived reconnect.stableAfter.
      clearTimeout(this.#stableTimer);
      if (this.#reconnect.stableAfter > 0 && attempts > 0) {
        this.#stableTimer = unref(
          setTimeout(() => {
            this.#stableTimer = null;
            this.#attempt = 0;
          }, this.#reconnect.stableAfter),
        );
      } else {
        this.#attempt = 0;
      }
      this.#startHeartbeat();
      const reconnected = this.#connected;
      this.#connected = true;
      this.#log.info({ event: reconnected ? 'reconnected' : 'open', url: this.url, attempts });
      this.#otel.recordConnection(1);
      if (reconnected) this.#otel.recordReconnect('recovered', attempts);
      // Without an authenticate hook this is the historical path, spelled
      // out rather than routed through the async #afterOpen: an async hop
      // would push both the 'open' emit and #restore one microtask later,
      // and the ordering of a lifecycle emit against the subscribe packets
      // that follow it is exactly what applications end up depending on.
      //
      // Lifecycle emits are async (listeners may be): a throwing listener
      // must surface through #escalate, not as an unhandled rejection.
      if (!this.#authenticate && !this.#renewal.carries && !this.#hooks.has('onConnect')) {
        this.emit('open').catch((error) => this.#escalate(error, 'listener.open'));
        this.#payloads.opened();
        this.#renewal.reconnected();
        if (reconnected) this.#restore(attempts).catch((error) => this.#escalate(error, 'reconnect.restore'));
        return;
      }
      const settled = this.#afterOpen(reconnected, attempts);
      // The first connect's rejection is open()'s to re-raise (see open());
      // every later one has nowhere to go but #escalate. Both branches
      // attach a handler in this turn, so neither is an unhandled rejection.
      if (reconnected) settled.catch((error) => this.#escalate(error, 'reconnect.afterOpen'));
      else this.#opened = settled;
    });

    bind('close', () => {
      // A close inside the stability window keeps the pre-open attempt
      // count: this connection never proved itself.
      clearTimeout(this.#stableTimer);
      this.#stableTimer = null;
      this.#stopHeartbeat();
      this.#renewal.disconnected();
      // The reconnect opens every feed, once and behind the credential it
      // presents: no pause goes on, and none begins before that.
      for (const record of this.#subscriptions.values()) {
        this.#settleFeed(record);
        record.isDue = true;
      }
      // Settled before 'close' is announced: a listener reacting to the
      // close must find the calls already rejected and the streams ended,
      // not racing them.
      this.#failCalls();
      this.#failStreams();
      this.#log.info({ event: 'close', url: this.url });
      this.#otel.recordConnection(-1);
      this.#hooks.closed(toWrpcError(CONNECTION_CLOSED_ERROR));
      this.emit('close').catch((error) => this.#escalate(error, 'listener.close'));
      const reconnecting = this.#scheduleReconnect();
      this.#hooks.disconnected({ reconnecting });
    });

    bind('error', (error) => {
      this.#escalate(error, 'transport.error');
    });

    // The client IS the transport a WrpcWritable holds (createStream), so
    // a flow-controlled transport's 'drain' has to be re-announced here or
    // the producer parked on it never wakes.
    bind('drain', () => {
      this.emit('drain').catch((error) => this.#escalate(error, 'listener.drain'));
    });

    bind('message', (data) => {
      const escalate = (error) => this.#escalate(error, 'message');
      if (typeof data === 'string') return void this.#handlePacket(data).catch(escalate);
      // Bytes: a stream chunk, or — under the 0x00 marker no chunk has — an
      // attachments frame carrying a packet. Classified synchronously, so
      // a packet and the chunk behind it stay in wire order; the ws
      // transport sets binaryType to 'arraybuffer' for exactly this.
      const view = viewOf(data);
      // A negotiated codec reads its own frames — kind 7, and kind 1 with
      // its wire for a header (src/protoarray/forms.js).
      if (view !== null && view[0] === FRAME_MARK && this.#transport.codec?.negotiated === true) {
        if (view[1] === FRAME_PROTOARRAY || view[1] === FRAME_ATTACHMENTS) {
          return void this.#handlePacket(view).catch(escalate);
        }
      }
      if (view !== null && this.#attachments && isAttachmentsFrame(view)) {
        return void this.#handleFrame(view).catch(escalate);
      }
      // Behind a worker proxy a chunk is a page's, like every packet: handed
      // over here, synchronously, so it keeps its place between the stream
      // packets the proxy routes it by.
      if (view !== null && this.#proxyPacket) return void this.#proxyPacket(view, null, true);
      this.#handleBinary(view ?? data).catch(escalate);
    });
  }

  // A reconnected socket is a NEW server-side client: whatever `load()` set
  // up (the introspected method list) belongs to the connection that just
  // died, so it is rebuilt before 'reconnect' is announced. The api unit
  // objects themselves are reused, so event listeners registered on them
  // survive — that is the whole point of reloading rather than reconnecting
  // and leaving `api` quietly stale.
  //
  // The two halves are DECOUPLED on purpose: subscriptions are re-opened
  // first and unconditionally, because a failing load() used to sit in
  // front of the resume loop in a fire-and-forget call — one introspect
  // hiccup silently killed every subscription forever. And a restore that
  // failed is a connection that is not usable as reconnected: the transport
  // is terminated so the normal reconnect path (backoff, retries,
  // 'reconnect-failed') takes over, instead of leaving a half-restored
  // client that looks open.
  // The seam the transport's 'open' event could not provide. #restore sends
  // every subscribe packet BEFORE its first await (see below), so an async
  // 'open' listener can never win that race: its body past the first await
  // resumes with the packets already on the wire. This runs the credential
  // first, awaited, and only then announces 'open' and restores.
  async #afterOpen(reconnected, attempts) {
    try {
      // The guard keeps a refresh from running inside the hook that would
      // itself be re-run by it (see #maybeRefresh).
      this.#authenticating = true;
      if (this.#authenticate) {
        await this.#within(this.#authenticate(this, { reconnected, attempts }));
        await this.#redeclare();
      }
      // After the hook: a sign-in it ran is what the credential reads.
      await this.#renewal.readCredential();
      // Every feed opens again below: none is owed a refresh any more. A
      // sign-in that succeeded ends a sign-out, too.
      this.#renewal.reconnected();
      if (this.#authenticate) this.#renewal.signedIn();
    } catch (error) {
      this.#log.warn({ event: 'authenticate.failed', err: error, attempts, url: this.url });
      void this.emit('authenticate-failed', { error, attempts, reconnected }).catch((listenerError) =>
        this.#escalate(listenerError, 'listener.authenticate-failed'),
      );
      // The credential was refused, not the moment: the next reconnect would
      // present the same one, for ever. Signed out, on a connection that is
      // good for public methods. A first connect rejects to its caller.
      if (reconnected && this.#renewal.isFatal(error)) {
        this.#renewal.reconnected();
        this.#renewal.signOut('authenticate', error);
        return void (await this.#announce(reconnected, attempts));
      }
      // Same reasoning, same ordering, as the restore path below: put the
      // pre-open attempt count back BEFORE terminate() synchronously hands
      // it to the reconnect scheduler.
      this.#unproven();
      if (this.#attempt === 0) this.#attempt = attempts;
      if (this.active) this.#transport.terminate();
      throw error;
    } finally {
      this.#authenticating = false;
    }
    await this.#announce(reconnected, attempts);
  }

  async #announce(reconnected, attempts) {
    if (!this.active) return;
    if (this.#hooks.has('onConnect')) {
      await this.#hooks.connected({ reconnected, attempts });
      // Closed under the hooks: the reconnect that follows runs them again.
      if (!this.active) return;
    }
    // 'open' now means USABLE: a listener that fires a session-gated call
    // finds the credential already presented. Still not awaited — a listener
    // is an observer, and one that throws must not take the restore with it.
    this.emit('open').catch((error) => this.#escalate(error, 'listener.open'));
    // A new connection agreed on nothing yet: everything held is offered.
    this.#payloads.opened();
    if (reconnected) await this.#restore(attempts);
  }

  // A connection that failed its credential or its restore never proved
  // itself, so its stability window must not zero the attempt count while
  // the close terminate() starts is still on its way: a ws transport still
  // settling its open (a hook that throws synchronously runs inside the
  // 'open' emit) can only begin a close handshake, and 'close' arrives when
  // the peer answers — past stableAfter on a slow runner, and the backoff
  // went back to minDelay every time.
  #unproven() {
    clearTimeout(this.#stableTimer);
    this.#stableTimer = null;
  }

  async #restore(attempts) {
    // Each subscription is re-opened from the last eventId it saw, so the
    // server can replay what was missed instead of starting over. A feed
    // that yields untracked values has no eventId and simply resumes live.
    const subscriptions = Array.from(this.#subscriptions.values());
    for (const record of subscriptions) this.#openSubscription(record);
    const units = Array.from(this.#loaded);
    try {
      if (units.length > 0) await this.load(...units);
    } catch (error) {
      this.#log.warn({ event: 'restore.failed', err: error, attempts, url: this.url });
      void this.emit('restore-failed', { error, attempts }).catch((listenerError) =>
        this.#escalate(listenerError, 'listener.restore-failed'),
      );
      // Signed out, a unit only a session may introspect stays as it was: no
      // reconnect would change that. Nor would it over plain requests, which
      // hold no connection to make again: a server whose RPC is switched off
      // still answers the endpoints of the methods this client knows.
      const denied = this.#renewal.signedOut && (error?.code === 401 || error?.code === 403);
      if (denied || this.#transport.persistent === false) {
        return void (await this.emit('reconnect', { units, attempts, subscriptions: subscriptions.length }));
      }
      // The attempt counter was reset to 0 the moment the socket opened, so
      // a restore failing afterwards used to hand #scheduleReconnect a zero:
      // retry at minDelay forever, the window never growing, `retries` never
      // exhausting, the next fallback transport never reached. Put the
      // pre-open count back FIRST — terminate() emits 'close' synchronously,
      // and that is where the scheduler reads it. The guard covers the other
      // ordering: a socket that died on its own already advanced the
      // counter, and that number is the fresher one.
      this.#unproven();
      if (this.#attempt === 0) this.#attempt = attempts;
      // Still "open" from the transport's point of view — force the cycle.
      if (this.active) this.#transport.terminate();
      throw error;
    }
    await this.emit('reconnect', { units, attempts, subscriptions: subscriptions.length });
  }

  // Ends every live subscription NOW, loudly — the path a fallback onto a
  // request/response transport takes: re-sending `subscribe` packets the
  // server would refuse one by one (400 each) would be the quiet version
  // of the same failure.
  #failSubscriptions(message) {
    if (this.#subscriptions.size === 0) return;
    const records = Array.from(this.#subscriptions.values());
    this.#subscriptions.clear();
    for (const record of records) {
      this.#releaseFeed(record);
      const error = new WrpcError(message, { code: 400 });
      record.stream?.fail(error);
      if (record.onError) record.onError(error);
      else if (!record.stream) this.#escalate(error, 'subscription.error');
    }
  }

  // The next candidate on the fallback list takes over: the dead
  // transport's listeners come off (a late 'close' from its socket must
  // not double-drive the new one), the URL is re-spelled for the new
  // scheme, and capability loss is loud rather than silent.
  #advanceTransport() {
    const Transport = this.#transports?.[this.#transportIndex + 1];
    if (Transport === undefined) return false;
    this.#transportIndex++;
    const from = this.#transportKind();
    const to = kindOf(Transport);
    this.#unbindTransport();
    try {
      this.#transport.terminate();
    } catch {
      // Already dead — that is why we are here.
    }
    this.#transport = new Transport(mapScheme(this.url, Transport));
    this.#bindTransport();
    if (this.#transport.persistent === false) {
      this.#failSubscriptions(`Transport fell back to '${to}', which cannot carry subscriptions`);
    }
    this.#log.warn({ event: 'transport.fallback', from, to, url: this.url });
    this.emit('transport-fallback', { from, to }).catch((error) =>
      this.#escalate(error, 'listener.transport-fallback'),
    );
    return true;
  }

  // Answers whether the client goes on trying.
  #scheduleReconnect() {
    if (this.active) return true;
    if (!WrpcClient.connections.has(this)) return false;
    if (this.#reconnectTimer) return true;
    const { retries } = this.#reconnect;
    if (this.#attempt >= retries) {
      // Exhaustion falls through the candidate list before it is final:
      // retries are PER CANDIDATE (the counter resets), and the fresh
      // candidate gets an immediate first try — backoff was guarding the
      // old transport's endpoint, not this one.
      if (this.#advanceTransport()) {
        this.#attempt = 0;
        this.open().catch((error) => {
          this.#escalate(error, 'fallback.open');
          this.#scheduleReconnect();
        });
        return true;
      }
      this.#log.warn({ event: 'reconnect.failed', attempts: this.#attempt, url: this.url });
      this.#otel.recordReconnect('exhausted', this.#attempt);
      this.emit('reconnect-failed', { attempts: this.#attempt }).catch((error) =>
        this.#escalate(error, 'listener.reconnect-failed'),
      );
      return false;
    }
    const delay = backoffDelay({ ...this.#reconnect, attempt: this.#attempt, random: this.#random });
    this.#attempt++;
    // Every scheduled attempt is one count ('recovered'/'exhausted' are the
    // terminal markers), and the log line is info, not debug — a reconnect
    // storm must be visible on a console logger too.
    this.#otel.recordReconnect('attempted', this.#attempt);
    this.#log.info({ event: 'reconnecting', attempt: this.#attempt, delay, url: this.url });
    this.emit('reconnecting', { attempt: this.#attempt, delay }).catch((error) =>
      this.#escalate(error, 'listener.reconnecting'),
    );
    // Not unref'd: see the note on `unref` above.
    this.#reconnectTimer = setTimeout(() => {
      this.#reconnectTimer = null;
      this.open().catch((error) => {
        // A rejected open never emitted 'close', so nothing else would
        // schedule the next attempt — the loop has to continue here.
        this.#escalate(error, 'reconnect.open');
        this.#scheduleReconnect();
      });
    }, delay);
    return true;
  }

  // Heartbeat: ping -> await pong -> ping. One timer is armed at a time, so
  // a stalled connection cannot pile pings up behind the missing pong.

  #startHeartbeat() {
    this.#stopHeartbeat();
    if (!this.#heartbeat || !this.#transport.heartbeat) return;
    this.#armPing();
  }

  #stopHeartbeat() {
    if (this.#pingTimer) clearTimeout(this.#pingTimer);
    if (this.#pongTimer) clearTimeout(this.#pongTimer);
    this.#pingTimer = null;
    this.#pongTimer = null;
  }

  #armPing() {
    this.#pingTimer = unref(
      setTimeout(() => {
        this.#pingTimer = null;
        this.#sendPing();
      }, this.#heartbeat.interval),
    );
  }

  // `again`: this ping repeats one whose deadline was slept through (below).
  #sendPing(again = false) {
    if (!this.active) return;
    try {
      this.send({ type: 'ping' });
    } catch (error) {
      return void this.#escalate(error, 'heartbeat.ping');
    }
    // Only when something is listening: `now()` on an idle client, every
    // heartbeat interval forever, is not a cost telemetry-off should pay.
    this.#pingSentAt = this.#otel.enabled ? now() : 0;
    const { timeout } = this.#heartbeat;
    const due = Date.now() + timeout;
    this.#pongTimer = unref(
      setTimeout(() => {
        this.#pongTimer = null;
        // A deadline that fires a whole timeout late was slept through — a
        // tab that was frozen, a loop that was blocked — and the pong may be
        // waiting right behind this timer: the port to a worker, which
        // answered long ago, would be closed for it. Asked once more
        // instead; a far end that is gone misses that one too.
        if (!again && Date.now() - due > timeout) return void this.#sendPing(true);
        this.#onHeartbeatTimeout();
      }, timeout),
    );
  }

  #onPong() {
    if (!this.#pongTimer) return; // unsolicited pong: nothing was waiting
    clearTimeout(this.#pongTimer);
    this.#pongTimer = null;
    // AFTER the guard above, deliberately: an unsolicited pong has no ping
    // to measure against and would record a garbage sample from whenever
    // the last one happened to go out.
    if (this.#pingSentAt > 0) {
      this.#otel.recordHeartbeat('ok', now() - this.#pingSentAt);
      this.#pingSentAt = 0;
    }
    if (this.#heartbeat && this.active) this.#armPing();
  }

  // The peer stopped answering: close so the transport reports 'close' and
  // the normal reconnect path takes over.
  #onHeartbeatTimeout() {
    this.#log.warn({ event: 'heartbeat.timeout', url: this.url });
    // Counted, never timed: there is no round trip here, and inventing one
    // from the timeout would put a spike into the latency percentiles that
    // says more about the configured timeout than about the network.
    this.#otel.recordHeartbeat('timeout');
    this.#pingSentAt = 0;
    // Like every lifecycle emit: a throwing listener on a documented event
    // must surface through #escalate, not as an unhandled rejection.
    this.emit('heartbeat-timeout').catch((error) => this.#escalate(error, 'listener.heartbeat-timeout'));
    try {
      this.#transport.terminate();
    } catch (error) {
      this.#escalate(error, 'heartbeat.terminate');
    }
  }

  // A hook of the application's that the connection waits on — `headers()`,
  // `meta()`, `authenticate`, `refresh` — raced against `connectTimeout`,
  // like the handshake between them. They ran outside it: one that never
  // settled (a token read from a store that hangs, a sign-in call with no
  // deadline of its own) left `connect()` pending for good, and on a
  // reconnect left the cycle with nothing to schedule the next attempt —
  // the very thing connectTimeout is there to prevent. Expiry is the 408 the
  // handshake's own expiry is, and takes the path a failed hook takes.
  #within(pending) {
    const ms = this.#connectTimeout;
    if (!(ms > 0)) return pending;
    let timer = null;
    const expired = new Promise((resolve, reject) => {
      timer = unref(setTimeout(() => reject(toWrpcError(CONNECT_TIMEOUT_ERROR)), ms));
    });
    return Promise.race([pending, expired]).finally(() => clearTimeout(timer));
  }

  // Re-evaluated on EVERY open, the function form included: a version bump,
  // a rotated device id or a fresh bearer token is picked up by the
  // reconnect that follows, not frozen at construction.
  async #resolveDeclared(source) {
    const value = typeof source === 'function' ? await source() : source;
    if (typeof value !== 'object' || value === null || Array.isArray(value)) return null;
    return value;
  }

  async #declaredHeaders() {
    const declared = await this.#within(this.#resolveDeclared(this.#headers));
    return normalizeDeclared(declared, true, this.#log);
  }

  // Plain requests present the headers of their open each time, and there is
  // no other open to come: a token that was renewed — or got by signing in —
  // is read again here, or every request after it carries the one before.
  async #redeclare() {
    if (this.#transport.persistent !== false || typeof this.#headers !== 'function') return;
    this.#transport.headers = await this.#declaredHeaders();
  }

  async open() {
    WrpcClient.connections.add(this);
    // A fresh options object per open, never a mutation: #options belongs
    // to the application, and #advanceTransport keeps rebuilding candidates
    // from the pristine url.
    let options = this.#options;
    if (this.#headers || this.#meta) {
      options = { ...options };
      // Headers are ALWAYS stringified: `{ v: 2 }` used to arrive as '2' over
      // http (fetch coerces) and vanish over ws (the server keeps a flat
      // string map), so the two transports quietly disagreed. Meta keeps its
      // JSON types here — only the prefixed carrier flattens them.
      if (this.#headers) options.headers = await this.#declaredHeaders();
      if (this.#meta) {
        // The prefixed carrier makes every value a header value, so it
        // stringifies — on ws and the worker too, where the JSON parameter
        // could have carried richer types. The guarantee this option makes
        // is about the bag the SERVER observes, not about the wire, and a
        // bag whose shape changed with the transport would break it.
        const prefixed = this.#metaFormat === 'prefixed';
        const declared = await this.#within(this.#resolveDeclared(this.#meta));
        options.meta = normalizeDeclared(declared, prefixed, this.#log);
        if (prefixed) options.metaPrefixed = true;
      }
    }
    // The handshake raced against connectTimeout: on expiry the transport is
    // terminated, whose rejection/'close' hands control back to the normal
    // reconnect cycle with the attempt counter intact. (A later settle of
    // the lost open() promise is absorbed by the race — never unhandled.)
    if (this.#connectTimeout > 0) {
      let timer = null;
      const expired = new Promise((resolve, reject) => {
        timer = unref(
          setTimeout(() => {
            try {
              this.#transport.terminate();
            } catch {
              // Already dead — the rejection below carries the story.
            }
            reject(toWrpcError(CONNECT_TIMEOUT_ERROR));
          }, this.#connectTimeout),
        );
      });
      try {
        await Promise.race([this.#transport.open(options), expired]);
      } finally {
        clearTimeout(timer);
      }
    } else {
      await this.#transport.open(options);
    }
    // Assigned synchronously by the 'open' handler above (every transport
    // emits 'open' before its open() resolves), so a first connect with an
    // authenticate hook is awaited here: connect() resolves authenticated.
    const opened = this.#opened;
    if (!opened) return;
    this.#opened = null;
    await opened;
  }

  // What close() and a failed first connect share: the timers, the pending
  // authenticate hand-off, and the connected/attempt state — so the next
  // open() is a first open, never a reconnect of a connection that was.
  #resetSession() {
    clearTimeout(this.#reconnectTimer);
    this.#reconnectTimer = null;
    clearTimeout(this.#stableTimer);
    this.#stableTimer = null;
    this.#opened = null;
    this.#connected = false;
    this.#attempt = 0;
  }

  close() {
    this.#resetSession();
    this.#stopHeartbeat();
    this.#renewal.disconnected();
    // Anything still queued leaves before the socket does; a call whose
    // packet never shipped would otherwise wait out its whole timeout.
    this.flush();
    // Snapshotted and cleared BEFORE anyone is told: a listener that reacts by
    // unsubscribing, or by closing again, then finds nothing left to do
    // instead of mutating the map being walked — and `handle.closed` already
    // reads true by the time it is asked.
    const ended = Array.from(this.#subscriptions.values());
    this.#subscriptions.clear();
    // An explicit close ends the session (#resetSession above): a later
    // open() is a fresh start, not a reconnect, so it must not replay
    // 'reconnect'.
    WrpcClient.connections.delete(this);
    // An explicit close settles everything in flight the same way a dropped
    // connection does — flushed packets included, since their answers can
    // no longer arrive.
    this.#failCalls();
    this.#failStreams();
    this.#hooks.closed(toWrpcError(CONNECTION_CLOSED_ERROR));
    this.#transport.close();
    // Last, with nothing left to tear down. Closing the client ends every
    // subscription it carried, and a subscription that ended has to say so:
    // `unsubscribe()` stays silent because the caller named that one feed,
    // whereas close() is usually called by something else entirely (a page
    // teardown, a shutdown hook), so the code owning the feed never asked.
    for (const record of ended) this.#endSubscription(record);
  }

  /**
   * The terminal signal for one subscription, in the order the `end` packet
   * delivers it. A listener that throws is contained rather than allowed to
   * rob the rest of theirs — or, inside close(), to abandon the teardown.
   */
  #endSubscription(record) {
    try {
      this.#releaseFeed(record);
      record.onEnd?.();
    } catch (error) {
      this.#escalate(error, 'subscription.listener');
    }
    // Always, even if a listener threw: an `iterate()` consumer is parked in
    // next() and would otherwise wait there forever.
    record.stream?.end();
  }

  // Returns the transport's backpressure signal (false = above its
  // high-water mark) so a WrpcWritable can park on 'drain' instead of
  // buffering without limit; a transport that reports nothing counts as
  // accepted (undefined !== false).
  write(data) {
    return this.#transport.write(data);
  }

  /** Whether the connection carries a stream's limit (ClientTransport.pacing). */
  get pacing() {
    return this.#transport.pacing !== false;
  }

  send(data) {
    // Only calls batch: everything else is a control packet whose value is
    // that it leaves now.
    if (this.#batch && data?.type === 'call') return void this.#enqueue(data);
    this.#transport.send(data);
  }

  #enqueue(packet) {
    // A call holding bytes cannot join a text batch: what is pending
    // leaves first, in order, and the call goes on its own frame.
    if (this.#attachments && hasBytes(packet)) {
      this.flush();
      return void this.#transport.send(packet);
    }
    // Serialized ONCE: the same text is the size accounting and the wire
    // bytes — the old path stringified for the length, dropped the string,
    // and paid stringify again at flush. Sizes are UTF-16 code units
    // (byte-exact for ASCII payloads; a bound either way).
    const { codec } = this.#transport;
    const text = codec ? codec.encode(packet) : JSON.stringify(packet);
    const size = text.length;
    this.#pending.push({ packet, text, size });
    this.#pendingBytes += size;
    const { maxSize, maxBytes } = this.#batch;
    if (this.#pending.length >= maxSize || this.#pendingBytes >= maxBytes) return void this.flush();
    this.#schedule();
  }

  #schedule() {
    if (this.#flushQueued) return;
    this.#flushQueued = true;
    const { flush } = this.#batch;
    if (flush === 'microtask') return void queueMicrotask(() => this.flush());
    this.#flushTimer = unref(setTimeout(() => this.flush(), flush));
  }

  /** Sends whatever calls are waiting to be batched. Safe to call anytime. */
  flush() {
    if (this.#flushTimer !== null) clearTimeout(this.#flushTimer);
    this.#flushTimer = null;
    this.#flushQueued = false;
    if (this.#pending.length === 0) return;
    const pending = this.#pending;
    this.#pending = [];
    this.#pendingBytes = 0;
    // A batch of one is that packet: no reason to make the peer unwrap it.
    // The frame is assembled from the texts serialized at enqueue — flush
    // never runs JSON.stringify again.
    let frame = pending[0].text;
    // The per-call meta of everything in this frame, merged in order so the
    // LAST writer wins. One POST has one header block, so this is a lossy
    // SUMMARY for the infrastructure between the two ends — a gateway, a
    // WAF, an access log — and deliberately not a data channel: each call's
    // exact meta is already in its own packet's `meta` field, which the
    // batch never touches and which is what becomes context.callMeta.
    // Allocated only when something actually carries meta — and only for a
    // transport that can put it on a request (metaHeaders): ws and the
    // worker port ignore write()'s second argument, so building the
    // aggregate there was allocation per batch element for nothing.
    let meta = null;
    if (this.#transport.metaHeaders === true) {
      for (let i = 0; i < pending.length; i++) {
        const carried = pending[i].packet.meta;
        if (carried) meta = Object.assign(meta ?? {}, carried);
      }
    }
    if (pending.length > 1) {
      const { codec } = this.#transport;
      // A negotiated codec's text form frames a batch as JSON does — an
      // array of its packets — so the texts written at enqueue are the
      // batch, and no call is encoded twice.
      if (codec && !(codec.negotiated === true && codec.form === 'text')) {
        // Only the codec knows its framing, so the batch array is encoded
        // whole — per-item texts served the size accounting (a documented
        // double encode on this deliberate slow path).
        const packets = [];
        for (let i = 0; i < pending.length; i++) packets.push(pending[i].packet);
        frame = codec.encode(packets);
      } else {
        // Concatenated in place: map() built a throwaway array of the very
        // texts already sitting in `pending`, just to hand them to join() —
        // 2.65 M frames a second against 3.48 M at the default batch of ten
        // (bench/batch-frame.js).
        frame = `[${pending[0].text}`;
        for (let i = 1; i < pending.length; i++) frame += `,${pending[i].text}`;
        frame += ']';
      }
    }
    try {
      this.#transport.write(frame, meta);
    } catch (error) {
      // The frame never left. Settle its calls NOW with the coded 503 every
      // other dead-connection path produces — waiting out callTimeout on a
      // corpse is exactly what #failCalls exists to prevent, and these ids
      // are invisible to it once spliced out of #pending.
      for (let i = 0; i < pending.length; i++) this.#failCall(pending[i].packet.id);
      this.#escalate(error, 'batch.flush');
    }
  }

  // A call cancelled before its batch left never has to be cancelled on the
  // wire — dropping it here is both cheaper and safer than racing a `cancel`
  // packet ahead of the `call` it refers to.
  #unqueue(id) {
    const pending = this.#pending;
    for (let i = 0; i < pending.length; i++) {
      if (pending[i].packet.id !== id) continue;
      this.#pendingBytes -= pending[i].size;
      pending.splice(i, 1);
      return true;
    }
    return false;
  }

  getStream(id) {
    const stream = this.#streams.get(id);
    if (stream) return stream;
    throw new ArgumentError(`Stream ${shown(id)} is not initialized`);
  }

  createStream(name, size) {
    // One stream too many is refused where it is asked for, with the status
    // a server gives an announcement past its own `maxStreams`.
    if (this.#writables.size >= this.#maxOutboundStreams) {
      this.#log.debug({ event: 'stream.capacity', code: 429, max: this.#maxOutboundStreams, direction: 'send' });
      throw new WrpcError('Too many open streams', { code: 429 });
    }
    const id = this.#generateId();
    // The binary chunk header stores the id length in one byte, so a custom
    // generator emitting more than 255 UTF-8 bytes would only fail later,
    // deep inside chunkEncode — refuse it here, where the cause is visible.
    if (typeof id !== 'string' || id.length === 0 || id.length > 255) {
      throw new ConfigError('createStream: generateId must return a string of at most 255 characters');
    }
    const stream = new WrpcWritable(id, name, size, this, null, this.#writables);
    // What its receiver holds back and says nothing about is not sent for
    // the connection's life.
    this.#watchStreams();
    return stream;
  }

  createBlobUploader(blob) {
    // A Blob has no name, and a File's may be empty.
    const consumer = this.createStream(blob.name || 'blob', blob.size);
    const { id } = consumer;
    // Paced by the transport — a chunk it did not accept waits for the
    // stream's 'drain' — and a connection that closes mid-way is the 503 a
    // call gets, not a resolve with the rest gone nowhere. A source that
    // fails terminates the stream, so the server stops waiting for its end.
    // Once: a second run wrote into the stream the first had ended and waited
    // for a 'drain' that never comes.
    let started = false;
    const upload = async () => {
      if (started) throw new ArgumentError('upload() runs once — its stream was already used; create another uploader');
      started = true;
      try {
        for await (const chunk of blob.stream()) {
          if (!consumer.write(chunk) && !consumer.closed) {
            await new Promise((resolve) => consumer.once('drain', resolve));
          }
          // Closed by the server's word on the stream (its reason), or
          // with the connection.
          if (consumer.closed) throw consumer.error ?? toWrpcError(CONNECTION_CLOSED_ERROR);
        }
        // And once more, for what happened while the source was asked for
        // a chunk it did not have: its last chunk had gone, the stream was
        // refused — or the connection lost — in the wait for its end, and
        // `end()` on a closed stream is a no-op. The upload resolved, with
        // nobody told that the server had it refused.
        if (consumer.closed) throw consumer.error ?? toWrpcError(CONNECTION_CLOSED_ERROR);
      } catch (error) {
        consumer.terminate();
        throw error;
      }
      consumer.end();
    };
    return { id, upload };
  }

  // Inbound half of the wire codec; null for malformed, like jsonParse.
  #decodePacket(text) {
    const codec = this.#transport.codec ?? this.#codec;
    // Its payload left as text for the preParsing hooks (src/raw.js); a
    // codec of the application's own is read whole, and asked as it declared.
    const isRaw = this.#hooks.has('preParsing');
    if (!codec) return isRaw ? readMessage(text, true) : jsonParse(text);
    try {
      return codec.negotiated === true ? codec.decode(text, isRaw) : codec.decode(text);
    } catch {
      return null;
    }
  }

  async #handlePacket(data) {
    const packet = this.#decodePacket(data);
    if (!packet) {
      if (this.#proxyPacket) return void this.#proxyPacket(data, null);
      throw new ProtocolError('Invalid JSON packet');
    }
    return this.#handleParsed(data, packet);
  }

  // An attachments frame: its packet, bytes restored, handled exactly as
  // the same packet parsed from text would be.
  async #handleFrame(view) {
    let packet = null;
    try {
      packet = decodeAttachments(view);
    } catch (error) {
      if (this.#proxyPacket) return void this.#proxyPacket(view, null);
      throw error;
    }
    return this.#handleParsed(view, packet);
  }

  async #handleParsed(data, packet) {
    // The answer to a call is the commonest inbound packet, so its branch
    // is the first of the chain — the one ordering that is free, a chain
    // being linear in a branch's position (bench/dispatch.js) — and it is
    // settled here, without the #dispatch hop.
    if (packet.type === 'callback' && packet.id && !this.#proxyPacket) return void this.#settle(packet);
    // A batch frame answers several packets at once; each one is dispatched
    // exactly as it would have been on its own.
    if (Array.isArray(packet)) {
      if (this.#proxyPacket) return void this.#proxyPacket(data, packet);
      // Contained per item: one answer this client cannot route must not
      // strand the rest of the batch, which is the guarantee the protocol
      // makes about a failure inside a batch.
      for (const item of packet) {
        try {
          await this.#dispatch(item ?? {}, data.length / packet.length);
        } catch (error) {
          this.#escalate(error, 'batch.dispatch');
        }
      }
      return;
    }
    const { type } = packet;
    // Heartbeat first, and before the proxy hand-off: the pong answers a
    // ping this client sent, so it is never anyone else's packet.
    if (type === 'pong') {
      if (packet.pt !== undefined) this.#payloads.agreed(packet.pt);
      return void this.#onPong();
    }
    if (type === 'ping') return void this.send({ type: 'pong' });
    if (this.#proxyPacket) return void this.#proxyPacket(data, packet);
    await this.#dispatch(packet, data.length);
  }

  // `size`: what the packet took of its message, for whatever keeps it waiting.
  async #dispatch(packet, size) {
    const { type, id, name } = packet;
    if (type === 'event') {
      // An event carrying an id is an ask: the server wants an answer, and
      // that is a different contract from fan-out delivery to listeners.
      const isAsk = typeof id === 'string' && id.length > 0;
      if (this.#hooks.isOn && name !== ROOMS_LEFT) {
        if (isAsk) return void (await this.#answerHooked(packet));
        const hear = (started) => {
          this.#hearHooked(packet, started)
            .catch((error) => this.#escalate(error, 'message'))
            .finally(started);
        };
        return void this.#hooks.inbound(name, hear, size);
      }
      const data = this.#payloads.untyped(packet, 'e', name, payloadOf(packet, 'data'));
      if (isAsk) await this.#answerAsk(name, data, id);
      else await this.#handleEvent(name, data);
      return;
    }
    if (!id) throw new ProtocolError('Packet structure error');
    if (type === 'callback') return void this.#settle(packet);
    if (type === 'data' || type === 'end') return void this.#handleSubscriptionPacket(packet, size);
    if (type === 'stream') await this.#handleStream(packet);
  }

  #settle(packet) {
    const { id } = packet;
    const call = this.#calls.get(id);
    if (!call) return void this.#unmatched(packet);
    this.#forget(call, id);
    // Behind hooks the answer is read by the attempt that waits for it.
    if (call.hooked) return void call.resolve({ packet, generation: call.generation });
    if (!packet.error) {
      if (packet[TYPED_IN] !== true) return void call.resolve(payloadOf(packet, 'result'));
      try {
        return void call.resolve(this.#payloads.untyped(packet, 'r', call.target, payloadOf(packet, 'result')));
      } catch (error) {
        return void call.reject(new WrpcError('Invalid typed result', { code: 500, cause: error }));
      }
    }
    const error = toWrpcError(packet.error);
    this.#renewal.refused(error, call.generation);
    call.reject(error);
  }

  // A callback that answers no call in flight.
  #unmatched({ id, error }) {
    // The 499 acknowledging a cancel this client sent: the caller was
    // rejected the moment it aborted, so the ack is expected, not an error.
    if (this.#cancelled.delete(id)) return;
    if (!error) throw new ProtocolError(`Callback ${shown(id)} not found`);
    // An error on an id that is no call's is the server's word on a STREAM
    // this client sends — the announcement refused (429), a chunk past the
    // announced size (400) or past what the server holds unread (413), a
    // handler that let go of it (499) or refused it with a reason. It
    // used to be reported as a callback nobody waited for, the reason gone
    // and the writer still writing. An open stream is told, and its writer
    // stops (WrpcWritable.cancel); one already ended — its last chunk and
    // its end left in one turn, the answer behind them — has nobody left
    // to tell but the error channel: the server's own error, with its code.
    const refusal = toWrpcError(error);
    const stream = this.#writables.get(id);
    if (stream) return void stream.cancel(refusal);
    // A 499 is a reader that let go, not a failure: one that crossed the
    // end of its stream on the wire is nobody's error.
    if (error.code !== 499) throw refusal;
  }

  // `data` carries one value of a subscription; `end` closes it, with an
  // `error` when the server-side generator threw. A packet for a
  // subscription this client already dropped is ignored: the unsubscribe and
  // the last values in flight cross on the wire, and that is normal.
  #handleSubscriptionPacket(packet, size) {
    const { type, id } = packet;
    const record = this.#subscriptions.get(id);
    if (!record) return;
    // By the time it came: the hooks of a client may hold its `end` for a while.
    if (type === 'end') this.#settleFeed(record);
    if (record.attempt !== null) return void this.#feedHooked(record, packet, size);
    if (type === 'data') {
      // Remembered for the resume after a reconnect. Untracked values leave
      // it alone: a feed with no ids simply has no resume point.
      if (packet.eventId !== undefined) record.lastEventId = packet.eventId;
      // A delivered value proves the credential works again: the NEXT
      // expiry, hours from now, earns its own one-shot refresh — and that
      // the feed is open: its retry counts from the start.
      record.renewedAt = 0;
      record.retries = 0;
      this.#deliver(record, this.#payloads.untyped(packet, 'd', record.target, payloadOf(packet, 'data')));
      return;
    }
    if (packet.error && this.#goesOn(record, toWrpcError(packet.error))) return;
    this.#subscriptions.delete(id);
    if (!packet.error) return void this.#endSubscription(record);
    this.#failSubscription(record, packet.error);
  }

  #deliver(record, data) {
    record.onData?.(data);
    record.stream?.push(data);
  }

  // What asks the client's rights of one method, by its introspected `authz`,
  // where an attempt has come to a stage of them — or null for a method that
  // has nothing to ask by. Anything but `true` refuses, as on a server, but
  // for `undefined`: this end may not know the record a call names, and the
  // server does.
  #permitOf(authz) {
    const rights = this.#rights;
    if (rights === null || authz === undefined) return null;
    return async (stage, context, extra, args) => {
      const ask = rights[stage];
      if (ask === null) return;
      const { principal } = context;
      const isLast = stage === 'authorize';
      const word = isLast ? ask(context, principal, authz, args, extra) : ask(context, principal, authz, extra);
      const allowed = await word;
      if (allowed !== true && allowed !== undefined) throw toWrpcError(LOCAL_FORBIDDEN);
    };
  }

  // Whether what is sent goes through the phases of an attempt (hooks.js):
  // for the hooks of this client, or for the rights of its method.
  #isAttempted(permit) {
    return this.#hooks.isOn || permit !== null;
  }

  // Terminal error delivery for one subscription — the `end`-with-error
  // shape, shared by the direct path and the failed-refresh fallback above.
  #failSubscription(record, wireError) {
    this.#releaseFeed(record);
    const error = wireError instanceof Error ? wireError : toWrpcError(wireError);
    record.stream?.fail(error);
    if (record.onError) return void record.onError(error);
    // Nobody asked to hear about it, but a subscription that died must not
    // die quietly.
    if (!record.stream) this.#escalate(error, 'subscription.error');
  }

  /**
   * Registers the answer this client gives when the server asks `name`
   * ('unit/event'). One responder per name — two answers to one question
   * are ambiguous, so a duplicate registration throws, like Emitter's
   * duplicate-listener guard. Client-level rather than per-unit on purpose:
   * unit objects carry server-named methods, where a method called
   * 'respond' would collide.
   */
  respond(name, handler) {
    if (typeof name !== 'string' || name.length === 0) {
      throw new ArgumentError('respond: name must be a non-empty string');
    }
    if (typeof handler !== 'function') {
      throw new ArgumentError('respond: handler must be a function');
    }
    if (this.#responders.has(name)) {
      throw new ArgumentError(`Duplicate responder for '${name}'`);
    }
    this.#responders.set(name, handler);
  }

  unrespond(name) {
    return this.#responders.delete(name);
  }

  // The server asked: run the responder and answer with the callback packet
  // the id makes addressable. No responder is answered too — a 501 now beats
  // the server discovering nothing at its timeout.
  async #answerAsk(name, data, id) {
    const responder = typeof name === 'string' ? this.#responders.get(name) : undefined;
    if (!responder) {
      this.send({ type: 'callback', id, error: noResponder(name) });
      await this.emit('unhandled-event', { name, data, id });
      return;
    }
    try {
      const result = this.#shapeAnswer(name, await responder(data));
      this.send(this.#payloads.typed({ type: 'callback', id, result }, 'q', name, result));
    } catch (error) {
      this.send({ type: 'callback', id, error: wireOf(error) });
    }
  }

  // Behind hooks
  //
  // The same calls, feeds, events and asks as attempts (hooks.js). Each of
  // these drives one attempt from its first phase to its last; nothing here
  // runs on a client without hooks.

  // What one of the hooks' phases is to read, off a packet that came in.
  #inputOf(packet, field, letter, name) {
    const keyOf = () => `${letter}:${name}`;
    const { table } = this.#payloads;
    const arrived = arrivedAs(packet, field, packet[field], table, keyOf, this.#hooks.has('preParsing'));
    return arrived ?? Input.parsed(field, (value) => formOf(this.#codec, value), packet[field]);
  }

  // A packet up to its write: its payload what the caller's phases made of
  // it, its credential the one of the moment it leaves in.
  async #prepared(attempt, packet, field, letter, name, plan) {
    packet[field] = await attempt.prepare(plan);
    await this.#sendingHooked(attempt, packet, field, letter, name);
    const { credential } = this.#renewal;
    if (credential !== null) packet.auth = credential;
  }

  async #sendingHooked(attempt, packet, field, letter, name) {
    this.#payloads.typed(packet, letter, name, packet[field]);
    const projected = this.#payloads.projected(packet, letter, name, packet[field]);
    const replaced = await attempt.sending(field, packet[field], projected);
    if (replaced === null) return;
    packet[TYPED_OUT] = undefined;
    packet[field] = replaced.value;
  }

  // One try of a call. What ends it before an answer — its deadline, its
  // caller, the connection — settles the entry in #calls, as without hooks;
  // the attempt is told here, and the caller hears of a failure behind it.
  async #callHooked(attempt, target, packet, { signal, timeout, plan }) {
    let answer = null;
    const started = now();
    // The deadline of the answer's own hooks: what the call has left.
    let deadline = null;
    try {
      const before = (isWanted) => {
        attempt.isWanted = isWanted;
        return this.#prepared(attempt, packet, 'args', 'a', target, plan);
      };
      answer = await this.#dispatchCall(target, packet, packet.id, signal, timeout, before);
      const reading = this.#answerOf(attempt, answer, target);
      if (this.#hooks.has('preParsing')) {
        const left = (timeout > 0 ? timeout : this.#callTimeout) - (now() - started);
        deadline = this.#deadlineOf({ signal, timeout: Math.max(1, left) });
      }
      const result = await (deadline === null ? reading : deadline.race(reading));
      if (signal?.aborted) throw toWrpcError(CANCELLED_ERROR);
      attempt.answered(result);
      return result;
    } catch (error) {
      if (deadline !== null && error === deadline.expired) await attempt.failed(error);
      else await this.#endHooked(attempt, error, answer !== null, signal);
      throw error;
    }
  }

  async #answerOf(attempt, { packet, generation }, target) {
    if (!packet.error) return attempt.receive(this.#inputOf(packet, 'result', 'r', target));
    const wire = await attempt.receive(Input.parsed('error', JSON_FORM, packet.error));
    const error = toWrpcError(wire ?? packet.error);
    this.#renewal.refused(error, generation);
    throw error;
  }

  // How a try that failed ended: `isAnswered` by the server, or before —
  // then what is not a hook's own is this side's deadline, its caller's
  // signal or a connection that is gone.
  async #endHooked(attempt, error, isAnswered, signal) {
    const isFailure = isAnswered || this.#hooks.isOwn(error) || error.code === REQUEST_TIMEOUT_ERROR.code;
    if (signal?.aborted || !isFailure) return void attempt.aborted(error);
    await attempt.failed(error);
  }

  // A feed's try: from its subscribe to its end, or to the close of the
  // connection it was opened on.
  #openHooked(record) {
    const { id, target, args, lastEventId } = record;
    const packet = { type: 'subscribe', id, method: target, args };
    const attempt = this.#hooks.open({ ...packet, lastEventId, attempt: ++record.attempts, isHeld: true });
    record.attempt = attempt;
    attempt.isWanted = () => record.attempt === attempt && this.#subscriptions.get(id) === record;
    record.isSent = false;
    const { permit } = record;
    this.#prepared(attempt, packet, 'args', 'a', target, { permit })
      .then(() => {
        if (attempt.isOver || !attempt.isWanted()) return;
        this.#sendSubscribe(record, packet);
      })
      .catch((error) => {
        if (error !== OVER && !attempt.isOver) this.#failHooked(record, attempt, error);
      });
  }

  // A feed this side ends: a hook of its own refused it, or more of its
  // values wait than may.
  #failHooked(record, attempt, error) {
    if (this.#subscriptions.get(record.id) !== record) return;
    this.#subscriptions.delete(record.id);
    // The server never heard of one refused before it was sent.
    if (this.active && record.isSent) this.send({ type: 'unsubscribe', id: record.id });
    const told = () => this.#failSubscription(record, error);
    attempt.failed(error).then(told, told);
  }

  // Each value of a feed, and its end, behind the one before it.
  #feedHooked(record, packet, size) {
    const { attempt } = record;
    if (packet.type === 'data') {
      if (packet.eventId !== undefined) record.lastEventId = packet.eventId;
      record.renewedAt = 0;
      record.retries = 0;
    }
    record.values ??= this.#hooks.values(() => {
      const error = new WrpcError('Too many values wait for the hooks', { code: 413 });
      // The queue outlives a reconnect: the attempt is the one open now.
      this.#failHooked(record, record.attempt, error);
    });
    const turn = (started) => {
      this.#feedTurn(record, attempt, packet)
        .catch((error) => this.#escalate(error, 'message'))
        .finally(started);
    };
    record.values.push(record.id, turn, size);
  }

  // A feed has no deadline, and a preParsing hook that never settles held up
  // every value behind it, on the connections to come as well: each of them
  // has the time of a call.
  #inTime(reading) {
    return this.#hooks.has('preParsing') ? this.#deadlineOf({}).race(reading) : reading;
  }

  async #feedTurn(record, attempt, packet) {
    const isLive = () => this.#subscriptions.get(record.id) === record;
    if (!isLive()) return;
    if (packet.type === 'data') {
      let data = undefined;
      try {
        data = await this.#inTime(attempt.receive(this.#inputOf(packet, 'data', 'd', record.target)));
      } catch (error) {
        // The attempt that is open now, whichever connection the value is of.
        return void this.#failHooked(record, record.attempt, error);
      }
      if (isLive()) this.#deliver(record, data);
      return;
    }
    if (!packet.error) {
      this.#subscriptions.delete(record.id);
      this.#endSubscription(record);
      return void attempt.answered();
    }
    let error = null;
    try {
      const reading = attempt.receive(Input.parsed('error', JSON_FORM, packet.error));
      error = toWrpcError((await this.#inTime(reading)) ?? packet.error);
    } catch (thrown) {
      error = thrown;
    }
    await attempt.failed(error);
    // Taken back, or opened again on another connection, meanwhile.
    if (!isLive() || record.attempt !== attempt) return;
    if (!this.#hooks.isOwn(error) && this.#goesOn(record, error)) return;
    this.#subscriptions.delete(record.id);
    this.#failSubscription(record, error);
  }

  #sendEventHooked(name, data, unreliable) {
    // As without hooks: an event for nobody is its sender's to hear of.
    if (!this.active) throw new ClosedError('Not connected');
    const packet = { type: 'event', name, data };
    const event = { type: 'event', id: null, method: name, args: data, part: 'data', isHeld: true };
    const run = async (started) => {
      // Made in its turn: one that found no room never was.
      const attempt = this.#hooks.open(event);
      try {
        await this.#prepared(attempt, packet, 'data', 'o', name, undefined);
        this.#otel.inject(packet);
        if (!unreliable || !this.#sendUnreliable(packet)) this.send(packet);
        started?.();
        attempt.answered();
      } catch (error) {
        if (error === OVER || attempt.isOver) return;
        await attempt.failed(error);
        this.#escalate(error, 'event.send');
      }
    };
    // Unordered on the wire, so nothing waits for it here.
    if (unreliable) return void run(null);
    this.#hooks.outbound(name, (started) => void run(started).finally(started));
  }

  // An event the server sent, through the phases of a handler; its turn
  // ends when its listeners start.
  async #hearHooked(packet, started) {
    const { name } = packet;
    const attempt = this.#hooks.open({
      type: 'event',
      id: null,
      method: name,
      role: 'handler',
      input: this.#inputOf(packet, 'data', 'e', name),
      isHeld: true,
    });
    try {
      const data = await attempt.accept();
      const heard = this.#handleEvent(name, data);
      started();
      await heard;
      attempt.answered();
    } catch (error) {
      if (error === OVER || attempt.isOver) return;
      await attempt.failed(error);
      throw error;
    }
  }

  async #answerHooked(packet) {
    const { id, name } = packet;
    const responder = typeof name === 'string' ? this.#responders.get(name) : undefined;
    const input = this.#inputOf(packet, 'data', 'e', name);
    const attempt = this.#hooks.open({ type: 'event', id, method: name, role: 'handler', input, isHeld: true });
    const callback = { type: 'callback', id };
    try {
      const data = await attempt.accept(responder ? null : toWrpcError(noResponder(name)));
      const result = this.#shapeAnswer(name, await attempt.shape(await responder(data)));
      callback.result = result;
      await this.#sendingHooked(attempt, callback, 'result', 'q', name);
      if (attempt.isOver) return;
      this.send(callback);
      attempt.answered(result);
    } catch (error) {
      if (error === OVER || attempt.isOver) return;
      const wire = responder ? wireOf(error) : noResponder(name);
      const refuse = (told) => {
        let said = told ?? wire;
        if (told === null) said = { message: 'Responder failed', code: 500 };
        this.send({ type: 'callback', id, error: said });
      };
      await attempt.failed(error, { wire, refuse });
      if (!responder) await this.emit('unhandled-event', { name, data: this.#heldBy(input), id });
    }
  }

  // The data of an ask nobody answers, for whoever is told of it.
  #heldBy(input) {
    try {
      return input.value;
    } catch {
      // It does not parse: there is nothing to show.
      return undefined;
    }
  }

  // Events are addressed 'unit/event'. One that reaches no listener — an
  // unloaded unit, or a loaded one nobody subscribed to — surfaces as
  // 'unhandled-event' rather than vanishing: a silently dropped broadcast is
  // indistinguishable from a broken server.
  async #handleEvent(name, data) {
    // The rooms the server took this connection out of, the identity their
    // calls were admitted as being over: the application's to join again.
    if (name === ROOMS_LEFT && this.listenerCount('rooms-left') > 0) return void (await this.emit('rooms-left', data));
    if (typeof name === 'string') {
      const slash = name.indexOf('/');
      if (slash > 0) {
        const unit = name.slice(0, slash);
        const eventName = name.slice(slash + 1);
        // `api` is a plain object, so a wire-supplied unit like 'constructor'
        // or 'toString' resolves up the prototype chain. Only an Emitter this
        // client put there itself is a real unit — anything else is an event
        // nobody is listening for.
        const apiUnit = this.api[unit];
        // The Emitter's own methods, never the unit's: a unit also carries
        // the server's procedures by name, and one named `listenerCount` or
        // `emit` is a property of this very object. Read off the unit, the
        // first answered a Promise — never greater than 0, so every event
        // of that unit was unhandled — and the second CALLED the server's
        // `emit` procedure with each event that arrived.
        if (eventName && apiUnit instanceof Emitter && UNIT.listenerCount.call(apiUnit, eventName) > 0) {
          await UNIT.emit.call(apiUnit, eventName, data);
          return;
        }
      }
    }
    await this.emit('unhandled-event', { name, data });
  }

  async #handleStream(packet) {
    const { id, name, size, status } = packet;
    // The server's word on a stream this client SENDS: how far it may go
    // (WrpcWritable.pace). Told apart by its status, never by which map
    // holds the id — both ends make ids, and one of each may be the same.
    // One for a stream that is over crossed its end on the wire.
    if (status === 'limit') return void this.#writables.get(id)?.pace(packet.limit);
    const stream = this.#streams.get(id);
    if (status === undefined) {
      if (stream) {
        throw new ProtocolError(`Stream ${shown(name)} is already initialized`);
      }
      // Capped, as a server caps a client's: an announced stream holds its
      // readable — and what is sent into it — until somebody reads it, and
      // the other end decides how many it opens. Two thousand of them, read
      // by nobody, were two thousand readables and 125 MiB here. A sender
      // that asked to hear is answered as a server answers one (429); what
      // it still sends into the stream it was refused is nobody's.
      if (this.#streams.size >= this.#maxStreams) {
        this.#log.debug({ event: 'stream.capacity', code: 429, max: this.#maxStreams, direction: 'receive' });
        if (packet.cancel === true) {
          this.send({ type: 'callback', id, error: { message: 'Too many open streams', code: 429 } });
        }
        return;
      }
      const readableStream = new WrpcReadable(id, name, size);
      // Nothing waits for a push here (#handleBinary), so no chunk waits for
      // room: it is queued as it comes, under `maxStreamBuffer`.
      readableStream.maxWaiting = 0;
      // A server that asked to hear (`cancel` on its announcement) is told,
      // once, when the stream is over here before it arrived whole: its
      // reader let go of it (499), or it failed (its error). On the
      // stream's id, as a server answers an upload — and never to a server
      // that did not ask: 1.0 and 2.0.1 log the packet as an answer nobody
      // waited for.
      if (packet.cancel === true) {
        readableStream.onCancel = (error) => {
          if (readableStream.bytesReceived === size) return;
          // Behind a worker the stream went to every page, and only the one
          // that asked for it reads it. A copy nobody here ever read that
          // FAILS — swept, or past a cap — speaks for this page alone: said
          // to the server, it would end the stream for the page reading it.
          if (this.#shared && readableStream.error !== null && !readableStream.consuming) return;
          const message = error ? error.message : `Stream ${readableStream.label} is no longer read`;
          this.send({ type: 'callback', id, error: { message, code: error ? error.code : 499 } });
        };
      }
      // Nothing in a browser pauses a WebSocket, so a server that asked
      // (`pace`) is told how far it may send instead: a window past what
      // this stream's reader has taken, a share of what the client may hold
      // (windowOf). A reader that falls behind then stops the server at the
      // limit, where it used to fail the stream with the 413 of
      // `maxStreamBuffer`. Behind a worker only the page that reads says it.
      if (packet.pace === true && this.pacing) {
        paceReader(this.#streams, readableStream, this.#maxStreamBuffer, (word) => this.send(word));
      }
      this.#streams.set(id, readableStream);
      return void this.#watchStreams();
    }
    // A terminate promises nothing, so one for a stream this end does not
    // hold is not an error: its announcement was refused here, or the stream
    // is long over. It is what a sender told to stop sends back.
    if (!stream && status === 'terminate') return;
    if (!stream) throw new ProtocolError(`Stream ${shown(id)} is not initialized`);
    if (status !== 'end' && status !== 'terminate') return;
    // Its sender ended it: nothing is left to stop.
    stream.onCancel = null;
    if (status === 'terminate') {
      // Forgotten before anything else: an announcement that reuses the id
      // may be right behind this packet. And a failure for its reader, not
      // an end — the sender took back the bytes it had promised.
      this.#streams.delete(id);
      return void stream.fail(`Stream ${stream.label} was terminated by its sender`, 499);
    }
    // A chunk still being turned into bytes (#handleBinary) is counted
    // before its stream's end is.
    if (this.#converting) await this.#converting;
    try {
      await stream.end();
    } catch (error) {
      // Short of its announced size (WrpcReadable.end): said now, and
      // the stream kept until its reader has come to be told too.
      this.#escalate(error, 'stream.failed');
      await stream.close();
    }
    if (this.#streams.get(id) === stream) this.#streams.delete(id);
  }

  // Armed while this client holds streams of either direction: each tick
  // ends what the server sent and has had no reader and no byte since the
  // tick before, or a reader that took nothing of what waited for it
  // (sweepStreams), and what this client sends to a server that holds it
  // back and went silent (sweepWritables) — and arms the next while any are
  // left. A download nobody asked for — behind a worker every page is sent
  // every stream — used to be kept, whole, for as long as the connection
  // lived; an upload held to a limit nobody raised would wait as long.
  #watchStreams() {
    if (this.#sweeper !== null || !(this.#streamIdleTimeout <= 2 ** 31 - 1)) return;
    this.#sweeper = setTimeout(() => {
      this.#sweeper = null;
      sweepStreams(this.#streams);
      // What the server still says of a stream this client stopped is late,
      // not an error: remembered as a cancelled call's id is (#unmatched).
      const stopped = sweepWritables(this.#writables, this.#streamHoldTimeout);
      if (stopped !== null) {
        for (let i = 0; i < stopped.length; i++) {
          this.#log.debug({ event: 'stream.stalled', id: stopped[i], code: 408 });
          remember(this.#cancelled, stopped[i], MAX_CANCELLED);
        }
      }
      if (this.#streams.size > 0 || this.#writables.size > 0) this.#watchStreams();
    }, this.#streamIdleTimeout);
    // Node: not a reason to keep a process alive. A browser's timer has none.
    this.#sweeper.unref?.();
  }

  // Bytes are pushed in the turn they arrived in (an async function runs
  // synchronously up to its first await): a readable holds its sender to
  // the announced size, so the `end` behind the last chunk has to find that
  // chunk counted — and two messages of one read are dispatched with no
  // turn between them. Awaited unconditionally, the conversion below let
  // every `end` overtake the chunks before it. What is NOT bytes yet (a
  // Blob, from a transport that did not ask for ArrayBuffers) is converted
  // in arrival order, and #handleStream waits for the last of it.
  async #handleBinary(input) {
    let view = input;
    if (!(view instanceof Uint8Array)) {
      const converted = Promise.resolve(this.#converting).then(() => toByteView(input));
      // `converted` is awaited below, where a failure is thrown; the chain only
      // keeps the order for the chunk behind this one.
      this.#converting = converted.catch(() => {});
      view = await converted;
    }
    const { id, payload } = chunkDecode(view);
    const stream = this.#streams.get(id);
    if (!stream) {
      throw new ProtocolError(`Stream ${shown(id)} is not initialized`);
    }
    // Nothing here can hold the sender back — a browser's WebSocket has no
    // pause, and no transport waits for this push — so what the streams
    // hold for readers that have not taken it is capped as on a server
    // whose carrier cannot pause (overCap): the stream that goes past it
    // fails, its reader is thrown the 413, and a server that asked is told.
    const refusal = overCap(this.#streams, stream, payload.length, this.#maxStreamBuffer, false);
    if (refusal !== null) {
      this.#log.debug({ event: 'stream.buffer', code: 413, max: this.#maxStreamBuffer });
      return void stream.fail(refusal, 413);
    }
    await stream.push(payload);
  }

  async load(...units) {
    if (!this.active) throw new ClosedError('Not connected');
    const introspection = await this.#call('system/introspect', units);
    for (const unit of units) {
      const instance = introspection[unit];
      if (!instance) continue;
      this.#loaded.add(unit);
      // Dynamic wins: a live introspection supersedes a static artifact for
      // the same unit, and from here on the unit reloads on reconnect.
      this.#static.delete(unit);
      this.#scaffoldUnit(unit, instance);
    }
  }

  /**
   * Static introspection: scaffolds units from an introspection artifact
   * (the raw `system/introspect` shape, e.g. generated by
   * `wrpc types --schema`) with no wire traffic. Synchronous and usable
   * before open(). A unit already load()ed is skipped (dynamic wins);
   * static units are never re-introspected on reconnect.
   */
  use(introspection) {
    if (typeof introspection !== 'object' || introspection === null || Array.isArray(introspection)) {
      throw new ArgumentError('use() takes an introspection object: { unit: { method: info } }');
    }
    for (const unit of Object.keys(introspection)) {
      const instance = introspection[unit];
      if (typeof instance !== 'object' || instance === null || Array.isArray(instance)) {
        throw new ArgumentError(`use(): unit '${unit}' must be an object of method infos`);
      }
      if (this.#loaded.has(unit)) continue;
      this.#static.add(unit);
      this.#scaffoldUnit(unit, instance);
    }
    return this;
  }

  // An ask's answer, by its `emits` entry's `schema.returns`: checked where
  // `validation.output` is on, serialized where a serializerCompiler is
  // given — a 500 for an answer that does not hold, or that holds bytes a
  // serializer would have to skip.
  #shapeAnswer(name, result) {
    const schema = this.#answerSchemas.get(name);
    if (schema === undefined) return result;
    let shape = this.#answerShapes.get(name);
    if (shape === undefined) {
      const validate =
        this.#checks.output && this.#validation ? this.#validation({ schema, httpPart: 'response' }) : null;
      shape = { validate, serialize: this.#serializer ? this.#serializer({ schema }) : null };
      this.#answerShapes.set(name, shape);
    }
    const found = shape.validate === null ? null : issuesOf(shape.validate, result);
    if (found !== null) {
      const issues = [];
      const said = [];
      for (const item of found) {
        issues.push({ message: item.message, path: item.instancePath ?? '' });
        said.push(`${item.instancePath ?? ''} ${item.message}`);
      }
      throw new WrpcError(`Invalid answer: ${said.join('; ')}`, { code: 500, details: { issues }, expose: true });
    }
    if (shape.serialize === null) return result;
    if (hasBytes(result)) {
      throw new WrpcError('An answer that holds bytes cannot go through a serializer', { code: 500, expose: true });
    }
    return JSON.parse(shape.serialize(result));
  }

  // The answers a unit's `emits` entries declare, as introspection carried
  // them: what #shapeAnswer reads, kept current with every load.
  #learnAnswers(unit, emits) {
    const prefix = `${unit}/`;
    for (const name of this.#answerSchemas.keys()) {
      if (!name.startsWith(prefix)) continue;
      this.#answerSchemas.delete(name);
      this.#answerShapes.delete(name);
    }
    if (typeof emits !== 'object' || emits === null) return;
    for (const event of Object.keys(emits)) {
      const returns = emits[event]?.schema?.returns;
      if (typeof returns === 'object' && returns !== null) this.#answerSchemas.set(`${prefix}${event}`, returns);
    }
  }

  #scaffoldUnit(unit, instance) {
    this.#learnAnswers(unit, instance.emits);
    this.#payloads.learnUnit(unit, instance, this.active);
    // Reuse the unit's emitter when it already exists: a reconnect reloads
    // every unit, and replacing the object would silently drop every event
    // listener the caller registered on it.
    let methods = this.api[unit];
    if (!(methods instanceof Emitter)) {
      methods = new Emitter();
      // defineProperty, not assignment: a unit named '__proto__' would go
      // through Object.prototype's setter and mutate the prototype instead
      // of becoming a unit.
      Object.defineProperty(this.api, unit, {
        value: methods,
        enumerable: true,
        writable: true,
        configurable: true,
      });
    }
    const request = this.#scaffold(unit);
    // 'on' and 'emits' are the introspection's typed-event blocks, not
    // methods — scaffolding them would SHADOW the unit Emitter's own `on`.
    const methodNames = [];
    for (const name of Object.keys(instance)) {
      // `__proto__` is no method either: assigned, it would replace the
      // unit's prototype, and the unit would stop being an Emitter.
      if (name !== 'on' && name !== 'emits' && name !== '__proto__') methodNames.push(name);
    }
    const previous = this.#unitMethods.get(unit);
    if (previous) {
      // A method the server no longer exposes must stop being callable.
      for (const methodName of previous) {
        if (!methodNames.includes(methodName)) delete methods[methodName];
      }
    }
    for (const methodName of methodNames) {
      methods[methodName] = request(methodName, instance[methodName]);
    }
    this.#unitMethods.set(unit, new Set(methodNames));
  }

  /**
   * Sends a fire-and-forget event to the server; `name` is 'unit/event'.
   * `unreliable: true` lets a transport with datagrams (WebTransport) send
   * it as one — lossy and unordered, for state a later event supersedes,
   * a cursor or a position — and falls back to the ordinary reliable send
   * where the transport has none or the packet does not fit in one.
   */
  sendEvent(name, data, options = null) {
    if (this.#hooks.isOn) return void this.#sendEventHooked(name, data, options?.unreliable === true);
    const packet = this.#payloads.typed({ type: 'event', name, data }, 'o', name, data);
    const { credential } = this.#renewal;
    if (credential !== null) packet.auth = credential;
    // Fire-and-forget still deserves a parent: the server opens a CONSUMER
    // span for the event, and this is what links it to the caller's trace.
    this.#otel.inject(packet);
    if (options?.unreliable === true && this.#sendUnreliable(packet)) return;
    this.send(packet);
  }

  #sendUnreliable(packet) {
    const transport = this.#transport;
    if (typeof transport.writeUnreliable !== 'function' || !transport.active) return false;
    const text = transport.codec ? transport.codec.encode(packet) : JSON.stringify(packet);
    return transport.writeUnreliable(text) === true;
  }

  // `unit` is the introspection unit key — 'auth' or the pinned 'auth.v1' —
  // so the version already rides inside it; the wire target is 'unit/name'.
  #target(unit, methodName) {
    return `${unit}/${methodName}`;
  }

  /**
   * One call addressed by wire target ('unit/name', 'unit.vN/name') with no
   * scaffolding: the escape hatch for a method whose unit has not been
   * load()ed — which is every method inside an `authenticate` hook on a
   * first connect, since `api` is built by load() and load() runs after
   * auth. No client-side pre-validation and no REST leg: the packet path.
   */
  call(method, args = {}, options = {}) {
    return this.#call(method, args, options);
  }

  /** True once a refused credential signed this client out, until a sign-in. */
  get signedOut() {
    return this.#renewal.signedOut;
  }

  /**
   * Signs in again on the live connection: the `authenticate` hook (when
   * there is one) and the credential, read again. What leaves the signed-out
   * state — besides a reconnect whose `authenticate` succeeds — and what
   * re-opens the feeds a refresh still owed. A sign-out still at work is
   * waited for: the hook must not find the credential it is about to clear.
   */
  async reauthenticate() {
    await this.#renewal.settled();
    if (this.#authenticate) {
      this.#authenticating = true;
      try {
        await this.#within(this.#authenticate(this, { reconnected: true, attempts: 0 }));
      } finally {
        this.#authenticating = false;
      }
    }
    await this.#redeclare();
    await this.#renewal.readCredential();
    this.#renewal.signedIn();
  }

  // `plan`: what of the call is checked here, for the attempts of a client
  // with hooks — in their places among the phases.
  #call(target, args, options = {}, plan = undefined) {
    let attempts = 0;
    const issue = this.#renewing(() => this.#callOnce(target, args, options, plan, ++attempts), options);
    return this.#retrying(issue, options);
  }

  // A call behind its renewal: refused for a credential that ran out, it goes
  // out once more under the new one, and waits for it no longer than its own
  // deadline.
  #renewing(issue, { timeout, signal }) {
    if (!this.#renewal.refreshes) return issue;
    const bounds = { deadline: timeout || this.#callTimeout, signal };
    return () => this.#renewal.guard(issue, bounds);
  }

  // A call under the client's one policy, or, by its own `retry: false`, not.
  #retrying(issue, { retry, signal }) {
    return this.#retry && retry !== false ? this.#withRetry(issue, signal) : issue();
  }

  // The retry loop around one call: coded failures in `retry.on` re-issue
  // through the SAME issue thunk (fresh packet id each time — the once-path
  // builds a new packet), after a jittered backoff. Wrapped OUTSIDE the
  // refresh machinery, so a 401 heals through refresh first and only the
  // codes the policy names reach here. Never retries a cancelled call.
  async #withRetry(issue, signal) {
    let attempt = 0;
    while (true) {
      try {
        return await issue();
      } catch (error) {
        if (attempt >= this.#retry.attempts) throw error;
        if (signal?.aborted || error?.code === 499 || this.#hooks.isOwn(error)) throw error;
        if (!this.#retry.on.includes(error?.code)) throw error;
        if (!WrpcClient.connections.has(this)) throw error; // closed for good
        const delay = backoffDelay({ ...this.#retry, attempt, random: this.#random });
        attempt++;
        await pause(delay, signal);
        if (signal?.aborted) throw error;
      }
    }
  }

  #callOnce(target, args, options, plan, number) {
    const id = this.#generateId();
    const { signal } = options;
    const packet = { type: 'call', id, method: target, args };
    const isAttempted = this.#isAttempted(plan?.permit ?? null);
    if (!isAttempted) {
      this.#payloads.typed(packet, 'a', target, args);
      const { credential } = this.#renewal;
      if (credential !== null) packet.auth = credential;
    }
    if (options.meta !== undefined) packet.meta = options.meta;
    // The per-call deadline (CallOptions.timeout): the local timer below
    // uses it, and it RIDES THE PACKET so the server shortens the
    // procedure's own budget to match — no point finishing work whose
    // caller already gave up. Additive field; absent unless set.
    // Checked like `callTimeout`: nothing, or a delay a timer can hold.
    const timeout = options.timeout ? timeoutOf('timeout', options.timeout) : 0;
    if (timeout > 0) packet.timeout = timeout;
    const issue = () => {
      if (!isAttempted) return this.#dispatchCall(target, packet, id, signal, timeout);
      const attempt = this.#hooks.open({ ...packet, args: ownArgs(args), attempt: number, signal });
      return this.#callHooked(attempt, target, packet, { signal, timeout, plan });
    };
    if (!this.#otel.enabled) return issue();
    const started = now();
    return this.#otel.withSpan({ packet, target }, (handle) => {
      // Injected INSIDE the span so the traceparent names this call's span,
      // which is what the server will pick up as its parent.
      this.#otel.inject(packet);
      return issue().then(
        (result) => {
          this.#otel.endSpan(handle, { 'wrpc.status': 'ok' });
          this.#otel.recordCall(target, 'ok', now() - started);
          return result;
        },
        (error) => {
          this.#otel.recordError(handle, error);
          this.#otel.endSpan(handle, { 'wrpc.status': 'error', 'rpc.wrpc.status_code': error?.code });
          this.#otel.recordCall(target, 'error', now() - started);
          throw error;
        },
      );
    });
  }

  // The telemetry bracket for the REST leg, mirroring #callOnce: same span
  // shape, same duration metric — a mapped call must not vanish from traces
  // because the transport spelled it as a REST request. Trace context rides
  // REAL traceparent/tracestate headers (there is no packet to carry tp/ts);
  // the server maps them back onto its synthetic packet (copyTraceHeaders).
  #restCall(http, args, options, target, plan, number) {
    const issue = (trace) => {
      if (!this.#isAttempted(plan.permit)) {
        const deadline = this.#deadlineOf(options);
        return deadline.race(this.#restCallOnce(http, args, options, trace, target, deadline.signal));
      }
      return this.#restHooked(http, args, options, trace, target, plan, number);
    };
    if (!this.#otel.enabled) return issue(null);
    const started = now();
    return this.#otel.withSpan({ packet: { type: 'call' }, target }, (handle) => {
      const trace = {};
      // Injected INSIDE the span, like #callOnce: the header names this
      // call's span, which the server picks up as its parent.
      this.#otel.injectHeaders(trace);
      return issue(trace).then(
        (result) => {
          this.#otel.endSpan(handle, { 'wrpc.status': 'ok' });
          this.#otel.recordCall(target, 'ok', now() - started);
          return result;
        },
        (error) => {
          this.#otel.recordError(handle, error);
          this.#otel.endSpan(handle, { 'wrpc.status': 'error', 'rpc.wrpc.status_code': error?.code });
          this.#otel.recordCall(target, 'error', now() - started);
          throw error;
        },
      );
    });
  }

  // The same call to its endpoint as an attempt. A request has no id of its
  // own: the hooks are told one, as a server's are.
  async #restHooked(http, args, options, trace, target, plan, number) {
    const { signal, meta } = options;
    const id = this.#generateId();
    const call = { type: 'call', id, method: target, args: ownArgs(args), meta, signal };
    const attempt = this.#hooks.open({ ...call, attempt: number, via: 'rest', part: 'body' });
    const deadline = this.#deadlineOf(options);
    attempt.isWanted = () => deadline.expired === null && !signal?.aborted;
    const work = async () => {
      const prepared = await attempt.prepare(plan);
      return this.#restCallOnce(http, prepared, options, trace, target, deadline.signal, attempt);
    };
    try {
      const result = await deadline.race(work());
      if (signal?.aborted) throw toWrpcError(CANCELLED_ERROR);
      attempt.answered(result);
      return result;
    } catch (error) {
      if (error === deadline.expired) await attempt.failed(error);
      else await this.#endHooked(attempt, error, true, signal);
      throw error;
    }
  }

  // The deadline of what has no entry in #calls — a call to an endpoint, the
  // hooks of an answer that came: the call's `timeout`, else `callTimeout`.
  // Its `signal` ends the request with it, and with the caller's own; either
  // ends the wait at once, whatever a hook is still doing.
  #deadlineOf({ signal, timeout }) {
    const ms = timeout ? timeoutOf('timeout', timeout) : this.#callTimeout;
    const controller = new AbortController();
    const deadline = { signal: controller.signal, expired: null, race: null };
    let timer = null;
    let stop = null;
    const over = new Promise((resolve, reject) => {
      stop = () => {
        reject(toWrpcError(CANCELLED_ERROR));
        controller.abort();
      };
      timer = setTimeout(() => {
        deadline.expired = toWrpcError(REQUEST_TIMEOUT_ERROR);
        reject(deadline.expired);
        controller.abort();
      }, ms);
    });
    if (signal?.aborted) stop();
    else signal?.addEventListener('abort', stop, { once: true });
    deadline.race = (work) =>
      Promise.race([work, over]).finally(() => {
        clearTimeout(timer);
        signal?.removeEventListener('abort', stop);
      });
    return deadline;
  }

  // The REST leg of a mapped procedure: args arrive in the same
  // { params, query, body } shape the procedure sees on every transport;
  // here they become the path, the query string and the JSON body. The
  // response is the plain result (or the wire error object) — external
  // REST semantics, not a callback envelope.
  // `stop`: ends the request — its deadline's signal, the caller's in it.
  async #restCallOnce(http, args, options, trace, target, stop, attempt = null) {
    const { signal, meta } = options;
    if (signal?.aborted) throw toWrpcError(CANCELLED_ERROR);
    const method = http.method;
    const safeMethod = method === 'GET' || method === 'HEAD';
    // codec.rest frames the REST leg's bodies (values, not packets; binary
    // allowed) in both directions; without it the leg speaks JSON as ever.
    const rest = this.#codecRest;
    const encodeBody = () => (rest ? rest.encode(args.body) : JSON.stringify(args.body));
    let body = safeMethod || args?.body === undefined ? undefined : encodeBody();
    if (attempt !== null) body = await attempt.sendingBody(body, rest ? 'codec' : 'json', safeMethod);
    const url = this.#restUrl(http, args);
    let res = null;
    // The schema this client holds of the result, where it holds one.
    let typed = undefined;
    try {
      // On REST there is no packet, so per-call meta and connection meta are
      // the SAME channel — the server unpacks the request's whole declared
      // bag into packet.meta. Merging is the existing semantics rather than
      // a workaround, and the per-call half wins. Safe from the batching
      // problem by construction: this leg is one call per request.
      // A result this client holds the schema of may come back written by
      // it, where the server's `codec.rest` is on (protocol.md#rest-bodies).
      typed = target === null ? undefined : this.#payloads.schemaOf('r', target);
      const accept = typed === undefined ? null : `${CODEC_TYPE}, application/json`;
      const { credential } = this.#renewal;
      res = await this.#transport.request(method, url, body, stop, { rest, meta, trace, accept, credential });
    } catch (error) {
      if (signal?.aborted) throw toWrpcError(CANCELLED_ERROR);
      throw new WrpcError(`HTTP request failed: ${error?.message ?? error}`, { code: 503, cause: error });
    }
    // Read past the transport's catch: a result that does not hold by its
    // schema is a 500 of the contract, never a request that failed (503) —
    // which a retry and a breaker would take for the network's.
    const isDone = res.status >= 200 && res.status < 300;
    if (typed !== undefined && isDone && res.type?.startsWith(CODEC_TYPE)) {
      const parse = (text) => this.#payloads.rest(typed, { ...res, text });
      return attempt === null
        ? parse(res.text)
        : attempt.receive(Input.raw('result', formOfRest('typed', parse), res.text));
    }
    if (res.own !== undefined && res.status !== 204) {
      const raw = formOfRest('raw', (own) => own);
      return attempt === null ? res.own : attempt.receive(Input.raw('result', raw, res.own));
    }
    let parsed = undefined;
    if (attempt === null) {
      if (res.status === 204) return undefined;
      parsed = rest ? decodeRest(rest, res.body) : jsonParse(res.text);
    } else {
      const part = isDone ? 'result' : 'error';
      const form = rest ? formOfRest('codec', (bytes) => decodeRest(rest, bytes)) : formOfRest('json', jsonParse);
      const raw = rest ? res.body : res.text;
      const input = res.status === 204 ? Input.absent(part, form, undefined) : Input.raw(part, form, raw);
      parsed = await attempt.receive(input);
    }
    if (isDone) return parsed;
    const wire = parsed && typeof parsed === 'object' && typeof parsed.message === 'string' ? parsed : null;
    // An application's own error format may put its name for the error in
    // `code`: the status is what a refresh and a retry go by, and the name
    // stays readable beside it.
    const named = wire !== null && wire.code !== undefined && typeof wire.code !== 'number';
    throw new WrpcError(wire?.message ?? `HTTP request failed (${res.status})`, {
      code: named ? res.status : (wire?.code ?? res.status),
      details: wire?.details ?? (named ? { code: wire.code } : undefined),
    });
  }

  #restUrl(http, args) {
    const params = args?.params ?? {};
    const segments = http.path === '/' ? [] : http.path.slice(1).split('/');
    const parts = [];
    for (let i = 0; i < segments.length; i++) {
      const segment = segments[i];
      if (segment.startsWith(':')) {
        const value = params[segment.slice(1)];
        if (value === undefined) {
          throw new WrpcError(`Missing path param '${segment.slice(1)}' for ${http.method} ${http.path}`, {
            code: 400,
          });
        }
        parts.push(encodeURIComponent(String(value)));
      } else {
        parts.push(segment);
      }
    }
    const baseUrl = this.#transport.url ?? this.url;
    let url = baseUrl.endsWith('/') ? baseUrl.slice(0, -1) : baseUrl;
    if (parts.length > 0) url += `/${parts.join('/')}`;
    const query = args?.query;
    if (query && Object.keys(query).length > 0) {
      const text = this.#querystring ? this.#querystring.stringify(query) : searchOf(query);
      if (text) url += `?${text}`;
    }
    return url;
  }

  // `before`: the phases a client with hooks runs in front of the write,
  // inside the call's deadline; it is handed whether the call still waits.
  #dispatchCall(target, packet, id, signal, callTimeout, before = null) {
    return new Promise((resolve, reject) => {
      if (signal?.aborted) return void reject(toWrpcError(CANCELLED_ERROR));
      const bucket = this.#armCall(id, callTimeout > 0 ? callTimeout : this.#callTimeout);
      let release = null;
      if (signal) {
        const onAbort = () => {
          const call = this.#calls.get(id);
          if (!call) return;
          this.#forget(call, id);
          // Still queued: drop it instead of racing a cancel ahead of the
          // call. And a request/response transport cannot carry a cancel at
          // all — sending one there only earns a 400 nobody can route.
          if (call.sent && !this.#unqueue(id)) this.#cancel(id);
          reject(toWrpcError(CANCELLED_ERROR));
        };
        release = () => signal.removeEventListener('abort', onAbort);
        signal.addEventListener('abort', onAbort, { once: true });
      }
      const { generation } = this.#renewal;
      const hooked = before !== null;
      const call = { resolve, reject, bucket, release, generation, target, hooked, sent: !hooked };
      this.#calls.set(id, call);
      const write = () => {
        try {
          this.send(packet);
        } catch (error) {
          // A dead transport throws synchronously ('Not connected'). Reject
          // CODED like every other dead-connection path — and clean up now,
          // or the armed deadline would hold the entry for the full callTimeout.
          this.#forget(call, id);
          reject(new WrpcError(error?.message ?? 'Connection closed', { code: 503, cause: error }));
        }
      };
      if (!hooked) return void write();
      const isWanted = () => this.#calls.get(id) === call;
      before(isWanted).then(
        () => {
          if (!isWanted()) return;
          call.sent = true;
          call.generation = this.#renewal.generation;
          write();
        },
        (error) => {
          if (!isWanted()) return;
          this.#forget(call, id);
          reject(error);
        },
      );
    });
  }

  // Call deadlines
  //
  // One timer for every call in flight instead of a setTimeout per call.
  // Calls are bucketed by deadline, one lane per distinct timeout value
  // (the default callTimeout is one lane; a per-call `timeout` gets its
  // own), each lane quantized to a bucket width of 1/32 of its timeout: a
  // call times out between its deadline and deadline + width — never
  // early, and 3 % late at most. Within a lane deadlines are monotonic, so
  // a lane's buckets stay ordered by insertion and the earliest is the
  // first entry. Settling a call removes it from its bucket at once, so an
  // idle client holds no timer (bench/browser/calls.js, bench/bench.js).
  #lanes = new Map();
  #deadlineTimer = null;
  #deadlineAt = 0;

  #armCall(id, ms) {
    let lane = this.#lanes.get(ms);
    if (lane === undefined) {
      lane = { ms, width: Math.max(1, Math.floor(ms / 32)), buckets: new Map() };
      this.#lanes.set(ms, lane);
    }
    const end = Math.ceil((Date.now() + ms) / lane.width) * lane.width;
    let bucket = lane.buckets.get(end);
    if (bucket === undefined) {
      bucket = new Set();
      bucket.lane = lane;
      bucket.end = end;
      lane.buckets.set(end, bucket);
    }
    bucket.add(id);
    if (this.#deadlineTimer === null || end < this.#deadlineAt) this.#armDeadline(end);
    return bucket;
  }

  #armDeadline(at) {
    if (this.#deadlineTimer !== null) clearTimeout(this.#deadlineTimer);
    this.#deadlineAt = at;
    this.#deadlineTimer = setTimeout(this.#onDeadline, Math.max(0, at - Date.now()));
  }

  #onDeadline = null;

  #expire() {
    this.#deadlineTimer = null;
    const time = Date.now();
    let next = 0;
    for (const lane of this.#lanes.values()) {
      for (const bucket of lane.buckets.values()) {
        if (bucket.end > time) {
          if (next === 0 || bucket.end < next) next = bucket.end;
          break;
        }
        lane.buckets.delete(bucket.end);
        for (const id of bucket) this.#timeoutCall(id);
      }
      if (lane.buckets.size === 0) this.#lanes.delete(lane.ms);
    }
    if (next !== 0) this.#armDeadline(next);
  }

  #timeoutCall(id) {
    const call = this.#calls.get(id);
    if (!call) return;
    this.#calls.delete(id);
    const queued = this.#unqueue(id);
    call.release?.();
    call.reject(toWrpcError(REQUEST_TIMEOUT_ERROR));
    // The caller is gone, and the server is told so — as it is for an abort.
    // It used to go on with the call, and its answer, when it came, was a
    // callback nobody waited for: an 'error' for every call that had timed
    // out (`Callback <id> not found`).
    if (!queued && call.sent) this.#cancel(id);
  }

  // Tells the server a call has no caller any more, where the connection can
  // carry that (a request/response transport cannot: a cancel there only
  // earns a 400 nobody can route), and remembers the id so that whatever
  // still comes back for it — the 499 that acknowledges the cancel, or the
  // answer that crossed it on the wire — is expected, not an error. The ids
  // remembered are bounded: one a server never answers at all stays until
  // the connection closes, and how many of those there are is not this
  // side's to say.
  #cancel(id) {
    if (!this.active || this.#transport.persistent === false) return;
    remember(this.#cancelled, id, MAX_CANCELLED);
    try {
      this.send({ type: 'cancel', id });
    } catch {
      // The connection died meanwhile: there is nobody to tell.
    }
  }

  // Drops a call's bookkeeping: its map entry, its deadline bucket (and the
  // lane and timer when they empty — an idle client keeps nothing armed)
  // and its abort listener.
  #forget(call, id) {
    this.#calls.delete(id);
    const { bucket } = call;
    bucket.delete(id);
    if (bucket.size === 0) {
      const { lane } = bucket;
      lane.buckets.delete(bucket.end);
      if (lane.buckets.size === 0) {
        this.#lanes.delete(lane.ms);
        if (this.#lanes.size === 0 && this.#deadlineTimer !== null) {
          clearTimeout(this.#deadlineTimer);
          this.#deadlineTimer = null;
        }
      }
    }
    call.release?.();
  }

  /**
   * Opens a subscription. `onData` receives every value; the returned handle
   * carries the last seen eventId and can stop it. The subscription is
   * re-opened from that eventId automatically after a reconnect, and after a
   * refusal that `retry` lists.
   */
  #subscribe(target, args, options = {}, authz = undefined) {
    const id = this.#generateId();
    const record = {
      id,
      target,
      args,
      lastEventId: options.lastEventId,
      onData: options.onData ?? null,
      onError: options.onError ?? null,
      onEnd: options.onEnd ?? null,
      stream: options.stream ?? null,
      // Lets iterate() drop its abort listener however the subscription ends.
      onRelease: options.onRelease ?? null,
      // One-shot guard for the refresh-and-reopen path (see
      // #handleSubscriptionPacket): reset by the next delivered value.
      // When a refresh last opened it again (0 once a value came), under which
      // credential it was asked for, and the refusal a refresh still owes it.
      renewedAt: 0,
      generation: 0,
      refusal: null,
      // How often `retry` opened it again since it was last open, when the
      // server was last asked for it (0: it is not), its pause, and whether it
      // is a reconnect's to open.
      retries: 0,
      askedAt: 0,
      timer: null,
      isDue: false,
      // What is kept of one that goes through attempts: the one that is open,
      // how many there were, the order of its values, what asks its rights —
      // of every attempt — and whether the server has heard of it.
      attempt: null,
      attempts: 0,
      values: null,
      permit: this.#permitOf(authz),
      isSent: false,
    };
    const live = this.#subscriptions;
    live.set(id, record);
    this.#openSubscription(record);
    return {
      id,
      unsubscribe: () => this.#unsubscribe(id),
      get lastEventId() {
        return record.lastEventId;
      },
      get closed() {
        return !live.has(id);
      },
    };
  }

  #openSubscription(record) {
    record.isDue = false;
    if (this.#isAttempted(record.permit)) return void this.#openHooked(record);
    const subscribe = { type: 'subscribe', id: record.id, method: record.target, args: record.args };
    const packet = this.#payloads.typed(subscribe, 'a', record.target, record.args);
    const { credential } = this.#renewal;
    if (credential !== null) packet.auth = credential;
    this.#sendSubscribe(record, packet);
  }

  #sendSubscribe(record, packet) {
    record.isSent = true;
    record.askedAt = Date.now();
    record.generation = this.#renewal.generation;
    if (record.lastEventId !== undefined && record.lastEventId !== null) {
      packet.lastEventId = record.lastEventId;
    }
    // The server-side subscription span becomes a child of whatever trace
    // was active when the subscription was opened (or re-opened).
    this.#otel.inject(packet);
    this.send(packet);
  }

  // A feed the server no longer has, or has not yet: its pause is over, and
  // so is its time on the connection. The protocol has no word for a feed that
  // opened. A value is one; for a quiet feed it is the time of a call without
  // a refusal, as it is for its credential (feedRefused in renewal.js).
  #settleFeed(record) {
    if (record.timer !== null) clearTimeout(record.timer);
    record.timer = null;
    if (record.askedAt > 0 && Date.now() - record.askedAt >= this.#callTimeout) record.retries = 0;
    record.askedAt = 0;
  }

  // Whether a feed that ended with `error` goes on: a credential that ran out
  // is the refresh's to renew, the rest is up to `retry`.
  #goesOn(record, error) {
    return this.#renewal.feedRefused(record, error) || this.#retryFeed(record, error);
  }

  // A feed's half of `retry`: opened again, from the last eventId it saw,
  // after the pause of a call's. False once the refusal is its end.
  #retryFeed(record, { code }) {
    const policy = this.#retry;
    if (policy === null || record.retries >= policy.attempts || !policy.on.includes(code)) return false;
    const delay = backoffDelay({ ...policy, attempt: record.retries++, random: this.#random });
    // Refused on a connection that is gone: hooks may hold an `end` that long.
    if (record.isDue) return true;
    const { id, target: method, retries: attempt } = record;
    this.#log.info({ event: 'subscription.retry', id, method, code, attempt, delay });
    record.timer = setTimeout(() => {
      record.timer = null;
      if (this.active) this.#openSubscription(record);
    }, delay);
    return true;
  }

  // However a feed ends, nothing of it is left armed.
  #releaseFeed(record) {
    this.#settleFeed(record);
    record.onRelease?.();
  }

  #unsubscribe(id) {
    const record = this.#subscriptions.get(id);
    if (!record) return false;
    const isPaused = record.timer !== null;
    this.#subscriptions.delete(id);
    this.#releaseFeed(record);
    record.stream?.end();
    record.attempt?.answered();
    // The server answers with `end`, which lands on a record that is gone —
    // ignored on purpose, the caller already knows. One that waits for its
    // retry is no feed of the server's, which would answer nothing.
    if (this.active && !isPaused) this.send({ type: 'unsubscribe', id });
    return true;
  }

  #scaffold(unit) {
    const createMethod = (methodName, info = {}) => {
      const target = this.#target(unit, methodName);
      if (info.kind !== 'subscription') {
        // Compiled once per scaffold — load() re-runs on every reconnect,
        // so a schema change on the server lands with the reload.
        const prevalidate =
          this.#validation && this.#checks.input && info.schema
            ? compilePrevalidate(this.#validation, info.schema)
            : null;
        const guard = (args) => {
          if (!prevalidate) return null;
          try {
            prevalidate(args);
          } catch (error) {
            return Promise.reject(error);
          }
          return null;
        };
        // A procedure with an `http` mapping, on a transport that can carry
        // it, goes out as the SAME REST request an external consumer would
        // send — one endpoint, two audiences. Every other transport speaks
        // packets as always. Asked per call: a client that fell back to
        // 'http' holds the methods it learnt over its socket.
        // The rights are the client's own word on a method introspection says
        // something of: refused here, before anything goes on the wire. In an
        // attempt the check of the args stands between the two of them.
        const plan = { validate: prevalidate, permit: this.#permitOf(info.authz) };
        const fn = (args = {}, options = {}) => {
          const refused = this.#isAttempted(plan.permit) ? null : guard(args);
          if (refused) return refused;
          if (!info.http || this.#transport.rest !== true) return this.#call(target, args, options, plan);
          let attempts = 0;
          const once = () => this.#restCall(info.http, args, options, target, plan, ++attempts);
          const issue = this.#renewing(once, options);
          return this.#retrying(issue, options);
        };
        // Per-call metadata, bound once: api.unit.m.withMeta({ idem })(args).
        // Works on both legs — the packet path carries it as the packet's
        // `meta` field, the mapped REST leg as request headers.
        // Keys are normalized HERE, at bind time rather than per invocation,
        // so a bound method costs no more than it did before. Values keep
        // their JSON types — the packet field is JSON, and only a header
        // carrier has to flatten. The raw client.call(target, args, { meta })
        // escape hatch is deliberately NOT normalized: it is the seam the
        // auth hooks write against, and it hands the wire exactly what it was
        // given.
        fn.withMeta = (meta) => {
          const bound = normalizeDeclared(meta, false, this.#log);
          return (args = {}, options = {}) => fn(args, { ...options, meta: bound });
        };
        return fn;
      }
      // A subscription is not callable: it answers with a stream, so it
      // exposes the two ways to consume one instead of pretending to be a
      // function that resolves once.
      return {
        kind: 'subscription',
        subscribe: (args = {}, options = {}) => this.#subscribe(target, args, options, info.authz),
        iterate: (args = {}, options = {}) => this.#iterate(target, args, options, info.authz),
      };
    };
    return createMethod;
  }

  #iterate(target, args, options = {}, authz = undefined) {
    const { signal } = options;
    const stream = createEventStream({ signal, highWaterMark: options.highWaterMark });
    // An already-aborted signal means the caller is gone before it started:
    // opening a subscription nobody will consume would leave a generator
    // running on the server with no handle to stop it.
    if (signal?.aborted) {
      const iterator = stream[Symbol.asyncIterator]();
      iterator.subscription = { id: null, lastEventId: undefined, closed: true, unsubscribe: () => false };
      return iterator;
    }
    // Breaking out of `for await` (or aborting) has to reach the server, and
    // whichever ends it first has to release the listener the other used.
    let stop = null;
    const release = () => {
      if (!stop) return;
      signal?.removeEventListener('abort', stop);
      stop = null;
    };
    const handle = this.#subscribe(
      target,
      args,
      { ...options, stream, onData: options.onData ?? null, onRelease: release },
      authz,
    );
    stop = () => {
      stop = null;
      handle.unsubscribe();
    };
    signal?.addEventListener('abort', stop, { once: true });
    const iterator = stream[Symbol.asyncIterator]();
    const originalReturn = iterator.return.bind(iterator);
    iterator.return = () => {
      release();
      handle.unsubscribe();
      return originalReturn();
    };
    iterator.subscription = handle;
    return iterator;
  }
}

module.exports = {
  WrpcError,
  WRPC_V1,
  WRPC_V2,
  telemetryOf,
  CALL_TIMEOUT,
  META_MAX,
  unref,
  normalizeReconnect,
  viewOf,
  toByteView,
  metaHeaders,
  connectUrl,
  SCHEMES,
  isClientTransport,
  refusedStatus,
  ClientTransport,
  WrpcClient,
};
