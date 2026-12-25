'use strict';

const { destroy: destroyStream } = require('node:stream');

const { WRPC_V1 } = require('../wire.js');

const { isOriginAllowed } = require('../transport.js');
const { STATUS_CODES } = require('../status.js');

const { getPathname } = require('../websocket/upgrade.js');
const { ConfigError, WrpcError } = require('../errors.js');

// Shared plumbing for everything that turns a host framework's request into
// the abstract call description RpcServer.handleHttpCall consumes:
// { method, url, headers, body, remoteAddress, respond, onAbort }.
// Node-only by construction — adapters are never bundled for the browser.

const MAX_BODY_SIZE = 10 * 1024 * 1024;

// The streaming half of the abstract HTTP call, implemented once for every
// host that hands over a node ServerResponse (the built-in shell, express
// and fastify all do). Returning null means the response is already gone.
//
// It is what SSE rides on: `respond` answers with a body, `stream` keeps the
// response open and writes into it.
const nodeStream =
  (res) =>
  ({ status, headers }) => {
    if (res.writableEnded || res.destroyed) return null;
    res.writeHead(status, headers);
    // Without this the first frame can sit in node's header buffer until
    // enough body accumulates — which for a live stream is forever.
    res.flushHeaders?.();
    return {
      write: (chunk) => res.write(chunk),
      end: () => res.end(),
      onClose: (listener) => void res.on('close', listener),
      onDrain: (listener) => void res.on('drain', listener),
    };
  };

// When a response is over: written, or left by its peer. fastify over
// uWebSockets.js announces a peer that left as 'aborted' and nothing more —
// a call it had made ran on, its client kept, until its own answer.
const onResponseOver = (raw, listener) => {
  if (typeof raw?.on !== 'function') return;
  raw.on('close', listener);
  raw.on('aborted', listener);
};

// The one upgrade gate every host shares. With an explicit ws.path the
// engine already gates the pathname, and the default RPC-path gate would
// 403 every upgrade to a custom path — keep only the origin check then.
// A ws.verifyClient supplied by the app replaces the gate entirely. The
// origins are the host's `cors`, else the core's: a core built with an
// allowlist and handed to an adapter as `rpc` kept it over HTTP, while a page
// of any origin could open a WebSocket.
// Before either: a host whose RPC is switched off (`acceptRpc`) takes no
// connection, and says so in a status a client tries again after.
const createUpgradeGate = (options) => {
  const gate = gateOf(options);
  return (info) => (options.rpc.acceptsRpc === false ? 503 : gate(info));
};

const gateOf = ({ rpc, cors, ws = {} }) => {
  if (ws.verifyClient) return ws.verifyClient;
  const allowed = cors?.origins ? cors : (rpc.cors ?? null);
  const checkPath = ws.path === undefined;
  return ({ req }) => {
    if (checkPath) {
      const pathname = getPathname(req.url);
      if (pathname !== '/' && rpc.matchPath(pathname) === null) return false;
    }
    return isOriginAllowed(allowed, req.headers.origin);
  };
};

// The shutdown every host runs: what is in flight gets up to `drain` ms to
// finish (new calls answer 503 meanwhile), then the engine closes — its
// goodbye to every open socket — and the core evicts its clients. One
// sequence in one place: the Server shell had it with a drain, the fastify
// plugin and the express middleware had a copy without one, so a deploy
// under either cut every call in flight where `server.close({ drain })`
// would have let it finish.
const shutdown = async (rpc, engine, drain = 0) => {
  await rpc.drain(drain);
  engine.close();
  await rpc.close();
};

// The shared 400 for a body that could not be received (too big, aborted):
// an id-less callback packet, same shape on every host.
const respondBodyError = (respond, error) => {
  const packet = { type: 'callback', id: '', error: { message: error.message, code: 400 } };
  respond({ status: 400, headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(packet) });
};

const prematureClose = () => {
  const error = new Error('Premature close');
  error.code = 'ERR_STREAM_PREMATURE_CLOSE';
  return error;
};

// Listeners on the request, not `for await`: the async iterator builds an
// end-of-stream watcher and a paused-mode reader around every request —
// ~760k against ~1.07M one-chunk bodies/s (bench/http-call.js), and a
// twentieth of a REST call's CPU under bench/http-comparison.js's load.
// Same outcomes as the loop it replaces: the body (null when empty), the
// stream's own error, a premature close, and — past the limit — the stream
// destroyed and the request refused. The error listener stays once the body
// is settled, as the loop's did: a late error is swallowed, never thrown.
const receiveBody = (stream, limit = MAX_BODY_SIZE) => {
  if (!Number.isSafeInteger(limit) || limit < 0) {
    return Promise.reject(new ConfigError('Body size limit must be a non-negative safe integer'));
  }
  if (stream.errored) return Promise.reject(stream.errored);
  if (stream.readableEnded) return Promise.resolve(null);
  if (stream.destroyed) return Promise.reject(prematureClose());
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    let settled = false;
    const settle = () => {
      settled = true;
      stream.off('data', onData);
      stream.off('end', onEnd);
      stream.off('close', onClose);
    };
    const onData = (chunk) => {
      size += chunk.length;
      if (size <= limit) return void chunks.push(chunk);
      settle();
      // node's own stream destroyer, as the loop's return called it: a
      // server request is let go of its socket first, so the 400 still
      // reaches the peer over a connection that stays usable.
      destroyStream(stream);
      reject(new WrpcError('Body size limit exceeded', { code: 400 }));
    };
    const onEnd = () => {
      settle();
      if (chunks.length === 0) return void resolve(null);
      resolve(chunks.length === 1 ? chunks[0] : Buffer.concat(chunks, size));
    };
    const onError = (error) => {
      if (settled) return;
      settle();
      reject(error);
    };
    const onClose = () => {
      settle();
      reject(prematureClose());
    };
    stream.on('data', onData);
    stream.on('end', onEnd);
    stream.on('error', onError);
    stream.on('close', onClose);
    // A 'data' listener does not restart a stream something upstream
    // paused by hand; the loop read it regardless, and so does this.
    if (stream.readableFlowing === false) stream.resume();
  });
};

// Frameworks that own body parsing (fastify, express + express.json()) hand
// back an already-parsed value, but the core re-parses the JSON packet
// itself — so give it back the JSON text rather than an object it would
// stringify-by-accident inside jsonParse.
const normalizeBody = (body) => {
  if (body === undefined || body === null) return null;
  if (typeof body === 'string' || Buffer.isBuffer(body)) return body;
  if (ArrayBuffer.isView(body)) return Buffer.from(body.buffer, body.byteOffset, body.byteLength);
  try {
    return JSON.stringify(body);
  } catch {
    return null; // circular / non-serializable: the core sees "no body"
  }
};

const statusLine = (code) => `${code} ${STATUS_CODES[code] ?? 'Unknown'}`;

// The core answers with `Set-Cookie` as an array and Content-Length as a
// number; frameworks want strings and repeated header lines.
const eachHeader = (headers, visit) => {
  // for...in over the core's own header literal, per HTTP response: 9.9 M
  // walks a second against 6.8 M for Object.entries and for Object.keys with
  // an index loop alike (bench/object-walk.js).
  for (const name in headers) {
    const value = headers[name];
    if (Array.isArray(value)) {
      for (let i = 0; i < value.length; i++) visit(name, `${value[i]}`);
      continue;
    }
    visit(name, `${value}`);
  }
};

// What a shell adds to its engine's attach options so the WebSocket
// negotiation agrees with the core (protocol.md#versioning). An engine
// selects the newest revision offered, and knows nothing of the server
// above it: a server that sends and reads no framed messages (`attachments:
// false`, a packet codec — `rpc.revision` 1) narrows it to `wrpc.v1`, so a
// 2.x client does not send a frame it would be refused, and a server with
// a negotiated codec selects for it (`selectProtocol` — the codec's token,
// else the newest revision). An application that configured its own
// `protocols`/`handleProtocols` owns the negotiation, and its WebSocket
// speaks no codec.
const revisionProtocols = (rpc, ws = {}) => {
  if (ws.protocols || ws.handleProtocols) return null;
  if (rpc.negotiatedCodec) return { selectProtocol: (offered) => rpc.selectProtocol(offered) };
  return rpc.revision === 1 ? { protocols: [WRPC_V1] } : null;
};

// The options of createUwsEngine, apart from those of its attach(): the
// fastify plugin takes both in one bag, `ws`, and hands on what is the
// engine's.
const UWS_ENGINE_KEYS = new Set([
  'logger',
  'uws',
  'app',
  'ssl',
  'idleTimeout',
  'maxPayloadLength',
  'maxBackpressure',
  'closeOnBackpressureLimit',
  'maxLifetime',
  'compression',
  'sendPingsAutomatically',
  'maxBodySize',
]);
const engineOptionsOf = (options = {}) => {
  const picked = {};
  for (const key of UWS_ENGINE_KEYS) if (options[key] !== undefined) picked[key] = options[key];
  return picked;
};

module.exports = {
  getPathname,
  MAX_BODY_SIZE,
  nodeStream,
  onResponseOver,
  createUpgradeGate,
  shutdown,
  respondBodyError,
  receiveBody,
  normalizeBody,
  statusLine,
  eachHeader,
  revisionProtocols,
  UWS_ENGINE_KEYS,
  engineOptionsOf,
};
