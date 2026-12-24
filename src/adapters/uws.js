'use strict';

const { EventEmitter } = require('node:events');
const { createLoggerWriter } = require('../logging.js');
const { gateVerdict, negotiateProtocol } = require('../websocket/upgrade.js');

const { MAX_BODY_SIZE, UWS_ENGINE_KEYS, statusLine, eachHeader } = require('./common.js');
const { checkKeys } = require('../options.js');
const { ConfigError, TransportError } = require('../errors.js');

// uWebSockets.js engine adapter. The module itself is NEVER a dependency of
// @alexify/wrpc (zero-dependency rule) — the caller injects it:
//
//   const { createUwsEngine } = require('@alexify/wrpc/uws');
//   const engine = createUwsEngine({ uws: require('uWebSockets.js') });
//   const server = new Server({ router, engine, port: 8000 });
//
// This is a *standalone* engine: uws owns the whole network stack, node:http
// included, so the Server shell creates no http server and routes its HTTP
// calls through the `onHttpCall` attach option instead.

// uws send() status codes.
const BACKPRESSURE = 0;
const SUCCESS = 1;
const DROPPED = 2;

const DEFAULT_IDLE_TIMEOUT = 120; // seconds; uws' own liveness mechanism
const DEFAULT_MAX_PAYLOAD = 16 * 1024 * 1024;

// getRemoteAddressAsText hands back the formatted address as an ArrayBuffer;
// it is empty for a socket that is already gone.
const decodeAddress = (value) => Buffer.from(value).toString();

const copyBytes = (arrayBuffer) => Buffer.from(new Uint8Array(arrayBuffer));

const isTemplatedApp = (app) =>
  typeof app === 'object' &&
  app !== null &&
  typeof app.ws === 'function' &&
  typeof app.any === 'function' &&
  typeof app.listen === 'function';

// A node IncomingMessage look-alike: enough for verifyClient gates, the
// Server shell's path/origin checks, and RpcServer.attachSocket's meta.
const createUpgradeRequest = (path, query, headers, remoteAddress) => ({
  method: 'GET',
  url: query ? `${path}?${query}` : path,
  headers,
  socket: { remoteAddress },
});

const createUwsEngine = (engineOptions = {}) => {
  checkKeys(engineOptions, UWS_ENGINE_KEYS, 'createUwsEngine: options');
  const {
    uws = null,
    app: providedApp = null,
    ssl = null,
    idleTimeout = DEFAULT_IDLE_TIMEOUT,
    maxPayloadLength = DEFAULT_MAX_PAYLOAD,
    // Finite by default, matching the built-in engine: with 0 uws buffers an
    // unresponsive peer without limit. One biggest-allowed message in
    // flight; past it the adapter terminates loudly (see the DROPPED path).
    maxBackpressure = maxPayloadLength,
    closeOnBackpressureLimit = false,
    maxLifetime = 0,
    compression = null,
    sendPingsAutomatically = true,
    maxBodySize = MAX_BODY_SIZE,
    // Silent by default and not `globalThis.console`: an engine is usually
    // built by the `Server` shell, which hands its own writer to attach()
    // (below), and a standalone one printing uninvited would be a surprise.
    // Left undefined here so attach() can tell "not configured" from
    // `logger: false`.
    logger,
  } = engineOptions;
  let log = createLoggerWriter(logger ?? false).child({ component: 'uws' });

  if (!providedApp && (typeof uws !== 'object' || uws === null || typeof uws.App !== 'function')) {
    throw new ConfigError(
      'createUwsEngine: pass the uWebSockets.js module as options.uws ' +
        '(it is injected, never a dependency of @alexify/wrpc), or an existing app as options.app',
    );
  }
  if (providedApp && !isTemplatedApp(providedApp)) {
    throw new ConfigError('createUwsEngine: options.app does not look like a uWebSockets.js TemplatedApp');
  }

  // Only an app we created is ours to tear down; one handed in by fastify-uws
  // belongs to fastify.
  const ownsApp = !providedApp;
  const app = providedApp ?? (ssl ? uws.SSLApp(ssl) : uws.App());
  const source = new EventEmitter();
  const sockets = new Set();
  let listenSocket = null;
  let stoppedListening = false;
  let closed = false;
  let attached = false;
  let saidAsyncGate = false;

  // What the node engine says once for the same gate (`ws.gate.async`).
  const sayAsyncGate = () => {
    if (saidAsyncGate) return;
    saidAsyncGate = true;
    log.warn({ event: 'ws.gate.async' }, 'verifyClient returned a promise: it must answer true synchronously');
  };

  const behavior = (attachOptions) => {
    const { verifyClient, protocols, handleProtocols, selectProtocol, admit = null } = attachOptions;
    return {
      idleTimeout,
      maxPayloadLength,
      maxBackpressure,
      closeOnBackpressureLimit,
      maxLifetime,
      sendPingsAutomatically,
      ...(compression === null ? {} : { compression }),

      upgrade(res, req, context) {
        // `req` is only valid synchronously, before the first await or the
        // upgrade call — read everything off it up front.
        const path = req.getUrl();
        const query = req.getQuery() ?? '';
        const headers = {};
        // uWS.HttpRequest#forEach, the one walk over its headers — not an array.
        // oxlint-disable-next-line unicorn/no-array-for-each, no-restricted-properties
        req.forEach((key, value) => {
          headers[key] = value;
        });
        const key = req.getHeader('sec-websocket-key');
        const offeredProtocols = req.getHeader('sec-websocket-protocol');
        const extensions = req.getHeader('sec-websocket-extensions');
        // The ws handle reports an empty address after upgrade; the response
        // still knows it here, so capture it while we can.
        const remoteAddress = decodeAddress(res.getRemoteAddressAsText());

        let aborted = false;
        res.onAborted(() => {
          aborted = true;
        });

        const request = createUpgradeRequest(path, query, headers, remoteAddress);
        const reject = (status) => {
          // What the node engine says for the same refusal (`ws.refused`).
          const entry = { event: 'ws.refused', status, path: path.length > 128 ? path.slice(0, 128) : path };
          if (status === 403) log.warn(entry);
          else log.debug(entry);
          if (aborted) return;
          res.cork(() => {
            res.writeStatus(statusLine(status));
            res.end();
          });
        };
        // The host's own answer to a handshake it refused, whole.
        const answer = ({ status, headers: answered = {}, body }) => {
          res.cork(() => {
            res.writeStatus(statusLine(status));
            eachHeader(answered, (name, value) => {
              const lower = name.toLowerCase();
              if (lower !== 'content-length' && lower !== 'connection') res.writeHeader(name, value);
            });
            res.end(body ?? '');
          });
        };
        if (closed) return void reject(503);
        if (verifyClient) {
          const verdict = gateVerdict(verifyClient, { req: request, socket: null, head: null });
          if (verdict === 'async') sayAsyncGate();
          if (verdict !== 'admit') return void reject(typeof verdict === 'number' ? verdict : 403);
        }
        const protocol = negotiateProtocol(offeredProtocols, { protocols, handleProtocols, selectProtocol }, request);
        if (protocol === false) return void reject(400);
        if (aborted) return;
        const upgrade = () => res.upgrade({ request, protocol, remoteAddress }, key, protocol, extensions, context);
        if (admit === null) return void upgrade();
        // The host has a say of its own, and takes its time: everything of
        // the request was read above, and uws keeps the response meanwhile.
        admit(request).then(
          (refused) => {
            if (aborted) return;
            if (closed) return void reject(503);
            if (refused === null) return void res.cork(upgrade);
            answer(refused);
          },
          (error) => {
            log.error({ err: error, event: 'ws.upgrade' });
            reject(503);
          },
        );
      },

      open(ws) {
        const data = ws.getUserData();
        const socket = new UwsSocket(ws, { ...data, log });
        data.socket = socket;
        sockets.add(socket);
        source.emit('connection', socket, data.request);
      },

      message(ws, message, isBinary) {
        // The ArrayBuffer is neutered when this callback returns, and the
        // RPC core hands payloads to async stream consumers — copy.
        ws.getUserData().socket?.emit('message', copyBytes(message), isBinary);
      },

      drain(ws) {
        ws.getUserData().socket?.emit('drain');
      },

      ping(ws, message) {
        ws.getUserData().socket?.emit('ping', copyBytes(message));
      },

      pong(ws, message) {
        ws.getUserData().socket?.emit('pong', copyBytes(message));
      },

      close(ws, code, message) {
        const { socket } = ws.getUserData();
        if (!socket) return;
        sockets.delete(socket);
        socket.markClosed(code, copyBytes(message).toString());
      },
    };
  };

  const httpHandler = (onHttpCall) => (res, req) => {
    const method = req.getCaseSensitiveMethod().toUpperCase();
    const path = req.getUrl();
    const query = req.getQuery() ?? '';
    const headers = {};
    // uWS.HttpRequest#forEach, the one walk over its headers — not an array.
    // oxlint-disable-next-line unicorn/no-array-for-each, no-restricted-properties
    req.forEach((key, value) => {
      headers[key] = value;
    });
    const remoteAddress = decodeAddress(res.getRemoteAddressAsText());
    // `req` is dead from here on.

    let aborted = false;
    let responded = false;
    const abortListeners = [];
    res.onAborted(() => {
      aborted = true;
      for (let i = 0; i < abortListeners.length; i++) {
        const listener = abortListeners[i];
        listener();
      }
    });

    const respond = ({ status, headers: responseHeaders = {}, body }) => {
      if (aborted || responded) return;
      responded = true;
      res.cork(() => {
        res.writeStatus(statusLine(status));
        eachHeader(responseHeaders, (name, value) => {
          // uws derives Content-Length from end(); writing our own would
          // emit it twice.
          if (name.toLowerCase() === 'content-length') return;
          res.writeHeader(name, value);
        });
        res.end(body ?? '');
      });
    };

    const call = {
      method,
      url: query ? `${path}?${query}` : path,
      headers,
      body: null,
      remoteAddress,
      respond,
      onAbort: (listener) => void abortListeners.push(listener),
    };

    const chunks = [];
    let size = 0;
    let overflowed = false;
    res.onData((chunk, isLast) => {
      if (aborted || overflowed) return;
      if (chunk.byteLength > 0) {
        size += chunk.byteLength;
        if (size > maxBodySize) {
          overflowed = true;
          const packet = { type: 'callback', id: '', error: { message: 'Body size limit exceeded', code: 400 } };
          return void respond({
            status: 400,
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(packet),
          });
        }
        chunks.push(copyBytes(chunk));
      }
      if (!isLast) return;
      if (chunks.length === 1) call.body = chunks[0];
      else if (chunks.length > 1) call.body = Buffer.concat(chunks, size);
      void onHttpCall(call);
    });
  };

  return {
    name: 'uws',
    standalone: true,
    capabilities: {
      backpressure: true,
      // uws owns liveness through idleTimeout + sendPingsAutomatically, so
      // the RPC layer must not run a ping loop of its own.
      ping: false,
      // uws.DISABLED is 0, so a falsy compressor means no deflate.
      deflate: Boolean(compression),
      cork: true,
      // No receive-side flow control: uws exposes no socket-level pause, so
      // a fast uploader is not throttled by a slow stream consumer.
      pause: false,
      // No prepared-frame path: uws frames (and compresses) inside send().
      // Its topic publish() is the equivalent seam — a different design.
      prepared: false,
      // attach({ admit }): an upgrade waits for its host's word.
      admit: true,
    },
    app,

    // attachOptions: { path, verifyClient, protocols, handleProtocols,
    //   onHttpCall, admit } — no `server`, this engine owns the network
    //   stack. `admit(request)`: null for a handshake its host lets through,
    //   or the `{ status, headers, body }` it is refused with.
    attach(attachOptions = {}) {
      if (attached) throw new ConfigError('createUwsEngine: this engine is already attached');
      attached = true;
      const { path = '/*', onHttpCall } = attachOptions;
      // The writer the Server shell (or an adapter) hands down, as the
      // node engine takes it: an engine built without a logger reports
      // through it — a dropped frame used to go nowhere, whatever the
      // shell was told. `logger: false` on the engine stays silent.
      if (logger === undefined && attachOptions.logger !== undefined) {
        log = createLoggerWriter(attachOptions.logger).child({ component: 'uws' });
      }
      app.ws(path, behavior(attachOptions));
      // Without onHttpCall the host framework (fastify) owns HTTP routing
      // and we only take over the upgrade path.
      if (onHttpCall) app.any('/*', httpHandler(onHttpCall));
      return source;
    },

    listen({ host = '0.0.0.0', port = 0 } = {}) {
      return new Promise((resolve, reject) => {
        app.listen(host, port, (token) => {
          if (!token) {
            // uws reports only success/failure, never a reason. In practice
            // a refused bind is a busy port, and tagging it EADDRINUSE keeps
            // the Server shell's bind-retry working.
            const error = new Error(`Failed to bind ${host}:${port}`);
            error.code = 'EADDRINUSE';
            return void reject(error);
          }
          listenSocket = token;
          const bound = typeof uws?.us_socket_local_port === 'function' ? uws.us_socket_local_port(token) : port;
          resolve({ address: host, family: host.includes(':') ? 'IPv6' : 'IPv4', port: bound });
        });
      });
    },

    // The listener-only phase of a graceful shutdown: new connections are
    // refused while the sockets already accepted keep working — the same
    // intake-first ordering the node boot gets from httpServer.close().
    // Optional in the engine port; feature-detected by the Server shell.
    stopListening() {
      if (closed || !listenSocket) return;
      if (typeof uws?.us_listen_socket_close === 'function') {
        uws.us_listen_socket_close(listenSocket);
        stoppedListening = true;
      }
      listenSocket = null;
    },

    close({ code = 1001, reason = 'Server is closing' } = {}) {
      if (closed) return;
      closed = true;
      for (const socket of sockets) socket.close(code, reason);
      sockets.clear();
      // app.close() closes the app's listen sockets itself, so closing the
      // token first would be a double free — a native SIGSEGV, not an error.
      // Only an app we do NOT own (fastify-uws) leaves the token to us, and
      // in that case we never opened one anyway. After stopListening() the
      // token is already closed, so app.close() must NOT run again.
      if (ownsApp && !stoppedListening) {
        app.close();
      } else if (listenSocket && typeof uws?.us_listen_socket_close === 'function') {
        uws.us_listen_socket_close(listenSocket);
      }
      listenSocket = null;
      source.emit('close');
    },
  };
};

/**
 * WrpcSocket over a uws WebSocket.
 *
 * The uws handle is invalid the moment its close handler runs — every method
 * on it throws "Invalid access of closed uWS.WebSocket" afterwards — so every
 * call here is gated on #closed rather than trusting the caller's timing.
 */
class UwsSocket extends EventEmitter {
  #ws;
  #closed = false;

  constructor(ws, { remoteAddress = '', protocol = '', log = null } = {}) {
    super();
    this.#ws = ws;
    this.remoteAddress = remoteAddress;
    this.protocol = protocol;
    // A writer, already normalized by the engine — this socket reports the
    // one failure nothing above it can see (uws dropping a frame).
    this.log = log;
  }

  get closed() {
    return this.#closed;
  }

  get bufferedAmount() {
    if (this.#closed) return 0;
    try {
      return this.#ws.getBufferedAmount();
    } catch {
      return 0;
    }
  }

  // The third uws argument asks for permessage-deflate on this message;
  // it defaults to false in uws, so without it a compressor configured on
  // the engine never compressed a single outbound frame. `compress: false`
  // is the per-message opt-out the built-in engine honours too.
  send(data, options = null) {
    if (this.#closed) return false;
    const isBinary = typeof data !== 'string';
    const compress = options === null || options.compress !== false;
    let status = -1;
    try {
      status = this.#ws.send(data, isBinary, compress);
    } catch {
      // Raced a close between the guard and the call.
      return false;
    }
    if (status === DROPPED) {
      // uws silently discarded the message (maxBackpressure hit with
      // closeOnBackpressureLimit off). A hole in the frame stream corrupts
      // the RPC protocol, so fail loudly instead of continuing.
      const error = new TransportError('uws dropped an outgoing message: backpressure limit exceeded', {
        code: 'ALX_ERR_BACKPRESSURE',
      });
      // Logged as well as emitted: 'error' on a socket frequently has no
      // listener, and this is a connection dying from a limit the operator
      // configured — exactly the thing they need to see to raise it.
      this.log?.error({ err: error, event: 'uws.dropped', bytes: this.bufferedAmount });
      // A node EventEmitter throws an 'error' nobody listens for, and the
      // terminate() below would never run.
      if (this.listenerCount('error') > 0) this.emit('error', error);
      this.terminate();
      return false;
    }
    return status === SUCCESS;
  }

  close(code = 1000, reason = '') {
    if (this.#closed) return;
    try {
      this.#ws.end(code, reason);
    } catch {
      // already gone
    }
  }

  terminate() {
    if (this.#closed) return;
    try {
      this.#ws.close();
    } catch {
      // already gone
    }
  }

  // Called from the uws close handler; after this the handle is poison.
  markClosed(code, reason) {
    if (this.#closed) return;
    this.#closed = true;
    this.emit('close', code, reason);
  }
}

module.exports = { BACKPRESSURE, SUCCESS, DROPPED, createUwsEngine, UwsSocket };
