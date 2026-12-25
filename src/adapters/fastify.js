'use strict';

const { rpcOf } = require('../rpc/core.js');
const { createNodeEngine, isEngine } = require('../engine/index.js');
const { createUwsEngine } = require('./uws.js');
const {
  nodeStream,
  onResponseOver,
  createUpgradeGate,
  shutdown,
  revisionProtocols,
  engineOptionsOf,
} = require('./common.js');
const { KeptBodies } = require('./fastify-body.js');
const { Handshakes } = require('./fastify-handshake.js');
const { callOf, answerWith, viewRequest } = require('./fastify-request.js');
const { routeCompilerModes, registerRestRoutes } = require('./fastify-rest.js');
const { setupMirror } = require('./mirror.js');
const { ConfigError } = require('../errors.js');

// A sealed request and an attachments frame: bytes under their own type
// (the parsers registered in wrpcFastify).
const METHODS = Object.freeze(['GET', 'HEAD', 'POST', 'PUT', 'PATCH', 'DELETE', 'OPTIONS']);
const BYTE_TYPES = ['application/wrpc-sealed', 'application/octet-stream', 'application/x-protoarray'];

// Fastify plugin. One plugin, two backends, picked by looking at what
// fastify is actually running on:
//
//   fastify()                     -> a real node server (http, https, http2)
//                                    -> node engine, attached to its
//                                    'upgrade' event
//   fastify({ serverFactory })    -> a uws-backed fake server (fastify-uws)
//                                    -> uws engine over the same uws app
//
// HTTP calls and the handshakes of the connections alike go through
// fastify's own routes, so the app's hooks, auth and error handling run
// BEFORE wrpc sees either (fastify-handshake.js).

// fastify-uws keeps its uWebSockets.js app on a private symbol. Reaching for
// it by description is deliberate: the package exports no accessor, and the
// alternative is refusing to support the only uws-backed fastify there is.
const findUwsApp = (server) => {
  if (!server || typeof server !== 'object') return null;
  const symbols = Object.getOwnPropertySymbols(server);
  for (let i = 0; i < symbols.length; i++) {
    if (symbols[i].description !== 'uws.app') continue;
    const app = server[symbols[i]];
    return app && typeof app.ws === 'function' ? app : null;
  }
  return null;
};

const resolveEngine = (fastify, options) => {
  const { engine } = options;
  if (engine) {
    if (!isEngine(engine)) {
      throw new ConfigError('wrpcFastify: options.engine does not implement the Engine contract');
    }
    return engine;
  }
  const { server } = fastify;
  const app = findUwsApp(server);
  if (app) return createUwsEngine({ ...engineOptionsOf(options.ws), app });
  // A node server by what it does, not by its class: it announces upgrades
  // to listeners and it listens. `instanceof http.Server` was the test, and
  // an `https.Server` is not one (it extends tls.Server) — so
  // `fastify({ https })`, TLS terminated in the process, could not register
  // the plugin at all. An HTTP/2 server passes too: with `allowHTTP1` its
  // HTTP/1.1 clients upgrade as usual, and without it nobody can — HTTP/2
  // has no upgrade for the engine to answer — while the HTTP side works.
  if (server && typeof server.on === 'function' && typeof server.listen === 'function') {
    return createNodeEngine(options.ws);
  }
  throw new ConfigError(
    'wrpcFastify: could not detect a WebSocket backend for this fastify instance — ' +
      'pass one explicitly via options.engine',
  );
};

// The plugin's own, and what fastify itself reads of the options of any plugin
// (`register(plugin, { prefix })`), which it hands on with the rest.
const PLUGIN_KEYS = new Set([
  'rpc',
  'engine',
  'drain',
  'ws',
  'wt',
  'handshake',
  'maxBodySize',
  'rest',
  'mirror',
  'restErrors',
  'routeCompilers',
  'prefix',
  'logLevel',
  'logSerializers',
]);

// The core's options the plugin reads too: the origins of an upgrade, and what
// a mirrored route's query is written with.
const READS = new Set(['cors', 'querystring']);

const wrpcFastify = async (fastify, options = {}) => {
  const { cors, ws = {}, maxBodySize } = options;
  // Checked up front, routes or not: a typo is a ConfigError at register.
  routeCompilerModes(options.routeCompilers);
  // fastify's logger IS a pino, so it goes straight in: the core detects the
  // structured shape and calls child()/info(entry, message) natively.
  const isGiven = (options.rpc ?? null) !== null;
  const own = isGiven ? options : { ...options, logger: options.logger ?? fastify.log };
  const rpc = rpcOf(own, PLUGIN_KEYS, READS, 'wrpcFastify: options');
  const base = rpc.basePath;
  const engine = resolveEngine(fastify, options);
  rpc.viewRequest = viewRequest;

  // HTTP: fastify routes feeding the engine-agnostic core

  const kept = new KeptBodies();
  const handle = async (request, reply) => {
    // What fastify parsed, as the application's hooks left it — a packet is
    // not written again to be read again — and beside it the bytes, where a
    // hook of wRPC's is to see them; those alone where fastify read none.
    const arrived = kept.of(request);
    const isObject = typeof request.body === 'object' && request.body !== null;
    const isRead = arrived === undefined || (arrived.isRead && isObject);
    const body = isRead ? (request.body ?? null) : arrived.bytes;
    const raw = isRead && arrived !== undefined ? arrived.bytes : null;
    let settled = false;
    await new Promise((resolve) => {
      const call = callOf(request, reply, (answer) => {
        if (settled) return;
        settled = true;
        answerWith(reply, answer);
        resolve();
      });
      call.body = body;
      call.raw = raw;
      // Streaming bypasses fastify's reply machinery and writes straight
      // to the raw response: an SSE body has no end for `reply.send` to
      // wait for. `hijack()` tells fastify not to answer it as well.
      call.stream = (streamOptions) => {
        if (typeof reply.hijack === 'function') reply.hijack();
        settled = true;
        resolve();
        return nodeStream(reply.raw)(streamOptions);
      };
      // A call that never answers (a stream packet over HTTP is rejected,
      // but a handler can still hang) must not park the route forever —
      // the core evicts the client through onAbort either way.
      onResponseOver(reply.raw, resolve);
      void rpc.handleHttpCall(call);
    });
    return reply;
  };

  // Unlike the express and uws adapters, nothing here reads the request
  // stream — fastify parses the body and hands over `request.body`, so its
  // own `bodyLimit` (1 MiB by default) already guards these routes and
  // rejects an oversized call with 413 FST_ERR_CTP_BODY_TOO_LARGE before the
  // handler runs. `maxBodySize` only narrows that per route; left unset, the
  // app's limit stands, because a plugin silently RAISING the host's body
  // limit would be a security regression the app never asked for.
  // The key-discovery path of session encryption is a single static
  // segment the parametric route would never match (the core answers 404
  // for it when encryption is off). The SSE endpoint is a static segment, so find-my-way prefers it over
  // the parametric '/:unit/:method' it would otherwise fall into — where the
  // core never sees it as an events request.
  // A sealed request (@alexify/wrpc/encryption) is opaque bytes under its
  // own content type — which fastify would answer 415 before this handler
  // ran. Registered once, and only if the app has not claimed it.
  // The same holds for a call whose arguments hold bytes: it arrives as an
  // attachments frame under `application/octet-stream`, which fastify
  // parses no more than the sealed type — two 2.x ends were answered 415.
  // And for a body a `codec.rest` of the application's wrote, under the type
  // it names.
  const types = BYTE_TYPES.slice();
  const restType = rpc.codec?.rest?.contentType;
  if (typeof restType === 'string') types.push(restType.split(';')[0].trim());
  for (let i = 0; i < types.length; i++) {
    const type = types[i];
    if (typeof fastify.hasContentTypeParser === 'function' && !fastify.hasContentTypeParser(type)) {
      fastify.addContentTypeParser(type, { parseAs: 'buffer' }, (_request, body, done) => done(null, body));
    }
  }
  const routes =
    base === ''
      ? ['/', rpc.eventsPath, '/encryption-key', '/:unit/:method']
      : [base, rpc.eventsPath, `${base}/encryption-key`, `${base}/:unit/:method`];
  const handshakes = new Handshakes(fastify, rpc, options);
  for (let i = 0; i < routes.length; i++) {
    const url = routes[i];
    fastify.route({
      // A GET of the handshake's address is the handshake.
      method: METHODS.slice(url === handshakes.path ? 1 : 0),
      url,
      ...(rpc.router.parsesRaw ? { preParsing: (request, _reply, payload) => kept.keep(request, payload) } : {}),
      // The marker the mirror feature skips: wrpc must not mirror itself.
      config: { wrpc: true },
      ...(maxBodySize === undefined ? {} : { bodyLimit: maxBodySize }),
      handler: handle,
    });
  }

  // Procedures with an `http` mapping become native fastify routes
  // (fastify-rest.js). Registered AFTER the conventional routes; find-my-way
  // prefers the more specific static/parametric shape per segment, so
  // `${base}/projects/:orgId` wins over the generic `${base}/:unit/:method`
  // where both could match.
  registerRestRoutes(fastify, rpc, options);

  // Reverse engineering: the app's own routes become wrpc procedures
  // (collected from here on — register this plugin before the routes it
  // should mirror), dispatched through fastify.inject so the route's whole
  // pipeline keeps running.
  if (options.mirror) setupMirror(fastify, rpc, options);

  // WebSocket: engine attach

  const source = engine.attach({
    // The engine reports through the server's writer, as the Server shell
    // arranges; `ws.logger` overrides.
    logger: rpc.log,
    ...ws,
    path: handshakes.path,
    ...revisionProtocols(rpc, ws),
    verifyClient: createUpgradeGate({ rpc, cors, ws: { ...ws, path: handshakes.path } }),
    admit: (raw) => handshakes.admit(raw),
  });
  if (engine.standalone !== true) {
    if (typeof source.handleUpgrade !== 'function') {
      throw new ConfigError('wrpcFastify: options.engine has no handleUpgrade on its source: it cannot be routed to');
    }
    handshakes.listen(fastify.server, source);
  } else if (engine.capabilities?.admit !== true) {
    // An engine of the application's that upgrades on its own.
    rpc.log.warn({ event: 'fastify.handshake', engine: engine.name }, 'the engine runs no hooks on its handshakes');
  }
  source.on('connection', (socket, req) => {
    rpc.attachSocket(socket, {
      headers: req.headers,
      url: req.url ?? '',
      remoteAddress: req.socket?.remoteAddress ?? socket.remoteAddress,
      hostRequest: handshakes.requestOf(req),
    });
  });

  fastify.decorate('wrpc', rpc);
  // `drain` (ms, a plugin option): what calls in flight get to finish in
  // when fastify closes — the sequence of `Server#close` (shutdown in
  // common.js).
  fastify.addHook('preClose', () => shutdown(rpc, engine, options.drain ?? 0));
};

// Escape fastify's encapsulation the way fastify-plugin does, without taking
// fastify-plugin as a dependency: the decorator and the routes belong to the
// app that registered the plugin, not to a child scope.
wrpcFastify[Symbol.for('skip-override')] = true;
wrpcFastify[Symbol.for('fastify.display-name')] = '@alexify/wrpc';

module.exports = { findUwsApp, wrpcFastify };
