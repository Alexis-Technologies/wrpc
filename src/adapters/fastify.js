'use strict';

const { performance } = require('node:perf_hooks');

const { RpcServer, rpcOptions, copyTraceHeaders } = require('../rpc/core.js');
const { effectiveSchema, runValidator } = require('../rpc/router.js');
const { admitCall } = require('../rpc/dispatcher.js');
const { answerHead } = require('../rpc/server-transport.js');
const { publicErrorMessage, publicErrorDetails } = require('../transport.js');
const { createNodeEngine, isEngine } = require('../engine/index.js');
const { createUwsEngine } = require('./uws.js');
const {
  normalizeBody,
  eachHeader,
  nodeStream,
  createUpgradeGate,
  shutdown,
  revisionProtocols,
} = require('./common.js');
const { cacheHeadersFor, RESERVED_HEADERS, checkHeader } = require('../rpc/rest.js');
const { setupMirror } = require('./mirror.js');
const { ConfigError, ArgumentError, WrpcError } = require('../errors.js');

// A sealed request and an attachments frame: bytes under their own type
// (the parsers registered in wrpcFastify).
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
// HTTP calls go through fastify's own routes, so the app's hooks, auth and
// error handling run BEFORE wrpc sees the call ("upgrade-through-router").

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
  if (app) return createUwsEngine({ ...options.ws, app });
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

// Delegated REST routes
//
// A procedure with an `http` mapping becomes a REAL fastify route: fastify
// owns routing, schema validation, serialization and swagger; wrpc supplies
// the per-request Context (session, rooms, client lifecycle) and runs the
// bare handler under the procedure's own queue/timeout semantics
// (Procedure.invokeBare). The internal API over HTTP is therefore the SAME
// endpoint external consumers hit — one route, two audiences.
//
// wrpc's lifecycle hooks map onto fastify's phases by name (the naming was
// fastify's to begin with). Payload shapes differ where fastify's do:
//   onRequest        -> fastify onRequest,        payload = the request
//   preValidation    -> fastify preValidation,    payload = { params, query, body } (raw)
//   preHandler       -> fastify preHandler,       payload = the same args, validated
//   preParsing       -> fastify preParsing,       payload = the request body stream (return replaces)
//   preSerialization -> fastify preSerialization, payload = the result (return replaces)
//   onSend           -> fastify onSend,           packet = { type, id }, payload = the serialized body
//   onError          -> fastify onError,          payload = the error (observational)
//   onResponse       -> fastify onResponse,       payload = null
// onTimeout has no fastify phase; a 408 still reaches onError.

const argsOf = (request) => ({ params: request.params, query: request.query, body: request.body });

// Whose compilers a native route runs (`routeCompilers`): 'wrpc' — the ones
// its procedure's levels resolve to (src/rpc/settings.js), and without a
// serializer JSON.stringify, as on every other path — or 'fastify', the
// instance's own ajv and fast-json-stringify. A string for both, an object
// for each. A check a level switched off keeps its schema — swagger reads
// it — and passes everything, whoever compiles.
const COMPILER_MODES = new Set(['wrpc', 'fastify']);
const modeOf = (value, name) => {
  if (value === undefined) return 'wrpc';
  if (COMPILER_MODES.has(value)) return value;
  throw new ConfigError(`wrpcFastify: ${name} must be 'wrpc' or 'fastify'`);
};
const routeCompilerModes = (value) => {
  if (value === undefined || typeof value === 'string') {
    const mode = modeOf(value, 'routeCompilers');
    return { validator: mode, serializer: mode };
  }
  if (typeof value !== 'object' || value === null) {
    throw new ConfigError("wrpcFastify: routeCompilers must be 'wrpc', 'fastify' or { validator, serializer }");
  }
  return {
    validator: modeOf(value.validator, 'routeCompilers.validator'),
    serializer: modeOf(value.serializer, 'routeCompilers.serializer'),
  };
};
const ACCEPT_ALL = () => () => true;
const PLAIN = () => (value) => JSON.stringify(value);
const routeCompilers = (settings, modes) => {
  const compilers = {};
  if (!settings.input) compilers.validatorCompiler = ACCEPT_ALL;
  else if (modes.validator === 'wrpc' && settings.validatorCompiler !== null) {
    compilers.validatorCompiler = settings.validatorCompiler;
  }
  if (!settings.serializer) compilers.serializerCompiler = PLAIN;
  else if (modes.serializer === 'wrpc') compilers.serializerCompiler = settings.serializerCompiler ?? PLAIN;
  return compilers;
};

// The output check a level turned on (`validation: { output: true }`),
// where fastify has none of its own: after the route's preSerialization
// hooks, before fastify serializes — a 500 like the core's.
const outputCheck = (output) => {
  if (output === null) return [];
  return [
    async (request, reply, payload) => {
      // An error body an error handler sends goes through this phase too:
      // it is no result of the procedure's.
      if (reply.statusCode >= 400) return payload;
      try {
        const checked = runValidator(output, payload);
        return checked && typeof checked.then === 'function' ? await checked : checked;
      } catch (error) {
        throw new WrpcError(`Invalid procedure result: ${error.message}`, {
          code: 500,
          details: error.details,
          expose: true,
          statusCode: 500,
          cause: error,
        });
      }
    },
  ];
};

// What an onSend hook reads of the answer on a native route: the packet a
// core host would have written, without the result — fastify has already
// serialized it into the payload the hook is handed.
const answerOf = (request) => answerHead(String(request.id));

// fastify's own error handler reads statusCode; wrpc's reads code. Both
// are set so `restErrors: 'app'` keeps the status too.
const forbidden = () => new WrpcError('Forbidden', { code: 403, expose: true, statusCode: 403 });

// A refusal of the per-call gate, with the status fastify reads. An error of
// its own around what an application's function threw: that one is the
// application's object — shared, frozen — and is not written to.
const withStatus = (error) => {
  if (error.statusCode !== undefined) return error;
  const { message, code, details, expose } = error;
  return new WrpcError(message, { code, details, expose, statusCode: code, cause: error });
};

// The wrpc wire error shape, as a fastify route errorHandler: the code is
// the status, the body is { message, code, details? } under the same
// redaction rule every other transport applies. Fastify's own schema
// validation failures land here too — their issue list becomes `details`.
const wireErrorHandler = (error, request, reply) => {
  let code = 500;
  if (typeof error.code === 'number') code = error.code;
  else if (typeof error.statusCode === 'number') code = error.statusCode;
  if (!Number.isInteger(code) || code < 200 || code > 599) code = 500;
  const body = { message: publicErrorMessage(code, error), code };
  if (Array.isArray(error.validation)) {
    const issues = [];
    for (let i = 0; i < error.validation.length; i++) {
      const issue = error.validation[i];
      issues.push({ message: issue.message, path: issue.instancePath });
    }
    body.details = { issues };
  } else {
    const details = publicErrorDetails(code, error);
    if (details !== undefined) body.details = details;
  }
  reply.code(code).send(body);
};

const registerRestRoutes = (fastify, rpc, options) => {
  const routes = rpc.router.restRoutes();
  if (routes.length === 0) return;
  const modes = routeCompilerModes(options.routeCompilers);
  const contexts = new WeakMap();
  // One request runs exactly one route, so the first caller's target wins —
  // and every caller for a given request passes that route's own target.
  const contextOf = (request, target) => {
    let pending = contexts.get(request);
    if (!pending) {
      pending = rpc.delegatedContext(
        {
          method: request.method,
          headers: request.headers,
          remoteAddress: request.ip,
          url: request.url,
        },
        target,
      );
      contexts.set(request, pending);
    }
    return pending;
  };
  const base = rpc.basePath;
  for (let i = 0; i < routes.length; i++) {
    const route = routes[i];
    const { proc, http } = route;
    const hooks = rpc.router.hooksFor(proc);
    // The same call identity a packet-mode Context carries, so cross-cutting
    // hooks read context.method/context.procedure on the delegated path too.
    const rpcTarget = { method: `${route.unitKey}/${route.methodName}`, procedure: proc };
    // Arity matters to fastify: an async hook with a third parameter is
    // read as callback-style and refused — so the payload-less phases get
    // two-parameter wrappers, and only the payload phases take three.
    // A request the core refused a context to (426 under
    // encryption.required, thrown from `init`) still runs fastify's
    // onSend/onError/onResponse phases for the refusal itself: those see
    // no context and leave the payload as it is, rather than throwing the
    // same refusal a second time into the error reply.
    const settled = (request, target) => contextOf(request, target).catch(() => null);
    const wrap = (list, payloadOf) => {
      const wrapped = [];
      for (let j = 0; j < list.length; j++) {
        const hook = list[j];
        wrapped.push(async (request, reply) => {
          const resolved = await settled(request, rpcTarget);
          if (resolved === null) return;
          await hook(resolved.context, payloadOf(request));
        });
      }
      return wrapped;
    };
    const wrapPayload = (list) => {
      const wrapped = [];
      for (let j = 0; j < list.length; j++) {
        const hook = list[j];
        wrapped.push(async (request, reply, payload) => {
          const resolved = await settled(request, rpcTarget);
          if (resolved === null) return;
          await hook(resolved.context, payload);
        });
      }
      return wrapped;
    };
    // onSend: the core's (context, packet, payload), the payload fastify
    // serialized, a returned value replacing it.
    const wrapSend = (list) => {
      const wrapped = [];
      for (let j = 0; j < list.length; j++) {
        const hook = list[j];
        wrapped.push(async (request, reply, payload) => {
          const resolved = await settled(request, rpcTarget);
          if (resolved === null) return payload;
          const replaced = await hook(resolved.context, answerOf(request), payload);
          return replaced === undefined ? payload : replaced;
        });
      }
      return wrapped;
    };
    // Replacement semantics for the payload-shaping phases: a wrpc hook
    // returning undefined keeps the payload, anything else replaces it —
    // translated to fastify's "the returned value IS the payload".
    const wrapShaping = (list) => {
      const wrapped = [];
      for (let j = 0; j < list.length; j++) {
        const hook = list[j];
        wrapped.push(async (request, reply, payload) => {
          const resolved = await settled(request, rpcTarget);
          if (resolved === null) return payload;
          const replaced = await hook(resolved.context, payload);
          return replaced === undefined ? payload : replaced;
        });
      }
      return wrapped;
    };
    const init = async (request, reply) => {
      const { client, release } = await contextOf(request, rpcTarget);
      // The same `context.http` seam the core hosts give a REST handler,
      // onto fastify's own reply.
      client.http = {
        method: request.method,
        url: request.url,
        headers: request.headers,
        setHeader: (name, value) => {
          if (RESERVED_HEADERS.has(String(name).toLowerCase())) {
            throw new ArgumentError(`setHeader: '${name}' is owned by the transport`);
          }
          // The same rule the core's seam applies: fastify over uws writes
          // what it is given.
          const text = String(value);
          checkHeader(name, text, 'setHeader', ArgumentError);
          reply.header(name, text);
        },
        status: (code) => void reply.code(code),
      };
      if (http.headers) eachHeader(http.headers, (name, value) => reply.header(name, value));
      // The response's close is the eviction signal, whether the reply was
      // sent, hijacked or the peer vanished.
      reply.raw?.on?.('close', release);
    };
    // wrpc order: onRequest -> session restore -> ACCESS -> preValidation.
    // The session is restored inside delegatedContext (init), so the gate
    // closes the onRequest phase. With a per-call auth gate on the core, the
    // route is admitted by the very gate the packet path runs.
    const gate = rpc.authGate;
    const accessGuard = async (request, reply) => {
      const { client, context } = await contextOf(request, rpcTarget);
      if (proc.access === 'public') return;
      if (gate === null) {
        if (!client.session) throw forbidden();
        return;
      }
      let refused = admitCall(client, rpc.router, proc, context);
      if (refused !== null && typeof refused.then === 'function') refused = await refused;
      if (refused === null) return;
      if (refused.code === 401 && gate.challenge !== null) reply.header('WWW-Authenticate', gate.challenge);
      throw withStatus(refused);
    };
    const status = http.status ?? 200;
    // With `restErrors: 'app'` the app owns the error format, so the
    // wire-shaped default error responses must not be documented — they
    // would re-serialize the app's error bodies into wrpc's shape.
    const schema = options.restErrors === 'app' ? (proc.schema ?? undefined) : effectiveSchema(proc);
    const plan = rpc.router.compiledFor(proc);
    fastify.route({
      method: http.method,
      url: `${base}${http.path === '/' ? '' : http.path}` || '/',
      config: { wrpc: true },
      schema,
      ...routeCompilers(rpc.router.settingsFor(proc), modes),
      onRequest: [init, ...wrap(hooks.onRequest, (request) => request), accessGuard],
      preParsing: wrapShaping(hooks.preParsing),
      preValidation: wrap(hooks.preValidation, argsOf),
      preHandler: wrap(hooks.preHandler, argsOf),
      preSerialization: [...wrapShaping(hooks.preSerialization), ...outputCheck(plan?.output ?? null)],
      onSend: wrapSend(hooks.onSend),
      onError: wrapPayload(hooks.onError),
      onResponse: wrap(hooks.onResponse, () => null),
      ...(options.restErrors === 'app' ? {} : { errorHandler: wireErrorHandler }),
      handler: async (request, reply) => {
        const { client, context, transport } = await contextOf(request, rpcTarget);
        const otel = rpc.otel;
        // The dispatcher's bracket, reproduced: a delegated route bypasses
        // the packet path entirely, so without this the server emitted no
        // span and no call metric for its whole REST surface — an
        // instrumented-looking server with a hole where fastify routes are.
        // Trace context arrives as real headers; mapped onto the synthetic
        // packet's tp/ts, the writer's ordinary extract picks it up.
        const packet = { type: 'call' };
        copyTraceHeaders(request.headers, packet);
        const started = otel.enabled ? performance.now() : 0;
        return otel.withSpan({ client, packet, target: rpcTarget.method }, async (handle) => {
          let result = undefined;
          try {
            result = await proc.invokeBare(context, argsOf(request));
          } catch (error) {
            // Mirror the numeric wrpc code onto fastify's statusCode so an
            // app-owned error handler (restErrors: 'app') keeps the status.
            if (error && typeof error.code === 'number' && error.statusCode === undefined) {
              error.statusCode = error.code;
            }
            const code = typeof error?.code === 'number' ? error.code : 500;
            otel.recordError(handle, error, code);
            otel.endSpan(handle, { 'wrpc.status': 'error', 'rpc.wrpc.status_code': code });
            otel.recordCall(rpcTarget.method, 'error', code, otel.enabled ? performance.now() - started : undefined);
            throw error;
          }
          otel.endSpan(handle, { 'wrpc.status': 'ok' });
          otel.recordCall(rpcTarget.method, 'ok', undefined, otel.enabled ? performance.now() - started : undefined);
          // A login that called startSession queued its cookie on the
          // transport nothing will flush — copy it onto the real reply.
          if (transport.pendingCookies.length > 0) reply.header('set-cookie', transport.pendingCookies);
          // The route's cache policy, decided with the session known. ETag
          // and 304 are fastify's business (@fastify/etag) on this path.
          const policy = http.cache
            ? cacheHeadersFor(http.cache, {
                access: proc.access,
                session: Boolean(client.session),
                cookies: transport.pendingCookies.length > 0,
              })
            : null;
          if (policy !== null) reply.header('cache-control', policy.control);
          if (reply.statusCode === 200) reply.code(status);
          // 204 promises "no content": the result is discarded by contract.
          if (status === 204) return reply.send();
          return result === undefined ? null : result;
        });
      },
    });
  }
};

const wrpcFastify = async (fastify, options = {}) => {
  const { cors = null, ws = {}, maxBodySize } = options;
  // Checked up front, routes or not: a typo is a ConfigError at register.
  routeCompilerModes(options.routeCompilers);
  // fastify's logger IS a pino, so it goes straight in: the core detects the
  // structured shape and calls child()/info(entry, message) natively.
  const logger = options.logger ?? fastify.log;
  const rpc = options.rpc ?? new RpcServer(rpcOptions({ ...options, cors, logger }));
  // Delegated REST routes exist FOR fastify's own serialization, schema and
  // swagger; a codec.rest body (possibly a raw Buffer) would silently bypass
  // fjs and preSerialization. Refusing loudly beats a route that documents
  // JSON and ships msgpack — the core hosts serve binary REST natively.
  // Checked on the resolved rpc so the options.rpc path is covered too.
  if (rpc.codec?.rest && rpc.router.hasRestRoutes) {
    throw new ConfigError(
      'wrpcFastify: codec.rest and delegated REST routes (procedures with http mappings) are mutually exclusive — ' +
        'serve binary REST from a core host, or drop the http mappings under this plugin',
    );
  }
  const base = rpc.basePath;
  const engine = resolveEngine(fastify, options);

  // HTTP: fastify routes feeding the engine-agnostic core

  const handle = async (request, reply) => {
    // Fastify already parsed the body; the core re-parses the JSON packet,
    // so hand it back the text rather than an object.
    const body = normalizeBody(request.body);
    let settled = false;
    await new Promise((resolve) => {
      const call = {
        method: request.method,
        url: request.url,
        headers: request.headers,
        body,
        remoteAddress: request.ip,
        respond({ status, headers, body: payload }) {
          if (settled) return;
          settled = true;
          reply.code(status);
          eachHeader(headers ?? {}, (name, value) => {
            // fastify derives Content-Length from the payload (and a
            // compression plugin would invalidate a fixed one).
            if (name.toLowerCase() === 'content-length') return;
            reply.header(name, value);
          });
          reply.send(payload ?? '');
          resolve();
        },
        // reply.raw, NOT request.raw: fastify closes the request stream as
        // soon as the body is consumed, which is before the handler runs —
        // wiring eviction to it destroyed every HTTP client at call start
        // (rpc.clients was empty mid-call and handlers saw a false abort).
        // The response closes when it is written or the peer disconnects,
        // which is the signal the node shell uses too.
        // Streaming bypasses fastify's reply machinery and writes straight
        // to the raw response: an SSE body has no end for `reply.send` to
        // wait for. `hijack()` tells fastify not to answer it as well.
        stream(streamOptions) {
          if (typeof reply.hijack === 'function') reply.hijack();
          settled = true;
          resolve();
          return nodeStream(reply.raw)(streamOptions);
        },
        onAbort(listener) {
          reply.raw?.on?.('close', listener);
        },
      };
      // A call that never answers (a stream packet over HTTP is rejected,
      // but a handler can still hang) must not park the route forever —
      // the core evicts the client through onAbort either way.
      reply.raw?.on?.('close', resolve);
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
  for (let i = 0; i < BYTE_TYPES.length; i++) {
    const type = BYTE_TYPES[i];
    if (typeof fastify.hasContentTypeParser === 'function' && !fastify.hasContentTypeParser(type)) {
      fastify.addContentTypeParser(type, { parseAs: 'buffer' }, (_request, body, done) => done(null, body));
    }
  }
  const routes =
    base === ''
      ? ['/', rpc.eventsPath, '/encryption-key', '/:unit/:method']
      : [base, rpc.eventsPath, `${base}/encryption-key`, `${base}/:unit/:method`];
  for (let i = 0; i < routes.length; i++) {
    fastify.route({
      method: ['GET', 'HEAD', 'POST', 'PUT', 'PATCH', 'DELETE', 'OPTIONS'],
      url: routes[i],
      // The marker the mirror feature skips: wrpc must not mirror itself.
      config: { wrpc: true },
      ...(maxBodySize === undefined ? {} : { bodyLimit: maxBodySize }),
      handler: handle,
    });
  }

  // Procedures with an `http` mapping become native fastify routes — the
  // full delegation described above. Registered AFTER the conventional
  // routes; find-my-way prefers the more specific static/parametric shape
  // per segment, so `${base}/projects/:orgId` wins over the generic
  // `${base}/:unit/:method` where both could match.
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
    ...(engine.standalone ? {} : { server: fastify.server }),
    ...ws,
    ...revisionProtocols(rpc, ws),
    verifyClient: createUpgradeGate({ rpc, cors, ws }),
  });
  source.on('connection', (socket, req) => {
    rpc.attachSocket(socket, {
      headers: req.headers,
      url: req.url ?? '',
      remoteAddress: req.socket?.remoteAddress ?? socket.remoteAddress,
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
