'use strict';

// Declared REST routes as fastify routes.
//
// A procedure with an `http` mapping becomes a REAL fastify route: fastify
// owns the listener, the routing, the reading of the body and what it says
// of the route (swagger), and the application's own hooks run around it —
// and what runs inside is the lifecycle every other call of the procedure
// passes (RpcServer#handleRoute): the session, access, wRPC's hooks, the
// checks, the queue, the deadline, telemetry. One function hooks both, and
// one procedure answers the same whether it was called as an endpoint or
// over a socket:
//
//   app.onRequest → app.preParsing → app.preValidation → app.preHandler →
//   [ the wRPC lifecycle ] → app.onSend → app.onResponse

const { effectiveSchema, viewOf } = require('../rpc/router.js');
const { publicErrorDetails } = require('../transport.js');
const { errorText, httpStatusOf } = require('../rpc/errors.js');
const { eachHeader } = require('./common.js');
const { isJsonBody, KeptBodies } = require('./fastify-body.js');
const { callOf, answerWith } = require('./fastify-request.js');
const { Bypass } = require('./fastify-bypass.js');
const { ConfigError, WrpcError } = require('../errors.js');

// Whose compilers a route runs (`routeCompilers`): 'wrpc' — the ones its
// procedure's levels resolve to (src/rpc/settings.js), and without a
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

// The route's schema is there for swagger: the lifecycle validates and
// serializes, once, where its phases say — after preValidation hooks that
// may still change the args, before preHandler ones.
const ACCEPT_ALL = () => () => true;
const PLAIN = () => (value) => JSON.stringify(value);

// Under 'fastify' the instance compiles the route's schema, its shared
// schemas resolved, and the lifecycle borrows what it compiled: from the
// first request, since a compiler is an instance's to set until it is ready.
const borrowedPlan = (router, { proc, unitKey, methodName }, modes, request, reply) => {
  const compilers = {};
  if (modes.validator === 'fastify') {
    compilers.validatorCompiler = ({ schema, httpPart }) =>
      request.getValidationFunction(httpPart) ?? request.compileValidationSchema(schema, httpPart);
  }
  if (modes.serializer === 'fastify') {
    compilers.serializerCompiler = ({ schema, httpStatus }) =>
      reply.getSerializationFunction(httpStatus) ?? reply.compileSerializationSchema(schema, httpStatus);
  }
  return router.planWith(proc, `${unitKey}/${methodName}`, compilers);
};

// fastify's own error handler reads statusCode; wrpc's reads code. Both are
// set so `restErrors: 'app'` keeps the status too — on the application's
// own error, which its handler must receive as it was thrown, and on one of
// its shape around an error that is frozen.
const withStatus = (error, code) => {
  // fastify takes the process down with a status HTTP does not have.
  const isSaid = error?.statusCode !== undefined && !(error.statusCode > 599);
  if (error === null || typeof error !== 'object' || isSaid) return error;
  const statusCode = httpStatusOf(code);
  if (Object.isExtensible(error)) {
    error.statusCode = statusCode;
    return error;
  }
  const { message, details, expose } = error;
  return new WrpcError(message, { code, details, expose, statusCode, cause: error });
};

// The wrpc wire error shape, as a fastify route errorHandler: what never
// reached the lifecycle — a hook of the application's that threw, a body
// past the limit — answered as a call's failure is.
const wireErrorHandler = (error, request, reply) => {
  let code = 500;
  if (typeof error.code === 'number') code = error.code;
  else if (typeof error.statusCode === 'number') code = error.statusCode;
  const details = issuesOf(error) ?? publicErrorDetails(code, error);
  const { message, expose } = error;
  const text = errorText(code, { message, expose, details });
  reply.code(httpStatusOf(code)).type('application/json; charset=utf-8').send(text);
};

// What fastify's own check of a schema found, as the lifecycle says it.
const issuesOf = ({ validation }) => {
  if (!Array.isArray(validation)) return undefined;
  const issues = [];
  for (let i = 0; i < validation.length; i++) {
    issues.push({ message: validation[i].message, path: validation[i].instancePath });
  }
  return { issues };
};

// A route fastify runs alone validates and serializes where fastify does,
// by the same compilers.
const nativeCompilers = (settings, modes) => {
  const compilers = {};
  if (!settings.input) compilers.validatorCompiler = ACCEPT_ALL;
  else if (modes.validator === 'wrpc' && settings.validatorCompiler !== null) {
    compilers.validatorCompiler = settings.validatorCompiler;
  }
  if (!settings.serializer) compilers.serializerCompiler = PLAIN;
  else if (modes.serializer === 'wrpc') compilers.serializerCompiler = settings.serializerCompiler ?? PLAIN;
  return compilers;
};

// The refusals of fastify's own JSON parser — an empty JSON body among
// them: a body the lifecycle answers 400 to, like any other that does not
// parse. The hooks of the application past the parser never ran, so nothing
// past the Parsing stage may run here, whatever a preParsing hook answers.
const UNPARSED = new Set(['FST_ERR_CTP_INVALID_JSON_BODY', 'FST_ERR_CTP_EMPTY_JSON_BODY']);

// One route: what fastify is told of it, and the call it makes of a request.
class RestRoute {
  #rpc;
  #route;
  #modes;
  #appErrors;
  #restCodec;
  #view;
  #kept;

  constructor(rpc, route, { modes, appErrors }) {
    this.#rpc = rpc;
    this.#route = route;
    this.#modes = modes;
    this.#appErrors = appErrors;
    this.#restCodec = rpc.codec?.rest ?? null;
    this.#kept = new KeptBodies(this.#restCodec?.contentType ?? null);
    const borrowed = modes.validator === 'fastify' || modes.serializer === 'fastify';
    this.#view = borrowed ? null : viewOf(rpc.router, route.proc);
  }

  options(base) {
    const { proc, http, unitKey, methodName } = this.#route;
    const { input } = this.#rpc.router.settingsFor(proc);
    const options = {
      method: http.method,
      url: `${base}${http.path === '/' ? '' : http.path}` || '/',
      config: { wrpc: { lifecycle: 'wrpc', unit: unitKey, method: methodName, procedure: proc } },
      // With `restErrors: 'app'` the app owns the error format, so the
      // wire-shaped default error responses must not be documented.
      schema: this.#appErrors ? (proc.schema ?? undefined) : effectiveSchema(proc),
      errorHandler: (error, request, reply) => this.#failed(error, request, reply),
      handler: (request, reply) => this.#handle(request, reply),
    };
    if (this.#modes.serializer === 'wrpc') options.serializerCompiler = PLAIN;
    if (this.#modes.validator === 'wrpc' || !input) options.validatorCompiler = ACCEPT_ALL;
    // The instance's own check runs where fastify has it as well; what it
    // finds is the lifecycle's to say, after its hooks.
    else options.attachValidation = true;
    // A hook that is to see the body as it arrived, or a codec that reads it.
    if (this.#restCodec !== null || this.#rpc.router.hooksFor(proc).preParsing.length > 0) {
      options.preParsing = (request, reply, payload) => this.#kept.keep(request, payload);
    }
    return options;
  }

  // What fastify made of the body: nothing, the JSON of a request, or what
  // a parser of the application's own did. One that was kept goes both ways:
  // its bytes are for a hook, and what the application's own hooks left in
  // `request.body` is the body.
  #bodyOf(request) {
    const kept = this.#kept.of(request);
    const { body } = request;
    if (kept !== undefined) return kept.isRead ? { raw: kept.bytes, value: body, format: 'json' } : { raw: kept.bytes };
    if (body === undefined || body === null) return { raw: null };
    return { value: body, format: isJsonBody(request.headers) ? 'json' : 'parsed' };
  }

  #viewFor(request, reply) {
    if (this.#view === null) {
      const { router } = this.#rpc;
      this.#view = viewOf(router, this.#route.proc, borrowedPlan(router, this.#route, this.#modes, request, reply));
    }
    return this.#view;
  }

  // Runs the call and settles with its reply — or, under `restErrors:
  // 'app'`, with its error.
  #run(request, reply, body) {
    return new Promise((resolve, reject) => {
      const respond = (answer) => {
        answerWith(reply, answer);
        resolve(reply);
      };
      const given = {
        params: request.params,
        query: request.query,
        body,
        source: request,
        router: this.#viewFor(request, reply),
      };
      if (this.#appErrors) {
        const { authGate } = this.#rpc;
        given.fail = (error, code, headers) => {
          eachHeader(headers, (name, value) => reply.header(name, value));
          if (code === 401 && authGate?.challenge) reply.header('WWW-Authenticate', authGate.challenge);
          reject(withStatus(error, code));
        };
      }
      const call = callOf(request, reply, respond);
      // Left by its peer: nobody is there to answer.
      call.onAbort(() => resolve(reply));
      this.#rpc.handleRoute(call, this.#route, given).catch(reject);
    });
  }

  #handle(request, reply) {
    return this.#run(request, reply, this.#bodyOf(request));
  }

  // Outside the lifecycle: a hook of the application's that threw, a refusal
  // of fastify's — and the body its parser could not read, which is a call's
  // failure like any other. Under `restErrors: 'app'`, the application's.
  async #failed(error, request, reply) {
    if (UNPARSED.has(error.code)) return this.#run(request, reply, { raw: null, refused: error });
    if (this.#appErrors) throw error;
    return wireErrorHandler(error, request, reply);
  }
}

/**
 * Registers every declared route of `rpc` on `fastify`: with the lifecycle
 * of wRPC, without it (`rest.lifecycle`, fastify-bypass.js), or both ways
 * behind a switch asked for every request.
 */
const registerRestRoutes = (fastify, rpc, options) => {
  const declared = rpc.router.restRoutes();
  const modes = routeCompilerModes(options.routeCompilers);
  const appErrors = options.restErrors === 'app';
  const bypass = new Bypass(fastify, rpc, options);
  const routes = [];
  for (let i = 0; i < declared.length; i++) {
    const { unitKey, methodName, proc, http } = declared[i];
    routes.push(Object.freeze({ unit: unitKey, method: methodName, procedure: proc, http }));
  }
  bypass.check(routes);
  const failed = (error, request, reply) => {
    if (typeof error?.code === 'number') error = withStatus(error, error.code);
    if (appErrors) throw error;
    wireErrorHandler(error, request, reply);
  };
  for (let i = 0; i < routes.length; i++) {
    const route = new RestRoute(rpc, declared[i], { modes, appErrors }).options(rpc.basePath);
    if (bypass.keepsWrpc) fastify.route({ ...route, ...bypass.constraintsOf('wrpc', routes[i]) });
    if (!bypass.isOn) continue;
    const compilers = nativeCompilers(rpc.router.settingsFor(declared[i].proc), modes);
    const twin = bypass.keepsWrpc;
    fastify.route(bypass.options(routes[i], { url: route.url, compilers, appErrors, failed, twin }));
  }
};

module.exports = { routeCompilerModes, registerRestRoutes };
