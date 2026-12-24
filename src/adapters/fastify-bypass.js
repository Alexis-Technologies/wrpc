'use strict';

// REST without wRPC: a declared route that fastify runs alone.
//
// The way out when the lifecycle itself is what broke — a store that hangs,
// a hook that throws, a release that went wrong — while the handlers still
// work: the route is fastify's from end to end, and calls the procedure's
// handler itself. No Client, no session, no gate, no dispatcher: nothing
// here is reached through any of them, which is the point. What a procedure
// said to them therefore does not hold — `access`, who the caller is,
// `input`, `queue`, `timeout`, its hooks — and its guards are `rest.hooks`,
// checked when the host starts, not in the hour the switch is thrown. What
// does hold is its rights: the policy's `preAuthorize` and `authorize` are the
// application's own functions, taken off the policy when the route is
// registered and called here with the principal `rest.context` answers.
//
//   app.onRequest → … → app.preHandler → rest.hooks → rest.context →
//   preAuthorize → authorize → handler → preSerialization → app.onSend →
//   app.onResponse

const { effectiveSchema } = require('../rpc/router.js');
const { RESERVED_HEADERS, checkHeader, isJsonType, kindOf, leavesAsIs } = require('../rpc/rest.js');
const { buildMeta } = require('../rpc/client.js');
const { declaredData } = require('../rpc/meta.js');
const { codeOf, clip, levelFor } = require('../rpc/errors.js');
const { plainExtra } = require('../lifecycle.js');
const { refusal, codedOf, isExpired } = require('../auth/states.js');
const { eachHeader, onResponseOver } = require('./common.js');
const { ConfigError, ArgumentError, ClosedError, WrpcError, statusIn } = require('../errors.js');

const MODES = new Set(['wrpc', 'fastify']);
// The constraint two routes of one address are told apart by.
const CONSTRAINT = 'wrpcLifecycle';
// What a route is registered under there: its mode, and which route it is.
class Twin {
  constructor(mode, route) {
    this.mode = mode;
    this.route = route;
  }
}
// What stands between a caller and a handler on fastify's side.
const GUARDS = ['onRequest', 'preParsing', 'preValidation', 'preHandler'];
const HOOKS = new Set([
  ...GUARDS,
  'preSerialization',
  'onSend',
  'onResponse',
  'onError',
  'onTimeout',
  'onRequestAbort',
]);
const REST_KEYS = new Set(['lifecycle', 'hooks', 'context', 'unguarded', 'authorize']);

const optionalFunction = (value, name) => {
  if (value === undefined || typeof value === 'function') return value ?? null;
  throw new ConfigError(`wrpcFastify: rest.${name} must be a function`);
};

/** The plugin's `rest` option, checked. */
const normalizeRest = (rest = {}) => {
  if (typeof rest !== 'object' || rest === null || Array.isArray(rest)) {
    throw new ConfigError(
      'wrpcFastify: rest must be an object { lifecycle?, hooks?, context?, unguarded?, authorize? }',
    );
  }
  const keys = Object.keys(rest);
  for (let i = 0; i < keys.length; i++) {
    if (!REST_KEYS.has(keys[i])) throw new ConfigError(`wrpcFastify: unknown key rest.${keys[i]}`);
  }
  const { lifecycle = 'wrpc', hooks = null, unguarded = false, authorize = true } = rest;
  if (typeof lifecycle !== 'function' && !MODES.has(lifecycle)) {
    throw new ConfigError("wrpcFastify: rest.lifecycle must be 'wrpc', 'fastify' or a function that answers one");
  }
  if (hooks !== null && typeof hooks !== 'function' && (typeof hooks !== 'object' || Array.isArray(hooks))) {
    throw new ConfigError('wrpcFastify: rest.hooks must be an object of fastify hooks, or a function that answers one');
  }
  if (typeof unguarded !== 'boolean') throw new ConfigError('wrpcFastify: rest.unguarded must be a boolean');
  if (typeof authorize !== 'boolean') throw new ConfigError('wrpcFastify: rest.authorize must be a boolean');
  return { lifecycle, hooks, context: optionalFunction(rest.context, 'context'), unguarded, authorize };
};

// The hooks of one route in this mode.
const hooksOf = (hooks, route) => {
  const own = typeof hooks === 'function' ? hooks(route) : hooks;
  if (own === null || own === undefined) return {};
  const keys = Object.keys(own);
  for (let i = 0; i < keys.length; i++) {
    if (!HOOKS.has(keys[i])) throw new ConfigError(`wrpcFastify: unknown hook rest.hooks.${keys[i]}`);
  }
  return own;
};

const has = (hook) => (Array.isArray(hook) ? hook.length > 0 : typeof hook === 'function');
const isGuarded = (hooks) => {
  for (let i = 0; i < GUARDS.length; i++) if (has(hooks[GUARDS[i]])) return true;
  return false;
};

// What a procedure declares that has nobody to run it here.
const idleOf = (router, proc) => {
  const idle = [];
  if (proc.input !== null) idle.push('input');
  if (proc.output !== null) idle.push('output');
  if (proc.semaphore !== null) idle.push('queue');
  if (proc.timeout > 0) idle.push('timeout');
  const hooks = router.hooksFor(proc);
  for (const phase in hooks) {
    if (hooks[phase].length === 0) continue;
    idle.push('hooks');
    break;
  }
  return idle;
};

// The context of a handler that runs without a Client: what of a call's
// context still means something — its request, its reply, the live server —
// and null where a session or a principal would be.
class BypassContext {
  session = null;
  client = null;
  principal = null;
  state = {};
  role = 'handler';
  #controller = null;

  constructor(rpc, route, request, reply) {
    this.request = request;
    this.reply = reply;
    this.server = rpc;
    this.log = request.log;
    this.uuid = String(request.id);
    this.method = `${route.unit}/${route.method}`;
    this.procedure = route.procedure;
    const { headers, url, ip } = request;
    const at = url.indexOf('?');
    const data = declaredData(headers, at < 0 ? '' : url.slice(at + 1), undefined, rpc.log);
    this.meta = buildMeta({ headers, url, data, remoteAddress: ip });
    this.callMeta = this.meta.data;
    this.http = {
      method: request.method,
      url,
      headers,
      params: request.params,
      query: request.query,
      setHeader(name, value) {
        if (RESERVED_HEADERS.has(`${name}`.toLowerCase())) {
          throw new ArgumentError(`setHeader: '${name}' is owned by the transport`);
        }
        const text = `${value}`;
        checkHeader(name, text, 'setHeader', ArgumentError);
        reply.header(name, text);
      },
      status: (code) => void reply.code(code),
    };
  }

  // Aborted when the caller leaves before its answer: made for a handler
  // that asks.
  get signal() {
    if (this.#controller === null) {
      const controller = new AbortController();
      this.#controller = controller;
      const { raw } = this.reply;
      onResponseOver(raw, () => {
        if (!raw.writableFinished) controller.abort(new ClosedError('Client disconnected'));
      });
    }
    return this.#controller.signal;
  }
}

// A string and a null leave as JSON, which is what a client of the endpoint
// reads in either mode; fastify would send the one as text and the other
// as nothing. What is no JSON — a file, text under a type of its own —
// leaves as it is, in either mode too.
const answerOf = (reply, result) => {
  if (reply.statusCode === 204) return '';
  const type = reply.getHeader('content-type');
  if (leavesAsIs(kindOf(result), type, true)) {
    if (typeof result !== 'string' && isJsonType(type)) reply.header('content-type', 'application/octet-stream');
    return result;
  }
  if (!reply.hasHeader('content-type')) reply.header('content-type', 'application/json; charset=utf-8');
  return typeof result === 'string' || result === null || result === undefined
    ? JSON.stringify(result ?? null)
    : result;
};

// The rights of a procedure, as its gate would ask them: every function in
// turn, `true` alone allows, and one that threw has not. Nobody but the
// application says who the caller is here, and a caller nobody named has no
// right to anything.
const askRights = async (log, context, policy, args) => {
  const { principal, method, request } = context;
  if (principal === null || typeof principal !== 'object') throw refusal(403, 'forbidden');
  if (isExpired(principal, Date.now())) throw refusal(401, 'expired');
  const extra = plainExtra({ transport: 'http', via: 'rest', part: 'body', args, source: request });
  const { preAuthorize, authorize, authz } = policy;
  const asks = [];
  for (const ask of preAuthorize) asks.push(['preAuthorize', () => ask(context, principal, authz, extra)]);
  for (const ask of authorize) asks.push(['authorize', () => ask(context, principal, authz, args, extra)]);
  for (const [stage, ask] of asks) {
    let allowed = false;
    try {
      allowed = await ask();
    } catch (error) {
      const coded = codedOf(error, context);
      if (coded !== null) throw coded;
      log.warn({ event: 'auth.authorize.failed', stage, err: error, method });
      throw refusal(403, 'forbidden', error);
    }
    if (allowed !== true) throw refusal(403, 'forbidden');
  }
};

// What a handler threw, as a call of its would be answered: a status it did
// not mean for the caller is a 500 (codeOf) — the error itself its cause.
const failureOf = (error) => {
  if (statusIn(error) !== undefined || error?.statusCode === undefined) return error;
  const isMeant = codeOf(error, true, true) === error.statusCode;
  return isMeant ? error : new WrpcError('Internal Server Error', { code: 500, cause: error });
};

/**
 * The routes of this mode, and what the plugin asks of each declared one:
 * whether it has a route here, one of wRPC's, or both.
 */
class Bypass {
  #rpc;
  #rest;
  #said = null;

  constructor(fastify, rpc, options) {
    this.#rpc = rpc;
    this.#rest = normalizeRest(options.rest);
    if (typeof this.#rest.lifecycle === 'function') fastify.addConstraintStrategy(this.#strategy());
  }

  /** Whether the lifecycle of wRPC runs on the routes: always, but for `lifecycle: 'fastify'`. */
  get keepsWrpc() {
    return this.#rest.lifecycle !== 'fastify';
  }

  /** Whether any request may be fastify's alone. */
  get isOn() {
    return this.#rest.lifecycle !== 'wrpc';
  }

  /** What tells the route of `mode` from its twin: nothing where it has none. */
  constraintsOf(mode, route) {
    return typeof this.#rest.lifecycle === 'function' ? { constraints: { [CONSTRAINT]: new Twin(mode, route) } } : {};
  }

  // The router of fastify asks, for a request whose address has both routes,
  // which it is — before any hook. A function that fails, or answers
  // neither, is no reason to drop the guards: the lifecycle runs.
  #strategy() {
    const ask = (route, raw) => this.#modeOf(route, raw);
    return {
      name: CONSTRAINT,
      storage: () => {
        // One of these is made for each address: its two routes are one
        // procedure's. The router builds it by the marks it was given, and
        // asks it by the request.
        const stores = {};
        let route = null;
        return {
          get: (asked) => stores[asked instanceof Twin ? asked.mode : ask(route, asked)] ?? null,
          set: (twin, store) => {
            route = twin.route;
            stores[twin.mode] = store;
          },
        };
      },
      deriveConstraint: (raw) => raw,
      validate: () => {},
    };
  }

  #modeOf(route, raw) {
    let mode = undefined;
    let error = null;
    try {
      mode = this.#rest.lifecycle(route, raw);
    } catch (thrown) {
      error = thrown;
    }
    if (error !== null || !MODES.has(mode)) {
      const { log } = this.#rpc;
      const entry = { event: 'rest.lifecycle', method: `${route.unit}/${route.method}`, answered: mode };
      if (error !== null) entry.err = error;
      log[levelFor(this.#rpc, 'rest.lifecycle.failed')](entry, 'rest.lifecycle failed: the wRPC lifecycle runs');
      return 'wrpc';
    }
    // The switch thrown, and thrown back: a line each, rate-limited where a
    // share of the requests is sent this way for good.
    if (mode !== this.#said) {
      const first = this.#said === null && mode === 'wrpc';
      this.#said = mode;
      if (!first) this.#rpc.log[levelFor(this.#rpc, `rest.lifecycle.${mode}`)]({ event: 'rest.lifecycle', mode });
    }
    return mode;
  }

  // The policy whose rights are asked of a caller of `proc`, read off the
  // gate once — when the plugin is registered — or null where it asks none.
  #rightsOf(proc) {
    const { authGate, router } = this.#rpc;
    if (authGate === null || proc.access === 'public') return null;
    const policy = authGate.policyFor(router, proc);
    return policy !== null && policy.asksRights ? policy : null;
  }

  /**
   * Refuses, or says, what would be open to anybody: checked when the host
   * is built, for a switch nobody rehearsed.
   */
  check(routes) {
    if (!this.isOn) return;
    const open = [];
    const idle = [];
    const asked = [];
    for (let i = 0; i < routes.length; i++) {
      const route = routes[i];
      const label = `${route.unit}/${route.method}`;
      const { procedure } = route;
      if (procedure.access !== 'public' && !isGuarded(hooksOf(this.#rest.hooks, route))) open.push(label);
      if (this.#rightsOf(procedure) !== null) asked.push(label);
      const parts = idleOf(this.#rpc.router, procedure);
      if (parts.length > 0) idle.push(`${label}: ${parts.join(', ')}`);
    }
    if (open.length > 0 && !this.#rest.unguarded) {
      throw new ConfigError(
        "wrpcFastify: rest.lifecycle 'fastify' runs no access check, and rest.hooks guards none of " +
          `${open.join(', ')} — give them an onRequest, preParsing, preValidation or preHandler hook there, ` +
          'or say rest.unguarded: true where the application guards them itself',
      );
    }
    if (asked.length > 0 && this.#rest.authorize && this.#rest.context === null) {
      throw new ConfigError(
        `wrpcFastify: ${asked.join(', ')} ask a right (auth.preAuthorize, auth.authorize), and nobody says whose under ` +
          "rest.lifecycle 'fastify' — give rest.context, a function that answers { principal }, " +
          'or say rest.authorize: false where rest.hooks asks it',
      );
    }
    if (open.length > 0) this.#rpc.log.warn({ event: 'rest.unguarded', procedures: open });
    if (asked.length > 0 && !this.#rest.authorize) {
      this.#rpc.log.warn({ event: 'rest.unauthorized', procedures: asked });
    }
    if (idle.length > 0) this.#rpc.log.info({ event: 'rest.bypass', procedures: idle });
  }

  // No dispatcher writes a line here, and fastify writes none for a route
  // with an error handler of its own: in the hour this mode is for, a
  // handler that broke went unsaid.
  #failed(route, error) {
    const code = codeOf(error, true, true);
    const entry = { event: 'rest.failed', method: `${route.unit}/${route.method}`, code, err: error };
    this.#rpc.log[code >= 500 ? 'error' : 'debug'](
      entry,
      `REST\t${entry.method}\t${code}\t${clip(`${error?.message}`)}`,
    );
  }

  /** The route of one procedure, fastify's alone. `failed`: how its errors are answered. */
  options(route, { url, compilers, appErrors, failed, twin }) {
    const { procedure: proc, http } = route;
    const { context: extend, authorize } = this.#rest;
    const rights = authorize ? this.#rightsOf(proc) : null;
    const schema = appErrors ? (proc.schema ?? undefined) : effectiveSchema(proc);
    const handler = async (request, reply) => {
      const context = new BypassContext(this.#rpc, route, request, reply);
      if (extend !== null) Object.assign(context, await extend(request, reply));
      if (http.headers) eachHeader(http.headers, (name, value) => reply.header(name, value));
      if (http.status !== null) reply.code(http.status);
      const { params, query, body } = request;
      const args = { params, query, body: body ?? undefined };
      try {
        if (rights !== null) await askRights(this.#rpc.log, context, rights, args);
        return answerOf(reply, await proc.handler(context, args));
      } catch (error) {
        this.#failed(route, error);
        // Under `restErrors: 'app'` the error is the application's, whole.
        throw appErrors ? error : failureOf(error);
      }
    };
    return {
      ...hooksOf(this.#rest.hooks, route),
      ...this.constraintsOf('fastify', route),
      ...compilers,
      method: http.method,
      url,
      config: { wrpc: { lifecycle: 'fastify', unit: route.unit, method: route.method, procedure: proc } },
      // One of the two is what swagger shows.
      schema: twin ? { ...schema, hide: true } : schema,
      errorHandler: failed,
      handler,
    };
  }
}

module.exports = { Bypass };
