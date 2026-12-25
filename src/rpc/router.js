'use strict';

const { Semaphore } = require('../utils.js');
const { isTracked, tracked } = require('./subscriptions.js');
const {
  unitVersions,
  normalizeHttp,
  normalizeRestOptions,
  effectiveHttp,
  buildRestTrees,
  matchRestTrees,
  collectRestRoutes,
  publicHttp,
  streamOf,
  discard,
} = require('./rest.js');
const { ConfigError, WrpcError } = require('../errors.js');
const {
  INVOCATION_PHASES,
  HOOK_PHASES: ROUTER_PHASES,
  normalizeHooks,
  runHooks,
  runShaping,
} = require('../lifecycle.js');
const { checkKeys } = require('../options.js');
const { isError } = require('./errors.js');
const { SETTING_KEYS, EMPTY_SETTINGS, settingsOf, queuePlaceOf, overlay, resolveSettings } = require('./settings.js');

const DEFAULT_VERSION = '*';
// The version token of a unit key: 'auth.v1' -> 'v1'. Closed on purpose —
// the token rides in wire targets and (with rest.version) URL paths, so it
// must stay a safe path segment.
const VERSION_TOKEN = /^v\d+$/;

const CALL = 'call';
const SUBSCRIPTION = 'subscription';

const AsyncGeneratorFunction = Object.getPrototypeOf(async function* () {}).constructor;

// Hooks: named lifecycle phases, fastify-style. No `next` — a hook runs, and
// either returns (letting the pipeline continue) or throws a coded error
// (ending the call with that code). "After" is a later phase, not code after
// a next() call, which is what keeps every hook a plain awaited function and
// the empty case a skipped `if`.
//
// Registration is four-level — the host's `hooks` option (RpcServer,
// PeerHost), defineRouter(units, { hooks }), a unit's reserved `hooks` key,
// and procedure({ preHandler }) — and the levels are FLATTENED ONCE per
// procedure when the router is built or bound to its host: dispatch walks
// a frozen array, never a chain of closures. `false` at a unit or a
// procedure takes a phase back from every level above it.

// The phases a procedure nobody holds still has: a call to a method that
// does not exist is a request, an error and an answer.
const ROOT_PHASES = ['onRequest', 'onError', 'onSend', 'onResponse', 'onRequestAbort'];
// The ones that stand between a caller and a handler: a procedure that took
// one of these back is said once, when its host is built.
const GUARD_PHASES = ['onRequest', 'preValidation', 'preHandler'];

const EMPTY_LIST = Object.freeze([]);
const EMPTY_HOOKS = {};
for (let i = 0; i < INVOCATION_PHASES.length; i++) EMPTY_HOOKS[INVOCATION_PHASES[i]] = EMPTY_LIST;
Object.freeze(EMPTY_HOOKS);

// Declarative REST mapping and the fastify-shaped schema object.
//
// `http: { method, path, status? }` maps a procedure onto a real HTTP
// endpoint under the server's basePath; args then arrive structured as
// { params, query, body }, over EVERY transport — the mapping only defines
// how an HTTP request is unpacked, a ws caller passes the same shape itself.
//
// `schema` follows fastify.route.schema: `params`, `querystring` (or its
// alias `query` — interchangeable, normalized here), `body`, `headers`,
// `response` keyed by status code, plus any passthrough keys (tags,
// summary, security, ...) that wrpc never interprets but forwards to hosts
// (fastify/swagger) verbatim.

// The parts wrpc itself understands; everything else on `schema` passes
// through untouched. `query` and `querystring` are interchangeable spellings
// of the same part — normalized to `querystring` (fastify's canon).
const SCHEMA_PARTS = ['params', 'querystring', 'body', 'headers', 'response'];

// `on` is reserved inside a unit definition: it declares the unit's inbound
// (client -> server) event handlers rather than a method named 'on'.
// `hooks` is reserved too: the unit's slice of the lifecycle pipeline.
const EVENTS_KEY = 'on';
const HOOKS_KEY = 'hooks';
// `auth` is reserved since 4.0: the unit's level of the per-call
// authentication policy (src/auth/policy.js), not a method named 'auth'.
const AUTH_KEY = 'auth';
// Declaration-only: the unit's OUTBOUND (server -> client) events, as
// `signature`-style descriptors ({ data, returns? }). No runtime behavior —
// the map travels through introspection so `wrpc types` can generate the
// contract's `events` key, the same way `signature` types calls.
const EMITS_KEY = 'emits';
// The unit's QUEUE CONSUMERS: `consumes: { 'orders.created': procedure(...) }`.
// Each is a full Procedure (hooks, validators, access, queue, timeout) that
// a broker binding invokes per delivered message — and that no peer can
// call: they live apart from `methods`, so a `call` packet cannot reach one.
const CONSUMES_KEY = 'consumes';

// The schema parts and the args keys they validate.
const INPUT_PARTS = [
  ['params', 'params'],
  ['querystring', 'query'],
  ['body', 'body'],
];

// The effective fastify-shaped schema a host (fastify routes, swagger,
// introspection consumers) receives: the user's declaration with wrpc's own
// lifecycle error statuses documented underneath. Which statuses apply is
// derived from the procedure's options; docs/reference/errors.md is the
// dictionary. 499 (cancel) is deliberately absent — a cancelled HTTP
// request gets no response to document. A user's schema.response entry for
// the same code always overrides the default, and `false` removes it.

const WIRE_ERROR_SCHEMA = Object.freeze({
  type: 'object',
  properties: {
    message: { type: 'string' },
    code: { type: 'number' },
    details: {},
  },
  required: ['message', 'code'],
});

// An async generator handler IS the subscription declaration: writing
// `procedure.subscription({...})` around one is allowed but never required.
const isGeneratorHandler = (handler) => handler instanceof AsyncGeneratorFunction;

// The router's own refusals are WrpcErrors the dispatcher maps by `code`:
// 400 invalid input, 408 timeout, 500 invalid output, 503 queue overflow.
// `expose` marks the message as protocol surface: these strings are written
// for the caller, so the transport sends them verbatim even on a 5xx, where
// an ordinary error's message is replaced by the status line.

// The issues a validator found, as the error the router wraps — in a 400
// for arguments, a 500 for a result: the joined messages its text, the
// issues, with their paths, its details.
const issuesError = (messages, issues) => new WrpcError(messages.join('; '), { code: 400, details: { issues } });

// A validator is either a plain function `(value) => value | throws`
// (returning undefined keeps the original value) or a Standard Schema
// (https://standardschema.dev) object carrying `~standard`. `context` is
// forwarded so a compiled input validator can reach what is NOT in args —
// the connection headers a schema.headers part checks.
// Synchronous when the validator is — which the injected-ajv compiled fast
// path always is: forcing it through an async wrapper cost two promise
// allocations and microtask hops per validated call AND per yielded
// subscription value (bench/validate.js). A function validator returning a
// thenable (an async custom validator) still settles through it; the
// Standard Schema branch stays async by its own contract. Callers therefore
// use try/catch (a sync validator THROWS synchronously now) and only await
// a result that is actually a thenable.
const runValidator = (validator, value, context = null) => {
  if (typeof validator === 'function') {
    const result = validator(value, context);
    if (result && typeof result.then === 'function') {
      return result.then((settled) => (settled === undefined ? value : settled));
    }
    return result === undefined ? value : result;
  }
  return runStandardSchema(validator, value);
};

const runStandardSchema = async (validator, value) => {
  const standard = validator['~standard'];
  const result = await standard.validate(value);
  if (result.issues) {
    // The joined message stays the human line; the issues keep their paths
    // as structured `details`, which the transport forwards on 4xx (or on
    // expose) as the wire error's optional `details` field.
    const issues = [];
    const messages = [];
    for (let i = 0; i < result.issues.length; i++) {
      const issue = result.issues[i];
      issues.push({ message: issue.message, path: issue.path });
      messages.push(issue.message);
    }
    throw issuesError(messages, issues);
  }
  return result.value;
};

// A schema a typed payload can be written by: one that can say what it is
// as a metaschema snapshot (protocol.md#typed-payloads) — a metaschema
// Schema. A zod or valibot schema, a function, JSON Schema: JSON.
const isTypable = (value) => value !== null && typeof value === 'object' && typeof value.toSnapshot === 'function';

const isValidator = (value) =>
  typeof value === 'function' || (typeof value === 'object' && value !== null && '~standard' in value);

// A procedure's own phases, out of its options.
const ownHooks = (options) => {
  const hooks = {};
  for (let i = 0; i < INVOCATION_PHASES.length; i++) {
    const phase = INVOCATION_PHASES[i];
    if (options[phase] !== undefined) hooks[phase] = options[phase];
  }
  return normalizeHooks(hooks, INVOCATION_PHASES, 'procedure()', true);
};

// Unit and method names come from user definitions: a '__proto__' key must
// become an own property instead of mutating the result's prototype, which
// a plain assignment would do.
const assignKey = (target, key, value) => {
  Object.defineProperty(target, key, { value, enumerable: true, writable: true, configurable: true });
};

const normalizeSchema = (schema, label) => {
  if (schema === null || schema === undefined) return null;
  if (typeof schema !== 'object' || Array.isArray(schema)) {
    throw new ConfigError(`${label} schema must be an object (fastify route schema shape)`);
  }
  if (schema.query !== undefined && schema.querystring !== undefined && schema.query !== schema.querystring) {
    throw new ConfigError(`${label} schema has both 'query' and 'querystring' and they differ — use one`);
  }
  const normalized = {};
  const keys = Object.keys(schema);
  for (let i = 0; i < keys.length; i++) {
    if (keys[i] === 'query') continue; // folded into querystring below
    assignKey(normalized, keys[i], schema[keys[i]]);
  }
  if (schema.query !== undefined && schema.querystring === undefined) normalized.querystring = schema.query;
  for (let i = 0; i < SCHEMA_PARTS.length; i++) {
    const value = normalized[SCHEMA_PARTS[i]];
    if (value !== undefined && (typeof value !== 'object' || value === null)) {
      throw new ConfigError(`${label} schema.${SCHEMA_PARTS[i]} must be an object`);
    }
  }
  return normalized;
};

const noop = () => {};

const expired = () => new WrpcError('Procedure timeout', { code: 408, expose: true });

// Cancelled, left by its caller or past its deadline while a hook or the
// handler was at work: answered already, so what is left of the call is not
// run — a handler least of all.
const isGivenUp = (context) => context.signal?.aborted === true;

// The same, asked in front of what starts next. A deadline whose timer has
// not run yet — the thread was busy — is past all the same.
const isOver = (context, deadline) => {
  if (isGivenUp(context)) return true;
  if (deadline > 0 && Date.now() >= deadline) throw expired();
  return false;
};

const timeoutRace = (promise, ms) => {
  let timer = null;
  const failure = new Promise((resolve, reject) => {
    timer = setTimeout(() => reject(expired()), ms);
  });
  return Promise.race([promise, failure]).finally(() => clearTimeout(timer));
};

// The slot one call has of its procedure's queue, given back once whoever says
// so first: a refusal in front of the handler, the handler's end — or, while
// no handler has started, the deadline of the call and its abort. A right or a
// hook that hung in front of it used to keep the slot for good: with a
// database away for a minute, a queue of one answered 408 until a restart. A
// handler keeps its own to its end whatever the caller was told: the queue
// bounds what runs.
class Slot {
  #semaphore;
  #signal;
  #isHeld = false;
  #isStarted = false;
  #isGivenUp = false;

  constructor(semaphore, signal) {
    this.#semaphore = semaphore;
    this.#signal = signal;
    signal?.addEventListener('abort', this, { once: true });
  }

  // The abort of the call.
  handleEvent() {
    this.giveUp();
  }

  /** It was let in: given back at once where the call was over by then. */
  take() {
    this.#isHeld = true;
    if (this.#isGivenUp) this.release();
  }

  /** Whether the handler may start: never without a slot. */
  start() {
    this.#isStarted = this.#isHeld;
    return this.#isStarted;
  }

  giveUp() {
    this.#isGivenUp = true;
    if (!this.#isStarted) this.release();
  }

  release() {
    this.#signal?.removeEventListener('abort', this);
    if (!this.#isHeld) return;
    this.#isHeld = false;
    this.#semaphore.leave();
  }
}

const procedure = (options) => {
  if (typeof options === 'function') return new Procedure({ handler: options });
  return new Procedure(options);
};

// Explicit spelling for a subscription. Redundant when the handler is an
// async generator (which is detected), required when it is a plain function
// returning an async iterable.
procedure.subscription = (options) => {
  if (typeof options === 'function') return new Procedure({ handler: options, kind: SUBSCRIPTION });
  return new Procedure({ ...options, kind: SUBSCRIPTION });
};

// `consume` is a consumer's policy: on a callable method or an event handler
// it would silently do nothing, so it is refused where it cannot apply.
const rejectConsume = (proc, label) => {
  if (proc.consume) throw new ConfigError(`${label}: consume is only valid inside a unit's consumes block`);
  return proc;
};

const toProcedure = (value, unitKey, methodName) => {
  if (value instanceof Procedure) return value;
  if (typeof value === 'function') return new Procedure({ handler: value });
  if (typeof value === 'object' && value !== null && typeof value.handler === 'function') {
    return new Procedure(value);
  }
  throw new ConfigError(
    `Router definition ${unitKey}/${methodName} must be a procedure, a handler function, or an options object`,
  );
};

// unit-level hooks may not carry the connection phases: a connection is not
// scoped to a unit, so an onConnect there could never mean anything.
const concatHooks = (base, extra, phases) => {
  const result = {};
  for (let i = 0; i < phases.length; i++) {
    const phase = phases[i];
    result[phase] = [...(base?.[phase] ?? []), ...(extra?.[phase] ?? [])];
  }
  return result;
};

// The compilers are injected (src/rpc/settings.js): fastify's
// `validatorCompiler` and `serializerCompiler`, or an object with
// compile(schema) — ajv, fast-json-stringify behind { compile } — taken as
// it is. Structural, per the zero-dependency rule: wrpc never imports a
// schema library, the application passes its own.

// A compiled validator's word on a value, in either of the spellings
// fastify takes: ajv's (a boolean, the issues on `.errors`) or the other
// one ({ error } when it fails, { value } with what it made of the value).
// `null` when the value holds — and then `holder[key]` is what it made of
// it — or the list of issues, ajv-shaped ({ message, instancePath }).
const issuesOfError = (error) => {
  if (Array.isArray(error.validation)) return error.validation;
  if (Array.isArray(error.details)) {
    const list = [];
    for (let i = 0; i < error.details.length; i++) {
      const { message, path } = error.details[i];
      list.push({ message, instancePath: Array.isArray(path) ? `/${path.join('/')}` : '' });
    }
    return list;
  }
  return [{ message: error.message ?? String(error), instancePath: '' }];
};

const readVerdict = (verdict, validate, holder, key) => {
  if (verdict === true) return null;
  if (verdict !== null && typeof verdict === 'object') {
    if (verdict.error) return issuesOfError(verdict.error);
    if (holder !== null && Object.hasOwn(verdict, 'value')) holder[key] = verdict.value;
    return null;
  }
  return verdict ? null : (validate.errors ?? EMPTY_LIST);
};

const isThenable = (value) => value !== null && typeof value === 'object' && typeof value.then === 'function';

// What ajv's `$async` validators reject with carries the issues; any other
// rejection is the validator's own failure, and is thrown on as it was.
const rejectedVerdict = (error) => {
  if (Array.isArray(error?.errors)) return error.errors;
  throw error;
};

// A validator may answer later, as fastify lets one: the verdict is then a
// promise of the same, for whoever asked to wait on — never read as it is.
// A promise is an object with no `.error`, and read as a verdict it let
// every value through.
const verdictOf = (validate, value, holder, key) => {
  const verdict = validate(value);
  if (isThenable(verdict)) {
    return verdict.then((settled) => readVerdict(settled, validate, holder, key), rejectedVerdict);
  }
  return readVerdict(verdict, validate, holder, key);
};

// A compiled validator's issues, as issues under one part's path.
const addIssues = (issues, errors, part) => {
  const list = errors ?? EMPTY_LIST;
  for (let i = 0; i < list.length; i++) {
    issues.push({ message: list[i].message, path: `/${part}${list[i].instancePath ?? ''}` });
  }
  return issues;
};

// What a compiler is told besides the schema: fastify's fields where the
// procedure has an HTTP mapping, and the wire target wherever it is.
const compilerInput = (proc, label, schema, extra) => ({
  schema,
  method: proc.http?.method,
  url: proc.http?.path,
  target: label,
  ...extra,
});

const compileWith = (compile, input, label, what) => {
  let compiled = null;
  try {
    compiled = compile(input);
  } catch (error) {
    throw new ConfigError(`${label}: ${what} failed to compile: ${error.message}`, { cause: error });
  }
  if (typeof compiled !== 'function') throw new ConfigError(`${label}: the compiler of ${what} answered no function`);
  return compiled;
};

// The verdicts a validator answered later, `[part, promise, …]`, added to
// the issues the synchronous ones already found — in the order of the parts.
const awaitVerdicts = async (pending, issues) => {
  let all = issues;
  for (let i = 0; i < pending.length; i += 2) {
    const found = await pending[i + 1];
    if (found !== null) all = addIssues(all ?? [], found, pending[i]);
  }
  return all;
};

// Compiles the input parts into ONE function validator, fastify-style: each
// part validates its slice of `{ params, query, body }`, issues carry
// part-prefixed paths, and a compiler's own coercions land in place. The
// wrapper is an ordinary function validator, so `runValidator` stays the
// single execution seam.
const compileInput = (compiler, proc, schema, label) => {
  const parts = [];
  for (let i = 0; i < INPUT_PARTS.length; i++) {
    const part = INPUT_PARTS[i][0];
    const argsKey = INPUT_PARTS[i][1];
    if (schema[part] === undefined) continue;
    const input = compilerInput(proc, label, schema[part], { httpPart: part });
    parts.push({ part, argsKey, validate: compileWith(compiler, input, label, `schema.${part}`) });
  }
  // The asymmetric part: headers are not an args slice — they live on
  // context.meta.headers — so they get their own check instead of a row in
  // INPUT_PARTS, and the closure takes the context runValidator forwards.
  let headersValidate = null;
  if (schema.headers !== undefined) {
    const input = compilerInput(proc, label, schema.headers, { httpPart: 'headers' });
    headersValidate = compileWith(compiler, input, label, 'schema.headers');
  }
  if (parts.length === 0 && !headersValidate) return null;
  const conclude = (value, issues) => {
    if (issues === null) return value;
    const messages = [];
    for (let i = 0; i < issues.length; i++) messages.push(`${issues[i].path} ${issues[i].message}`);
    throw issuesError(messages, issues);
  };
  return (args, context) => {
    const value = args && typeof args === 'object' ? args : {};
    let issues = null;
    // The verdicts still on their way, where a validator answered a promise:
    // `[part, promise]` each. None for a synchronous validator, which is
    // answered in this turn as before (bench/bench.js).
    let pending = null;
    for (let i = 0; i < parts.length; i++) {
      const { part, argsKey, validate } = parts[i];
      const found = verdictOf(validate, value[argsKey] ?? {}, value, argsKey);
      if (found === null) continue;
      if (isThenable(found)) (pending ??= []).push(part, found);
      else issues = addIssues(issues ?? [], found, part);
    }
    if (headersValidate) {
      // A COPY on purpose: client.meta.headers is frozen, and an injected
      // ajv compiled with coerceTypes would otherwise throw writing the
      // coerced value back (compiled validators are strict-mode code). The
      // copy also keeps the snapshot honest — validation observes headers,
      // it never rewrites them.
      const found = verdictOf(headersValidate, { ...context?.meta?.headers }, null, null);
      if (isThenable(found)) (pending ??= []).push('headers', found);
      else if (found !== null) issues = addIssues(issues ?? [], found, 'headers');
    }
    if (pending === null) return conclude(value, issues);
    return awaitVerdicts(pending, issues).then((all) => conclude(value, all));
  };
};

// The success-response schema: the mapped status first, then any 2xx
// entry — with the status it was declared under, which fastify's
// compilers are told (`httpStatus`).
const successResponse = (proc) => {
  const response = proc.schema?.response;
  if (!response || typeof response !== 'object') return null;
  const preferred = proc.http?.status ?? 200;
  if (response[preferred] && response[preferred] !== false) return { status: preferred, schema: response[preferred] };
  const keys = Object.keys(response);
  for (let i = 0; i < keys.length; i++) {
    const code = Number(keys[i]);
    if (code >= 200 && code < 300 && response[keys[i]] !== false) return { status: code, schema: response[keys[i]] };
  }
  return null;
};

const compileOutput = (compiler, proc, success, label) => {
  const input = compilerInput(proc, label, success.schema, { httpPart: 'response', httpStatus: success.status });
  const validate = compileWith(compiler, input, label, 'schema.response');
  const conclude = (holder, errors) => {
    if (errors === null) return holder.result;
    const issues = [];
    const messages = [];
    for (let i = 0; i < errors.length; i++) {
      issues.push({ message: errors[i].message, path: errors[i].instancePath });
      messages.push(`${errors[i].instancePath} ${errors[i].message}`);
    }
    throw issuesError(messages, issues);
  };
  return (result) => {
    const holder = { result };
    const errors = verdictOf(validate, result, holder, 'result');
    return isThenable(errors) ? errors.then((found) => conclude(holder, found)) : conclude(holder, errors);
  };
};

// The check of what an ask carries, by a schema: the value, or a 400 that
// lists its issues. `label` and `what` are for a schema that does not
// compile, `named` says what does not hold.
const compileValue = (compiler, schema, { target, label, what, named }) => {
  const validate = compileWith(compiler, { schema, httpPart: 'body', target }, label, what);
  const conclude = (holder, errors) => {
    if (errors === null) return holder.value;
    const issues = [];
    const messages = [];
    for (let i = 0; i < errors.length; i++) {
      issues.push({ message: errors[i].message, path: errors[i].instancePath });
      messages.push(`${errors[i].instancePath} ${errors[i].message}`);
    }
    throw new WrpcError(`${named}: ${messages.join('; ')}`, { code: 400, details: { issues }, expose: true });
  };
  return (value) => {
    const holder = { value };
    const errors = verdictOf(validate, value, holder, 'value');
    return isThenable(errors) ? errors.then((found) => conclude(holder, found)) : conclude(holder, errors);
  };
};

const compileSerializer = (compiler, proc, success, label) => {
  const input = compilerInput(proc, label, success.schema, { httpStatus: success.status });
  return compileWith(compiler, input, label, 'the serializer of schema.response');
};

// The schemas an `emits` entry declares for what its event carries:
// `schema: { data?, returns? }`, fastify-shaped like a procedure's.
const eventSchemaOf = (descriptor, label) => {
  const schema = descriptor?.schema;
  if (schema === undefined || schema === null) return null;
  if (typeof schema !== 'object' || Array.isArray(schema)) throw new ConfigError(`${label}.schema must be an object`);
  if (schema.data !== undefined && (typeof schema.data !== 'object' || schema.data === null)) {
    throw new ConfigError(`${label}.schema.data must be an object`);
  }
  if (schema.returns !== undefined && (typeof schema.returns !== 'object' || schema.returns === null)) {
    throw new ConfigError(`${label}.schema.returns must be an object`);
  }
  return schema;
};

// An `emits` entry as introspection carries it: the declaration, without
// the settings that are this server's business — and of its schemas only
// `returns`, the shape of an ask's answer a client writes, where the input
// schemas travel (`schemas`, on by default).
const publicEmits = (emits, schemas, snapshots = false) => {
  const result = {};
  const names = Object.keys(emits);
  for (let i = 0; i < names.length; i++) {
    const descriptor = emits[names[i]];
    if (typeof descriptor !== 'object' || descriptor === null) {
      assignKey(result, names[i], descriptor);
      continue;
    }
    const copy = {};
    const keys = Object.keys(descriptor);
    for (let j = 0; j < keys.length; j++) {
      if (keys[j] === 'schema' || SETTING_KEYS.includes(keys[j])) continue;
      // A schema the payload is typed by is no declaration: its snapshot
      // travels instead, where asked for.
      if (isTypable(descriptor[keys[j]])) continue;
      assignKey(copy, keys[j], descriptor[keys[j]]);
    }
    if (snapshots) describeSnapshots(copy, { data: descriptor.data, returns: descriptor.returns });
    const returns = descriptor.schema?.returns;
    if (schemas && returns !== undefined) copy.schema = { returns };
    assignKey(result, names[i], copy);
  }
  return result;
};

// The metaschema snapshots of the schemas a method's or an event's typed
// payloads are written by, by part, onto its introspection entry — each
// computed once per schema.
const SNAPSHOTS = new WeakMap();
const snapshotOf = (schema) => {
  let snapshot = SNAPSHOTS.get(schema);
  if (snapshot === undefined) {
    snapshot = schema.toSnapshot();
    SNAPSHOTS.set(schema, snapshot);
  }
  return snapshot;
};
const describeSnapshots = (info, parts) => {
  let found = null;
  for (const part in parts) {
    if (!isTypable(parts[part])) continue;
    found ??= {};
    found[part] = snapshotOf(parts[part]);
  }
  if (found !== null) info.snapshots = found;
};

// The 500 a result's own check answers, its issues as the details.
const invalidResult = (error, what) =>
  new WrpcError(`Invalid ${what}: ${error.message}`, { code: 500, details: error.details, expose: true, cause: error });

const defaultErrorResponses = (proc) => {
  const codes = [429, 500, 503];
  if (proc.schema || proc.input) codes.push(400);
  if (proc.access !== 'public') codes.push(403);
  if (proc.timeout > 0) codes.push(408);
  const responses = {};
  for (let i = 0; i < codes.length; i++) responses[codes[i]] = WIRE_ERROR_SCHEMA;
  return responses;
};

const effectiveSchema = (proc) => {
  const response = defaultErrorResponses(proc);
  const declared = proc.schema?.response ?? {};
  const keys = Object.keys(declared);
  for (let i = 0; i < keys.length; i++) {
    if (declared[keys[i]] === false) delete response[keys[i]];
    else assignKey(response, keys[i], declared[keys[i]]);
  }
  const schema = { ...proc.schema };
  schema.response = response;
  return schema;
};

const defineRouter = (definition, options) => new Router(definition, options);

// Opt-in: a policy's resources and actions say something about the system
// to whoever may introspect it. A client pre-checks with it.
const describeAuthz = (info, value) => {
  if (value !== undefined) info.authz = value;
};

// One level's word on the auth policy, as it was written: the router keeps
// it and labels it, and the host's gate checks it (src/auth/policy.js) —
// the router is bundled for the browser through PeerHost, and a page that
// never sets `auth` must not pay for the checking.
const authLevel = (level, value, label) => Object.freeze({ level, value, label });

// A procedure's levels of the auth policy above the server's: its router's,
// its unit's, its own — top first, the ones that said nothing left out —
// under the procedure's own label, for the gate's messages.
const levelsOf = (routerAuth, unitAuth, proc, label) => {
  const levels = [];
  if (routerAuth !== null) levels.push(routerAuth);
  if (unitAuth !== null) levels.push(unitAuth);
  if (proc.auth !== null) levels.push(authLevel('procedure', proc.auth, label));
  return levels.length === 0 ? null : Object.freeze({ label, levels: Object.freeze(levels) });
};

// The unit's `auth` key is its policy since 4.0. A method that was named
// `auth` reads as one — a procedure, a handler, an options object with a
// handler — and is refused by name rather than taken for a policy.
const unitAuthOf = (unitKey, value) => {
  const isMethod = value instanceof Procedure || typeof value === 'function' || typeof value?.handler === 'function';
  if (isMethod) {
    throw new ConfigError(
      `Router definition ${unitKey}.auth is the unit's auth policy since 4.0 — rename the method ` +
        `(its wire target ${unitKey}/auth changes for clients too)`,
    );
  }
  return value === undefined || value === null ? null : authLevel('unit', value, `${unitKey}.auth`);
};

// What the d.ts of each names, held to it by tests/options.test.js.
const PROCEDURE_KEYS = new Set([
  'handler',
  'access',
  'auth',
  'input',
  'output',
  'http',
  'schema',
  'timeout',
  'queue',
  'meta',
  'signature',
  'kind',
  'consume',
  'worker',
  ...SETTING_KEYS,
  ...INVOCATION_PHASES,
]);
const QUEUE_KEYS = new Set(['concurrency', 'size', 'timeout', 'before']);
const ROUTER_KEYS = new Set(['strict', 'hooks', 'rest', 'auth', 'queueBefore', ...SETTING_KEYS]);

class Procedure {
  constructor(options = {}) {
    const {
      handler,
      access = 'session',
      input = null,
      output = null,
      timeout = 0,
      queue = null,
      meta = {},
      signature = null,
      kind = null,
      http = null,
      schema = null,
      consume = null,
      auth = null,
      worker = null,
    } = options;
    // What a group of threads runs may be a file's export: then there is no
    // handler here (src/worker/handlers.js reads the rest of the option).
    const isElsewhere = typeof worker?.file === 'string';
    if (isElsewhere ? handler !== undefined : typeof handler !== 'function') {
      throw new ConfigError('procedure() requires a handler function, or worker: { file } in its place');
    }
    // Anything but the two known levels used to silently mean 'session' —
    // an access model that LOOKS custom but is not is an auth bug waiting.
    // Custom policies are hooks' job (preValidation reads proc.meta).
    if (access !== 'public' && access !== 'session') {
      throw new ConfigError(`procedure() access must be 'public' or 'session', got '${access}'`);
    }
    if (input !== null && !isValidator(input)) {
      throw new ConfigError('procedure() input must be a function or a Standard Schema');
    }
    if (output !== null && !isValidator(output)) {
      throw new ConfigError('procedure() output must be a function or a Standard Schema');
    }
    this.kind = kind ?? (isGeneratorHandler(handler) ? SUBSCRIPTION : CALL);
    if (this.kind !== CALL && this.kind !== SUBSCRIPTION) {
      throw new ConfigError(`procedure() kind must be '${CALL}' or '${SUBSCRIPTION}'`);
    }
    // The procedure's own slice of the pipeline; router and unit levels are
    // merged in front of these when the router is built.
    this.hooks = ownHooks(options);
    // The procedure's level of the validator and serializer settings; the
    // host's, the router's and the unit's sit above it (src/rpc/settings.js).
    // Where its queue stands is said with the queue.
    if (options.queueBefore !== undefined) {
      throw new ConfigError('procedure() queueBefore is queue: { before } here');
    }
    checkKeys(options, PROCEDURE_KEYS, 'procedure()', true);
    checkKeys(queue, QUEUE_KEYS, 'procedure() queue');
    const queueBefore = queuePlaceOf(queue?.before, 'queue.before', 'procedure()');
    const settings = settingsOf(options, 'procedure()');
    this.settings = queueBefore === undefined ? settings : Object.freeze({ ...settings, queueBefore });
    this.handler = handler;
    this.access = access;
    // The procedure's level of the per-call auth policy, as written; the
    // router puts the unit's and its own in front of it, the host the
    // server's, and the host's gate checks every level when it is built.
    this.auth = auth ?? null;
    // A public procedure is checked by nothing, so a policy on one would be
    // a requirement that quietly does not hold.
    if (access === 'public' && this.auth !== null) {
      throw new ConfigError("procedure() auth cannot be set on an access: 'public' procedure");
    }
    this.input = input;
    this.output = output;
    // Milliseconds a timer can hold, or 0 for none: anything else became a
    // deadline of NaN (never) or of one millisecond with a warning per call.
    if (!(typeof timeout === 'number' && timeout >= 0 && timeout < 2 ** 31)) {
      throw new ConfigError('procedure: timeout must be a number of milliseconds from 0 to 2^31 - 1');
    }
    this.timeout = timeout;
    this.meta = meta;
    this.signature = signature;
    this.http = normalizeHttp(http);
    this.schema = normalizeSchema(schema, 'procedure()');
    // One declarative source of truth per direction: a schema beside a
    // programmatic validator would leave "which one ran?" ambiguous.
    if (this.schema && (input || output)) {
      throw new ConfigError('procedure() schema and input/output are mutually exclusive');
    }
    if (queue && !(Number.isInteger(queue.concurrency) && queue.concurrency > 0)) {
      throw new ConfigError('procedure() queue.concurrency must be a positive integer');
    }
    // A subscription lives until it is cancelled, so both of these would
    // mean something different from what they mean for a call — and quietly
    // meaning something else is worse than refusing.
    if (this.kind === SUBSCRIPTION && (queue || timeout)) {
      throw new ConfigError('procedure.subscription() does not support queue or timeout');
    }
    // A subscription is already refused on plain HTTP (400), so an HTTP
    // route mapping could never mean anything for one.
    if (this.kind === SUBSCRIPTION && this.http) {
      throw new ConfigError('procedure.subscription() does not support http');
    }
    this.semaphore = queue ? new Semaphore(queue) : null;
    // A queue-consumer procedure's delivery policy (see the unit's reserved
    // `consumes` key). Plain data, shape-checked here; the broker binding
    // owns what the values mean.
    if (consume !== null && (typeof consume !== 'object' || Array.isArray(consume))) {
      throw new ConfigError('procedure() consume must be an object');
    }
    if (consume && (this.kind === SUBSCRIPTION || this.http)) {
      throw new ConfigError('procedure() consume cannot be combined with a subscription or an http mapping');
    }
    this.consume = consume ? Object.freeze({ ...consume }) : null;
    // Where its handler runs: in a group of threads of its host's `workers`
    // (bindHost), or here for null.
    this.worker = worker === false ? null : worker;
  }

  get subscription() {
    return this.kind === SUBSCRIPTION;
  }

  /**
   * The value stream behind `{type:'subscribe'}`. Input validation and the
   * per-value output validation happen here, so a subscription gets the same
   * guarantees a call does; `lastEventId` and `signal` reach the handler as
   * its third argument.
   */
  async *subscribe(context, args, options = {}, hooks = EMPTY_HOOKS, compiled = null, call = null) {
    if (this.kind !== SUBSCRIPTION) {
      throw new WrpcError('Not a subscription', { code: 400, expose: true });
    }
    // A router's plan says which checks run (src/rpc/settings.js); without
    // one — a procedure driven by hand — the input is checked and the
    // output is not, the defaults of every level.
    const inputValidator = compiled === null ? this.input : compiled.input;
    const outputValidator = compiled === null ? null : compiled.output;
    const extra = call === null ? undefined : call.extra;
    if (hooks.preValidation.length > 0) await runHooks(hooks.preValidation, context, args, extra);
    let input = args;
    if (inputValidator) {
      try {
        const checked = runValidator(inputValidator, args, context);
        input = checked && typeof checked.then === 'function' ? await checked : checked;
      } catch (error) {
        throw new WrpcError(`Invalid arguments: ${error.message}`, {
          code: 400,
          details: error.details,
          expose: true,
          cause: error,
        });
      }
    }
    if (call !== null) {
      call.args = input;
      const asked = call.rights === null ? null : call.rights.authorize(input, extra);
      if (asked !== null) await asked;
      if (isGivenUp(context)) return;
    }
    if (hooks.preHandler.length > 0) await runHooks(hooks.preHandler, context, input, extra);
    if (call !== null) call.start();
    const run = compiled === null ? null : compiled.run;
    const source = run === null ? this.handler(context, input, options) : run(context, input, options);
    if (!source || typeof source[Symbol.asyncIterator] !== 'function') {
      throw new WrpcError('Subscription handler must return an async iterable', { code: 500, expose: true });
    }
    const shaped = hooks.preSerialization.length > 0;
    for await (const value of source) {
      if (!outputValidator && !shaped) {
        yield value;
        continue;
      }
      // Shape and validate the payload, not the tracking wrapper: a hook and
      // an output schema are about what the client receives, not about how it
      // is labelled.
      let payload = isTracked(value) ? value.data : value;
      if (shaped) {
        call?.writes('data');
        payload = await runShaping(hooks.preSerialization, context, payload, extra);
      }
      if (outputValidator) {
        try {
          const checked = runValidator(outputValidator, payload);
          payload = checked && typeof checked.then === 'function' ? await checked : checked;
        } catch (error) {
          throw invalidResult(error, 'subscription value');
        }
      }
      yield isTracked(value) ? tracked(value.id, payload) : payload;
    }
  }

  // Queue wait, measured once and in one place. Without it the time a call
  // spends waiting for a slot is folded invisibly into `rpc.server.duration`,
  // so a saturated queue and a slow handler look identical — and they are
  // opposite problems with opposite fixes (raise the queue vs. fix the
  // handler).
  async #acquire(context, deadline) {
    const otel = context.client?.otel;
    // Nothing listening: no clock reads, no counter traffic.
    const started = otel?.enabled ? Date.now() : 0;
    if (started > 0) otel.recordQueue(1);
    // The deadline bounds the wait too: a call queued behind a hung handler
    // used to wait for the slot whatever its timeout said, and only then
    // learn it was late.
    const waitMs = deadline > 0 ? Math.max(1, deadline - Date.now()) : 0;
    let entered = false;
    try {
      // Abort-aware: a queued waiter whose caller cancelled or disconnected
      // leaves the queue instead of taking a slot later.
      entered = await this.semaphore.enter(context.signal ?? null, waitMs);
    } catch (error) {
      if (started > 0) otel.recordQueue(-1);
      throw new WrpcError(error.message, { code: 503, expose: true, cause: error });
    }
    if (started > 0) otel.recordQueue(-1, Date.now() - started);
    if (!entered) throw expired();
    // A slot taken just as the deadline passed goes back.
    if (deadline > 0 && Date.now() >= deadline) {
      this.semaphore.leave();
      throw expired();
    }
  }

  // A slot of the queue, and the word that whoever waited for it may still
  // have it (the policy's `afterQueue`); one that may not gives it back.
  async #enter(context, deadline, rights, slot) {
    await this.#acquire(context, deadline);
    slot.take();
    if (rights === null) return;
    const asked = rights.afterQueue();
    if (asked !== null) await asked;
  }

  // How many milliseconds one call has, 0 for no deadline. `budget` is the
  // CALLER's (the packet's optional `timeout` field — CallOptions.timeout,
  // the gRPC-deadline shape). It can only SHORTEN the procedure's own limit,
  // never widen it: the procedure's timeout is the server's protection, the
  // caller's budget is a courtesy — no point doing work whose answer nobody
  // awaits.
  limitOf(budget) {
    const cap = this.timeout > 0 ? this.timeout : 0;
    return budget > 0 && (cap === 0 || budget < cap) ? budget : cap;
  }

  // The procedure's deadline starts NOW, its hooks and the wait in its queue
  // included: a caller that waited 900 ms of a 1000 ms timeout there has 100
  // ms left, not a fresh 1000 — overload must not do work for callers that
  // already gave up — and a hook that never settles is a 408 like a handler
  // that does not.
  //
  // `call`: what the phases of this invocation share (src/lifecycle.js), null
  // where it has no hooks.
  invoke(context, args, hooks = EMPTY_HOOKS, compiled = null, budget = 0, call = null) {
    const limit = this.limitOf(budget);
    const slot = this.semaphore === null ? null : new Slot(this.semaphore, context.signal ?? null);
    if (limit === 0) return this.#invoke(context, args, hooks, compiled, 0, call, slot);
    const work = this.#invoke(context, args, hooks, compiled, Date.now() + limit, call, slot);
    const answer = timeoutRace(work, limit);
    if (slot !== null) answer.catch(() => slot.giveUp());
    if (this.http === null) return answer;
    // An endpoint may answer a stream, and past the deadline nobody takes it.
    return answer.catch((error) => {
      work.then((result) => discard(streamOf(result)), noop);
      throw error;
    });
  }

  async #invoke(context, args, hooks, compiled, deadline, call, slot) {
    if (this.kind === SUBSCRIPTION) {
      throw new WrpcError('This procedure is a subscription: use {type:"subscribe"}', { code: 400, expose: true });
    }
    // Where this call waits for its slot of the queue (`queue.before`): a
    // wait costs what the phases before it took, for as long as it lasts.
    const queued = slot === null ? null : (compiled?.settings ?? this.settings).queueBefore;
    const extra = call === null ? undefined : call.extra;
    const rights = call === null ? null : call.rights;
    let isEntered = false;
    try {
      const inputValidator = compiled === null ? this.input : compiled.input;
      const outputValidator = compiled === null ? null : compiled.output;
      if (queued === 'preValidation') {
        await this.#enter(context, deadline, rights, slot);
        isEntered = true;
      }
      if (hooks.preValidation.length > 0) {
        await runHooks(hooks.preValidation, context, args, extra);
        if (isOver(context, deadline)) return undefined;
      }
      if (inputValidator) {
        try {
          const checked = runValidator(inputValidator, args, context);
          args = checked && typeof checked.then === 'function' ? await checked : checked;
        } catch (error) {
          throw new WrpcError(`Invalid arguments: ${error.message}`, {
            code: 400,
            details: error.details,
            expose: true,
            cause: error,
          });
        }
      }
      if (call !== null) call.args = args;
      if (queued === 'authorize') {
        await this.#enter(context, deadline, rights, slot);
        isEntered = true;
      }
      if (rights !== null) {
        const asked = rights.authorize(args, extra);
        if (asked !== null) await asked;
        if (isOver(context, deadline)) return undefined;
      }
      // The default, and what a procedure driven by hand resolves nothing to.
      if (queued !== null && !isEntered && queued !== 'handler') {
        await this.#enter(context, deadline, rights, slot);
        isEntered = true;
        if (isOver(context, deadline)) return undefined;
      }
      if (hooks.preHandler.length > 0) {
        await runHooks(hooks.preHandler, context, args, extra);
        if (isOver(context, deadline)) return undefined;
      }
      if (queued !== null && !isEntered) await this.#enter(context, deadline, rights, slot);
      // A validator may take its time as well.
      if (isOver(context, deadline)) return undefined;
      // Given back already: the timer of the deadline was a little early.
      if (slot !== null && !slot.start()) throw expired();
      if (call !== null) call.start();
      // Called directly rather than through Promise.resolve().then(): the
      // handler starts now instead of a microtask later, and a synchronous
      // throw becomes the rejection it would have been (bench/bench.js).
      let invocation = null;
      try {
        const run = compiled === null ? null : compiled.run;
        invocation = Promise.resolve(run === null ? this.handler(context, args) : run(context, args));
      } catch (error) {
        invocation = Promise.reject(error);
      }
      if (slot !== null) {
        // The queue slot is held until the HANDLER settles: a timeout
        // rejects the caller but cannot cancel the handler, and freeing
        // the slot early would break the concurrency guarantee.
        const release = () => slot.release();
        invocation.then(release, release);
      }
      const result = await invocation;
      // An error a handler answers rather than throws is a failure too, and
      // no result to shape, check or serialize.
      if (isError(result)) throw result;
      // Nobody waits for it any more: nothing to shape or to check.
      if (isGivenUp(context)) return void (this.http === null || discard(streamOf(result)));
      if (call !== null) call.writes('result');
      const isShaped = hooks.preSerialization.length > 0 && call?.head.type !== 'event';
      if (!isShaped && !outputValidator) return result;
      const stream = this.http === null ? null : streamOf(result);
      let shaped = null;
      try {
        shaped = await this.#shape(context, result, isShaped ? hooks.preSerialization : null, outputValidator, extra);
      } finally {
        if (shaped !== stream) discard(stream);
      }
      return shaped;
    } finally {
      // The handler never ran — refused, invalid, cancelled.
      if (slot !== null) slot.giveUp();
    }
  }

  // The result as its preSerialization hooks and its output check leave it.
  async #shape(context, answer, shaping, outputValidator, extra) {
    let result = answer;
    // A preSerialization hook that returns something replaces the result;
    // one that returns undefined leaves it alone. Runs BEFORE the output
    // check, so what the hook shaped is what the schema checks — and what
    // the serializer writes, past this method, in the dispatcher. An event
    // answers nothing, and has nothing to serialize.
    if (shaping !== null) result = await runShaping(shaping, context, result, extra);
    // Off unless a level turned it on (`validation: { output: true }`): a
    // serializer shapes a result, and checking one is a choice, as in
    // fastify.
    if (outputValidator) {
      try {
        const checked = runValidator(outputValidator, result);
        result = checked && typeof checked.then === 'function' ? await checked : checked;
      } catch (error) {
        throw invalidResult(error, 'procedure result');
      }
    }
    return result;
  }
}

class Router {
  // unit -> Map(version -> { methods: Map(name -> Procedure),
  //                          events:  Map(name -> Procedure),
  //                          hooks:   { phase: [fns] } })
  #units = new Map();
  #hooks;
  // Procedure -> frozen { phase: frozen [fns] }, the flattened pipeline the
  // dispatcher walks. Kept on the ROUTER, not the procedure: the same
  // Procedure instance may be registered in several routers (merge reuses
  // them), each with different router-level hooks.
  #chains = new Map();
  // The declarative REST table: a segment trie over every procedure's
  // `http` mapping. Per-router like #chains (merge reuses Procedures), and
  // rebuilt whenever the unit set changes. `null` until a mapping exists,
  // so routers without REST pay one null check.
  #rest = null;
  // The router's level of the validator and serializer settings
  // (src/rpc/settings.js), and per procedure the levels it was defined
  // under: `{ router, unit }` — `router` is null for a procedure defined
  // here, the level of the router it came from for one merge() carried
  // over. Per-router like #chains: merge() shares Procedure instances.
  #settings = EMPTY_SETTINGS;
  #origins = new Map();
  // The same for every `emits` entry, by its wire name ('chat/message',
  // 'chat.v1/message'): `{ router, unit, own, schema }`.
  #eventOrigins = new Map();
  // What the settings compiled into: Procedure -> { input, output,
  // serialize }, and wire name -> the serializer of an outbound event.
  #compiled = new Map();
  #eventSerializers = new Map();
  // wire name -> the check of an ask's answer (`emits.<e>.schema.returns`),
  // where the event's levels keep the input check on.
  #answerValidators = new Map();
  // wire name -> the `codec` settings an outbound event is sent and
  // published under, and the ones of an event no `emits` entry declares:
  // read once a publish (`eventCodec`), so resolved when the router is built.
  #eventCodecs = new Map();
  #defaultCodec = null;
  // Labels of procedures whose schema needs a validator compiler that no
  // level gave: a router may still be bound to a host that gives one
  // (bindHost), and one that is not is refused there.
  #missing = [];
  // The host this router was bound to (bindHost): its level of the settings
  // and its hooks, above the router's own. null for a router on its own.
  // The threads its host gives the procedures with `worker` to (bindHost).
  #workers = null;
  #host = null;
  // `strict: true`: a schema needs its compiler at the router's own levels,
  // refused when the router is built rather than when a host binds it.
  #strict = false;
  // How many times the set of units was built: what a cache keyed by this
  // router (the agreements of src/rpc/payloads.js) is held to.
  #epoch = 0;
  #connectionHooks = null;
  // The host's and the router's own levels: the pipeline of a call no
  // procedure answers.
  #rootHooks = EMPTY_HOOKS;
  // Whether any chain has a preParsing hook: a host then reads its packets
  // with their payloads left raw (src/raw.js).
  #parsesRaw = false;
  // The rest.version strategy; `#rest` is taken by the trie above.
  #restOptions = null;
  // The router's level of the auth policy, and per procedure the levels
  // above the server's (levelsOf). Per-router like #chains: merge() shares
  // Procedure instances, and each keeps the levels of the router it was
  // defined in.
  #auth = null;
  #levels = new Map();
  #hasAuth = false;

  constructor(definition = {}, options = {}) {
    checkKeys(options, ROUTER_KEYS, 'defineRouter');
    this.#hooks = normalizeHooks(options.hooks, ROUTER_PHASES, 'defineRouter');
    const auth = options.auth ?? null;
    this.#auth = auth === null ? null : authLevel('router', auth, 'defineRouter');
    this.#hasAuth = this.#auth !== null;
    this.#settings = settingsOf(options, 'defineRouter');
    if (options.strict !== undefined && typeof options.strict !== 'boolean') {
      throw new ConfigError('defineRouter: strict must be a boolean');
    }
    this.#strict = options.strict === true;
    this.#restOptions = normalizeRestOptions(options.rest);
    const unitKeys = Object.keys(definition);
    for (let i = 0; i < unitKeys.length; i++) this.#addUnit(unitKeys[i], definition[unitKeys[i]]);
    this.#rebuildChains();
  }

  /**
   * Adds a unit after construction — how the fastify adapter's mirror
   * feature lands units discovered at onReady, when the router already
   * exists. Refuses a unit key that is already registered (merge() is the
   * tool for combining routers). Returns the router.
   */
  addUnit(unitKey, definition) {
    const parts = String(unitKey).split('.');
    const version = parts.length > 1 ? parts[1] : DEFAULT_VERSION;
    if (this.#units.get(parts[0])?.has(version)) {
      throw new ConfigError(`addUnit: unit '${unitKey}' is already registered`);
    }
    this.#addUnit(unitKey, definition);
    this.#rebuildChains();
    if (this.#host !== null) this.#refuseMissing();
    return this;
  }

  /** Adds a router-level hook after construction. Returns the router. */
  addHook(name, fn) {
    if (!ROUTER_PHASES.includes(name)) {
      throw new ConfigError(`addHook: unknown hook phase '${name}'`);
    }
    if (typeof fn !== 'function') throw new ConfigError('addHook: the hook must be a function');
    this.#hooks[name] = [...this.#hooks[name], fn];
    this.#rebuildChains();
    return this;
  }

  /**
   * A copy of this router bound to its host: the host's level of the
   * settings (`validatorCompiler`, `serializerCompiler`, `validation`,
   * `serializer`) under every other level, and its hooks in front of every
   * other level's. What RpcServer and PeerHost dispatch against. Throws a
   * ConfigError for a schema whose validation no level can compile, and for
   * a procedure of a group of threads where there is no `workers` to run it.
   */
  bindHost({ settings = EMPTY_SETTINGS, hooks = null, workers = null } = {}, label = 'host') {
    const bound = new Router({}, { hooks: this.#hooks, rest: this.#restOptions ?? undefined });
    bound.#settings = this.#settings;
    bound.#strict = this.#strict;
    bound.#auth = this.#auth;
    bound.#hasAuth = this.#hasAuth;
    bound.#workers = workers;
    bound.#host = Object.freeze({ settings, hooks: normalizeHooks(hooks, ROUTER_PHASES, label) });
    this.#addUnitsTo(bound, false);
    bound.#rebuildChains();
    bound.#refuseMissing();
    return bound;
  }

  #refuseMissing() {
    if (this.#missing.length === 0) return;
    const where =
      this.#host === null && this.#strict
        ? "at the router's levels (strict) — pass validatorCompiler to defineRouter, the unit or the procedure"
        : 'at any level — pass validatorCompiler to the server, defineRouter, the unit or the procedure';
    throw new ConfigError(
      `Router: ${this.#missing[0]} declares schema validation but no validatorCompiler was given ${where}`,
    );
  }

  /** Counts up whenever the router's units change (`addUnit`): what a cache of what it holds is checked by. */
  get epoch() {
    return this.#epoch;
  }

  /** The flattened pipeline for one procedure (host + router + unit + procedure). */
  hooksFor(proc) {
    return this.#chains.get(proc) ?? EMPTY_HOOKS;
  }

  /** The pipeline of a call to a method nothing answers (404): the host's and the router's hooks. */
  get rootHooks() {
    return this.#rootHooks;
  }

  /** True when any procedure, feed or event has a preParsing hook: its payload is handed on as it arrived. */
  get parsesRaw() {
    return this.#parsesRaw;
  }

  /**
   * What `false` took back of the phases that stand in front of a handler —
   * `unit/method: phase, phase` each — where a level above had one: a guard
   * that does not run is worth a line when the host starts.
   */
  disabledHooks() {
    const found = [];
    for (const { unitKey, entry } of unitVersions(this.#units)) {
      for (const method of entry.methods) this.#disabledIn(found, entry, method[1], `${unitKey}/${method[0]}`);
      for (const event of entry.events) this.#disabledIn(found, entry, event[1], `${unitKey}/on.${event[0]}`);
      for (const one of entry.consumes) this.#disabledIn(found, entry, one[1], `${unitKey}/consumes.${one[0]}`);
    }
    return found;
  }

  #disabledIn(found, entry, proc, label) {
    const phases = [];
    for (let i = 0; i < GUARD_PHASES.length; i++) {
      const levels = this.#levelHooks(entry, proc, GUARD_PHASES[i]);
      const at = levels.lastIndexOf(false);
      let taken = false;
      for (let j = 0; j < at && !taken; j++) taken = levels[j] !== false;
      if (taken) phases.push(GUARD_PHASES[i]);
    }
    if (phases.length > 0) found.push(`${label}: ${phases.join(', ')}`);
  }

  /**
   * The plan for one procedure: `{ input, output, serialize, settings, run }`
   * — the checks its levels turned on, compiled, the serializer of its
   * result, and what runs instead of its handler — or null for a procedure this router does not hold.
   */
  compiledFor(proc) {
    return this.#compiled.get(proc) ?? null;
  }

  /** The serializer of an outbound event's data (`emits.<e>.schema.data`), by its wire name, or null. */
  eventSerializer(name) {
    if (this.#eventSerializers.size === 0) return null;
    return this.#eventSerializers.get(name) ?? null;
  }

  /**
   * The check of an ask's answer (`emits.<e>.schema.returns`), by the event's
   * wire name: `(answer) => answer`, or a WrpcError 400 thrown — or null.
   */
  answerValidator(name) {
    if (this.#answerValidators.size === 0) return null;
    return this.#answerValidators.get(name) ?? null;
  }

  /** One procedure's effective settings, after every level (src/rpc/settings.js). */
  settingsFor(proc) {
    // Resolved when the router was built: a REST request and a payload's
    // agreement read the plan, never the levels again (232 ns a request).
    return this.#compiled.get(proc)?.settings ?? resolveSettings(this.#levelsOf(proc));
  }

  /** One procedure's levels of the auth policy above the server's, top first. */
  authFor(proc) {
    return this.#levels.get(proc)?.levels ?? EMPTY_LIST;
  }

  /** True when any level of this router — its own, a unit's, a procedure's — set `auth`. */
  get hasAuth() {
    return this.#hasAuth;
  }

  /** Every procedure with a level of the auth policy: `{ label, levels }` each — what a gate checks up front. */
  authLevels() {
    return this.#levels.values();
  }

  #setLevels(proc, unitAuth, label) {
    const levels = levelsOf(this.#auth, unitAuth, proc, label);
    if (levels === null) return;
    this.#levels.set(proc, levels);
    this.#hasAuth = true;
  }

  /** True when any procedure compiled a response serializer. */
  get hasSerializers() {
    for (const artifacts of this.#compiled.values()) {
      if (artifacts.serialize) return true;
    }
    return this.#eventSerializers.size > 0;
  }

  /** The host's and the router's connection lifecycle hooks, consumed by the host. */
  get connectionHooks() {
    return this.#connectionHooks;
  }

  // Put together once, when the router is built or bound: a host reads
  // them for every connection it attaches.
  #connectionHooksOf() {
    const host = this.#host?.hooks;
    if (!host) return { onConnect: this.#hooks.onConnect, onDisconnect: this.#hooks.onDisconnect };
    return {
      onConnect: host.onConnect.concat(this.#hooks.onConnect),
      onDisconnect: host.onDisconnect.concat(this.#hooks.onDisconnect),
    };
  }

  #rebuildChains() {
    this.#epoch++;
    this.#connectionHooks = this.#connectionHooksOf();
    this.#chains = new Map();
    for (const versions of this.#units.values()) {
      for (const entry of versions.values()) {
        for (const proc of entry.methods.values()) this.#chains.set(proc, this.#chainFor(entry, proc));
        for (const proc of entry.events.values()) this.#chains.set(proc, this.#chainFor(entry, proc));
        for (const proc of entry.consumes.values()) this.#chains.set(proc, this.#chainFor(entry, proc));
      }
    }
    this.#parsesRaw = false;
    for (const chain of this.#chains.values()) if (chain.preParsing.length > 0) this.#parsesRaw = true;
    this.#rootHooks = this.#chainOf(null, null, ROOT_PHASES);
    this.#rebuildRest();
    this.#rebuildCompiled();
  }

  // Top first: the host's, this router's, the router a merge() carried the
  // procedure from, its unit's, its own.
  #levelsOf(proc) {
    const origin = this.#origins.get(proc);
    return [
      this.#host?.settings ?? EMPTY_SETTINGS,
      this.#settings,
      origin?.router ?? EMPTY_SETTINGS,
      origin?.unit ?? EMPTY_SETTINGS,
      proc.settings ?? EMPTY_SETTINGS,
    ];
  }

  // Schemas compile ONCE, when the router is built or bound. A procedure
  // whose schema needs a validator no level compiles is noted, and a host
  // refuses the router (bindHost): an unenforced schema is an authorization
  // bug waiting to be found.
  #rebuildCompiled() {
    this.#compiled = new Map();
    this.#missing = [];
    for (const { unitKey, entry } of unitVersions(this.#units)) {
      for (const method of entry.methods) this.#compileInto(method[1], `${unitKey}/${method[0]}`);
      for (const event of entry.events) this.#compileInto(event[1], `${unitKey}/on.${event[0]}`);
      for (const consumer of entry.consumes) this.#compileInto(consumer[1], `${unitKey}/consumes.${consumer[0]}`);
    }
    this.#eventSerializers = new Map();
    this.#answerValidators = new Map();
    this.#eventCodecs = new Map();
    this.#defaultCodec = resolveSettings([this.#host?.settings ?? EMPTY_SETTINGS, this.#settings]).codec;
    for (const entry of this.#eventOrigins) {
      const name = entry[0];
      const origin = entry[1];
      const serialize = this.#eventSerializerFor(name, origin);
      if (serialize !== null) this.#eventSerializers.set(name, serialize);
      const check = this.#answerValidatorFor(name, origin);
      if (check !== null) this.#answerValidators.set(name, check);
      this.#eventCodecs.set(name, this.#eventSettings(origin).codec);
    }
    if (this.#strict) this.#refuseMissing();
  }

  #compileInto(proc, label) {
    this.#compiled.set(proc, this.#compileFor(proc, label, resolveSettings(this.#levelsOf(proc))));
  }

  /**
   * The plan of one procedure under compilers of its host's own — a fastify
   * route whose instance validates and serializes (`routeCompilers`) — its
   * levels' switches as they are.
   */
  planWith(proc, label, { validatorCompiler = null, serializerCompiler = null }) {
    const settings = { ...this.settingsFor(proc) };
    if (validatorCompiler !== null) settings.validatorCompiler = validatorCompiler;
    if (serializerCompiler !== null) settings.serializerCompiler = serializerCompiler;
    return this.#compileFor(proc, label, settings);
  }

  #compileFor(proc, label, settings) {
    const schema = proc.schema;
    const plan = { input: null, output: null, serialize: null, settings, run: this.#runnerOf(proc, label) };
    if (!schema) {
      // A programmatic validator is the procedure's own; the switches say
      // whether it runs.
      if (settings.input) plan.input = proc.input;
      if (settings.output) plan.output = proc.output;
      return Object.freeze(plan);
    }
    const hasInput =
      schema.params !== undefined ||
      schema.querystring !== undefined ||
      schema.body !== undefined ||
      schema.headers !== undefined;
    const success = successResponse(proc);
    const validates = (hasInput && settings.input) || (success !== null && settings.output);
    if (validates && settings.validatorCompiler === null) {
      this.#missing.push(label);
      return Object.freeze(plan);
    }
    if (hasInput && settings.input) plan.input = compileInput(settings.validatorCompiler, proc, schema, label);
    if (success !== null && settings.output) {
      plan.output = compileOutput(settings.validatorCompiler, proc, success, label);
    }
    if (success !== null && settings.serializer && settings.serializerCompiler !== null) {
      plan.serialize = compileSerializer(settings.serializerCompiler, proc, success, label);
    }
    return Object.freeze(plan);
  }

  // What runs in the place of the handler, or null for the handler itself.
  #runnerOf(proc, label) {
    if (proc.worker === null || this.#host === null) return null;
    if (this.#workers !== null) return this.#workers.runner(proc, label);
    throw new ConfigError(`${label}: a procedure with worker needs a host with workers (@alexify/wrpc/worker)`);
  }

  #eventSettings(origin) {
    return resolveSettings([
      this.#host?.settings ?? EMPTY_SETTINGS,
      this.#settings,
      origin.router ?? EMPTY_SETTINGS,
      origin.unit,
      origin.own,
    ]);
  }

  #eventSerializerFor(name, origin) {
    if (origin.schema === null || origin.schema.data === undefined) return null;
    const settings = this.#eventSettings(origin);
    if (!settings.serializer || settings.serializerCompiler === null) return null;
    const input = { schema: origin.schema.data, target: name };
    return compileWith(settings.serializerCompiler, input, `emits ${name}`, 'schema.data');
  }

  // An ask's answer is what a peer sends: checked like a call's input, under
  // the event's `validation.input` (on by default), against `schema.returns`.
  #answerValidatorFor(name, origin) {
    if (origin.schema === null || origin.schema.returns === undefined) return null;
    const settings = this.#eventSettings(origin);
    if (!settings.input) return null;
    if (settings.validatorCompiler === null) {
      this.#missing.push(`emits ${name}`);
      return null;
    }
    const words = { target: name, label: `emits ${name}`, what: 'schema.returns', named: 'Invalid answer' };
    return compileValue(settings.validatorCompiler, origin.schema.returns, words);
  }

  // The trie — one tree per HTTP verb, the find-my-way shape, so
  // `POST /projects/:orgId` and `GET /projects/:id` coexist the way they
  // do in fastify. A node is { static: Map(segment -> node),
  // param: { name, node } | null, terminal: route | null }. Static beats
  // param on match; within one verb a duplicate path or two different
  // param names at one position are build-time conflicts, reported with
  // both procedures' addresses.
  #rebuildRest() {
    this.#rest = buildRestTrees(this.#units, this.#restOptions);
  }

  // One phase of a procedure's levels, top first, as they were given: a
  // `false` stays where it was said.
  #levelHooks(entry, proc, phase) {
    return [
      ...(this.#host?.hooks[phase] ?? EMPTY_LIST),
      ...this.#hooks[phase],
      ...(entry?.hooks?.[phase] ?? EMPTY_LIST),
      ...(proc?.hooks[phase] ?? EMPTY_LIST),
    ];
  }

  #chainFor(entry, proc) {
    return this.#chainOf(entry, proc, INVOCATION_PHASES);
  }

  // Nothing at any level is EMPTY_HOOKS itself: what a host asks before it
  // makes anything for hooks.
  #chainOf(entry, proc, phases) {
    let chain = null;
    for (let i = 0; i < phases.length; i++) {
      const levels = this.#levelHooks(entry, proc, phases[i]);
      const hooks = levels.slice(levels.lastIndexOf(false) + 1);
      if (hooks.length === 0) continue;
      chain ??= { ...EMPTY_HOOKS };
      chain[phases[i]] = Object.freeze(hooks);
    }
    return chain === null ? EMPTY_HOOKS : Object.freeze(chain);
  }

  #addUnit(unitKey, definition) {
    const parts = unitKey.split('.');
    const unit = parts[0];
    const rawVersion = parts[1];
    // A silent split would truncate 'unit.v1.2' into unit.v1 and merge
    // colliding registrations — reject anything but 'unit' / 'unit.vN'.
    // The vN pattern is the whole version syntax: 'auth.1' is invalid.
    if (
      !unit ||
      parts.length > 2 ||
      (rawVersion !== undefined && !VERSION_TOKEN.test(rawVersion)) ||
      typeof definition !== 'object' ||
      definition === null
    ) {
      throw new ConfigError(`Invalid router unit definition: ${unitKey} (a unit key is 'unit' or 'unit.vN')`);
    }
    const version = rawVersion ?? DEFAULT_VERSION;
    let versions = this.#units.get(unit);
    if (!versions) {
      versions = new Map();
      this.#units.set(unit, versions);
    }
    let entry = versions.get(version);
    if (!entry) {
      entry = { methods: new Map(), events: new Map(), consumes: new Map(), emits: null, hooks: null };
      versions.set(version, entry);
    }
    // Read before the methods: their levels include them, whatever order
    // the definition lists its keys in.
    const unitAuth = Object.hasOwn(definition, AUTH_KEY) ? unitAuthOf(unitKey, definition[AUTH_KEY]) : null;
    const unitSettings = settingsOf(definition, unitKey, { unit: true });
    const names = Object.keys(definition);
    for (let i = 0; i < names.length; i++) {
      const name = names[i];
      const value = definition[name];
      if (name === AUTH_KEY || SETTING_KEYS.includes(name)) continue;
      if (name === EVENTS_KEY) {
        this.#addEvents(unitKey, entry.events, value, unitAuth, unitSettings);
        continue;
      }
      if (name === CONSUMES_KEY) {
        this.#addConsumers(unitKey, entry.consumes, value, unitAuth, unitSettings);
        continue;
      }
      if (name === EMITS_KEY) {
        if (typeof value !== 'object' || value === null || Array.isArray(value)) {
          throw new ConfigError(`Router definition ${unitKey}.emits must be an object of event descriptors`);
        }
        entry.emits = entry.emits ? { ...entry.emits, ...value } : { ...value };
        this.#addEmits(unitKey, value, unitSettings);
        continue;
      }
      if (name === HOOKS_KEY) {
        const unitHooks = normalizeHooks(value, INVOCATION_PHASES, `${unitKey}.hooks`, true);
        entry.hooks = entry.hooks ? concatHooks(entry.hooks, unitHooks, INVOCATION_PHASES) : unitHooks;
        continue;
      }
      const label = `${unitKey}/${name}`;
      const proc = rejectConsume(toProcedure(value, unitKey, name), label);
      entry.methods.set(name, proc);
      this.#setLevels(proc, unitAuth, label);
      this.#origins.set(proc, { router: null, unit: unitSettings });
    }
  }

  #addEmits(unitKey, emits, unitSettings) {
    const names = Object.keys(emits);
    for (let i = 0; i < names.length; i++) {
      const descriptor = emits[names[i]];
      const label = `${unitKey}.emits.${names[i]}`;
      const isObject = typeof descriptor === 'object' && descriptor !== null;
      this.#eventOrigins.set(`${unitKey}/${names[i]}`, {
        router: null,
        unit: unitSettings,
        own: isObject ? settingsOf(descriptor, label) : EMPTY_SETTINGS,
        schema: isObject ? eventSchemaOf(descriptor, label) : null,
        // The schemas a typed payload of the event is written by: its data
        // and an ask's answer, where the entry gives them as schemas
        // protoarray reads (a metaschema Schema: protocol.md#typed-payloads).
        data: isObject && isTypable(descriptor.data) ? descriptor.data : null,
        returns: isObject && isTypable(descriptor.returns) ? descriptor.returns : null,
      });
    }
  }

  #addConsumers(unitKey, consumes, definition, unitAuth, unitSettings) {
    if (typeof definition !== 'object' || definition === null || Array.isArray(definition)) {
      throw new ConfigError(`Router definition ${unitKey}.consumes must be an object of consumer procedures`);
    }
    const names = Object.keys(definition);
    for (let i = 0; i < names.length; i++) {
      const name = names[i];
      const proc = toProcedure(definition[name], unitKey, `consumes.${name}`);
      if (proc.subscription) {
        throw new ConfigError(`Router definition ${unitKey}.consumes.${name} cannot be a subscription`);
      }
      consumes.set(name, proc);
      this.#setLevels(proc, unitAuth, `${unitKey}/consumes.${name}`);
      this.#origins.set(proc, { router: null, unit: unitSettings });
    }
  }

  // Event handlers reuse Procedure: an inbound event is a call that never
  // answers, so access control, input validation and queueing come for free.
  #addEvents(unitKey, events, definition, unitAuth, unitSettings) {
    if (typeof definition !== 'object' || definition === null) {
      throw new ConfigError(`Router definition ${unitKey}.on must be an object of event handlers`);
    }
    const names = Object.keys(definition);
    for (let i = 0; i < names.length; i++) {
      const name = names[i];
      const label = `${unitKey}/on.${name}`;
      const proc = rejectConsume(toProcedure(definition[name], unitKey, `on.${name}`), label);
      events.set(name, proc);
      this.#setLevels(proc, unitAuth, label);
      this.#origins.set(proc, { router: null, unit: unitSettings });
    }
  }

  /**
   * What a typed payload of `key` (protocol.md#typed-payloads) is written
   * by — `{ source, codec, enabled }`: the schema its level declared, the
   * codec settings resolved for it and whether they type this part — or
   * null where the router holds no such payload, or none protoarray reads.
   */
  payloadSource(key) {
    if (typeof key !== 'string' || key[1] !== ':') return null;
    const part = key[0];
    const slash = key.indexOf('/', 2);
    if (slash < 0) return null;
    const unitName = key.slice(2, slash);
    const name = key.slice(slash + 1);
    const dot = unitName.indexOf('.');
    const unit = dot < 0 ? unitName : unitName.slice(0, dot);
    const version = dot < 0 ? DEFAULT_VERSION : unitName.slice(dot + 1);
    let source = null;
    let codec = null;
    let enabled = false;
    if (part === 'a' || part === 'r' || part === 'd') {
      const proc = this.getProcedure(unit, version, name);
      if (proc === null) return null;
      if (part !== 'a' && (part === 'd') !== Boolean(proc.subscription)) return null;
      codec = this.settingsFor(proc).codec;
      source = part === 'a' ? proc.input : proc.output;
      if (part === 'a') enabled = codec.args;
      else enabled = part === 'r' ? codec.result : codec.data;
    } else if (part === 'o') {
      const proc = this.getEventHandler(unit, version, name);
      if (proc === null) return null;
      codec = this.settingsFor(proc).codec;
      source = proc.input;
      enabled = codec.args;
    } else if (part === 'e' || part === 'q') {
      const event = `${unitName}/${name}`;
      const origin = this.#eventOrigins.get(event);
      if (origin === undefined) return null;
      codec = this.#eventCodecs.get(event);
      source = part === 'e' ? origin.data : origin.returns;
      enabled = part === 'e' ? codec.data : codec.returns;
    } else return null;
    return isTypable(source) ? { source, codec, enabled } : null;
  }

  /**
   * The codec settings an outbound event is published under — its `emits`
   * entry's levels, or the router's and the host's where it has none
   * (protocol.md#backplane).
   */
  eventCodec(name) {
    return this.#eventCodecs.get(name) ?? this.#defaultCodec;
  }

  getProcedure(unit, version = DEFAULT_VERSION, method) {
    const entry = this.#units.get(unit)?.get(version);
    return entry?.methods.get(method) ?? null;
  }

  getEventHandler(unit, version = DEFAULT_VERSION, name) {
    const entry = this.#units.get(unit)?.get(version);
    return entry?.events.get(name) ?? null;
  }

  /** A unit's queue-consumer procedure, or null. Never reachable by a call packet. */
  getConsumer(unit, version = DEFAULT_VERSION, name) {
    const entry = this.#units.get(unit)?.get(version);
    return entry?.consumes.get(name) ?? null;
  }

  /**
   * Every declared queue consumer — what a broker binding subscribes to.
   * Cold path. Deliberately NOT part of introspect(): which queues a server
   * drains is deployment topology, not a client contract.
   */
  consumers() {
    const list = [];
    for (const { unit, version, unitKey, entry } of unitVersions(this.#units)) {
      for (const consumer of entry.consumes) {
        list.push({ unitKey, unit, version, name: consumer[0], procedure: consumer[1] });
      }
    }
    return list;
  }

  /** True when at least one procedure declares an `http` mapping. */
  get hasRestRoutes() {
    return this.#rest !== null;
  }

  /** See matchRestTrees in rest.js — the trie set is per-router state. */
  matchRest(method, segments) {
    return matchRestTrees(this.#rest, method, segments);
  }

  /** Every declared REST route — what a host adapter registers natively. */
  restRoutes() {
    return collectRestRoutes(this.#units, this.#restOptions);
  }

  // Introspection v2: { unitKey: { method: { access, meta?, signature? } } }
  // where unitKey is 'unit' for the default version and 'unit.vN' otherwise.
  // Anything but an array of unit keys means "no filter" — REST calls
  // deliver plain-object args here.
  introspect(units = null, options = {}) {
    // A Set once, not includes() per unit: the list is the caller's, as
    // long as the caller makes it.
    const filter = Array.isArray(units) ? new Set(units) : null;
    // The input schema parts travel by default: they are what a client's
    // injected validatorCompiler pre-validates against, saving the round trip a doomed
    // call would make. `schemas: false` strips them (they can be sizable).
    // `authz`: the host's resolver of a procedure's effective `auth.authz`
    // (its gate's), handed in under `introspection: { authz: true }`.
    const { schemas = true, authz = null, snapshots = false } = options;
    const result = {};
    for (const { version, unitKey, entry } of unitVersions(this.#units)) {
      if (filter && !filter.has(unitKey)) continue;
      const methodsInfo = {};
      for (const method of entry.methods) {
        const proc = method[1];
        const info = { access: proc.access };
        // Only subscriptions carry `kind`: a client scaffolds a call
        // unless told otherwise, so the common case stays one key.
        if (proc.subscription) info.kind = proc.kind;
        if (Object.keys(proc.meta).length > 0) info.meta = proc.meta;
        if (proc.signature) info.signature = proc.signature;
        // The REST mapping travels so clients (and codegen/OpenAPI
        // tooling) can address the same procedure as a plain endpoint —
        // effective, so a client's REST leg calls the versioned URL.
        if (proc.http) info.http = publicHttp(effectiveHttp(proc.http, version, this.#restOptions));
        if (authz !== null) describeAuthz(info, authz(proc));
        if (snapshots) {
          describeSnapshots(info, { args: proc.input, [proc.subscription ? 'data' : 'result']: proc.output });
        }
        if (schemas && proc.schema) {
          const parts = {};
          if (proc.schema.params !== undefined) parts.params = proc.schema.params;
          if (proc.schema.querystring !== undefined) parts.querystring = proc.schema.querystring;
          if (proc.schema.body !== undefined) parts.body = proc.schema.body;
          if (Object.keys(parts).length > 0) info.schema = parts;
        }
        assignKey(methodsInfo, method[0], info);
      }
      // The unit's INBOUND event handlers, under the same reserved 'on'
      // key the definition used — additive, and impossible to collide
      // with a method ('on' routes to #addEvents at definition time).
      // What `wrpc types` turns into the contract's `sends` key.
      if (entry.events.size > 0) {
        const inbound = {};
        for (const event of entry.events) {
          const eventInfo = { access: event[1].access };
          if (event[1].signature) eventInfo.signature = event[1].signature;
          if (snapshots) describeSnapshots(eventInfo, { args: event[1].input });
          if (authz !== null) describeAuthz(eventInfo, authz(event[1]));
          assignKey(inbound, event[0], eventInfo);
        }
        assignKey(methodsInfo, EVENTS_KEY, inbound);
      }
      // The declared OUTBOUND events — the contract's `events` — as they
      // were declared, without this server's settings and schemas.
      if (entry.emits) assignKey(methodsInfo, EMITS_KEY, publicEmits(entry.emits, schemas, snapshots));
      assignKey(result, unitKey, methodsInfo);
    }
    return result;
  }

  // Returns a NEW router; on collision the other router's procedure wins.
  // Hooks travel too: router-level hooks concatenate (this first), unit
  // hooks ride with their unit, and the chains are rebuilt for the merged
  // set — the shared Procedure instances themselves are never mutated.
  merge(other) {
    const hooks = concatHooks(this.#hooks, other.#hooks, ROUTER_PHASES);
    // The rest strategy must survive a merge (receiver wins, like the
    // settings): #withIntrospection merges a system router into EVERY
    // server's router by default, and dropping it there would silently
    // unprefix every versioned route.
    const merged = new Router({}, { hooks, rest: this.#restOptions ?? other.#restOptions ?? undefined });
    // This router's settings win field by field, the other's fill in —
    // mirroring the hook order (this first); each procedure keeps the
    // level of the router it came from beneath them.
    merged.#settings = overlay(other.#settings, this.#settings);
    merged.#host = this.#host ?? other.#host;
    merged.#strict = this.#strict || other.#strict;
    this.#addUnitsTo(merged, true);
    other.#addUnitsTo(merged, true);
    merged.#rebuildChains();
    if (merged.#host !== null) merged.#refuseMissing();
    return merged;
  }

  // Each procedure keeps the auth levels and the settings levels of the
  // router it came from: a policy is not a list to concatenate the way
  // router-level hooks are, and the router that declared it is the one
  // whose units it was written for. `carried`: a merge — the router level
  // travels as the procedure's own origin; a bind keeps the same router.
  #addUnitsTo(target, carried) {
    for (const { unitKey, entry } of unitVersions(this.#units)) {
      const definition = Object.fromEntries(entry.methods);
      if (entry.events.size > 0) definition[EVENTS_KEY] = Object.fromEntries(entry.events);
      if (entry.consumes.size > 0) definition[CONSUMES_KEY] = Object.fromEntries(entry.consumes);
      if (entry.emits) definition[EMITS_KEY] = entry.emits;
      if (entry.hooks) definition[HOOKS_KEY] = entry.hooks;
      target.#addUnit(unitKey, definition);
      for (const proc of entry.methods.values()) this.#carry(target, proc, carried);
      for (const proc of entry.events.values()) this.#carry(target, proc, carried);
      for (const proc of entry.consumes.values()) this.#carry(target, proc, carried);
      if (!entry.emits) continue;
      const names = Object.keys(entry.emits);
      for (let i = 0; i < names.length; i++) {
        const name = `${unitKey}/${names[i]}`;
        const origin = this.#eventOrigins.get(name);
        if (origin !== undefined) target.#eventOrigins.set(name, this.#carried(origin, carried));
      }
    }
  }

  #carried(origin, carried) {
    if (!carried) return origin;
    return { ...origin, router: origin.router ?? this.#settings };
  }

  #carry(target, proc, carried) {
    const origin = this.#origins.get(proc);
    if (origin !== undefined) target.#origins.set(proc, this.#carried(origin, carried));
    const levels = this.#levels.get(proc);
    if (levels === undefined) return;
    target.#levels.set(proc, levels);
    target.#hasAuth = true;
  }
}

/**
 * The view of `router` a host dispatches ONE procedure through: a queue's
 * consumer, which no packet can name, a route with a plan of its own. Its
 * hooks, its plan and its policy are the router's.
 */
const viewOf = (router, proc, plan = null) => ({
  getProcedure: () => proc,
  hooksFor: (one) => router.hooksFor(one),
  compiledFor: (one) => plan ?? router.compiledFor(one),
  authFor: (one) => router.authFor(one),
});

module.exports = {
  EMPTY_HOOKS,
  runValidator,
  isValidator,
  timeoutRace,
  procedure,
  compileValue,
  effectiveSchema,
  defineRouter,
  Procedure,
  Router,
  viewOf,
};
