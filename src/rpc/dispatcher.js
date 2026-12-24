'use strict';

const { FIELD_OF, readMessage } = require('../raw.js');
const { WrpcReadable, overCap, shown, paceReader, ledgerOf } = require('../streams.js');
const { chunkDecode } = require('../chunks.js');
const { negotiate } = require('../compression/index.js');
const { isAttachmentsFrame, decodeAttachments } = require('../attachments.js');
const { FRAME_MARK, FRAME_PROTOARRAY, TYPED_IN, RAW_IN } = require('../wire.js');
const { EventOrder, normalizeEventOrder } = require('../event-order.js');
const { runSubscription } = require('./subscriptions.js');
const { written } = require('./server-transport.js');
const { types, typedData, framedPayload } = require('./payloads.js');
const {
  Input,
  UNPARSED,
  Invocation,
  arrivedAs,
  formOf,
  runHooks,
  runParsing,
  runSending,
  observersUntil,
  runHooksSafe,
  answerHead,
} = require('../lifecycle.js');
const { EMPTY_HOOKS, timeoutRace } = require('./router.js');
const { streamOf, discard } = require('./rest.js');
const { wireError, errorText, codeOf, clip, levelFor } = require('./errors.js');
const { SPAN_KIND_CONSUMER } = require('../telemetry/shared.js');
const { WrpcError, ClosedError } = require('../errors.js');

const EMPTY_OPTIONS = Object.freeze({});

const DEFAULT_VERSION = '*';

// A cancelled call answers with 499 (nginx's "client closed request"): the
// caller asked for it, so it is neither a server fault nor a success.
const CANCELLED = 499;

// A batch frame is a JSON array of packets. Unbounded, one frame could ask
// for unbounded work — the cap is what keeps a single message from being a
// denial of service.
const DEFAULT_MAX_BATCH = 128;
// One past the longest delay a timer takes (2^31 - 1 ms, about 24.8 days).
const MAX_TIMEOUT = 2 ** 31;

// Peer-declared metadata: the optional `meta` field on call/subscribe/event
// packets, and its connection-phase twin decoded in rpc/core. A plain
// object or nothing — capped on the serialized size, own `__proto__`
// dropped so application code can spread the bag safely, frozen so every
// reader sees one snapshot. A refusal yields NO meta, never an error: this
// is a label, deliberately outside the `validation` option (see
// docs/guide/metadata.md).
const PROTO_KEY = '__proto__';

// The level of a line about something a PEER did, and can do in a loop: a
// method that does not exist, a call without the session it needs, a frame
// that is no packet, a deadline of its own choosing that passed. The first
// of a kind on a server is a warning — a stale client, a typo and a scanner
// all start like that, and somebody reading the log should see it — and
// for ten seconds after it the same kind is said at debug (lineLevels): each used to
// be a warn (or an error with a stack) for every packet, so a peer wrote
// the log at the speed it could send. Per host and per kind, not per
// connection: on HTTP every request is a connection of its own. The kinds
// are names of the code's own — a closed set — so the table cannot grow
// (`levelFor` in src/rpc/errors.js, which the payload table and the
// backplane share).

// What unresolved method/event names become in metric series and span
// names. The raw string is peer-controlled: a scanner spraying random
// method names used to mint a new time series per guess.
const UNKNOWN_TARGET = '<unknown>';

// A packet id is the caller's correlation token, echoed back as it came: a
// string of at most 255 characters — what every generateId of this package
// answers, and all a chunk header has room for — or a number, which a 1.0
// client whose own generateId counted sent and was answered on. Anything
// else used to be echoed too: an array nested 10 000 deep threw out of the
// answer's JSON.stringify, synchronously, where nothing caught it.
const MAX_PACKET_ID = 255;

// A conservative UPPER bound on the serialized size of a flat bag: every
// string character worst-cased at 6 encoded bytes (\uXXXX), numbers at
// their longest spelling. -1 means "cannot bound cheaply" (a nested value,
// an exotic type) and the caller falls back to the exact measure.
const metaUpperBound = (value) => {
  let bound = 2; // the braces
  // for...in over a small bag JSON.parse made, per packet that carries one:
  // the enum cache walks it faster than Object.keys (bench/object-walk.js).
  for (const key in value) {
    bound += key.length * 6 + 6; // quotes, colon, comma, escape worst case
    const entry = value[key];
    const type = typeof entry;
    if (type === 'string') bound += entry.length * 6 + 2;
    else if (type === 'number' || type === 'boolean') bound += 24;
    else if (entry === null) bound += 4;
    else return -1;
  }
  return bound;
};

// The exact measure, for a bag the one-pass bound could not clear. A bag
// that does not serialize at all is over the limit like any other: nested
// deep enough that JSON.stringify overflows the stack (20,000 levels fit in
// a 40 KB packet, and JSON.parse reads them), or holding what a packet
// codec decoded and JSON has no spelling for. It used to throw from here —
// after the call had taken its slot and before anything that answers it.
const overLimit = (value, limit) => {
  try {
    return JSON.stringify(value).length > limit;
  } catch {
    return true;
  }
};

const sanitizeMeta = (value, limit) => {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return null;
  // The cap measures the SERIALIZED size, but serializing every bag to
  // learn it was over-generous: per-call meta is a first-class field now
  // (withMeta), so this runs per call/subscribe/event packet. The one-pass
  // bound accepts the common small bag without a stringify (~139 -> ~20 ns
  // for a three-key bag, bench/meta.js); the exact measure runs only for
  // bags near the limit or with nested values. Never admits an over-limit
  // bag — the bound only overestimates.
  const bound = metaUpperBound(value);
  if ((bound < 0 || bound > limit) && overLimit(value, limit)) return null;
  // An own data property here (JSON.parse never pollutes by itself), dropped
  // for the sake of application code that would spread the bag into a config.
  if (Object.hasOwn(value, PROTO_KEY)) delete value[PROTO_KEY];
  return Object.freeze(value);
};

// Monotonic where available; Date.now is the fallback for a host without it.
const now = () => (typeof performance === 'object' ? performance.now() : Date.now());

const split = (text, separator) => {
  const at = text.indexOf(separator);
  if (at < 0) return [text, ''];
  return [text.slice(0, at), text.slice(at + separator.length)];
};

// No query string is the common REST call, and URLSearchParams + fromEntries
// cost it ~58 ns to parse nothing, against ~6 (bench/http-call.js); the
// answer is the same empty object either way.
//
// A name that comes twice is a list of its values, in their order, as in
// fastify and in what a client's own REST call writes of an array — the
// last one used to be all that was left of `?tag=a&tag=b`. Through a Map:
// fromEntries creates the own `__proto__` an assignment would not.
const parseParams = (params) => {
  if (!params) return {};
  const values = new Map();
  for (const pair of new URLSearchParams(params)) {
    const name = pair[0];
    const seen = values.get(name);
    if (seen === undefined) values.set(name, pair[1]);
    else if (Array.isArray(seen)) seen.push(pair[1]);
    else values.set(name, [seen, pair[1]]);
  }
  return Object.fromEntries(values);
};

// 'unit/name', 'unit.vN/name' -> { unit, version, name }.
// Split on the FIRST dot only: 'unit.v1.2/m' must look up version 'v1.2'
// (a guaranteed miss -> 404), not silently truncate to version 'v1'
const parseTarget = (target) => {
  const parts = split(target, '/');
  const unitName = parts[0];
  const name = parts[1];
  const dot = unitName.indexOf('.');
  const unit = dot < 0 ? unitName : unitName.slice(0, dot);
  const version = dot < 0 ? DEFAULT_VERSION : unitName.slice(dot + 1);
  return { unit, version, name };
};

// A call refused before it ever reaches a handler. Its subscription twin
// (`refuse`, below) logged from the day it was written; these six did not,
// so half of what a dispatcher rejects was invisible to an operator — and
// the half that was invisible is the half that says "your client and my
// router disagree about what exists".
//
// The level is deliberately not uniform. 429 and the batch cap are reachable
// by any peer, in a loop, without authenticating: logging those at `warn`
// turns a refused flood into a log-pipeline flood, which is a worse outage
// than the one being prevented. They go to `debug` — dropped outright by a
// Console writer, left to its own level by a structured one. `503` is the
// operator's own doing (a draining server), so it is `info`. The codes that
// mean something is actually wrong stay at `warn`.
//
// Every refusal below is the ONE line for it: the `rpc.error` that follows
// (the answer going out) is written at debug, never a second alert at a
// level the site did not choose. The method and the id are the peer's text,
// clipped before they become a record.
// A session ended on another connection of this instance (finalizeSession
// there) is no session here either: the next call is refused, as after a
// logout on this one.
const hasSession = (client) => {
  const { session } = client;
  return session !== null && session !== undefined && session.ended !== true;
};

// No session because the store could not be asked is a 503 — retryable —
// not the 403 of a token that is not one.
const refusedFor = (client) => (client.sessionUnavailable === true ? 503 : 403);

// The effective auth policy of `proc` on this connection, or null where
// none runs — no gate on the host, a public procedure, one nobody has, or a
// policy that is off for this one — and the 3.1 session check applies
// instead.
const policyOf = (client, router, proc) => {
  const { gate } = client;
  return gate && proc && proc.access !== 'public' ? gate.policyFor(router, proc) : null;
};

// The packet's own credential (`auth`, since 4.0), taken off it before
// anything else reads the packet — an onRequest hook, a span, a log line
// never see it. Taken whether or not a gate runs: on a host without one it
// is read by nothing, and must not reach the application's hooks either.
// Emptied, not deleted: a deleted key costs the packet its shape, a quarter
// of a call's dispatch (bench/auth-gate.js).
const takeCredential = (packet) => {
  const credential = packet.auth;
  if (credential === undefined) return undefined;
  packet.auth = undefined;
  return credential;
};

// A call on a host with a gate: the gate's verdict under the procedure's
// policy, or — where the policy is off for it — the 3.1 check, as a refusal
// of the same shape (403, or 503 when the store could not be asked). A
// promise only when something had to be asked: an identity read lately and
// functions that answer at once decide with no microtask added.
const admitCall = (client, context, policy, credential, call) => {
  if (policy !== null) return client.gate.check(client, context, policy, credential, extraOf(call));
  return hasSession(client) ? null : noSession(refusedFor(client));
};

const extraOf = (call) => (call === null ? null : call.extra);

/**
 * What of a policy is asked of an invocation past its admission, where
 * Procedure#invoke and #subscribe have come to it. Each answers null for one
 * that may go on — at once, where nothing had to be waited for — or a promise
 * that settles; a refusal is thrown, and kept in `refused`: it is the peer's
 * doing, and said as the gate's others are.
 */
class Rights {
  #client;
  #context;
  #policy;
  refused = null;

  constructor(client, context, policy) {
    this.#client = client;
    this.#context = context;
    this.#policy = policy;
  }

  /** The right to what the validated args name. */
  authorize(args, extra) {
    if (this.#policy.authorize.length === 0) return null;
    return this.#settled(this.#client.gate.authorize(this.#client, this.#context, this.#policy, args, extra));
  }

  /** The rights of a call that waited for its slot of a queue. */
  afterQueue() {
    if (this.#policy.afterQueue === null) return null;
    return this.#settled(this.#client.gate.afterQueue(this.#client, this.#context, this.#policy));
  }

  /** The invocation is over: what it left behind goes with it, where its right was never given. */
  close() {
    if (this.#policy.authorize.length > 0) this.#client.gate.withdraw(this.#client, this.#context, this.refused);
  }

  #settled(verdict) {
    if (verdict === null) return null;
    if (isPending(verdict)) return verdict.then((refused) => void this.#settled(refused));
    this.refused = verdict;
    throw verdict;
  }
}

// Whether `policy` asks anything of an invocation of `proc` past its
// admission.
const isAskedLater = (policy, proc) =>
  policy !== null && (policy.authorize.length > 0 || (policy.afterQueue !== null && proc.semaphore !== null));

const isPending = (value) => value !== null && typeof value.then === 'function';

// A right nobody could ask: the function threw, and that was said, once in a
// while (`auth.authorize.failed`). With a database away it is every call.
const isUndecided = ({ code, details }) => code === 503 && details?.reason === 'undecided';

// What the gate refused is the peer's doing — a missing or stale credential,
// a right it does not have — and said at the level a peer-driven line gets;
// a store that could not be asked (503) is this side's, and stays an error.
const refusalLevel = (client, refused, kind) => {
  const { code } = refused;
  if (code === 401) return levelFor(client, `${kind}.unauthenticated`);
  if (code === 403) return levelFor(client, `${kind}.forbidden`);
  if (code === 503 && !isUndecided(refused)) return 'error';
  return levelFor(client, `${kind}.refused`);
};

// The 3.1 refusal of a call without a session, as an error.
const noSession = (code, expose = false) =>
  new WrpcError(code === 503 ? 'Session store unavailable' : 'Forbidden', expose ? { code, expose } : { code });

// The level of a failure's own line. A deadline the CALLER set, shorter than
// the procedure's own, is its to choose and to miss: not an error-level line
// with a stack for each. A procedure that outran its own timeout still is.
// Nor is a 429: what a handler answers a caller that asked for more than it
// may have — one download too many (`maxOutboundStreams`), a rate limit of
// the application's own — is that caller's to drive in a loop, each one a
// line with a stack.
const failureLevel = (client, proc, code, budget) => {
  const callers = code === 408 && budget > 0 && (proc.timeout === 0 || budget < proc.timeout);
  if (callers) return levelFor(client, 'call.deadline');
  return code === 429 ? levelFor(client, 'call.limited') : 'error';
};

const refuseCall = (client, id, code, method, target, event) => {
  let level = 'warn';
  if (code === 429) level = 'debug';
  else if (code === 503) level = 'info';
  const clipped = clip(method);
  client.log[level]({ event, code, id: clip(id), method: clipped }, `${client.source}\tCALL\t${clipped}\t${code}`);
  client.otel.recordCall(target, 'error', code);
  client.error(code, { id, level: 'debug' });
};

// An answered call is no longer in flight: released the moment its answer
// is written, not after. On HTTP the write IS the end of the connection —
// the transport closes and Client#destroy aborts whatever is still in
// `calls` — so a call still registered there was aborted after it had
// answered, at the cost of a stack-captured Error per request: releasing
// first took handleHttpCall from 85k to 235k requests/s on a declared REST
// route (bench/http-call.js, with the lazy reason in Client#destroy). On a
// socket it also stops a cancel that arrives while onResponse hooks run
// from answering an already-answered call a second time, with a 499.
const release = (client, id, controller) => {
  if (client.calls.get(id) === controller) client.calls.delete(id);
};

// The Serialization stage of a call's answer: its result as the
// connection carries it (server-transport.js says the shape). A serializer
// the procedure's levels compiled writes it — the projection of its
// schema, on every path: one call, a batch, a REST body, a hook's payload —
// and JSON.stringify where there is none. The envelope is assembled around
// that text rather than JSON.stringify walking the whole packet (~1.16x for
// the seam alone, more with a real fast-json-stringify —
// bench/serialize-callback.js).
//
// A result holding bytes leaves as an attachments frame, which a
// serializer's JSON cannot be — and to skip the serializer would be to
// skip the projection, so such a result under one is a 500 that names the
// way out. The walk is the one the transport paid before: once per answer,
// only where a frame could leave at all.
// With no serializer and no hook to hand the payload to, the payload is
// left unwritten: the packet is stringified whole where it is written,
// once — splicing a stringified result into its envelope cost a plain call
// ~4% (bench/http-call.js) — and the walk above is not made twice.
const UNWRITTEN = Object.freeze({ field: 'result', payload: undefined, projected: false });

const serializeAnswer = (client, serialize, callback, hooks, method, stream) => {
  const { result } = callback;
  if (result === undefined) return UNWRITTEN;
  // An endpoint may answer what is no JSON: a file, a page, a CSV.
  if (client.http) {
    const own = client.ownBody(result);
    if (own !== null) return own;
  }
  if (stream !== null) {
    const message = 'A stream cannot be the result here: only an endpoint of a host framework sends one';
    throw new WrpcError(message, { code: 501, expose: true });
  }
  const hooked = hooks.onSend.length > 0;
  // A result its connection types (protocol.md#typed-payloads): written by
  // the schema both ends agreed on, in place of the serializer — whose
  // projection a schema already is.
  // The key is built only on a connection that agreed on any: a JSON one
  // pays one read here, never a string per call. A result that does not
  // fit its schema comes back null, and is written as any other below.
  if (method !== null && types(client)) {
    const typed = typedData(client, `r:${method}`, result, 'result', hooked, hooks.preSerialization.length > 0);
    if (typed !== null) return typed;
  }
  const framed = framedPayload(client, callback, 'result');
  if (framed !== null) {
    if (serialize === null) return framed;
    throw new WrpcError('A result that holds bytes cannot go through a serializer: set serializer: false on it', {
      code: 500,
      expose: true,
    });
  }
  if (serialize !== null) {
    return { field: 'result', payload: written(serialize, result, method ?? 'a result'), projected: true };
  }
  return hooked ? { field: 'result', payload: JSON.stringify(result), projected: false } : UNWRITTEN;
};

// The code of what an invocation failed with, asked while it still says who
// was at work: a hook, or the handler (codeOf).
const statusOf = (client, error, call) =>
  codeOf(error, (client.hostRequest ?? null) !== null, call !== null && call.handling);

const PART_OF = { __proto__: null, call: 'args', subscribe: 'args', event: 'data' };

// A payload that arrived unparsed: written by a schema (`letter`: its part
// in the connection's table — protocol.md#typed-payloads) or left raw for a
// preParsing hook, or because it alone does not parse. null for one that
// came parsed with its packet, the ordinary case: nothing is made for it.
const inputOf = (client, packet, router, letter) => {
  // Said here too: the ordinary packet pays two reads, and no closure.
  if (packet[RAW_IN] === undefined && packet[TYPED_IN] !== true) return null;
  const keyOf = () => `${letter}:${packet.type === 'event' ? packet.name : packet.method}`;
  const payload = packet[FIELD_OF[packet.type]];
  return arrivedAs(packet, PART_OF[packet.type], payload, client.codec?.payloads, keyOf, router.parsesRaw === true);
};

// The packet as it arrived (`extra.source`), without its credential; its
// payload is parsed when it is read.
const sourceOf = (packet, field, input) => {
  const source = {};
  for (const key in packet) {
    if (key === field || key === 'auth' || key === PROTO_KEY || packet[key] === undefined) continue;
    source[key] = packet[key];
  }
  if (field !== null) Object.defineProperty(source, field, { enumerable: true, get: () => input.value });
  return Object.freeze(source);
};

// What an invocation is made of (`Invocation` in src/lifecycle.js), read off
// its packet when somebody asks. `given`: how its payload arrived, null for
// one parsed with its packet; a REST call's packet holds its body raw, and is
// the source as it is.
class PacketParts {
  constructor(client, packet, context, given, via) {
    this.client = client;
    this.packet = packet;
    this.context = context;
    this.given = given;
    this.via = via;
  }

  head() {
    const { type, id = null, lastEventId = null } = this.packet;
    const head = { type, id, method: this.context.method, meta: this.context.callMeta };
    if (type === 'subscribe') head.lastEventId = lastEventId;
    return head;
  }

  input() {
    if (this.given !== null) return this.given;
    const form = (value) => formOf(this.client.codec, value);
    return Input.parsed(PART_OF[this.packet.type], form, this.payload());
  }

  payload() {
    return this.given === null ? this.packet[FIELD_OF[this.packet.type]] : UNPARSED;
  }

  source(input) {
    const field = this.via === 'rest' ? null : FIELD_OF[this.packet.type];
    return input.source ?? sourceOf(this.packet, field, input);
  }
}

// The host framework's request an invocation comes with, as it is when its
// packet is dispatched: an event may wait behind others, and a channel's
// next POST is another request.
const originOf = (client, credential) =>
  client.hostRequest === null ? null : { request: client.hostRequest, shared: client.hostShared, credential };

// Made for an invocation with hooks, for one whose policy asks a right — its
// args are read by it — and for one whose host has a request to show:
// `context.request` reads its args from it.
const invocationFor = (client, packet, context, hooks, policy, input, via, origin) => {
  const isLater = isAskedLater(policy, context.procedure);
  const isAsked = isLater || (policy !== null && policy.asksRights);
  if (hooks === EMPTY_HOOKS && origin === null && !isAsked) return null;
  const call = new Invocation(client.transportKind, via, new PacketParts(client, packet, context, input, via));
  if (isLater) call.rights = new Rights(client, context, policy);
  if (origin !== null) context.carries(origin.request, origin.shared, origin.credential, call);
  return call;
};

// The end of an invocation: onResponse once the answer is written, or — the
// peer took it back, or left — onRequestAbort in its place. Whichever comes
// first is the only one. A call and an event wait for neither: the span and
// the metrics of one whose hook never settles used never to end. A feed
// does, `until` observers have had their time: what its onUnsubscribe gives
// back comes after.
const responded = async (client, context, hooks, call, head, until = null) => {
  if (!call.end() || hooks.onResponse.length === 0) return;
  await runHooksSafe(hooks.onResponse, context, head, client, 'onResponse', call.extra, until);
};
const givenUp = async (client, context, hooks, call, type, reason) => {
  if (!call.end() || hooks.onRequestAbort.length === 0) return;
  call.error = reason;
  const head = answerHead(type, call.head.id, CANCELLED);
  await runHooksSafe(hooks.onRequestAbort, context, head, client, 'onRequestAbort', call.extra);
};

// An invocation is over once the hooks that observe its end are, `ending`: what
// it left behind keeps its context, and that lets go of the rest then.
const settled = (context, ending) => {
  if (ending === null) context.settle();
  else void ending.then(() => context.settle());
};

// A failure on its way to the peer: who observes it — for `observerTimeout`
// at most, all of them together: the peer waits behind them — and, like any
// answer, the onSend hooks. `code` is statusOf's. `sent`: they ran for this
// invocation already, and one of them is what failed. One that throws on the
// error itself leaves a bare 500: the error it was handed may be what it
// refused to let out.
const failedWith = async (client, context, hooks, call, type, error, code, sent) => {
  const failure = { error, code, serialized: null };
  if (call === null || !call.begun) return failure;
  call.error = error;
  call.writes('error');
  const isTimeout = failure.code === 408 && hooks.onTimeout.length > 0;
  if (isTimeout || hooks.onError.length > 0) {
    const until = observersUntil(client.observerTimeout);
    if (isTimeout) await runHooksSafe(hooks.onTimeout, context, error, client, 'onTimeout', call.extra, until);
    await runHooksSafe(hooks.onError, context, error, client, 'onError', call.extra, until);
  }
  if (sent || hooks.onSend.length === 0 || client.ownsErrors) return failure;
  const wire = { field: 'error', payload: errorText(code, error), projected: false };
  try {
    failure.serialized = await runSending(hooks.onSend, context, answerHead(type, call.head.id, code), wire, call);
  } catch (thrown) {
    client.hookFailed('onSend', thrown);
    failure.error = null;
    failure.code = 500;
  }
  return failure;
};

// `input`: how a payload arrived that was not parsed with its packet — a
// REST body, a broker's message, a typed or raw one (`inputOf`) — read in
// the Parsing stage, after access and preParsing; one that does not parse
// answers 400. `via`: 'rest' for a call that came as an endpoint's request.
const handleRpc = async (client, packet, router, input = null, via = 'packet') => {
  const credential = takeCredential(packet);
  const { id, method } = packet;
  const { unit, version, name: methodName } = parseTarget(method);
  const proc = router.getProcedure(unit, version, methodName);
  const hooks = proc ? router.hooksFor(proc) : (router.rootHooks ?? EMPTY_HOOKS);
  if (!proc) {
    // The target is UNKNOWN on the metric (an unbounded method string would
    // be a cardinality bomb) but present in the log, where it is the whole
    // point: this is what a stale client or a typo looks like.
    const clipped = clip(method);
    client.log[levelFor(client, 'call.unknown')](
      { event: 'call.unknown', code: 404, id: clip(id), method: clipped },
      `${client.source}\tCALL\t${clipped}\t404`,
    );
    // A host's own hooks see it like any other call: what counts requests
    // counts a scanner's too.
    if (hooks === EMPTY_HOOKS) {
      client.otel.recordCall(UNKNOWN_TARGET, 'error', 404);
      return void client.error(404, { id, level: 'debug' });
    }
  }
  const target = proc ? method : UNKNOWN_TARGET;
  if (client.calls.has(id)) {
    // Two calls with one id: a generateId that repeats, or a client that
    // retried without minting a fresh one. Either is a bug worth seeing.
    const error = new WrpcError(`Call ${clip(id)} is already in flight`, { code: 400 });
    client.log.warn({ event: 'call.duplicate', code: 400, id: clip(id), method: clip(method), err: error });
    client.otel.recordCall(target, 'error', 400);
    return void client.error(400, { id, error, level: 'debug' });
  }
  // Subscriptions are capped, and calls have to be too: each in-flight call
  // holds a controller, a context and (with a queue) a semaphore slot, so an
  // unbounded burst from one connection is memory the app never agreed to.
  if (client.calls.size >= client.maxCalls) {
    return void refuseCall(client, id, 429, method, target, 'call.capacity');
  }
  // A draining server finishes what it started and takes nothing new: the
  // 503 tells a well-behaved client to reconnect elsewhere.
  if (client.server?.draining) {
    return void refuseCall(client, id, 503, method, target, 'call.draining');
  }
  // The controller is what `{type:'cancel'}` and a disconnect reach: the
  // handler sees it as ctx.signal, and once it is aborted the call has
  // already been answered, so nothing this returns may be sent.
  //
  // Registered BEFORE the first await: a cancel batched behind the call in
  // the same frame is dispatched in the same turn, and would otherwise find
  // nothing to cancel.
  const controller = new AbortController();
  const { signal } = controller;
  client.calls.set(id, controller);
  // From here the call holds a slot of `maxCalls`, and whatever throws before
  // `run` has a try of its own around it gives the slot back and answers:
  // an unanswered call is a request that hangs on HTTP and, on a socket, a
  // slot nothing ever frees — `maxCalls` of them and the connection answers
  // 429 for good. Synchronous on purpose: no await is added to the path
  // (bench/bench.js).
  try {
    // The disabled writer's recorders are no-ops, but the OPTIONS OBJECTS and
    // the timestamp fed to them were still built per call — with telemetry
    // off, the guards below skip the allocations, not just the calls.
    const enabled = client.otel.enabled;
    const started = enabled ? now() : 0;
    const compiled = proc ? router.compiledFor(proc) : null;
    // Created before the first phase so onRequest can already enrich
    // ctx.state — the context is what ties the phases of one call together.
    const context = client.createContext(signal, {
      method,
      procedure: proc,
      callMeta: packet.meta === undefined ? null : sanitizeMeta(packet.meta, client.metaMax),
    });
    // What its hooks share; nothing is made for a call that has none.
    const origin = originOf(client, credential);
    const policy = policyOf(client, router, proc);
    const call = invocationFor(client, packet, context, hooks, policy, input, via, origin);
    if (hooks.onRequestAbort.length > 0) {
      // Said at once where the handler is what runs — it may never settle —
      // and behind a hook that is still at work everywhere else.
      const onAbort = () => {
        if (call.handling) void givenUp(client, context, hooks, call, 'callback', signal.reason);
      };
      signal.addEventListener('abort', onAbort, { once: true });
    }
    // The span covers the whole invocation including session wait, access
    // check, validation and the timeout race — an argument error deserves an
    // error span and a duration sample exactly as much as a slow handler does.
    const run = async (handle) => {
      let status = 'ok';
      let code = undefined;
      let budget = 0;
      // The level of the line a refusal is said at; null for a failure of
      // this side's, which is an error and marks the span.
      let level = null;
      // A refusal its status says whole: the line and the answer are the
      // status', without the stack of an error made for the hooks.
      let bare = false;
      let sent = false;
      let released = false;
      // The hooks that observe its end, once they were started.
      let ending = null;
      // A stream the handler answered, until it is handed over: whatever
      // becomes of the call instead, it is closed (discard in rest.js).
      let stream = null;
      try {
        // One microtask hop per call skipped once the connection is ready —
        // which is every call after the first (bench/bench.js).
        if (!client.isReady) await client.ready;
        if (signal.aborted) return void (status = 'cancelled');
        if (call !== null) {
          call.begun = true;
          if (hooks.onRequest.length > 0) {
            await runHooks(hooks.onRequest, context, call.head, call.extra);
            if (signal.aborted) return void (status = 'cancelled');
          }
        }
        if (!proc) {
          level = 'debug';
          bare = true;
          throw new WrpcError('Not Found', { code: 404 });
        }
        // The 3.1 check stays the first thing a host without `auth` runs,
        // one read in front of it (bench/auth-gate.js); the gate's verdict
        // is awaited only when it is a promise.
        if (client.gate && proc.access !== 'public') {
          let refused = admitCall(client, context, policy, credential, call);
          if (isPending(refused)) refused = await refused;
          if (signal.aborted) return void (status = 'cancelled');
          if (refused !== null) {
            level = refusalLevel(client, refused, 'call');
            throw refused;
          }
        } else if (!hasSession(client) && proc.access !== 'public') {
          // A call without the session it needs is the peer's doing; a store
          // that could not be asked (503) is this side's, and stays an error.
          const refusedCode = refusedFor(client);
          level = refusedCode === 403 ? levelFor(client, 'call.forbidden') : 'error';
          bare = true;
          throw noSession(refusedCode);
        }
        // The caller's per-call deadline — an additive packet field, absent on
        // every packet that never set CallOptions.timeout — and a number a
        // timer can hold. `1e400` parses to Infinity: a setTimeout that node
        // clamps to one millisecond with a TimeoutOverflowWarning on stderr
        // for every call, and a 408 nobody asked for. Out of range is no
        // deadline of the caller's; the procedure's own still applies.
        const asked = packet.timeout;
        budget = typeof asked === 'number' && asked > 0 && asked < MAX_TIMEOUT ? asked : 0;
        // preParsing: after access, the payload as it arrived; a hook that
        // returns something replaces it for the stages after it.
        if (hooks.preParsing.length > 0) {
          await runParsing(hooks.preParsing, context, call.input, call.extra);
          if (signal.aborted) return void (status = 'cancelled');
        }
        let args = undefined;
        if (call !== null) args = call.parse();
        else args = input === null ? packet.args : input.value;
        // The deadline of the call is that of its answer too: an onSend hook
        // has what the rest of it left.
        const limit = hooks.onSend.length > 0 ? proc.limitOf(budget) : 0;
        const deadline = limit > 0 ? Date.now() + limit : 0;
        const result = await proc.invoke(context, args, hooks, compiled, budget, call);
        if (proc.http !== null) stream = streamOf(result);
        if (signal.aborted) return void (status = 'cancelled');
        const callback = { type: 'callback', id, result };
        // Serialization, then onSend, as in fastify: what the hooks are
        // handed is the payload that will be written, and what they answer
        // replaces it — beside the head of the packet, not the packet.
        let serialized = serializeAnswer(client, compiled?.serialize ?? null, callback, hooks, method, stream);
        if (hooks.onSend.length > 0) {
          sent = true;
          const sending = runSending(hooks.onSend, context, answerHead('callback', id), serialized, call);
          serialized = await (limit > 0 ? timeoutRace(sending, Math.max(1, deadline - Date.now())) : sending);
          // Taken back while a hook was at work: answered 499 already.
          if (signal.aborted) return void (status = 'cancelled');
        }
        released = true;
        release(client, id, controller);
        client.send(callback, { method, serialized });
        if (serialized.stream !== undefined) stream = null;
        if (hooks !== EMPTY_HOOKS) {
          call.result = result;
          ending = responded(client, context, hooks, call, answerHead('callback', id));
        }
      } catch (error) {
        if (signal.aborted) return void (status = 'cancelled');
        code = statusOf(client, error, call);
        status = code === 408 ? 'timeout' : 'error';
        // The deadline's abort below is no caller's: the phases of a failure
        // are what ends this call.
        if (call !== null) call.handling = false;
        // A deadline that passed answers the caller, but the handler is still
        // running: its ctx.signal is what tells it to stop. Released below,
        // the call is out of client.calls, so no later disconnect could.
        if (code === 408) controller.abort(error);
        if (error === call?.rights?.refused) level = refusalLevel(client, error, 'call');
        const unparsed = call === null ? input?.failure : call.failure;
        if (unparsed === error) level = levelFor(client, 'call.unparsed');
        if (level === null) {
          client.otel.recordError(handle, error, code);
          level = failureLevel(client, proc, code, budget);
        }
        const failure = await failedWith(client, context, hooks, call, 'callback', error, code, sent);
        // Cancelled while a hook was at work, and answered by that.
        if (!released && client.calls.get(id) !== controller) return void (status = 'cancelled');
        release(client, id, controller);
        code = failure.code;
        client.error(code, { id, error: bare ? null : failure.error, level, serialized: failure.serialized });
        if (hooks !== EMPTY_HOOKS) ending = responded(client, context, hooks, call, answerHead('callback', id, code));
      } finally {
        discard(stream);
        release(client, id, controller);
        call?.rights?.close();
        if (status === 'cancelled') {
          code = undefined;
          if (call !== null) ending = givenUp(client, context, hooks, call, 'callback', signal.reason);
        }
        settled(context, ending);
        if (enabled) {
          client.otel.endSpan(handle, { 'rpc.wrpc.status_code': code, 'wrpc.status': status });
          client.otel.recordCall(target, status, code, now() - started);
        }
      }
    };
    // With telemetry off the span options object and the writer's own wrapper
    // are skipped, not just the no-op recorders — the client side guards its
    // span the same way. Nor is there a span for a method nobody has.
    if (!enabled || !proc) return run(null);
    return client.otel.withSpan({ client, packet, target: method }, run);
  } catch (error) {
    release(client, id, controller);
    return void client.error(500, { id, error });
  }
};

// A line about a packet that carries no id to answer on, at the level its
// kind has earned (levelFor): what `client.warn` writes, when it is a warning.
const said = (client, kind, message) =>
  void client.log[levelFor(client, kind)]({ event: 'rpc.warn' }, `${client.source}\t${message}`);

// Cancellation is best-effort by nature: a handler that never looks at
// ctx.signal keeps running. What IS guaranteed is that the caller gets its
// 499 immediately and that whatever the handler eventually returns is
// dropped rather than delivered late.
const handleCancel = (client, packet) => {
  const { id } = packet;
  const controller = client.calls.get(id);
  if (!controller) return; // unknown or already settled: nothing to cancel
  client.calls.delete(id);
  controller.abort(new ClosedError('Cancelled by the caller', { code: 'ALX_ERR_ABORTED' }));
  client.error(CANCELLED, { id, error: new WrpcError('Cancelled by the caller', { code: CANCELLED }) });
};

// What a refused identity or right is, as a log line's kind.
const refusedKind = (code) => {
  if (code === 401) return 'unauthenticated';
  return code === 403 ? 'forbidden' : 'refused';
};

// The last word of a feed, which always leaves, as a call's error does
// (Client#error): without the details its wire has no spelling for.
const sendEnd = (client, packet, serialized) => {
  try {
    client.send(packet, { serialized });
  } catch (thrown) {
    const { id, error } = packet;
    const { code, message } = error ?? { code: 500 };
    client.log[levelFor(client, 'answer.unwritable')]({ event: 'answer.unwritable', code, id: clip(id), err: thrown });
    client.send({ type: 'end', id, error: serialized === null && message ? { message, code } : wireError(code, null) });
  }
};

// A subscription's terminal packet is `end`, refusals included: answering
// with a `callback` would make the client look for a call it never made.
// A 401 and a 403 are what a token that ran out looks like on every feed of
// every connection, and a right nobody could ask is every feed's at once: one
// warning in ten seconds, the rest at debug.
const refuse = (client, id, error, target, serialized = null) => {
  const { code, message, details } = error;
  sendEnd(client, { type: 'end', id, error }, serialized);
  // The id is the peer's: bounded to 255 by the packet rule, bounded again
  // for a log line, as every peer-supplied text in one is.
  const clipped = clip(id);
  const isLimited = code === 401 || code === 403 || isUndecided(error);
  const level = isLimited ? levelFor(client, `subscribe.${refusedKind(code)}`) : 'warn';
  client.log[level](
    { event: 'subscribe.refused', id: clipped, code, reason: details?.reason },
    `${client.source}\tSUBSCRIBE\t${clipped}\t${code}\t${message}`,
  );
  client.otel.recordCall(target, 'error', code);
};

// Whether the id of a feed is another feed's now: the peer opened it again
// while this one was being set up or ended (a resume).
const isReplaced = (client, id, controller) => {
  const holder = client.subscriptions.get(id);
  return holder !== undefined && holder !== controller;
};

// The feed's slot and its watch, given back on a way out before the pump.
const abandon = (client, id, controller) => {
  if (client.subscriptions.get(id) === controller) client.subscriptions.delete(id);
  client.calls.delete(controller);
  client.gate?.unwatch(client, controller);
};

// What a subscribe asks for that is no feed: no such method, or a method
// that answers once. null for a feed. The method is the peer's text and the
// message is a log line too (refuse).
const noFeed = (proc, method) => {
  if (!proc) return new WrpcError(`${clip(method)} not found`, { code: 404 });
  return proc.subscription ? null : new WrpcError(`${clip(method)} is not a subscription`, { code: 400 });
};

// The slot of one subscribe: a feed's under its id, or — where there is no
// feed to open, and hooks that hear of it — one of the connection's calls,
// under a key no peer can name. Answers the refusal of one that has none.
const takeFeed = (client, id, controller, wrong) => {
  if (wrong !== null) {
    if (client.calls.size >= client.maxCalls) return new WrpcError('Too many calls', { code: 429 });
    client.calls.set(controller, controller);
    return null;
  }
  // Re-subscribing an id this client already holds is a RESUME, not a
  // collision: an SSE channel outlives its stream, so a reconnecting peer
  // re-opens its subscriptions on the very client that still has them.
  // Refusing would strand the old generator and kill the new subscription.
  const previous = client.subscriptions.get(id);
  if (previous) {
    client.subscriptions.delete(id);
    previous.abort(new ClosedError('Replaced by a re-subscribe', { code: 'ALX_ERR_ABORTED' }));
  }
  if (client.subscriptions.size >= client.maxSubscriptions) {
    return new WrpcError('Too many subscriptions', { code: 429 });
  }
  client.subscriptions.set(id, controller);
  return null;
};

// `input`: how args arrived that were not parsed with the packet, as
// handleRpc's.
const handleSubscribe = async (client, packet, router, input = null) => {
  const credential = takeCredential(packet);
  const { id, method, lastEventId } = packet;
  const { unit, version, name: methodName } = parseTarget(method);
  const proc = router.getProcedure(unit, version, methodName);
  const hooks = proc ? router.hooksFor(proc) : (router.rootHooks ?? EMPTY_HOOKS);
  const target = proc ? method : UNKNOWN_TARGET;
  const wrong = noFeed(proc, method);
  const origin = originOf(client, credential);
  if (wrong !== null && hooks === EMPTY_HOOKS) return void refuse(client, id, wireError(wrong.code, wrong), target);
  // Registered before the first await, so an unsubscribe dispatched in the
  // same turn has something to find.
  const controller = new AbortController();
  const { signal } = controller;
  const full = takeFeed(client, id, controller, wrong);
  if (full !== null) return void refuse(client, id, wireError(full.code, full), target);
  // The subscription holds a slot from here: whatever fails before the pump
  // takes over — the connection's own gate, the context, an onSubscribe hook
  // — gives it back and ends the subscription for the peer, instead of
  // leaving a slot nothing frees and a subscriber nobody answers.
  let compiled = null;
  let context = null;
  let call = null;
  let args = undefined;
  // Past onSubscribe: what a hook took there comes back in onUnsubscribe,
  // whatever happens next.
  let subscribed = false;
  // The gate's policy for this feed, when one admitted it: it keeps the feed
  // under watch for as long as it runs — from the verdict on, so a logout
  // that lands while an onSubscribe hook is awaited ends it too.
  const policy = policyOf(client, router, proc);
  // The end of the feed for its hooks: a peer that left gave it up; one
  // that unsubscribed, or opened it again, was answered.
  const over = async (head) => {
    if (call === null) return;
    if (client.gone) void givenUp(client, context, hooks, call, 'end', signal.reason);
    else await responded(client, context, hooks, call, head, observersUntil(client.observerTimeout));
  };
  const unsubscribed = async (terminal) => {
    if (!subscribed || hooks.onUnsubscribe.length === 0) return;
    const until = observersUntil(client.observerTimeout);
    await runHooksSafe(hooks.onUnsubscribe, context, terminal, client, 'onUnsubscribe', call.extra, until);
  };
  // Ended by its peer before it was a feed: nobody waits for an answer.
  const left = async () => {
    abandon(client, id, controller);
    call?.rights?.close();
    await over(answerHead('end', id));
    context.settle();
  };
  try {
    context = client.createContext(signal, {
      method,
      procedure: proc,
      callMeta: packet.meta === undefined ? null : sanitizeMeta(packet.meta, client.metaMax),
    });
    call = invocationFor(client, packet, context, hooks, policy, input, 'packet', origin);
    if (!client.isReady) await client.ready;
    if (signal.aborted) return void (await left());
    if (call !== null) {
      call.begun = true;
      if (hooks.onRequest.length > 0) await runHooks(hooks.onRequest, context, call.head, call.extra);
      if (signal.aborted) return void (await left());
    }
    if (wrong !== null) throw wrong;
    if (policy === null && !hasSession(client) && proc.access !== 'public') throw noSession(refusedFor(client), true);
    compiled = router.compiledFor(proc);
    // The gate takes the context: its functions read the call, and the
    // principal it admits rides on it into the handler.
    if (policy !== null) {
      let refused = client.gate.check(client, context, policy, credential, extraOf(call));
      if (isPending(refused)) refused = await refused;
      if (signal.aborted) return void (await left());
      if (refused !== null) throw refused;
      client.gate.watch(client, controller, policy, context);
    }
    if (hooks.onSubscribe.length > 0) await runHooks(hooks.onSubscribe, context, call.head, call.extra);
    subscribed = true;
    if (hooks.preParsing.length > 0) await runParsing(hooks.preParsing, context, call.input, call.extra);
    if (call !== null) args = call.parse();
    else args = input === null ? packet.args : input.value;
  } catch (error) {
    const failure = await failedWith(client, context, hooks, call, 'end', error, statusOf(client, error, call), false);
    const wire = wireError(failure.code, failure.error);
    // The id is another feed's: an `end` under it would be taken for its.
    const replaced = isReplaced(client, id, controller);
    abandon(client, id, controller);
    call?.rights?.close();
    if (!replaced) refuse(client, id, wire, target, failure.serialized);
    await over(answerHead('end', id, failure.code));
    await unsubscribed({ type: 'end', id, error: wire });
    context?.settle();
    return;
  }
  if (hooks.onRequestAbort.length > 0) {
    // A generator that waits for its next value may never hear of the
    // disconnect: said at once, as a call's is.
    const onAbort = () => {
      if (call.handling && client.gone) void givenUp(client, context, hooks, call, 'end', signal.reason);
    };
    signal.addEventListener('abort', onAbort, { once: true });
  }
  const gated = policy !== null;
  const options = { id, method, procedure: proc, context, args, lastEventId, signal, hooks, compiled, gated, call };
  // The span covers the subscription's whole life, not just its setup: the
  // interesting number is how long a feed ran and how much it yielded.
  const started = now();
  client.otel.recordSubscription(1, method);
  return client.otel.withSpan({ client, packet, target: method, suffix: ' subscribe' }, async (handle) => {
    let terminal = { type: 'end', id };
    // A mutable record rather than a changed return shape: runSubscription's
    // contract is "the terminal packet", and it should stay that. `error`:
    // the one behind the terminal packet's, for the hooks.
    const stats = { values: 0, error: null };
    let serialized = null;
    try {
      terminal = await runSubscription(client, { ...options, stats });
    } catch (error) {
      terminal = { type: 'end', id, error: wireError(statusOf(client, error, call), error) };
      stats.error = error;
      client.otel.recordError(handle, error, terminal.error.code);
    }
    if (terminal.error && call !== null) {
      const failure = await failedWith(client, context, hooks, call, 'end', stats.error, terminal.error.code, false);
      serialized = failure.serialized;
      if (failure.error === null) terminal = { type: 'end', id, error: wireError(failure.code, null) };
    }
    // One `end` per feed, under an id that is still this feed's: a resume
    // opened another under it, and the peer took this `end` for that one's —
    // an SSE client dropped every feed it had just resumed.
    const replaced = isReplaced(client, id, controller);
    abandon(client, id, controller);
    call?.rights?.close();
    // The peer is told, but nobody was: a subscription that dies server-side
    // used to leave no trace at all on this side of the wire.
    const clipped = clip(id);
    const code = terminal.error?.code;
    const reason = terminal.error?.details?.reason;
    const entry = { event: 'subscribe.end', id: clipped, method: clip(method), code, reason };
    // A feed the gate ended is a credential that ran out, or was taken back:
    // the peer's to renew, and said at the level a peer-driven line gets; so
    // is a right nobody could ask.
    const isRefusal = code === 401 || code === 403 || isUndecided({ code, details: terminal.error?.details });
    const ended = gated && isRefusal;
    const level = ended ? levelFor(client, `subscribe.end.${refusedKind(code)}`) : 'warn';
    if (terminal.error) client.log[level](entry, `${client.source}\tSUBSCRIBE\t${clipped}\t${code}`);
    else client.log.debug(entry);
    let outcome = 'complete';
    if (terminal.error) outcome = 'error';
    else if (signal.aborted) outcome = 'unsubscribed';
    if (!replaced) sendEnd(client, terminal, serialized);
    await over(answerHead('end', id, code));
    // Fires on EVERY end — completion, error, unsubscribe, disconnect — so
    // a quota taken in onSubscribe always comes back.
    await unsubscribed(terminal);
    context.settle();
    client.otel.recordSubscription(-1, method);
    client.otel.recordSubscriptionValues(stats.values, method);
    client.otel.endSpan(handle, {
      'wrpc.subscription.values': stats.values,
      'wrpc.subscription.terminal': outcome,
      'wrpc.subscription.resumed': lastEventId !== undefined && lastEventId !== null,
      'rpc.wrpc.status_code': terminal.error?.code,
    });
    client.otel.recordCall(method, outcome === 'error' ? 'error' : 'ok', terminal.error?.code, now() - started);
  });
};

const handleUnsubscribe = (client, packet) => {
  const { id } = packet;
  const controller = client.subscriptions.get(id);
  if (!controller) return; // already finished, or never existed
  client.subscriptions.delete(id);
  // The pump notices the abort, stops pulling, and answers with `end`.
  controller.abort(new ClosedError('Unsubscribed by the client', { code: 'ALX_ERR_ABORTED' }));
};

// What the sender of a stream is told, once, when the stream is over on
// this end before its sender ended it (WrpcReadable.onCancel) — a `callback`
// error on the stream's id, which ends the sender's writable.
//
// A stream that FAILED (`stream.error`) is answered whoever sent it, as it
// was: a chunk past its announced size or an `end` short of it (400), bytes
// past `maxStreamBuffer` (413, said at debug like the 429 of `maxStreams`:
// any peer can drive it in a loop).
//
// One its reader LET GO of (`readable.terminate()`) is said — with the
// reader's reason, 499 when it gave none — only to a sender that asked
// (`cancel` on its announcement): a 1.0 or 2.0.1 client reports the packet
// as a callback nobody waited for. And not for a stream that arrived whole:
// there is nothing left to stop, and what its reader made of it is the
// answer of the call that named it.
const tellSender = (client, stream, asked) => (reason) => {
  let error = reason;
  if (stream.error === null) {
    if (!asked || stream.bytesReceived === stream.size) return;
    // Written for the sender, whatever its code — `expose` is set where the
    // error is made (terminate() builds the reader's reason with it): a 5xx
    // message is otherwise a server internal and stays here.
    if (error === null) {
      error = new WrpcError(`Stream ${stream.label} is no longer read`, { code: CANCELLED, expose: true });
    }
  }
  const { code } = error;
  // A stream that broke its announcement is a peer breaking the protocol;
  // the rest — a cap, a sweep, a reader that let go — is traffic.
  if (code === 400) return void violation(client, stream.id, error);
  client.error(code, { id: stream.id, error, level: 'debug' });
};

// Where the carrier cannot hold a sender back — uWebSockets.js, whatever
// `attach` binds — a sender that asked (`pace` on its announcement) is told
// how far it may send instead: a window past what its reader has taken
// (WrpcReadable's onPace), a share of what the connection may hold
// (windowOf). Its reader falling behind then stops the sender at the limit,
// where it used to fail the stream with the 413 of `maxStreamBuffer`.
const paceSender = (client, readable) => {
  paceReader(client.streams, readable, client.maxStreamBuffer, (word) => client.send(word));
};

// A peer that breaks the stream protocol — a chunk for a stream it never
// announced, an `end` short of the size it promised, a packet that is none —
// is answered 400 every time, and can do it in a loop: each used to be an
// error-level line with a stack, two hundred of them for 20 KB of frames.
// The first one on a connection is a warning, so that somebody looking at
// the log sees that a peer does it; the rest are said at debug, like the
// 429 and the 413 any peer can drive.
const violation = (client, id, error) => {
  if (!client.violated) {
    client.violated = true;
    client.log.warn({ event: 'stream.violation', code: 400, id: clip(id), message: clip(error.message, 256) });
  }
  client.error(400, { id, error, level: 'debug' });
};

// A stream as an error names it: by its id, and by its name where the packet
// had one — an `end` or a `terminate` has none. Both are the peer's text.
const tagOf = (id, name) => (name === undefined ? clip(id) : `${clip(id)}/${shown(name)}`);

const handleStream = async (client, packet) => {
  const { id, name, size, status } = packet;
  try {
    // Request/response transports cannot carry streams; without this the
    // call would register a stream and never answer, hanging the request
    if (!client.persistent) throw new WrpcError('Streams require a persistent connection', { code: 400 });
    if (!client.binary) throw new WrpcError('Streams require a binary transport', { code: 400 });
    // The receiver's word on a stream this end SENDS: how far it may go
    // (Client.paceStream). Told apart by its status, never by which map
    // holds the id — both ends make ids, and one of each may be the same.
    if (status === 'limit') return void client.paceStream(packet);
    const stream = client.streams.get(id);
    if (status) {
      // A terminate promises nothing, so one for a stream this end does not
      // hold has nothing to answer for: its announcement was refused, or
      // the stream is long over. It is what a sender told that its stream
      // is not wanted sends back (WrpcWritable.cancel) — answered, the
      // refusal of one stream came back as two errors.
      if (!stream && status === 'terminate') return;
      if (!stream) throw new WrpcError(`Stream ${tagOf(id, name)} is not initialized`, { code: 400 });
      // A status the protocol does not have used to fall through to the
      // delete below: the stream forgotten, its reader left waiting where
      // not even the connection's close could reach it.
      if (status !== 'end' && status !== 'terminate') {
        throw new WrpcError('Stream packet structure error', { code: 400 });
      }
      if (status === 'terminate') {
        // The sender's own end: nobody to tell. Forgotten before anything
        // else — an announcement right behind this packet is dispatched in
        // the same turn, and found the slot still taken: at `maxStreams` a
        // sender that gave one stream up to open another was answered 429.
        //
        // For its reader it is a FAILURE, not an end: the sender promised
        // `size` bytes and took the promise back (its source failed, it was
        // told to stop). A loop that simply stopped let a handler store the
        // part that had arrived as if it were the whole.
        stream.onCancel = null;
        client.streams.delete(id);
        return void stream.fail(`Stream ${stream.label} was terminated by its sender`, CANCELLED);
      }
      try {
        await stream.end();
      } catch {
        // Short of its announced size (WrpcReadable.end): the sender is
        // told now (tellSender), and the stream kept until its reader has
        // come to be told too — close() waits for one — where it used to
        // be kept for good, its reader waiting for the missing bytes.
        await stream.close();
      }
      if (client.streams.get(id) === stream) client.streams.delete(id);
      return;
    }
    // A size is a count of bytes: zero is a stream, minus one is not.
    const valid = typeof name === 'string' && Number.isSafeInteger(size) && size >= 0;
    if (!valid) throw new WrpcError('Stream packet structure error', { code: 400 });
    if (stream) throw new WrpcError(`Stream ${tagOf(id, name)} is already initialized`, { code: 400 });
    // Capped like calls and subscriptions: an announced stream holds its
    // readable until a handler reads it, and the peer decides how many.
    if (client.streams.size >= client.maxStreams) {
      client.otel.recordStream('receive', 'refused', 429);
      client.log.debug({ event: 'stream.capacity', code: 429, max: client.maxStreams, direction: 'receive' });
      return void client.error(429, {
        id,
        error: new WrpcError('Too many open streams', { code: 429 }),
        level: 'debug',
      });
    }
    {
      const readable = new WrpcReadable(id, name, size);
      // A chunk waits for room only where its wait pauses the socket; where
      // nothing does, it is queued as it comes and `maxStreamBuffer` is the
      // bound (handleBinary). And where it pauses, room is the connection's
      // as well as the stream's: what all of its streams have queued is
      // counted (ledgerOf), so that the socket stays paused while they hold
      // more than `maxStreamBuffer` allows — whichever reader is behind.
      if (client.paced) {
        readable.maxWaiting = Infinity;
        client.ledger ??= ledgerOf(client);
        readable.ledger = client.ledger;
      } else {
        readable.maxWaiting = 0;
      }
      readable.onCancel = tellSender(client, readable, packet.cancel === true);
      if (packet.pace === true && !client.paced) paceSender(client, readable);
      // Counted when it is over, however that comes about: read to its end
      // (closed), cut short or refused by a cap (failed, with its code), or
      // let go of by its reader (terminated).
      readable.once('close', () => {
        const { error } = readable;
        const outcome = error !== null ? 'failed' : readable.status;
        client.otel.recordStream('receive', outcome, error === null ? undefined : error.code);
      });
      client.streams.set(id, readable);
      // What nobody comes to read is not kept for the connection's life.
      client.watchStreams();
    }
  } catch (error) {
    violation(client, id, error);
  }
};

const handleBinary = async (client, data, router = null, options = EMPTY_OPTIONS) => {
  // A 0x00 first byte is never a chunk (an id is at least one byte): an
  // attachments frame is a packet with its bytes, dispatched as one.
  if (data.length > 1 && data[0] === FRAME_MARK) {
    if (router !== null && isAttachmentsFrame(data)) return void handleMessage(client, data, router, options);
    // The binary form of a negotiated packet codec: a packet, sent only by
    // a peer that agreed on it — anyone else's is refused below.
    if (router !== null && data[1] === FRAME_PROTOARRAY && client.codec?.form === 'binary') {
      return void handleMessage(client, data, router, options);
    }
    client.log[levelFor(client, 'frame.refused')]({ event: 'frame.refused', kind: data[1] });
    return void client.error(400, { error: new WrpcError('Unexpected framed message', { code: 400 }), level: 'debug' });
  }
  const { id, payload } = chunkDecode(data);
  const upstream = client.streams.get(id);
  if (!upstream) {
    return void violation(client, id, new WrpcError(`Stream ${clip(id)} is not initialized`, { code: 400 }));
  }
  // What arrived for a stream this end holds, counted as it arrives — kept,
  // refused by a cap, or dropped into a stream that is over: it used to be
  // counted after the push, so the chunk a cap refused was the one chunk
  // the counter never saw.
  client.otel.recordStreamBytes('receive', payload.length);
  try {
    // A readable applies its high-water mark only once somebody reads it
    // (it cannot hold the socket for a reader a later packet starts), so
    // until then every chunk is kept — and the peer decides how many. The
    // announced size bounds nothing: it is the peer's word too — and so is
    // the size of a chunk, which is why each is counted with what it costs
    // to hold (CHUNK_COST), not by its bytes alone. Past
    // `maxStreamBuffer` across the connection's unread streams, the one
    // this chunk is for fails: let go of, its sender answered 413
    // (tellSender), its reader — if one ever comes — told why.
    //
    // A stream that HAS a reader is held back by it where the carrier can
    // pause (`client.paced`): its chunk waits, and is never refused — but
    // what it has queued counts against the cap of the stream nobody reads
    // yet, which it did not: a backlog left the count with its first reader,
    // and a connection held its cap once for every upload sent ahead of a
    // call. Where the carrier cannot pause, a reader that is behind is held
    // to the same cap — the alternative was a queue a thousand chunks long,
    // of chunks as large as the peer liked.
    // The rule itself is overCap's (streams.js), one for both ends.
    const refusal = overCap(client.streams, upstream, payload.length, client.maxStreamBuffer, client.paced);
    if (refusal !== null) {
      upstream.fail(refusal, 413);
      return void client.log.debug({ event: 'stream.buffer', code: 413, max: client.maxStreamBuffer });
    }
    // Rejects for the chunk that takes a stream past its announced size:
    // answered where it failed, once — the stream stays, failed, and drops
    // the rest until its sender ends it.
    await upstream.push(payload);
  } catch (error) {
    if (error !== upstream.error) client.error(400, { id, error });
  }
};

// Inbound events (client -> server) are fire-and-forget: the packet carries
// no id, so there is nothing to answer on and nothing to answer with. A
// rejected or failing event is therefore reported to the server log — the
// wire stays silent, which is what makes an event an event.
//
// The log line keeps the raw target — logs are not aggregated by name.
//
// One that passes hooks waits for its turn (src/event-order.js): the hooks
// of the event before it are awaited, and it would overtake them.
const handleEvent = async (client, packet, router, input = null, options = EMPTY_OPTIONS, size = 0) => {
  const credential = takeCredential(packet);
  const { name: target } = packet;
  // Request/response transports cannot carry events. Without this the
  // handler would run and the HTTP request would never be answered — the
  // response is only written when something calls send/error — pinning the
  // socket and its server-side Client open for as long as the peer keeps
  // the connection. `handleStream` guards the same hazard.
  if (!client.persistent) {
    return void client.error(400, { error: new WrpcError('Events require a persistent connection', { code: 400 }) });
  }
  const { unit, version, name } = parseTarget(target);
  const handler = router.getEventHandler(unit, version, name);
  const hooks = handler ? router.hooksFor(handler) : (router.rootHooks ?? EMPTY_HOOKS);
  const event = { handler, hooks, input, credential, origin: originOf(client, credential) };
  if (hooks === EMPTY_HOOKS) {
    if (!handler) return void said(client, 'event.unknown', `EVENT\t${clip(target)}\tno handler`);
    return runEvent(client, packet, router, event, null);
  }
  client.eventQueue ??= orderEvents(client, options.eventOrder ?? DEFAULT_ORDER);
  const run = (started) => {
    runEvent(client, packet, router, event, started).catch(contain(client, 'EVENT')).finally(started);
  };
  client.eventQueue.push(target, run, size);
};

const DEFAULT_ORDER = normalizeEventOrder(undefined, 'eventOrder', { out: false });

const orderEvents = (client, order) =>
  new EventOrder(order.in, {
    limit: order.limit,
    bytes: order.bytes,
    drop: order.drop,
    dropped: (name) => {
      client.eventsDropped++;
      client.otel.recordEventDropped();
      const { limit, bytes } = order;
      const entry = { event: 'events.dropped', name: clip(name), dropped: client.eventsDropped, limit, bytes };
      client.log[levelFor(client, 'events.dropped')](entry);
    },
    failed: (name, error) => {
      const entry = { event: 'events.order', name: clip(name) };
      if (error !== null) entry.err = error;
      client.log[levelFor(client, 'events.order')](entry);
    },
  });

// What the line of an event the gate refused says: its kind, and why.
const refusalOf = ({ code, details }) => [`event.${refusedKind(code)}`, `${code}\t${details?.reason ?? ''}`];

// One event, through its phases. `started`: called once its handler runs,
// null where nothing waits for it. An event carries no id to answer on: a
// refusal is a line, as a failure is.
const runEvent = async (client, packet, router, event, started) => {
  const { name: target } = packet;
  const { handler, hooks, input, credential, origin } = event;
  let context = null;
  let call = null;
  // The line of a refusal, which is the peer's doing; a failure is a warning.
  let refusal = null;
  // The hooks that observe its end, once they were started.
  let ending = null;
  const work = async () => {
    if (hooks.preParsing.length > 0) await runParsing(hooks.preParsing, context, call.input, call.extra);
    let data = undefined;
    if (call !== null) data = call.parse();
    else data = input === null ? packet.data : input.value;
    await handler.invoke(context, data, hooks, router.compiledFor(handler), 0, call);
  };
  try {
    if (!client.isReady) await client.ready;
    context = client.createContext(null, {
      method: target,
      procedure: handler,
      callMeta: packet.meta === undefined ? null : sanitizeMeta(packet.meta, client.metaMax),
    });
    const policy = policyOf(client, router, handler);
    call = invocationFor(client, packet, context, hooks, policy, input, 'packet', origin);
    if (call !== null) {
      call.onHandler = started;
      call.begun = true;
      if (hooks.onRequest.length > 0) await runHooks(hooks.onRequest, context, call.head, call.extra);
    }
    if (!handler) {
      refusal = ['event.unknown', 'no handler'];
      throw new WrpcError('Not Found', { code: 404 });
    }
    if (policy === null && !hasSession(client) && handler.access !== 'public') {
      refusal = ['event.forbidden', 'session required'];
      throw noSession(refusedFor(client));
    }
    if (policy !== null) {
      let refused = client.gate.check(client, context, policy, credential, extraOf(call));
      if (isPending(refused)) refused = await refused;
      if (refused !== null) {
        refusal = refusalOf(refused);
        throw refused;
      }
    }
    // The span opens once the name is known to be one of the router's: a
    // span per random string is a cardinality bomb. Telemetry off: no span
    // closure, no options object — just the work.
    if (client.otel.enabled) {
      const span = { client, packet, target, kind: SPAN_KIND_CONSUMER, suffix: ' event' };
      await client.otel.withSpan(span, async (handle) => {
        try {
          await work();
        } catch (error) {
          client.otel.recordError(handle, error);
          throw error;
        } finally {
          client.otel.endSpan(handle);
        }
      });
    } else await work();
    if (call !== null) ending = responded(client, context, hooks, call, answerHead('event', null));
  } catch (error) {
    if (error === call?.rights?.refused) refusal = refusalOf(error);
    // Nothing is sent, so nothing passes onSend (`sent`).
    const code = statusOf(client, error, call);
    await failedWith(client, context, hooks, call, 'event', error, code, true);
    if (refusal !== null) said(client, refusal[0], `EVENT\t${clip(target)}\t${refusal[1]}`);
    else client.warn(`EVENT\t${clip(target)}\t${error?.stack ?? error?.message ?? error}`);
    if (call !== null) ending = responded(client, context, hooks, call, answerHead('event', null, code));
  } finally {
    call?.rights?.close();
    if (context !== null) settled(context, ending);
  }
};

// Every dispatch below is fire-and-forget, so a rejection has nobody to
// reach: under node's default --unhandled-rejections=throw one would take
// the process down. The handlers answer their own errors; this is the last
// line of defence for the ones that cannot (a broken transport, a console
// that throws), and it must never throw itself.
const contain = (client, label) => (error) => {
  try {
    client.warn(`${label}\t${error?.stack ?? error}`);
  } catch {
    // Nothing left to report through.
  }
};

// Only a connection that stays open can carry a stream of values or a
// cancellation that arrives after the call: on a request/response transport
// these have to be refused, or the request is never answered.
const needsConnection = (client, id, what) => {
  if (client.persistent) return false;
  client.error(400, { id, error: new WrpcError(`${what} requires a persistent connection`, { code: 400 }) });
  return true;
};

// A ping that names codecs (`enc`: its ids, in its order of preference) is
// a Node ws client offering per-message compression for its own frames.
// Only the client compresses on this wire, so the rule of src/compression
// reduces to one choice — the first codec of ITS list configured here
// (`options.compression`): the pong names that one id back and the client's
// marked binary frames are inflated with it from then on (core
// attachSocket); nothing in common, a plain pong, and the client stays
// plain. Only on a WebSocket: the other carriers negotiate their own way.
const negotiatePing = (client, enc, options) => {
  const agreed = client.transportKind === 'ws' ? negotiate(options.compression ?? null, enc) : null;
  const active = agreed === null ? null : agreed.decode;
  client.compression = active;
  client.send(active === null ? { type: 'pong' } : { type: 'pong', enc: active.id });
};

const isPacketId = (id) =>
  typeof id === 'string' ? id.length !== 0 && id.length <= MAX_PACKET_ID : typeof id === 'number' && id !== 0;

// `size`: what the packet took of its message, for whatever keeps it waiting.
const handlePacket = (client, packet, router, options = EMPTY_OPTIONS, size = 0) => {
  const { id, type, method, name } = packet;
  const hasId = isPacketId(id);
  // The target is type-checked, not just truthiness-checked: a non-string
  // `method`/`name` would throw inside parseTarget, and these calls are not
  // awaited. A malformed packet has to fall through to the error below.
  if (type === 'call' && hasId && typeof method === 'string') {
    return void handleRpc(client, packet, router, inputOf(client, packet, router, 'a')).catch(contain(client, 'CALL'));
  } else if (type === 'subscribe' && hasId && typeof method === 'string') {
    if (!client.persistent) {
      const error = { message: 'Subscriptions require a persistent connection', code: 400 };
      return void refuse(client, id, error, UNKNOWN_TARGET);
    }
    const input = inputOf(client, packet, router, 'a');
    return void handleSubscribe(client, packet, router, input).catch(contain(client, 'SUBSCRIBE'));
  } else if (type === 'unsubscribe' && hasId) {
    if (needsConnection(client, id, 'Subscriptions')) return;
    return void handleUnsubscribe(client, packet);
  } else if (type === 'cancel' && hasId) {
    if (needsConnection(client, id, 'Cancellation')) return;
    return void handleCancel(client, packet);
  } else if (type === 'stream' && hasId) {
    return void handleStream(client, packet).catch(contain(client, 'STREAM'));
  } else if (type === 'event' && typeof name === 'string' && name) {
    const input = inputOf(client, packet, router, 'o');
    return void handleEvent(client, packet, router, input, options, size).catch(contain(client, 'EVENT'));
  } else if (type === 'callback' && hasId && typeof id === 'string') {
    // Asks only travel on persistent transports, so a callback on HTTP can
    // never match one — and it MUST still be answered, or the request (and
    // every other slot of its batch) would hang unanswered forever.
    if (needsConnection(client, id, 'Callbacks')) return;
    // The answer to an ask this server sent (client.ask / Broadcast.ask).
    // An unmatched one — late after its timeout, or simply never asked — is
    // logged, not answered: an error callback to a callback could ping-pong.
    // The id is peer-controlled text: bounded and escaped before it becomes
    // a log line.
    if (client.settleAnswer(packet)) return;
    // Not an ask's answer. An error on the id of a stream this end sends
    // is its receiver's word on it — its reader let go, or it failed
    // there — and the writable stops (Client.cancelStream). A 499 for a
    // stream that is over by now crossed the stream's end on the wire: it
    // is expected, and nobody's warning.
    const { error } = packet;
    if (error !== null && typeof error === 'object' && (client.cancelStream(packet) || error.code === CANCELLED)) {
      return;
    }
    return void client.warn(`ANSWER\t${JSON.stringify(clip(id))}\tno pending ask`);
  } else if (type === 'ping') {
    // A client's offer of typed payloads (protocol.md#typed-payloads): the
    // pong answers which of them this connection types from now on.
    if (packet.pt !== undefined) return void client.send({ type: 'pong', pt: client.agreePayloads(packet.pt) });
    // App-level heartbeat: a browser WebSocket cannot see protocol pings,
    // so liveness is measured with packets the client can observe.
    if (packet.enc !== undefined) return void negotiatePing(client, packet.enc, options);
    // A port's first ping names the revision its page speaks; the answer
    // names this end's. Anywhere else the field means nothing.
    if (packet.v !== undefined) {
      const v = client.negotiateRevision(packet.v);
      // `pace`: this end keeps to a stream's limit and says its own — what
      // a port's page asks before it sets `pace` on an announcement, since
      // what is behind a port may be a worker that carries neither.
      if (v !== 0) {
        // A negotiated codec's tokens may ride it: the pong names the one
        // picked, and leaves in JSON — the codec starts behind it.
        const token = packet.codec === undefined ? null : client.selectCodec(packet.codec, 'port');
        if (token === null) return void client.send({ type: 'pong', v, pace: true });
        client.send({ type: 'pong', v, pace: true, codec: token });
        return void client.openCodec(token);
      }
    }
    // The ping a port paces what it posts by is answered in kind: its page
    // tells this pong from the one that answers its heartbeat.
    if (packet.pace === true) return void client.send({ type: 'pong', pace: true });
    return void client.send({ type: 'pong' });
  } else if (type === 'pong' && client.persistent) {
    return; // answer to a server-initiated ping; liveness is the transport's
  }
  // The id travels with the refusal when the packet carried one: an HTTP
  // batch answers positionally, so an id-less error would lose this slot and
  // shift every answer after it.
  // Structurally valid JSON that is not a packet this protocol has: a
  // version skew, a proxy rewriting bodies, or somebody else's client
  // pointed at this port. `handleMessage` already logs frames that do not
  // parse; this is the other half of the same funnel, and was silent.
  const error = new WrpcError('Packet structure error', { code: 500 });
  const level = levelFor(client, 'packet.unknown');
  client.log[level]({ event: 'packet.unknown', code: 500, type: typeof type === 'string' ? clip(type) : null });
  client.error(500, { id: hasId ? id : '', error, level: 'debug' });
};

// A JSON array is a batch frame: several packets in one message, each
// answered on its own (on a request/response transport the answers come
// back as an array in the same order — see ServerHttpTransport).
// An attachments frame's packet, or null when the server opted out or the
// frame is malformed — both land in the same 'packet.malformed' funnel.
const parseFrame = (data, options) => {
  if (options.attachments === false) return null;
  try {
    return decodeAttachments(data);
  } catch {
    return null;
  }
};

const handleMessage = (client, data, router, options = {}) => {
  // A frame is checked before the codec seam: `decodePacket` is the JSON
  // (or codec) parse, and a frame is neither — except on a connection that
  // negotiated a codec, which reads its own frames.
  let parsed = null;
  if (typeof data !== 'string' && isAttachmentsFrame(data) && client.codec?.negotiated !== true) {
    parsed = parseFrame(data, options);
  } else if (client.decodePacket) parsed = client.decodePacket(data, router.parsesRaw === true);
  else parsed = readMessage(`${data}`, router.parsesRaw === true);
  handleParsed(client, parsed, data, router, options);
};

// handleMessage past its parse, for a caller that already parsed the
// message — the HTTP packet path reads a batch's ids before the client
// exists, and parsing the body a second time here held packet mode at 214k
// requests/s against 245k parsed once (bench/http-call.js). `data` is the
// raw message, for the log line and for its length.
const handleParsed = (client, parsed, data, router, options = {}) => {
  // jsonParse answers null for both "malformed" and "the literal null", and
  // the `|| {}` below hides the difference. This is the single funnel every
  // unparseable packet in the system passes through, so it is worth a line
  // — ONE line: the empty packet it used to fall through as would have been
  // reported again as `packet.unknown`, and then a third time as the
  // error-level answer. The answer is the same id-less 500.
  if (parsed === null) {
    client.log[levelFor(client, 'packet.malformed')]({ event: 'packet.malformed', bytes: data?.length ?? 0 });
    return void client.error(500, { error: new WrpcError('Packet structure error', { code: 500 }), level: 'debug' });
  }
  const packet = parsed || {};
  const size = data?.length ?? 0;
  if (!Array.isArray(packet)) return void handlePacket(client, packet, router, options, size);
  const { maxBatch = DEFAULT_MAX_BATCH } = options;
  if (packet.length === 0 || packet.length > maxBatch) {
    const error = new WrpcError(`Batch size must be between 1 and ${maxBatch}`, { code: 400 });
    // Debug for the same reason as the 429 above: any peer can send an
    // oversize batch in a loop, and a warn per attempt would make the log
    // the thing that falls over.
    client.log.debug({ event: 'batch.refused', code: 400, size: packet.length, max: maxBatch });
    return void client.error(400, { error, level: 'debug' });
  }
  // Several calls with one request: each has its own view of it.
  const { hostShared } = client;
  client.hostShared = true;
  for (let i = 0; i < packet.length; i++) {
    const item = packet[i];
    handlePacket(client, item && typeof item === 'object' ? item : {}, router, options, size / packet.length);
  }
  client.hostShared = hostShared;
};

// The two entry points for a transport that announces its traffic as
// 'packet'/'chunk' events (RpcServer.attach, PeerHost.attach, attachPort):
// what the handlers throw or reject with stays here — a listener that threw
// would reject the transport's emit(), which nobody awaits, and a rejected
// handleBinary used to be an unhandled rejection outright.
const dispatchMessage = (client, text, router, options) => {
  try {
    handleMessage(client, text, router, options);
  } catch (error) {
    contain(client, 'PACKET')(error);
  }
};

const dispatchBinary = (client, bytes, router, options) =>
  void handleBinary(client, bytes, router, options).catch(contain(client, 'CHUNK'));

module.exports = {
  CANCELLED,
  DEFAULT_MAX_BATCH,
  UNKNOWN_TARGET,
  sanitizeMeta,
  split,
  parseParams,
  parseTarget,
  handleRpc,
  handleCancel,
  handleSubscribe,
  handleUnsubscribe,
  handleStream,
  handleBinary,
  handleEvent,
  isPacketId,
  handlePacket,
  handleMessage,
  handleParsed,
  dispatchMessage,
  dispatchBinary,
};
