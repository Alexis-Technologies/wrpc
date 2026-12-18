'use strict';

const { jsonParse } = require('../utils.js');
const { WrpcReadable, overCap, shown, paceReader, ledgerOf } = require('../streams.js');
const { chunkDecode } = require('../chunks.js');
const { negotiate } = require('../compression/index.js');
const { hasBytes, encodeAttachments, isAttachmentsFrame, decodeAttachments } = require('../attachments.js');
const { FRAME_MARK, FRAME_PROTOARRAY, TYPED_IN } = require('../wire.js');
const { runSubscription } = require('./subscriptions.js');
const { written, answerHead } = require('./server-transport.js');
const { runHooks, runShaping, runHooksSafe } = require('./router.js');
const { publicErrorMessage, publicErrorDetails, wireError, clip, lineLevels } = require('./errors.js');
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
// are this file's own names — a closed set — so the table cannot grow.
const spoken = new WeakMap();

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
const levelFor = (client, kind) => {
  const host = client.server ?? client;
  let levels = spoken.get(host);
  if (levels === undefined) spoken.set(host, (levels = lineLevels()));
  return levels(kind);
};

const isError = (value) => value?.constructor?.name?.includes('Error') || false;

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
const parseParams = (params) => (params ? Object.fromEntries(new URLSearchParams(params)) : {});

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
// none runs — no gate on the host, or a policy that is off for this
// procedure — and the 3.1 session check applies instead.
const policyOf = (client, router, proc) => {
  const gate = client.gate;
  return gate ? gate.policyFor(router, proc) : null;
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
const admitCall = (client, router, proc, context, credential = null) => {
  const policy = client.gate.policyFor(router, proc);
  if (policy !== null) return client.gate.check(client, context, policy, credential);
  if (hasSession(client)) return null;
  const code = refusedFor(client);
  return new WrpcError(code === 503 ? 'Session store unavailable' : 'Forbidden', { code });
};

const isPending = (value) => value !== null && typeof value.then === 'function';

// What the gate refused is the peer's doing — a missing or stale credential,
// a right it does not have — and said at the level a peer-driven line gets;
// a store that could not be asked (503) is this side's, and stays an error.
const refusalLevel = (client, code, kind) => {
  if (code === 401) return levelFor(client, `${kind}.unauthenticated`);
  if (code === 403) return levelFor(client, `${kind}.forbidden`);
  if (code === 503) return 'error';
  return levelFor(client, `${kind}.refused`);
};

const refuseCall = (client, id, code, method, event) => {
  let level = 'warn';
  if (code === 429) level = 'debug';
  else if (code === 503) level = 'info';
  const clipped = clip(method);
  client.log[level]({ event, code, id: clip(id), method: clipped }, `${client.source}\tCALL\t${clipped}\t${code}`);
  client.otel.recordCall(method, 'error', code);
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

const serializeAnswer = (client, serialize, callback, hooked, method = null) => {
  const { result } = callback;
  if (result === undefined) return UNWRITTEN;
  // A result its connection types (protocol.md#typed-payloads): written by
  // the schema both ends agreed on, in place of the serializer — whose
  // projection a schema already is. A hook is handed the JSON.
  const { codec } = client;
  // The key is built only on a connection that agreed on any: a JSON one
  // pays one read here, never a string per call.
  if (method !== null && codec !== null && codec.negotiated === true && codec.payloads?.size > 0) {
    const typed = codec.payloads.write(`r:${method}`, result);
    if (typed !== null) {
      return { field: 'result', payload: hooked ? JSON.stringify(result) : undefined, projected: true, typed };
    }
  }
  if (client.attachments && (codec === null || codec.negotiated === true) && hasBytes(result)) {
    if (serialize !== null) {
      throw new WrpcError('A result that holds bytes cannot go through a serializer: set serializer: false on it', {
        code: 500,
        expose: true,
      });
    }
    // The frame of the connection: a negotiated codec writes its header.
    const frame = codec === null ? encodeAttachments(callback) : codec.encode(callback, null, true);
    return { field: 'result', payload: frame, projected: false };
  }
  if (serialize !== null) {
    return { field: 'result', payload: written(serialize, result, method ?? 'a result'), projected: true };
  }
  if (!hooked) return UNWRITTEN;
  return { field: 'result', payload: JSON.stringify(result), projected: false };
};

// onSend: each hook is handed the payload the Serialization stage wrote —
// a JSON string, or the attachments frame of an answer that holds bytes —
// and one that answers a value replaces it, in the same form. The packet
// it reads says which answer this is and holds no result (answerHead);
// `replaced` tells a path that would write the result by a schema of its
// own (a typed REST body) that the hook's word is the answer.
const runSendHooks = async (hooks, context, packet, serialized) => {
  const head = answerHead(packet.id);
  let payload = serialized.payload;
  let replaced = false;
  for (let i = 0; i < hooks.length; i++) {
    const hook = hooks[i];
    const next = await hook(context, head, payload);
    if (next === undefined) continue;
    payload = next;
    replaced = true;
  }
  if (!replaced) return serialized;
  if (typeof payload !== 'string' && !(payload instanceof Uint8Array && isAttachmentsFrame(payload))) {
    throw new WrpcError('onSend must answer the payload as a string or an attachments frame', { code: 500 });
  }
  return { field: serialized.field, payload, projected: true, replaced: true };
};

// `parse`: the Parsing stage of a payload that arrived unparsed — a REST
// body — run after access and preParsing; one that throws answers 400. A
// packet's args were parsed with its frame, and have none.
const handleRpc = async (client, packet, router, parse = null) => {
  const credential = takeCredential(packet);
  const { id, method, args } = packet;
  const { unit, version, name: methodName } = parseTarget(method);
  const proc = router.getProcedure(unit, version, methodName);
  if (!proc) {
    // The target is UNKNOWN on the metric (an unbounded method string would
    // be a cardinality bomb) but present in the log, where it is the whole
    // point: this is what a stale client or a typo looks like.
    const clipped = clip(method);
    client.log[levelFor(client, 'call.unknown')](
      { event: 'call.unknown', code: 404, id: clip(id), method: clipped },
      `${client.source}\tCALL\t${clipped}\t404`,
    );
    client.otel.recordCall(UNKNOWN_TARGET, 'error', 404);
    return void client.error(404, { id, level: 'debug' });
  }
  if (client.calls.has(id)) {
    // Two calls with one id: a generateId that repeats, or a client that
    // retried without minting a fresh one. Either is a bug worth seeing.
    const error = new WrpcError(`Call ${clip(id)} is already in flight`, { code: 400 });
    client.log.warn({ event: 'call.duplicate', code: 400, id: clip(id), method: clip(method), err: error });
    client.otel.recordCall(method, 'error', 400);
    return void client.error(400, { id, error, level: 'debug' });
  }
  // Subscriptions are capped, and calls have to be too: each in-flight call
  // holds a controller, a context and (with a queue) a semaphore slot, so an
  // unbounded burst from one connection is memory the app never agreed to.
  if (client.calls.size >= client.maxCalls) {
    return void refuseCall(client, id, 429, method, 'call.capacity');
  }
  // A draining server finishes what it started and takes nothing new: the
  // 503 tells a well-behaved client to reconnect elsewhere.
  if (client.server?.draining) {
    return void refuseCall(client, id, 503, method, 'call.draining');
  }
  // The controller is what `{type:'cancel'}` and a disconnect reach: the
  // handler sees it as ctx.signal, and once it is aborted the call has
  // already been answered, so nothing this returns may be sent.
  //
  // Registered BEFORE the first await: a cancel batched behind the call in
  // the same frame is dispatched in the same turn, and would otherwise find
  // nothing to cancel.
  const controller = new AbortController();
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
    const hooks = router.hooksFor(proc);
    const compiled = router.compiledFor(proc);
    // Created before the first phase so onRequest can already enrich
    // ctx.state — the context is what ties the phases of one call together.
    const context = client.createContext(controller.signal, {
      method,
      procedure: proc,
      callMeta: packet.meta === undefined ? null : sanitizeMeta(packet.meta, client.metaMax),
    });
    // The span covers the whole invocation including session wait, access
    // check, validation and the timeout race — an argument error deserves an
    // error span and a duration sample exactly as much as a slow handler does.
    const run = async (handle) => {
      let status = 'ok';
      let code = undefined;
      let budget = 0;
      try {
        if (hooks.onRequest.length > 0) await runHooks(hooks.onRequest, context, packet);
        // One microtask hop per call skipped once the connection is ready —
        // which is every call after the first (bench/bench.js).
        if (!client.isReady) await client.ready;
        if (controller.signal.aborted) return void (status = 'cancelled');
        // The 3.1 check stays the first thing a host without `auth` runs,
        // one read in front of it (bench/auth-gate.js); the gate's verdict
        // is awaited only when it is a promise.
        if (client.gate && proc.access !== 'public') {
          let refused = admitCall(client, router, proc, context, credential);
          if (isPending(refused)) refused = await refused;
          if (controller.signal.aborted) return void (status = 'cancelled');
          if (refused !== null) {
            status = 'error';
            code = refused.code;
            release(client, id, controller);
            return void client.error(code, { id, error: refused, level: refusalLevel(client, code, 'call') });
          }
        } else if (!hasSession(client) && proc.access !== 'public') {
          status = 'error';
          code = refusedFor(client);
          release(client, id, controller);
          // A call without the session it needs is the peer's doing; a store
          // that could not be asked (503) is this side's, and stays an error.
          return void client.error(code, { id, level: code === 403 ? levelFor(client, 'call.forbidden') : 'error' });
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
        let input = args;
        if (hooks.preParsing.length > 0) {
          input = await runShaping(hooks.preParsing, context, input);
          if (controller.signal.aborted) return void (status = 'cancelled');
        }
        if (parse !== null) {
          try {
            input = parse(input);
          } catch {
            status = 'error';
            code = 400;
            release(client, id, controller);
            const error = new WrpcError('Bad Request', { code: 400 });
            return void client.error(400, { id, error, level: levelFor(client, 'call.unparsed') });
          }
        }
        const result = await proc.invoke(context, input, hooks, compiled, budget);
        if (controller.signal.aborted) return void (status = 'cancelled');
        if (isError(result)) {
          status = 'error';
          code = result.code;
          client.otel.recordError(handle, result, code);
          if (hooks.onError.length > 0) await runHooksSafe(hooks.onError, context, result, client.log, 'onError');
          release(client, id, controller);
          return void client.error(code, { id, error: result });
        }
        const callback = { type: 'callback', id, result };
        // Serialization, then onSend, as in fastify: what the hooks are
        // handed is the payload that will be written, and what they answer
        // replaces it — beside the head of the packet, not the packet.
        let serialized = serializeAnswer(
          client,
          compiled?.serialize ?? null,
          callback,
          hooks.onSend.length > 0,
          method,
        );
        if (hooks.onSend.length > 0) serialized = await runSendHooks(hooks.onSend, context, callback, serialized);
        release(client, id, controller);
        client.send(callback, { method, serialized });
        if (hooks.onResponse.length > 0) {
          await runHooksSafe(hooks.onResponse, context, callback, client.log, 'onResponse');
        }
      } catch (error) {
        if (controller.signal.aborted) return void (status = 'cancelled');
        code = error.code === 'ETIMEOUT' ? 408 : 500;
        if (typeof error.code === 'number') code = error.code;
        status = code === 408 ? 'timeout' : 'error';
        // A deadline that passed answers the caller, but the handler is still
        // running: its ctx.signal is what tells it to stop. Released below,
        // the call is out of client.calls, so no later disconnect could.
        if (code === 408) controller.abort(error);
        client.otel.recordError(handle, error, code);
        if (code === 408 && hooks.onTimeout.length > 0) {
          await runHooksSafe(hooks.onTimeout, context, error, client.log, 'onTimeout');
        }
        if (hooks.onError.length > 0) await runHooksSafe(hooks.onError, context, error, client.log, 'onError');
        release(client, id, controller);
        // A deadline the CALLER set, shorter than the procedure's own, is its
        // to choose and to miss: not an error-level line with a stack for
        // each. A procedure that outran its own timeout still is.
        const callers = code === 408 && budget > 0 && (proc.timeout === 0 || budget < proc.timeout);
        // Nor is a 429: what a handler answers a caller that asked for more
        // than it may have — one download too many (`maxOutboundStreams`), a
        // rate limit of the application's own — is that caller's to drive in
        // a loop, each one a line with a stack.
        let level = 'error';
        if (callers) level = levelFor(client, 'call.deadline');
        else if (code === 429) level = levelFor(client, 'call.limited');
        return void client.error(code, { id, error, level });
      } finally {
        release(client, id, controller);
        if (enabled) {
          client.otel.endSpan(handle, { 'rpc.wrpc.status_code': code, 'wrpc.status': status });
          client.otel.recordCall(method, status, code, now() - started);
        }
      }
    };
    // With telemetry off the span options object and the writer's own wrapper
    // are skipped, not just the no-op recorders — the client side guards its
    // span the same way.
    if (!enabled) return run(null);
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

// A subscription's terminal packet is `end`, refusals included: answering
// with a `callback` would make the client look for a call it never made.
// A 401 and a 403 are what a token that ran out looks like on every feed of
// every connection: one warning in ten seconds, the rest at debug.
const refuse = (client, id, code, message, target, details) => {
  const error = { message, code };
  if (details !== undefined) error.details = details;
  client.send({ type: 'end', id, error });
  // The id is the peer's: bounded to 255 by the packet rule, bounded again
  // for a log line, as every peer-supplied text in one is.
  const clipped = clip(id);
  const level = code === 401 || code === 403 ? levelFor(client, `subscribe.${refusedKind(code)}`) : 'warn';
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
  client.gate?.unwatch(client, controller);
};

// `parse`: the Parsing stage of args that arrived typed, as handleRpc's.
const handleSubscribe = async (client, packet, router, parse = null) => {
  const credential = takeCredential(packet);
  const { id, method, args, lastEventId } = packet;
  const { unit, version, name: methodName } = parseTarget(method);
  const proc = router.getProcedure(unit, version, methodName);
  // The method is the peer's text and the message is a log line too (refuse).
  if (!proc) return void refuse(client, id, 404, `${clip(method)} not found`, UNKNOWN_TARGET);
  if (!proc.subscription) {
    return void refuse(client, id, 400, `${clip(method)} is not a subscription`, method);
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
    return void refuse(client, id, 429, 'Too many subscriptions', method);
  }
  // Registered before the first await, so an unsubscribe dispatched in the
  // same turn has something to find.
  const controller = new AbortController();
  client.subscriptions.set(id, controller);
  // The subscription holds a slot of `maxSubscriptions` from here: whatever
  // fails before the pump takes over — the connection's own gate, the
  // context, an onSubscribe hook — gives it back and ends the subscription
  // for the peer, instead of leaving a slot nothing frees and a subscriber
  // nobody answers.
  let hooks = null;
  let compiled = null;
  let context = null;
  // The gate's policy for this feed, when one admitted it: it keeps the feed
  // under watch for as long as it runs — from the verdict on, so a logout
  // that lands while an onSubscribe hook is awaited ends it too.
  let policy = null;
  let input = args;
  try {
    if (!client.isReady) await client.ready;
    if (controller.signal.aborted) return void abandon(client, id, controller);
    policy = proc.access === 'public' ? null : policyOf(client, router, proc);
    if (policy === null && !hasSession(client) && proc.access !== 'public') {
      abandon(client, id, controller);
      const code = refusedFor(client);
      return void refuse(client, id, code, code === 503 ? 'Session store unavailable' : 'Forbidden', method);
    }
    hooks = router.hooksFor(proc);
    compiled = router.compiledFor(proc);
    context = client.createContext(controller.signal, {
      method,
      procedure: proc,
      callMeta: packet.meta === undefined ? null : sanitizeMeta(packet.meta, client.metaMax),
    });
    // The gate takes the context: its functions read the call, and the
    // principal it admits rides on it into the handler.
    if (policy !== null) {
      let refused = client.gate.check(client, context, policy, credential);
      if (isPending(refused)) refused = await refused;
      if (controller.signal.aborted) return void abandon(client, id, controller);
      if (refused !== null) {
        abandon(client, id, controller);
        const code = refused.code;
        return void refuse(
          client,
          id,
          code,
          publicErrorMessage(code, refused),
          method,
          publicErrorDetails(code, refused),
        );
      }
      client.gate.watch(client, controller, policy, context, credential);
    }
    if (hooks.onSubscribe.length > 0) await runHooks(hooks.onSubscribe, context, packet);
    if (hooks.preParsing.length > 0) input = await runShaping(hooks.preParsing, context, input);
    if (parse !== null) input = readTyped(parse, input);
  } catch (error) {
    const replaced = isReplaced(client, id, controller);
    abandon(client, id, controller);
    // The id is another feed's: an `end` under it would be taken for its.
    if (replaced) return;
    const code = typeof error.code === 'number' ? error.code : 500;
    return void refuse(client, id, code, publicErrorMessage(code, error), method, publicErrorDetails(code, error));
  }
  const gated = policy !== null;
  const options = {
    id,
    method,
    procedure: proc,
    context,
    args: input,
    lastEventId,
    signal: controller.signal,
    hooks,
    compiled,
    gated,
  };
  // The span covers the subscription's whole life, not just its setup: the
  // interesting number is how long a feed ran and how much it yielded.
  const started = now();
  client.otel.recordSubscription(1, method);
  return client.otel.withSpan({ client, packet, target: method, suffix: ' subscribe' }, async (handle) => {
    let terminal = { type: 'end', id };
    // A mutable counter rather than a changed return shape: runSubscription's
    // contract is "the terminal packet", and it should stay that.
    const stats = { values: 0 };
    try {
      terminal = await runSubscription(client, { ...options, stats });
    } catch (error) {
      const code = typeof error.code === 'number' ? error.code : 500;
      terminal = { type: 'end', id, error: wireError(code, error) };
      client.otel.recordError(handle, error, code);
    } finally {
      abandon(client, id, controller);
    }
    // The peer is told, but nobody was: a subscription that dies server-side
    // used to leave no trace at all on this side of the wire.
    const clipped = clip(id);
    const code = terminal.error?.code;
    const reason = terminal.error?.details?.reason;
    const entry = { event: 'subscribe.end', id: clipped, method: clip(method), code, reason };
    // A feed the gate ended is a credential that ran out, or was taken back:
    // the peer's to renew, and said at the level a peer-driven line gets.
    const ended = gated && (code === 401 || code === 403);
    const level = ended ? levelFor(client, `subscribe.end.${refusedKind(code)}`) : 'warn';
    if (terminal.error) client.log[level](entry, `${client.source}\tSUBSCRIBE\t${clipped}\t${code}`);
    else client.log.debug(entry);
    let outcome = 'complete';
    if (terminal.error) outcome = 'error';
    else if (controller.signal.aborted) outcome = 'unsubscribed';
    // Fires on EVERY end — completion, error, unsubscribe, disconnect — so
    // a quota taken in onSubscribe always comes back.
    if (hooks.onUnsubscribe.length > 0) {
      await runHooksSafe(hooks.onUnsubscribe, context, terminal, client.log, 'onUnsubscribe');
    }
    client.otel.recordSubscription(-1, method);
    client.otel.recordSubscriptionValues(stats.values, method);
    client.otel.endSpan(handle, {
      'wrpc.subscription.values': stats.values,
      'wrpc.subscription.terminal': outcome,
      'wrpc.subscription.resumed': lastEventId !== undefined && lastEventId !== null,
      'rpc.wrpc.status_code': terminal.error?.code,
    });
    client.otel.recordCall(method, outcome === 'error' ? 'error' : 'ok', terminal.error?.code, now() - started);
    // One `end` per feed, under an id that is still this feed's: a resume
    // opened another under it, and the peer took this `end` for that one's —
    // an SSE client dropped every feed it had just resumed.
    if (!isReplaced(client, id, controller)) client.send(terminal);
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
// The handler is resolved BEFORE any span opens: an unresolved name is
// peer-controlled text, and a span per random string is a cardinality bomb.
// The log line keeps the raw target — logs are not aggregated by name.
const handleEvent = async (client, packet, router, parse = null) => {
  const credential = takeCredential(packet);
  const { name: target, data } = packet;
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
  if (!handler) return void said(client, 'event.unknown', `EVENT\t${clip(target)}\tno handler`);
  if (!client.isReady) await client.ready;
  const policy = handler.access === 'public' ? null : policyOf(client, router, handler);
  if (policy === null && !hasSession(client) && handler.access !== 'public') {
    return void said(client, 'event.forbidden', `EVENT\t${clip(target)}\tsession required`);
  }
  // Events run the invocation phases (preValidation/preHandler/onError);
  // onRequest/onSend do not apply — there is no packet to answer with.
  const hooks = router.hooksFor(handler);
  const compiled = router.compiledFor(handler);
  const context = client.createContext(null, {
    method: target,
    procedure: handler,
    callMeta: packet.meta === undefined ? null : sanitizeMeta(packet.meta, client.metaMax),
  });
  // An event carries no id to answer on: a refusal is a line, as the 3.1 one was.
  if (policy !== null) {
    let refused = null;
    try {
      refused = client.gate.check(client, context, policy, credential);
      if (isPending(refused)) refused = await refused;
    } catch (error) {
      return void client.warn(`EVENT\t${clip(target)}\t${error.stack ?? error.message}`);
    }
    if (refused !== null) {
      return void said(
        client,
        `event.${refusedKind(refused.code)}`,
        `EVENT\t${clip(target)}\t${refused.code}\t${refused.details?.reason ?? ''}`,
      );
    }
  }
  const run = async (handle) => {
    try {
      let input = hooks.preParsing.length > 0 ? await runShaping(hooks.preParsing, context, data) : data;
      if (parse !== null) input = parse(input);
      await handler.invoke(context, input, hooks, compiled);
    } catch (error) {
      client.otel.recordError(handle, error);
      if (hooks.onError.length > 0) await runHooksSafe(hooks.onError, context, error, client.log, 'onError');
      client.warn(`EVENT\t${clip(target)}\t${error.stack ?? error.message}`);
    }
  };
  // Telemetry off: no span closure, no options object — just the work.
  if (!client.otel.enabled) return run({ span: null, error: false });
  return client.otel.withSpan(
    { client, packet, target, kind: SPAN_KIND_CONSUMER, suffix: ' event' },
    async (handle) => {
      try {
        return await run(handle);
      } finally {
        client.otel.endSpan(handle);
      }
    },
  );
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
// The Parsing stage of a payload that arrived typed (protocol.md#typed-payloads):
// read by the schema of `part` of the packet's target — after the checks
// the call goes through, a reading that fails a 400 — or null for JSON.
const typedParse = (client, packet, part, target) => {
  if (packet[TYPED_IN] !== true) return null;
  const key = `${part}:${target}`;
  return (raw) => client.codec.payloads.read(key, raw);
};

// A subscription's typed args read: a reading that fails is the peer's 400.
const readTyped = (parse, input) => {
  try {
    return parse(input);
  } catch (error) {
    throw new WrpcError('Bad Request', { code: 400, cause: error });
  }
};

const isPacketId = (id) =>
  typeof id === 'string' ? id.length !== 0 && id.length <= MAX_PACKET_ID : typeof id === 'number' && id !== 0;

const handlePacket = (client, packet, router, options = EMPTY_OPTIONS) => {
  const { id, type, method, name } = packet;
  const hasId = isPacketId(id);
  // The target is type-checked, not just truthiness-checked: a non-string
  // `method`/`name` would throw inside parseTarget, and these calls are not
  // awaited. A malformed packet has to fall through to the error below.
  if (type === 'call' && hasId && typeof method === 'string') {
    return void handleRpc(client, packet, router, typedParse(client, packet, 'a', method)).catch(
      contain(client, 'CALL'),
    );
  } else if (type === 'subscribe' && hasId && typeof method === 'string') {
    if (!client.persistent) {
      return void refuse(client, id, 400, 'Subscriptions require a persistent connection', UNKNOWN_TARGET);
    }
    const parse = typedParse(client, packet, 'a', method);
    return void handleSubscribe(client, packet, router, parse).catch(contain(client, 'SUBSCRIBE'));
  } else if (type === 'unsubscribe' && hasId) {
    if (needsConnection(client, id, 'Subscriptions')) return;
    return void handleUnsubscribe(client, packet);
  } else if (type === 'cancel' && hasId) {
    if (needsConnection(client, id, 'Cancellation')) return;
    return void handleCancel(client, packet);
  } else if (type === 'stream' && hasId) {
    return void handleStream(client, packet).catch(contain(client, 'STREAM'));
  } else if (type === 'event' && typeof name === 'string' && name) {
    return void handleEvent(client, packet, router, typedParse(client, packet, 'o', name)).catch(
      contain(client, 'EVENT'),
    );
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
  client.error(500, { id: hasId && typeof id === 'string' ? id : '', error, level: 'debug' });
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
  } else if (client.decodePacket) parsed = client.decodePacket(data);
  else parsed = jsonParse(data);
  handleParsed(client, parsed, data, router, options);
};

// handleMessage past its parse, for a caller that already parsed the
// message — the HTTP packet path reads a batch's ids before the client
// exists, and parsing the body a second time here held packet mode at 214k
// requests/s against 245k parsed once (bench/http-call.js). `data` is the
// raw message, for the log line.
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
  if (!Array.isArray(packet)) return void handlePacket(client, packet, router, options);
  const { maxBatch = DEFAULT_MAX_BATCH } = options;
  if (packet.length === 0 || packet.length > maxBatch) {
    const error = new WrpcError(`Batch size must be between 1 and ${maxBatch}`, { code: 400 });
    // Debug for the same reason as the 429 above: any peer can send an
    // oversize batch in a loop, and a warn per attempt would make the log
    // the thing that falls over.
    client.log.debug({ event: 'batch.refused', code: 400, size: packet.length, max: maxBatch });
    return void client.error(400, { error, level: 'debug' });
  }
  for (let i = 0; i < packet.length; i++) {
    const item = packet[i];
    handlePacket(client, item && typeof item === 'object' ? item : {}, router, options);
  }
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
  levelFor,
  isError,
  split,
  parseParams,
  parseTarget,
  admitCall,
  handleRpc,
  handleCancel,
  handleSubscribe,
  handleUnsubscribe,
  handleStream,
  handleBinary,
  handleEvent,
  handlePacket,
  handleMessage,
  handleParsed,
  dispatchMessage,
  dispatchBinary,
};
