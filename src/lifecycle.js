'use strict';

// One invocation as its hooks see it — a call, a feed, an event; on the
// server and, for the calls it makes and the asks it answers, on the
// client. The phases, what each is handed and what its answer does are one
// contract for every carrier (docs/guide/hooks.md):
//
//   onRequest → [access] → onSubscribe → preParsing → [parsing] →
//   preValidation → [validation] → preHandler → [handler] →
//   preSerialization → [serialization] → onSend → [write] → onResponse
//
//   a failure, wherever it happens: (onTimeout) → onError → onSend →
//   [write] → onResponse; an invocation the peer gave up: onRequestAbort
//
// A hook is handed the frozen head of the packet, the same everywhere, and
// — last — `extra`: what depends on the carrier or on the stage. An
// invocation nobody hooks makes none of this.
//
// Browser-budgeted: bundled into the client and, through PeerHost, into the
// WebRTC entry.

const { WrpcError, ConfigError } = require('./errors.js');
const { encodePayload, decodePayload, hasBytes, isAttachmentsFrame } = require('./attachments.js');
const { Beside } = require('./raw.js');
const { TYPED_IN, RAW_IN } = require('./wire.js');

// Phases that run around one invocation (call, subscribe, inbound event), in
// fastify's order. Any level of a server names any of them, and so does a
// client: what a phase is handed is the same whichever gave it.
const INVOCATION_PHASES = [
  'onRequest', // the session restored, before access
  'preParsing', // after access, before the payload is parsed; may replace the raw payload
  'preValidation', // after parsing, before input validation
  'preHandler', // after input validation, before the handler
  'preSerialization', // after the handler, before output validation and serialization
  'onSend', // after serialization, before the write; sees (and may replace) the payload, an error's too
  'onResponse', // after the write; observational
  'onRequestAbort', // in its place, where the peer cancelled or left; observational
  'onError', // any failure; observational
  'onTimeout', // a 408 specifically; observational, fires before onError
  'onSubscribe', // after access, before a subscription starts
  'onUnsubscribe', // after a subscription ended, whatever ended it
];
// Phases that run around a connection's lifetime (a host's, a router's and a client's).
const CONNECTION_PHASES = ['onConnect', 'onDisconnect'];
const HOOK_PHASES = INVOCATION_PHASES.concat(CONNECTION_PHASES);

// `revocable`: the level may say `false`, which stays in the list as it is —
// what it takes back is known once the levels are put together (#chainFor).
const toHookList = (value, phase, label, revocable) => {
  if (value === undefined || value === null) return [];
  const list = Array.isArray(value) ? value : [value];
  for (let i = 0; i < list.length; i++) {
    if (typeof list[i] === 'function' || (revocable && list[i] === false)) continue;
    const other = revocable ? ', or false to take it back from the levels above' : '';
    throw new ConfigError(`${label}: hooks.${phase} must be a function or an array of functions${other}`);
  }
  return list;
};

// Unknown phase names throw: a typo'd hook that silently never runs is an
// authorization check that silently never runs.
// `given`: the phases themselves, or the value defineHooks made of them
// (src/client/hooks.js) — no phase is called `phases`, nor `client`.
const normalizeHooks = (given, allowed, label, revocable = false) => {
  const hooks = (typeof given?.client === 'function' ? given.phases : given) ?? {};
  if (typeof hooks !== 'object') throw new ConfigError(`${label}: hooks must be an object of phase handlers`);
  const keys = Object.keys(hooks);
  for (let i = 0; i < keys.length; i++) {
    if (!allowed.includes(keys[i])) throw new ConfigError(`${label}: unknown hook phase '${keys[i]}'`);
  }
  const result = {};
  for (let i = 0; i < allowed.length; i++) {
    const phase = allowed[i];
    result[phase] = toHookList(hooks[phase], phase, label, revocable);
  }
  return result;
};

const decoder = new TextDecoder();

const textOf = (raw) => (typeof raw === 'string' ? raw : decoder.decode(raw));

// How a payload that came parsed is written for a hook, and how what the
// hook answers is read: by the form the payload travels in.
const JSON_FORM = Object.freeze({
  format: 'json',
  encode: (value) => JSON.stringify(value),
  parse: (raw) => (raw === null ? undefined : JSON.parse(textOf(raw))),
});
const FRAME_FORM = Object.freeze({
  format: 'frame',
  encode: encodePayload,
  parse: (raw) => (raw === null ? undefined : decodePayload(raw)),
});
const codecForm = (codec) => ({
  format: 'codec',
  encode: (value) => codec.encode(value),
  parse: (raw) => (raw === null ? undefined : codec.decode(raw)),
});

/**
 * The form of a payload that was parsed with its packet: the static codec's
 * of the connection, a frame where it holds bytes, JSON.
 */
const formOf = (codec, value) => {
  if (codec !== null && codec.negotiated !== true) return codecForm(codec);
  return hasBytes(value) ? FRAME_FORM : JSON_FORM;
};

const UNSET = Symbol('unset');
const UNPARSED = Symbol('unparsed');

/**
 * The payload of an invocation on its way in: as it arrived (`raw`, what
 * preParsing is handed and may replace) and parsed (`value`) — each made
 * from the other when it is first read. One that does not parse is a
 * WrpcError 400, kept in `failure`: whoever read it first ends the
 * invocation, a hook that looked early or the Parsing stage.
 */
class Input {
  #raw = UNSET;
  #value = UNSET;
  #form;
  // What its host made of it, where it came both ways: a function, called in
  // place of the parse until a hook answers another payload.
  #read = null;
  failure = null;
  // What the hooks are shown as what arrived, where it is not the packet.
  source = null;
  // What its form is told beside the payload: `parse(raw, given)`.
  given = null;

  constructor(part, form) {
    this.part = part;
    this.#form = form;
  }

  static raw(part, form, raw) {
    const input = new Input(part, form);
    input.#raw = raw;
    return input;
  }

  /**
   * A payload that came both as it arrived and as its host read it: a hook is
   * handed the one, the invocation works with the other — what an application
   * changed there before is not undone by a hook that only looks. The word of
   * one that answers another payload is the payload.
   */
  static read(part, form, raw, read) {
    const input = Input.raw(part, form, raw);
    input.#read = read;
    return input;
  }

  /** A packet that brought no payload: null for preParsing, `value` — what its wire leaves there — for the rest. */
  static absent(part, form, value) {
    const input = Input.raw(part, form, null);
    input.#value = value;
    return input;
  }

  /** `form` may be a function of the value: asked only if somebody wants it. */
  static parsed(part, form, value) {
    const input = new Input(part, form);
    input.#value = value;
    return input;
  }

  get #resolved() {
    if (typeof this.#form === 'function') this.#form = this.#form(this.#value);
    return this.#form;
  }

  get format() {
    return this.#resolved.format;
  }

  get raw() {
    if (this.#raw === UNSET) this.#raw = this.#value === undefined ? null : this.#resolved.encode(this.#value);
    return this.#raw;
  }

  set raw(raw) {
    if (raw === this.#raw) return;
    this.#raw = raw;
    this.#value = UNSET;
    this.#read = null;
    this.failure = null;
  }

  get value() {
    if (this.#value !== UNSET) return this.#value;
    if (this.failure !== null) throw this.failure;
    try {
      this.#value = this.#read === null ? this.#resolved.parse(this.#raw, this.given) : this.#read();
    } catch (error) {
      this.failure = new WrpcError('Bad Request', { code: 400, cause: error });
      throw this.failure;
    }
    return this.#value;
  }
}

/**
 * How a payload arrived that was not parsed with its packet: written by a
 * schema of the connection's table (`payloads`, under the key `keyOf`
 * answers — protocol.md#typed-payloads), or left as text for a preParsing
 * hook. null for one that came parsed, the ordinary case: nothing is made
 * for it. `asText`: such a hook is asked, and a typed payload that came
 * parsed is written for it again.
 */
const arrivedAs = (packet, part, payload, payloads, keyOf, asText) => {
  const raw = packet[RAW_IN];
  const typed = packet[TYPED_IN] === true;
  if (raw === undefined && !typed) return null;
  if (raw instanceof Beside) return Input.read(part, JSON_FORM, raw.text, () => payload);
  if (!typed) return raw === null ? Input.absent(part, JSON_FORM, payload) : Input.raw(part, JSON_FORM, raw);
  const key = keyOf();
  const form = {
    format: 'typed',
    encode: null,
    parse: (wire) => payloads.read(key, typeof wire === 'string' ? JSON.parse(wire) : wire),
  };
  if (raw !== undefined) return Input.raw(part, form, raw);
  // In an attachments frame, whose header was parsed whole.
  return Input.raw(part, form, asText && !(payload instanceof Uint8Array) ? JSON.stringify(payload) : payload);
};

/**
 * An `extra` that is known whole: of a call that is over, and of what has no
 * lifecycle — a cluster ask, a route that runs without wRPC.
 */
const plainExtra = ({ transport, via = 'packet', part = 'args', args, source }) =>
  Object.freeze({ transport, via, format: 'json', part, args, source, result: undefined, error: undefined });

/**
 * The last argument of every phase: what depends on the carrier or on the
 * stage the invocation is at, behind getters — `args` parses the payload
 * the first time somebody reads it before the Parsing stage. Read-only.
 */
class Extra {
  /**
   * What a right asked again reads of an invocation that is over: its args,
   * and where it came from — not the payload it came in, nor its result,
   * which a room joined by the call would keep for as long as it lasts. The
   * same `extra` while the args are not known.
   */
  static kept(extra) {
    if (extra === null || !(#invocation in extra)) return extra;
    const { args, transport, via } = extra.#invocation;
    return args === UNSET ? extra : plainExtra({ transport, via, part: extra.part, args });
  }

  /** The args of `extra` where they are parsed already, undefined else: reading it parses nothing. */
  static known(extra) {
    if (extra === null) return undefined;
    return #invocation in extra ? extra.#invocation.known : extra.args;
  }

  #invocation;

  constructor(invocation) {
    this.#invocation = invocation;
    Object.freeze(this);
  }

  get transport() {
    return this.#invocation.transport;
  }

  get via() {
    return this.#invocation.via;
  }

  get format() {
    return this.#invocation.format ?? this.#invocation.input.format;
  }

  get part() {
    return this.#invocation.part ?? this.#invocation.input.part;
  }

  get args() {
    const { args } = this.#invocation;
    return args === UNSET ? this.#invocation.payload : args;
  }

  get source() {
    return this.#invocation.source;
  }

  get result() {
    return this.#invocation.result;
  }

  get error() {
    return this.#invocation.error;
  }
}

/**
 * What the phases of one invocation share. `head` and `extra` are what its
 * hooks are handed. Each part is made when it is first read: a call whose
 * policy asks a right has one of these and, without hooks, reads the args
 * alone — the head, the input and the closures over them, made for each,
 * were a third of such a call (bench/auth-gate.js).
 */
class Invocation {
  // The stage: `args` once parsed, `format`/`part` once something is
  // written, `result`/`error` once it is over.
  args = UNSET;
  format = null;
  part = null;
  result = undefined;
  error = undefined;
  // Past its first phase; over — exactly one onResponse or onRequestAbort
  // closes what onRequest opened.
  begun = false;
  over = false;
  // The handler is running: an abort is said at once, not when a hook
  // that is still at work has settled.
  handling = false;
  // Called when the handler starts: what an event queue waits for.
  onHandler = null;
  // What of a gate's policy is asked past the admission (`Rights` in
  // src/rpc/dispatcher.js), or null where nothing is.
  rights = null;
  #parts;
  #head = null;
  #input = null;
  #extra = null;
  // Made once, and gone once the handler has been called.
  #source = null;
  #hasSource = true;

  /**
   * `parts` makes what is asked for: `head()`, `input()`, `source(input)`,
   * and `payload()`, the args of one that came parsed — UNPARSED for any
   * other.
   */
  constructor(transport, via, parts) {
    this.transport = transport;
    this.via = via;
    this.#parts = parts;
  }

  get head() {
    this.#head ??= Object.freeze(this.#parts.head());
    return this.#head;
  }

  get input() {
    this.#input ??= this.#parts.input();
    return this.#input;
  }

  // Of a client, whose attempt reads its answer next.
  set input(input) {
    this.#input = input;
  }

  get extra() {
    this.#extra ??= new Extra(this);
    return this.#extra;
  }

  // What arrived, in the shape its carrier gives it.
  get source() {
    if (!this.#hasSource) return undefined;
    this.#source ??= this.#parts.source(this.input);
    return this.#source;
  }

  // The args as they stand before the Parsing stage: parsed when read.
  get payload() {
    const payload = this.#input === null ? this.#parts.payload() : UNPARSED;
    return payload === UNPARSED ? this.input.value : payload;
  }

  /** Why the payload did not parse, where somebody has read it. */
  get failure() {
    return this.#input === null ? null : this.#input.failure;
  }

  /** The args, once there are any. */
  get known() {
    return this.args === UNSET ? undefined : this.args;
  }

  /** The Parsing stage: the args the invocation works with from here on. */
  parse() {
    this.args = this.payload;
    return this.args;
  }

  start() {
    this.handling = true;
    this.#forget();
    this.onHandler?.();
  }

  /** What is written from here on: `part` of the answer, in `format`. */
  writes(part, format = 'json') {
    this.handling = false;
    this.#forget();
    this.part = part;
    this.format = format;
  }

  #forget() {
    this.#source = null;
    this.#hasSource = false;
  }

  /** The end of it, once: false when somebody ended it before. */
  end() {
    if (!this.begun || this.over) return false;
    this.over = true;
    return true;
  }
}

/** Runs one phase in order; a throw ends the invocation with the error's code. */
const runHooks = async (hooks, context, payload, extra) => {
  for (let i = 0; i < hooks.length; i++) {
    const hook = hooks[i];
    await hook(context, payload, extra);
  }
};

// A shaping phase (preSerialization): a hook that returns something replaces
// the value for the hooks after it and for the stage that follows; one that
// returns undefined leaves it alone.
const runShaping = async (hooks, context, payload, extra) => {
  let value = payload;
  for (let i = 0; i < hooks.length; i++) {
    const hook = hooks[i];
    const replaced = await hook(context, value, extra);
    if (replaced !== undefined) value = replaced;
  }
  return value;
};

const isRaw = (value) => value === null || typeof value === 'string' || value instanceof Uint8Array;

// preParsing: the payload as it arrived — text, bytes, null where there is
// none — which a hook may answer another for. The parsed object of a 3.x
// hook is refused by name: taken for the raw payload, it would fail to parse
// and blame the caller.
const runParsing = async (hooks, context, input, extra) => {
  for (let i = 0; i < hooks.length; i++) {
    const hook = hooks[i];
    const replaced = await hook(context, input.raw, extra);
    if (replaced === undefined) continue;
    if (!isRaw(replaced)) {
      throw new WrpcError('preParsing must answer the raw payload: a string, bytes or null', { code: 500 });
    }
    input.raw = replaced;
  }
};

/**
 * onSend: each hook is handed the head of the answer and the payload the
 * Serialization stage wrote — a JSON string, or the attachments frame of an
 * answer that holds bytes — and one that answers a value replaces it, in
 * the same form. `serialized` is what the stage hands on
 * (src/rpc/server-transport.js); `replaced` tells a path that would write
 * the result by a schema of its own (a typed REST body) that the hook's
 * word is the answer.
 *
 * What stands inside a packet has to be JSON: a word that is not would break
 * the packet, and its caller would wait for an answer that came. Parsed only
 * where a hook replaced it (`value`); the body of an endpoint is the hook's
 * to write, whatever it is.
 */
const runSending = async (hooks, context, head, serialized, invocation) => {
  let { payload } = serialized;
  let replaced = false;
  // An endpoint's body that is no JSON: text, bytes — or a stream, for which
  // there is no payload to hand on.
  const isOwn = serialized.isOwn === true;
  let format = payload instanceof Uint8Array ? 'frame' : 'json';
  if (isOwn) format = 'raw';
  invocation.writes(serialized.field, format);
  for (let i = 0; i < hooks.length; i++) {
    const hook = hooks[i];
    const next = await hook(context, head, payload, invocation.extra);
    if (next === undefined) continue;
    payload = next;
    replaced = true;
  }
  if (!replaced) return serialized;
  if (isOwn && isRaw(payload) && payload !== null) {
    return { field: serialized.field, payload, projected: true, replaced: true, isOwn };
  }
  if (typeof payload !== 'string' && !(payload instanceof Uint8Array && isAttachmentsFrame(payload))) {
    throw new WrpcError('onSend must answer the payload as a string or an attachments frame', { code: 500 });
  }
  const answer = { field: serialized.field, payload, projected: true, replaced: true, value: undefined };
  if (typeof payload !== 'string' || invocation.via === 'rest') return answer;
  try {
    answer.value = JSON.parse(payload);
  } catch (cause) {
    throw new WrpcError('onSend must answer JSON text for a packet', { code: 500, cause });
  }
  return answer;
};

// How long the observers of one failure may hold its answer up, all of them
// together, where `observerTimeout` does not say.
const OBSERVER_TIMEOUT = 1000;
// Past the longest delay a timer takes there is no deadline to set.
const MAX_TIMER = 2 ** 31 - 1;

/** The moment observers stop being waited for, `limit` ms from now; null for never. */
const observersUntil = (limit) => (limit <= MAX_TIMER ? Date.now() + limit : null);

// Whether `running` settled within `ms`; rejects as it does.
const settledIn = (running, ms) =>
  new Promise((resolve, reject) => {
    const timer = setTimeout(() => resolve(false), ms);
    const settled = (settle) => (value) => {
      clearTimeout(timer);
      settle(value);
    };
    running.then(
      settled(() => resolve(true)),
      settled(reject),
    );
  });

// The observational phases must never break what they observe: a throwing
// onResponse/onError/onDisconnect is reported and contained, and one that
// never settles — a report over a network that is down — is waited for no
// longer than `until` (observersUntil). Every hook is started all the same,
// and what it comes to later is still said. `teller`: whose hooks these are,
// `{ hookFailed(phase, error), hookStalled(phase) }`.
const runHooksSafe = async (hooks, context, payload, teller, phase, extra, until = null) => {
  const failed = (error) => teller.hookFailed(phase, error);
  for (let i = 0; i < hooks.length; i++) {
    const hook = hooks[i];
    try {
      const running = hook(context, payload, extra);
      if (until === null || typeof running?.then !== 'function') {
        await running;
        continue;
      }
      const left = until - Date.now();
      if (left > 0 && (await settledIn(running, left))) continue;
      if (left > 0) teller.hookStalled(phase);
      running.then(undefined, failed);
    } catch (error) {
      failed(error);
    }
  }
};

/**
 * What the last phases read of an answer: which one it is and, where it is
 * an error, its code — frozen, without the result. The payload IS the
 * result, already written, so a hook that changed `head.result` would change
 * nothing that leaves; without the field, a 3.x hook that redacts in place
 * throws instead of going quiet while the secret is sent.
 */
const answerHead = (type, id, code = undefined) =>
  Object.freeze(code === undefined ? { type, id } : { type, id, error: Object.freeze({ code }) });

module.exports = {
  INVOCATION_PHASES,
  HOOK_PHASES,
  normalizeHooks,
  JSON_FORM,
  formOf,
  UNPARSED,
  Input,
  arrivedAs,
  plainExtra,
  Extra,
  Invocation,
  runHooks,
  runShaping,
  runParsing,
  runSending,
  OBSERVER_TIMEOUT,
  observersUntil,
  runHooksSafe,
  answerHead,
};
