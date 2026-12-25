'use strict';

const { generateUUID } = require('./runtime/node.js');
const { ConfigError, ArgumentError, ClosedError, TransportError } = require('./errors.js');

// Every emit() answers with a promise, and a listener's SYNCHRONOUS throw has
// to become a rejection: a throw escaping emit() would land in a socket
// handler. `void emitter.emit('close')` is for events whose listeners are
// wRPC's own; one the application listens to gets a `.catch` (src/CLAUDE.md).
// The async-arrow wrapper on the slow path buys exactly that, at one closure
// and one promise per listener per emit. The overwhelmingly common shape is a single sync listener — a
// transport's 'message', a stream's chunk push — so it is spelled out by hand:
// 4.0 -> 14.3 M emit/s awaited, 4.8 -> 63.9 M fire-and-forget; bench/emitter.js.
const RESOLVED = Promise.resolve();

const DEFAULT_HIGH_WATER_MARK = 1024;
// Outbound flow control of a carrier, in bytes it has taken and not sent
// yet: its write() answers false above the high-water mark, and 'drain'
// follows once it is back at the low one — what a WebSocket client and a
// WebRTC channel start from unless an option says otherwise.
const WRITE_HIGH_WATER_MARK = 1024 * 1024;
const WRITE_LOW_WATER_MARK = 256 * 1024;

// camelCase -> kebab-case for declared header and meta keys, applied on BOTH
// ends so `schema.headers` and the meta bag see one casing convention whatever
// transport carried them. Two passes: the acronym pass keeps XMLHttpRequest
// from becoming x-m-l-http-request, the boundary pass does the ordinary case
// change. The output is all-lowercase and both patterns need an uppercase
// char, so toKebab(toKebab(x)) === toKebab(x) by construction.
//
// Two deliberate non-goals. Underscores are left alone: user_id -> user-id
// would silently merge two keys an application may have meant to keep apart,
// widening the rule from "one casing convention" to "one spelling convention".
// And collisions are not detected — userId and userID both yield user-id,
// last write wins — because a per-key guard costs an Object.hasOwn on a
// byte-budgeted path and would be the one place this pipeline warns about a
// single key rather than refusing the bag.
//
// It also cannot repair what it never sees: every HTTP stack lowercases header
// names before wrpc is reached, so an external caller's `x-wrpc-meta-userId`
// arrives as `userid` with the word boundary already gone. The guarantee holds
// for keys wrpc's own client produced; everyone else writes kebab themselves.
const KEBAB_ACRONYM = /([A-Z]+)([A-Z][a-z])/g;
const KEBAB_BOUNDARY = /([a-z0-9])([A-Z])/g;

const consoleWarn = (message) => void globalThis.console.warn(message);

const invoke = async (listener, value) => listener(value);

const toUndefined = () => undefined;

// An emit with several listeners settles once EVERY listener has. Promise.all
// rejected at the first failure and left the rest running, so an
// `await emit('close')` returned while listeners still worked; the rest are
// waited for on that path only — when none fails, Promise.all already waits
// for all (bench/emitter.js: the success rows unchanged).
const settled = (promises) =>
  Promise.all(promises).then(toUndefined, (error) =>
    Promise.allSettled(promises).then(() => {
      throw error;
    }),
  );

const jsonParse = (data = null) => {
  if (data === null) return null;
  try {
    return JSON.parse(data);
  } catch {
    return null;
  }
};

const createEventStream = (options) => new EventStream(options);

// Reconnect pacing: truncated exponential backoff with AWS "full jitter"
// (https://aws.amazon.com/builders-library/timeouts-retries-and-backoff-with-jitter/).
//
//   window = min(maxDelay, minDelay * factor ** attempt)
//   delay  = jitter ? random_between(0, window) : window
//
// Jittering the WHOLE window rather than adding a small offset is what
// actually breaks up the thundering herd: after a server restart, a thousand
// clients that all disconnected in the same millisecond would otherwise all
// come back in the same millisecond. `attempt` is 0-based, so the first
// retry waits inside the minDelay window.
const backoffDelay = ({ attempt = 0, minDelay, maxDelay, factor = 2, jitter = true, random = Math.random }) => {
  const growth = factor > 0 ? factor ** attempt : 1;
  // Infinity * 0 is NaN, and an overflowing exponential must still cap.
  const window = Math.min(maxDelay, minDelay * growth);
  const capped = Number.isFinite(window) ? window : maxDelay;
  if (!jitter) return Math.round(capped);
  return Math.round(random() * capped);
};

// Structural check for an injected wire codec. The packet half —
// { encode(packet) -> string, decode(text) -> packet, contentType? } — is
// text-only by design: binary output would collide with the chunk framing
// on ws and the line protocol on SSE. The optional `rest` section is a BODY
// codec for REST mode — { encode(value), decode(body), contentType? } —
// where binary is fine (whole HTTP bodies, no framing to collide with).
// A codec may carry either half or both; a declared rest section must be
// complete. Shared here because both the server core and the browser
// client run it.
const isRestSection = (value) =>
  value !== null &&
  typeof value === 'object' &&
  typeof value.encode === 'function' &&
  typeof value.decode === 'function' &&
  (value.contentType === undefined || typeof value.contentType === 'string');

const isCodec = (value) => {
  if (value === null || typeof value !== 'object') return false;
  const packet = typeof value.encode === 'function' && typeof value.decode === 'function';
  if (value.rest !== undefined && !isRestSection(value.rest)) return false;
  return packet || value.rest !== undefined;
};
// A packet codec both ends NEGOTIATE, per connection — the protoarray
// codec of @alexify/wrpc/protoarray, or anything shaped like it: the tokens
// an end offers on a carrier (`offers(carrier)`), the one a server answers
// an offer with (`select(offered, carrier)`, null for JSON), and the codec
// of a connection that agreed on one (`open(token)`). Told apart from the
// static codec above by its methods: it has no encode/decode of its own.
const isNegotiatedCodec = (value) =>
  value !== null &&
  typeof value === 'object' &&
  typeof value.offers === 'function' &&
  typeof value.select === 'function' &&
  typeof value.open === 'function';

// The codec token a Content-Type names in its `codec` parameter
// (`application/x-protoarray; codec=pa.t.<id>`), or null.
const CODEC_PARAM = /;\s*codec=([\w.]+)/i;
const codecOfType = (type) => {
  if (typeof type !== 'string') return null;
  const found = CODEC_PARAM.exec(type);
  return found === null ? null : found[1];
};

const toKebab = (key) => key.replace(KEBAB_ACRONYM, '$1-$2').replace(KEBAB_BOUNDARY, '$1-$2').toLowerCase();

// One resolver for every `generateId` option in the package. The three
// call-site spellings this replaces had drifted — one threw, one fell back
// silently, one assigned only when the value happened to be a function —
// so a user who mistyped the option learned about it in three different
// ways, or in none.
//
// A bad generator is a TypeError at construction, on every option alike. In
// 1.x the three that shipped in 1.0 (`RpcServer`, `WrpcClient`, `PeerHost`)
// could not throw — they had silently ignored a bad value, and turning that
// into a throw inside a major is the kind of break the stability policy
// exists to prevent — so they logged `options.generateId` and fell back to
// uuid v4, with the promise that 2.0 would make them throw. 2.0 does.
//
// The generator is PROBED once here rather than trusted: one that answers a
// number or an empty string otherwise produces ids that fail much later, on
// the wire, as a malformed packet. The 255-character cap is the binary chunk
// header's own limit (see createStream in src/client/core.js), applied to
// every id so one generator cannot be valid for calls and invalid for
// streams.
//
// The probe's id comes back as `first` rather than being thrown away, and
// every caller that needs an id AT construction — a server's instanceId, a
// signaler's instance — uses it. That is what keeps the probe free: a
// counter-based generator still starts at 1, and "the instance is generated
// once" stays true. A caller with no such id discards `first` and pays one.
//
// Returning a pair rather than a self-replacing wrapper is deliberate: the
// generator runs per call packet, and a wrapper would put a branch on that
// path forever to save one id at boot.
const resolveGenerateId = (value, label) => {
  const fail = (message) => {
    throw new ConfigError(`${label}: generateId ${message}`);
  };
  if (value === null || value === undefined) return { generate: generateUUID, first: generateUUID() };
  if (typeof value !== 'function') return fail('must be a function');
  let first = '';
  try {
    first = value();
  } catch (error) {
    return fail(`threw when called: ${error.message}`);
  }
  if (typeof first !== 'string' || first.length === 0 || first.length > 255) {
    return fail('must return a non-empty string of at most 255 characters');
  }
  return { generate: value, first };
};

// A limit an option sets — a count, a number of bytes, of milliseconds: a
// non-negative integer, or Infinity for none. Checked where the option is
// taken, because what a limit that is none of these did was worse than a
// throw: every limit is one comparison, and a comparison with '64mb' or NaN
// is always false — the limit was silently lifted — while `null` and -1
// refused everything.
const checkLimit = (label, name, value) => {
  if ((Number.isInteger(value) && value >= 0) || value === Infinity) return value;
  throw new ConfigError(`${label}: ${name} must be a non-negative integer or Infinity`);
};

const positiveInteger = (value) => Number.isInteger(value) && value > 0;

// Adds `id` to a set that remembers `max` of them at most: the oldest goes.
// For the ids a late answer may still come on — a call this end cancelled, a
// stream it stopped sending — kept so that answer is nobody's error, and
// bounded because the peer decides how many there are.
const remember = (set, id, max) => {
  set.add(id);
  if (set.size > max) set.delete(set.values().next().value);
};

// The two marks of a carrier's outbound flow control, checked: positive
// integers, the low one no higher than the high one, and a low default that
// follows a high mark set below it — a low mark above the high one used to
// mean a 'drain' that never came. One check for every carrier that takes
// the pair (a WebSocket client, a WebRTC channel).
const normalizeWaterMarks = (highWaterMark, lowWaterMark, label) => {
  if (highWaterMark !== undefined && !positiveInteger(highWaterMark)) {
    throw new ConfigError(`${label}: highWaterMark must be a positive integer of bytes`);
  }
  if (lowWaterMark !== undefined && !positiveInteger(lowWaterMark)) {
    throw new ConfigError(`${label}: lowWaterMark must be a positive integer of bytes`);
  }
  const high = highWaterMark ?? WRITE_HIGH_WATER_MARK;
  if (lowWaterMark === undefined) return { high, low: Math.min(WRITE_LOW_WATER_MARK, high) };
  if (lowWaterMark > high) throw new ConfigError(`${label}: lowWaterMark must not exceed highWaterMark`);
  return { high, low: lowWaterMark };
};

class Emitter {
  #events = new Map();
  #maxListeners = 10;
  #warn = null;

  // `warn` is where the listener warning goes: the console when it is not
  // given, `null` for nowhere. An owner that takes a `logger` passes
  // emitterWarning(logger) from logging.js, so `logger: false` silences it.
  constructor(options = {}) {
    this.#maxListeners = options.maxListeners ?? 10;
    this.#warn = options.warn === undefined ? consoleWarn : options.warn;
  }

  emit(eventName, value) {
    const event = this.#events.get(eventName);
    if (!event) {
      if (eventName !== 'error') return RESOLVED;
      // With what was emitted as its cause: an 'error' nobody listens for
      // used to surface as this message and nothing else — the error itself
      // gone, in an unhandled rejection that said only "Unhandled error".
      // node's EventEmitter throws the same, under the same code.
      const unhandled = new Error('Unhandled error', { cause: value });
      unhandled.code = 'ERR_UNHANDLED_ERROR';
      throw unhandled;
    }
    const on = event.on;
    // Gated on once.size because the sweep below may delete the whole record;
    // an empty `on` is still answered, for a record emptied mid-emit.
    if (event.once.size === 0 && on.length < 2) {
      if (on.length === 0) return RESOLVED;
      let result = undefined;
      try {
        result = on[0](value);
      } catch (error) {
        return Promise.reject(error);
      }
      if (result === null || result === undefined) return RESOLVED;
      return typeof result.then === 'function' ? Promise.resolve(result).then(() => undefined) : RESOLVED;
    }
    // More than one listener, or a once to sweep: snapshot first, because a
    // listener may call off() while the eager invocation below is still going.
    // Each slot of the snapshot then takes its listener's promise.
    const promises = on.slice();
    for (let i = 0; i < promises.length; i++) promises[i] = invoke(promises[i], value);
    // Only the record this emit read: a listener that removed the last of
    // them and added a new one meanwhile made a record the sweep must keep.
    if (event.once.size > 0 && this.#events.get(eventName) === event) {
      const len = event.on.length;
      // Preallocate + index cursor + truncate in place of a filter, measured
      // by bench/emitter.js (the lone once listener row).
      // oxlint-disable-next-line unicorn/no-new-array
      const remaining = new Array(len);
      let index = 0;
      for (let i = 0; i < len; i++) {
        const listener = event.on[i];
        if (!event.once.has(listener)) remaining[index++] = listener;
      }
      if (index === 0) {
        this.#events.delete(eventName);
      } else {
        remaining.length = index;
        this.#events.set(eventName, { on: remaining, once: new Set() });
      }
    }
    return settled(promises);
  }

  #addListener(eventName, listener, once) {
    let event = this.#events.get(eventName);
    if (!event) {
      const on = [listener];
      event = { on, once: once ? new Set(on) : new Set() };
      this.#events.set(eventName, event);
    } else {
      if (event.on.includes(listener)) {
        throw new ArgumentError('Duplicate listeners detected');
      }
      event.on.push(listener);
      if (once) event.once.add(listener);
    }
    // A warning, not a throw: exceeding the cap usually signals a leak,
    // but killing legitimate fan-out (many streams awaiting one 'drain')
    // is worse than a noisy console (cross-platform, so no process API).
    if (event.on.length > this.#maxListeners && this.#warn !== null) {
      this.#warn(
        `MaxListenersExceededWarning: Possible ${String(eventName)} memory leak. ` +
          `${event.on.length} listeners added, current maxListeners is ${this.#maxListeners}.`,
      );
    }
  }

  on(eventName, listener) {
    this.#addListener(eventName, listener, false);
  }

  once(eventName, listener) {
    this.#addListener(eventName, listener, true);
  }

  off(eventName, listener) {
    if (!listener) return void this.#events.delete(eventName);
    const event = this.#events.get(eventName);
    if (!event) return;
    const index = event.on.indexOf(listener);
    if (index > -1) event.on.splice(index, 1);
    event.once.delete(listener);
    // An emptied record goes: emit() reads a missing one as nobody
    // listening, which for 'error' is a throw. An emptied one that stayed
    // made the last listener's removal swallow every later 'error'.
    if (event.on.length === 0) this.#events.delete(eventName);
  }

  clear(eventName) {
    if (!eventName) return void this.#events.clear();
    this.#events.delete(eventName);
  }

  listeners(eventName) {
    if (!eventName) throw new ArgumentError('Expected eventName');
    const event = this.#events.get(eventName);
    // A copy: the live array is what emit() walks, and a caller's splice
    // would remove a listener behind off()'s back.
    return event ? event.on.slice() : [];
  }

  listenerCount(eventName) {
    if (!eventName) throw new ArgumentError('Expected eventName');
    const event = this.#events.get(eventName);
    return event ? event.on.length : 0;
  }

  eventNames() {
    return Array.from(this.#events.keys());
  }
}

// Push -> pull adapter: the missing primitive between "something calls me
// with a value" (an emitter, a backplane message, a websocket frame) and
// "someone is `for await`-ing values". Used on the server to feed a
// subscription handler and on the client to back `subscription.iterate()`.
//
// The queue is bounded: a producer that outruns the consumer drops the
// OLDEST pending value rather than growing without limit, and says so
// through `dropped`. Silent unbounded buffering is how a slow consumer
// takes a process down.
class EventStream {
  #queue = [];
  #waiting = null;
  #done = false;
  #error = null;
  #highWaterMark = 0;
  #onAbort = null;
  #signal = null;

  constructor({ signal = null, highWaterMark = DEFAULT_HIGH_WATER_MARK } = {}) {
    this.#highWaterMark = highWaterMark;
    this.dropped = 0;
    if (!signal) return;
    this.#signal = signal;
    if (signal.aborted) {
      this.#done = true;
      return;
    }
    this.#onAbort = () => this.end();
    signal.addEventListener('abort', this.#onAbort, { once: true });
  }

  get length() {
    return this.#queue.length;
  }

  get closed() {
    return this.#done;
  }

  push(value) {
    if (this.#done) return false;
    if (this.#waiting) {
      const { resolve } = this.#waiting;
      this.#waiting = null;
      resolve({ value, done: false });
      return true;
    }
    this.#queue.push(value);
    if (this.#queue.length > this.#highWaterMark) {
      this.#queue.shift();
      this.dropped++;
    }
    return true;
  }

  /** Ends the stream; a pending next() resolves as done. */
  end() {
    if (this.#done) return;
    this.#done = true;
    this.#detach();
    if (!this.#waiting) return;
    const { resolve } = this.#waiting;
    this.#waiting = null;
    resolve({ value: undefined, done: true });
  }

  /** Ends the stream by throwing into the consumer. */
  fail(error) {
    if (this.#done) return;
    this.#error = error;
    this.#done = true;
    this.#detach();
    if (!this.#waiting) return;
    const { reject } = this.#waiting;
    this.#waiting = null;
    reject(error);
  }

  #detach() {
    if (!this.#onAbort || !this.#signal) return;
    this.#signal.removeEventListener('abort', this.#onAbort);
    this.#onAbort = null;
  }

  next() {
    if (this.#queue.length > 0) {
      return Promise.resolve({ value: this.#queue.shift(), done: false });
    }
    if (this.#error) {
      const error = this.#error;
      this.#error = null;
      return Promise.reject(error);
    }
    if (this.#done) return Promise.resolve({ value: undefined, done: true });
    if (this.#waiting) {
      return Promise.reject(new ArgumentError('EventStream: concurrent next() is not supported'));
    }
    return new Promise((resolve, reject) => {
      this.#waiting = { resolve, reject };
    });
  }

  // Consumers that break out of `for await` land here: the stream has to
  // release its abort listener, or a long-lived signal pins it forever.
  return() {
    this.end();
    return Promise.resolve({ value: undefined, done: true });
  }

  [Symbol.asyncIterator]() {
    return this;
  }
}

// Counting semaphore with a bounded wait queue (ported from metautil):
// enter() resolves when a slot frees up, rejects on queue overflow or
// after `timeout` ms in the queue.
class Semaphore {
  #concurrency = 0;
  #counter = 0;
  #size = 0;
  #timeout = 0;
  // A Set, not an array: a waiter leaves from anywhere when it gives up, and
  // a timeout fires for every waiter queued at about the same time — each
  // indexOf + splice shifted what was left, N² in all; a delete is O(1), and
  // a Set still answers its oldest member first. bench/semaphore.js: 10,000
  // removals 2.0 M -> 19 M/s; 10,000 waiters aborted through the semaphore
  // 104 k -> 120 k/s, its promises the rest of the cost.
  #queue = new Set();

  constructor({ concurrency, size = 0, timeout = 0 } = {}) {
    this.#concurrency = concurrency;
    this.#counter = concurrency;
    this.#size = size;
    this.#timeout = timeout;
  }

  get empty() {
    return this.#counter === this.#concurrency;
  }

  // `signal` (optional) makes a queued waiter abortable: a caller that gave
  // up — cancelled, disconnected — leaves the queue immediately instead of
  // taking a slot later and doing work nobody will read. `waitMs` (optional)
  // is the caller's own deadline: past it the waiter leaves the queue and the
  // promise resolves `false` — an outcome, not a failure, so the caller
  // answers it in its own words (the router's 408). Resolves `true` with a
  // slot taken.
  enter(signal = null, waitMs = 0) {
    return new Promise((resolve, reject) => {
      if (signal?.aborted) {
        return void reject(new ClosedError('Semaphore entry aborted', { code: 'ALX_ERR_ABORTED' }));
      }
      if (this.#counter > 0) {
        this.#counter--;
        return void resolve(true);
      }
      if (this.#queue.size >= this.#size) {
        return void reject(new TransportError('Semaphore queue is full', { code: 'ALX_ERR_QUEUE_FULL' }));
      }
      const waiter = { resolve, reject, timer: null, release: null };
      const evict = () => {
        this.#queue.delete(waiter);
        if (waiter.timer) clearTimeout(waiter.timer);
      };
      const isOwnFirst = this.#timeout > 0 && (waitMs <= 0 || this.#timeout < waitMs);
      if (isOwnFirst) {
        waiter.timer = setTimeout(() => {
          evict();
          waiter.release?.();
          reject(new TransportError('Semaphore timeout', { code: 'ALX_ERR_TIMEOUT' }));
        }, this.#timeout);
      } else if (waitMs > 0) {
        waiter.timer = setTimeout(() => {
          evict();
          waiter.release?.();
          resolve(false);
        }, waitMs);
      }
      if (signal) {
        // `once`: the abort that runs this has taken the listener off already.
        const onAbort = () => {
          evict();
          reject(new ClosedError('Semaphore entry aborted', { code: 'ALX_ERR_ABORTED' }));
        };
        signal.addEventListener('abort', onAbort, { once: true });
        waiter.release = () => signal.removeEventListener('abort', onAbort);
      }
      this.#queue.add(waiter);
    });
  }

  leave() {
    const head = this.#queue.values().next();
    if (head.done) {
      if (this.#counter < this.#concurrency) this.#counter++;
      return;
    }
    const waiter = head.value;
    this.#queue.delete(waiter);
    if (waiter.timer) clearTimeout(waiter.timer);
    waiter.release?.();
    waiter.resolve(true);
  }
}

module.exports = {
  WRITE_HIGH_WATER_MARK,
  jsonParse,
  createEventStream,
  backoffDelay,
  isCodec,
  isNegotiatedCodec,
  codecOfType,
  toKebab,
  resolveGenerateId,
  checkLimit,
  positiveInteger,
  remember,
  normalizeWaterMarks,
  Emitter,
  EventStream,
  Semaphore,
};
