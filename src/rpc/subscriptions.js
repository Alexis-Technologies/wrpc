'use strict';

// Subscriptions: a procedure that answers with a STREAM of values instead of
// one, expressed as an async generator.
//
//   onMessage: procedure.subscription({
//     handler: async function* (context, args, { lastEventId, signal }) {
//       yield tracked('7', { text: 'hi' });   // resumable
//       yield { text: 'hi' };                 // not resumable
//     },
//   })
//
// On the wire that is `{type:'subscribe', id, method, args, lastEventId?}` in,
// then `{type:'data', id, eventId?, data}` per yield, then `{type:'end', id}`
// (with an `error` when the generator threw). `{type:'unsubscribe', id}` ends
// it early. See docs/reference/protocol.md.
//
// Three things make resume work, and they are deliberately separate:
//   tracked()          labels ONE value with an id the client remembers,
//   createEventLog()   remembers recent values so a handler can replay them,
//   lastEventId        is what the client sends back to say where it stopped.
// A handler that yields untracked values simply has no resume — which is the
// right default for a live-only feed.

// The push -> pull adapter a handler yields from lives in utils: the client
// needs the same primitive to back `subscription.iterate()`, and it is no
// more subscription-specific than Emitter is.
const { EventStream, createEventStream } = require('../utils.js');
const { wireError, codeOf, clip } = require('./errors.js');
const { ConfigError, statusIn } = require('../errors.js');
const { dataPayload, plainPayload } = require('./payloads.js');
const { runSending } = require('../lifecycle.js');

const TRACKED = Symbol.for('wrpc.tracked');

const DEFAULT_LOG_SIZE = 100;

/** Labels a yielded value with the id a resuming client will send back. */
const tracked = (eventId, data) => ({ [TRACKED]: true, id: `${eventId}`, data });

const isTracked = (value) => typeof value === 'object' && value !== null && value[TRACKED] === true;

const createEventLog = (options) => new EventLog(options);

// What a gated feed's pump races its generator against: the abort, which
// settles the race with a step that ends the loop — the per-call auth gate
// ends such a feed while its generator may be waiting for a value, and the
// peer must hear why at once, to renew its credential and open it again.
const STOPPED = Object.freeze({ done: true, value: undefined });
const noop = () => {};
const stoppedBy = (signal) =>
  new Promise((resolve) => {
    if (signal.aborted) return void resolve(STOPPED);
    signal.addEventListener('abort', () => resolve(STOPPED), { once: true });
  });

// One step of the generator; for a gated feed, the first of it and the abort.
const stepOf = (iterator, stop) => {
  const next = iterator.next();
  if (stop === null) return next;
  // Left behind when the abort wins: a rejection there must not go unhandled.
  next.catch(noop);
  return Promise.race([next, stop]);
};

// The pump. Drives one subscription's generator, writes a `data` packet per
// yield, and answers with `end` exactly once — whether the generator
// finished, threw, or was cut short by an unsubscribe or a disconnect.
//
// Backpressure is real: `client.send` reports the transport's high-water
// mark, and the pump waits for 'drain' before pulling the next value. A
// generator that ignores that would turn a slow consumer into unbounded
// server-side memory.
const runSubscription = async (
  client,
  {
    id,
    method = null,
    procedure,
    context,
    args,
    lastEventId,
    signal,
    stats = null,
    hooks,
    compiled = null,
    gated = false,
    call = null,
  },
) => {
  const iterator = procedure.subscribe(context, args, { lastEventId, signal }, hooks, compiled, call);
  const hooked = call !== null && hooks.onSend.length > 0;
  const shaped = call !== null && hooks.preSerialization.length > 0;
  // The serializer of the feed's values, where its levels compiled one: the
  // projection of its schema on every value.
  const serialize = compiled === null ? null : compiled.serialize;
  // Or the schema both ends agreed on for its values (protocol.md#typed-payloads).
  const key = method === null ? null : `d:${method}`;
  let terminal = { type: 'end', id };
  const stop = gated ? stoppedBy(signal) : null;
  try {
    // Over before it began — an unsubscribe, a logout, a disconnect while an
    // onSubscribe hook was awaited: the handler's body does not start.
    while (!signal.aborted) {
      const { value, done } = await stepOf(iterator, stop);
      if (done || signal.aborted) break;
      // Whole literals, one per kind: the packet used to be built field by
      // field, in two shapes, once per yielded value.
      const packet = isTracked(value)
        ? { type: 'data', id, eventId: value.id, data: value.data }
        : { type: 'data', id, data: value };
      let serialized = dataPayload(client, key, serialize, packet.data, 'A value', hooked, shaped);
      if (hooked) {
        const { data, ...head } = packet;
        serialized ??= plainPayload(client, packet, 'data');
        serialized = await runSending(hooks.onSend, context, Object.freeze(head), serialized, call);
        if (signal.aborted) break;
      }
      if (call !== null) call.handling = true;
      const flushed = serialized === null ? client.send(packet) : client.send(packet, { serialized });
      if (stats) stats.values++;
      if (flushed === false) {
        client.otel.recordBackpressure(client.transportKind);
        await client.drain(signal);
      }
      if (signal.aborted) break;
    }
  } catch (error) {
    if (!signal.aborted) {
      // The one builder every wire error goes through: a feed that refused
      // with a reason (a 403 `forbidden`) used to arrive without its
      // `details`, and a client refreshed and opened it again, for good.
      const code = codeOf(error, (client.hostRequest ?? null) !== null, call !== null && call.handling);
      terminal = { type: 'end', id, error: wireError(code, error) };
      if (stats) stats.error = error;
    } else {
      // Aborted: the terminal packet stays clean because the peer asked to
      // stop, so this error reaches nobody unless it is logged here.
      client.log.debug({ err: error, event: 'subscription.aborted', id });
    }
  }
  // An abort that carries a wire status — the gate's 401 — is the peer's
  // answer: the `end` says it, where an unsubscribe's stays clean.
  const reason = signal.aborted ? signal.reason : null;
  if (statusIn(reason) !== undefined) {
    terminal = { type: 'end', id, error: wireError(reason.code, reason) };
    if (stats) stats.error = reason;
    client.otel.recordIdentityEnd('feed', reason.details?.reason ?? 'error');
  }
  // Close the generator so its `finally` runs — that is where a handler
  // releases the listener or connection it opened. NOT awaited: a handler
  // that ignores its abort signal would otherwise hold the terminal packet
  // hostage, and the peer has already been told to stop.
  void Promise.resolve()
    .then(() => iterator.return?.())
    .catch((error) =>
      client.warn(`SUBSCRIPTION\t${clip(id)}\t${error?.stack ?? error}`, {
        event: 'subscription.return',
        id: clip(id),
        err: error,
      }),
    );
  return terminal;
};

// A bounded replay buffer. Ids are `<epoch>.<n>` — a monotonic counter
// stamped with WHICH log minted it. The epoch is random per instance by
// default, so after a restart (or on another node holding its own log) a
// client's lastEventId belongs to a foreign epoch and since() answers
// `null` — an honest "cannot resume, take a snapshot" — instead of a
// numeric coincidence silently pretending nothing was missed. A persisted
// or shared log passes its own stable `epoch`.
class EventLog {
  // A preallocated ring (slots + head cursor + count), not push/shift:
  // Array#shift on every event at steady state cost ~320 ns per push at the
  // default size 100 against ~7 ns for the ring, and the cost was not even
  // monotonic in size (V8's left-trimming threshold) — bench/replay-buffer.js.
  // Same shape as SegmentQueue (src/websocket/segments.js).
  #entries;
  #head = 0;
  #count = 0;
  #size;
  #next;
  #epoch;

  constructor({ size = DEFAULT_LOG_SIZE, start = 0, epoch = null } = {}) {
    if (!(Number.isInteger(size) && size > 0)) {
      throw new ConfigError('createEventLog: size must be a positive integer');
    }
    this.#size = size;
    // The ring's slots, preallocated: bench/replay-buffer.js.
    // oxlint-disable-next-line unicorn/no-new-array
    this.#entries = new Array(size);
    this.#next = start;
    this.#epoch = epoch === null || epoch === undefined ? Math.random().toString(36).slice(2, 10) : `${epoch}`;
    if (this.#epoch.includes('.')) {
      throw new ConfigError('createEventLog: epoch must not contain a dot');
    }
  }

  get size() {
    return this.#size;
  }

  get length() {
    return this.#count;
  }

  /** Which log incarnation mints this log's ids. */
  get epoch() {
    return this.#epoch;
  }

  /** The id of the newest entry, or null while the log is empty. */
  get lastEventId() {
    if (this.#count === 0) return null;
    return this.#entries[(this.#head + this.#count - 1) % this.#size].id;
  }

  push(data) {
    const n = this.#next++;
    const id = `${this.#epoch}.${n}`;
    const entry = { id, n, data };
    if (this.#count < this.#size) {
      this.#entries[(this.#head + this.#count) % this.#size] = entry;
      this.#count++;
    } else {
      // Full: the new entry takes the oldest slot and the head advances.
      this.#entries[this.#head] = entry;
      this.#head = (this.#head + 1) % this.#size;
    }
    return id;
  }

  /**
   * Everything after `lastEventId`, as tracked values ready to yield.
   * `null` (not an empty array) means the log cannot bridge the gap — the
   * id fell out of the buffer, or it was minted by another epoch (another
   * process, a restart) — so the caller has to decide between a snapshot
   * and an error. Silently skipping the gap is the one thing that must not
   * happen. With no `lastEventId` there is nothing to replay: `[]`.
   */
  since(lastEventId) {
    if (lastEventId === undefined || lastEventId === null || lastEventId === '') return [];
    const text = `${lastEventId}`;
    const dot = text.lastIndexOf('.');
    if (dot < 0 || text.slice(0, dot) !== this.#epoch) return null; // foreign epoch
    const cursor = Number(text.slice(dot + 1));
    if (!Number.isFinite(cursor)) return null;
    // Everything asked for is newer than everything we hold: nothing missed.
    if (cursor >= this.#next - 1) return [];
    const oldest = this.#count > 0 ? this.#entries[this.#head].n : this.#next;
    if (cursor < oldest - 1) return null; // the gap is older than the buffer
    // Entries sit in ring order from the head, so one pass from there
    // collects the tail past the cursor — one array, no filter().map().
    const missed = [];
    for (let i = 0; i < this.#count; i++) {
      const entry = this.#entries[(this.#head + i) % this.#size];
      if (entry.n > cursor) missed.push(tracked(entry.id, entry.data));
    }
    return missed;
  }

  clear() {
    // fill(), not length = 0: the slot array is the ring's preallocation,
    // and the overwrite releases the entry references it held.
    this.#entries.fill(undefined);
    this.#head = 0;
    this.#count = 0;
  }
}

module.exports = {
  EventStream,
  createEventStream,
  TRACKED,
  tracked,
  isTracked,
  createEventLog,
  runSubscription,
  EventLog,
};
