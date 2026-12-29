'use strict';

// Binary streams a worker's proxy cannot route yet. A stream is announced
// before anything says whose it is: the server opens one inside a handler
// and answers with its id afterwards, a page announces an upload and names it
// in the call that takes it. So the announcement and what follows it are kept
// here, and the first packet that NAMES the stream decides — whoever is told
// the id is the one who can read it, and nobody else could.
//
// What is kept is bounded like what its reader would have held in the proxy's
// place: the bytes of all of them together, and the time one waits without a
// byte — the reader's own `maxStreamBuffer` and `streamIdleTimeout` (bound),
// where it has said them. How many there may be is the proxy's to count: it
// counts them with the streams it has handed on.
//
// Browser-budgeted.

const { CHUNK_COST, MAX_STREAM_BUFFER, STREAM_IDLE_TIMEOUT } = require('../streams.js');

// What the sender of a stream is told that nobody will read any more.
const UNREAD = 'Stream is no longer read';

const isBytes = (value) => ArrayBuffer.isView(value) || value instanceof ArrayBuffer;

// Whether `value`, a packet or a part of one, holds `id` in any of its
// strings: for a packet that did not come as text.
const names = (value, id) => {
  if (typeof value === 'string') return value.includes(id);
  if (value === null || typeof value !== 'object' || isBytes(value)) return false;
  for (const key of Object.keys(value)) if (names(value[key], id)) return true;
  return false;
};

class Holds {
  #entries = new Map();
  #bytes = 0;
  #timer = null;
  #onDrop;
  #maxBytes = MAX_STREAM_BUFFER;
  #idleTimeout = STREAM_IDLE_TIMEOUT;

  // `onDrop(id, { message, code, isTold, owner })` hears of every stream that is
  // given up. `isTold`: its sender is still sending it and asked to hear
  // (`cancel`).
  constructor(onDrop) {
    this.#onDrop = onDrop;
  }

  // The bounds of whoever these streams are held for; the defaults of a
  // stream's two ends for what it does not say.
  bound({ maxStreamBuffer = MAX_STREAM_BUFFER, streamIdleTimeout = STREAM_IDLE_TIMEOUT } = {}) {
    this.#maxBytes = maxStreamBuffer;
    this.#idleTimeout = streamIdleTimeout;
  }

  get size() {
    return this.#entries.size;
  }

  // What they hold together, each chunk with what it costs to keep.
  get bytes() {
    return this.#bytes;
  }

  has(id) {
    return this.#entries.has(id);
  }

  // `owner`: whose packets may name the stream, where that is known.
  open(id, data, packet, owner = null) {
    this.#entries.set(id, {
      owner,
      // The id as a JSON text spells it.
      text: JSON.stringify(id).slice(1, -1),
      messages: [{ data, packet }],
      bytes: 0,
      isAsking: packet.cancel === true,
      isEnded: false,
      isFailed: false,
      isIdle: false,
    });
    this.#watch();
  }

  // What follows the announcement of a held stream: a chunk (`packet` null),
  // or its end. Nothing comes after an end.
  push(id, data, packet) {
    const entry = this.#entries.get(id);
    if (entry.isEnded) return;
    entry.isIdle = false;
    if (packet === null) {
      const cost = data.length + CHUNK_COST;
      if (this.#bytes + cost > this.#maxBytes) return void this.#fail(id, entry, 'Too many unread bytes', 413);
      entry.bytes += cost;
      this.#bytes += cost;
    } else {
      entry.isEnded = true;
      if (packet.status === 'terminate') this.#empty(entry);
    }
    entry.messages.push({ data, packet });
  }

  // The ids of the held streams that `packet` names, or null. `data` is its
  // text, where it came as one: looked through, not walked.
  named(data, packet, owner = null) {
    let ids = null;
    for (const pair of this.#entries) {
      const entry = pair[1];
      if (entry.owner !== owner) continue;
      if (!(typeof data === 'string' ? data.includes(entry.text) : names(packet, pair[0]))) continue;
      ids ??= [];
      ids.push(pair[0]);
    }
    return ids;
  }

  // Hands a stream over: its messages, in the order they came.
  take(id) {
    const entry = this.#entries.get(id);
    this.#forget(id, entry);
    return entry.messages;
  }

  // Everything of an owner that is gone: nobody will name it any more.
  drop(owner) {
    for (const pair of this.#entries) if (pair[1].owner === owner) this.#forget(pair[0], pair[1]);
  }

  // The end of all of them, told to whoever is still sending one.
  close() {
    for (const pair of this.#entries) this.#tell(pair[0], pair[1], UNREAD, 499);
    this.clear();
  }

  // The end of all of them, with the connection they came by.
  clear() {
    this.#entries.clear();
    this.#bytes = 0;
    if (this.#timer !== null) clearTimeout(this.#timer);
    this.#timer = null;
  }

  #forget(id, entry) {
    this.#entries.delete(id);
    this.#bytes -= entry.bytes;
  }

  #empty(entry) {
    entry.messages.length = 1;
    this.#bytes -= entry.bytes;
    entry.bytes = 0;
  }

  #tell(id, entry, message, code) {
    if (entry.isFailed) return;
    const isTold = entry.isAsking && !entry.isEnded;
    this.#onDrop(id, { message, code, isTold, owner: entry.owner });
  }

  // Given up, and not forgotten: a reader that comes late is handed a stream
  // that failed, where an id nobody announced would be its own mistake.
  #fail(id, entry, message, code) {
    this.#tell(id, entry, message, code);
    this.#empty(entry);
    entry.isEnded = true;
    entry.isFailed = true;
    const packet = { type: 'stream', id, status: 'terminate' };
    entry.messages.push({ data: JSON.stringify(packet), packet });
  }

  // Each tick gives up what got no byte since the one before it, and forgets
  // it with the next one: the two waits sweepStreams gives a reader.
  #watch() {
    // No clock for a wait that has no end, as a client arms none.
    if (this.#timer !== null || !(this.#idleTimeout <= 2 ** 31 - 1)) return;
    this.#timer = setTimeout(() => {
      this.#timer = null;
      for (const pair of this.#entries) {
        const entry = pair[1];
        if (!entry.isIdle) entry.isIdle = true;
        else if (entry.isFailed) this.#forget(pair[0], entry);
        else this.#fail(pair[0], entry, 'Stream is read by nobody', 408);
      }
      if (this.#entries.size > 0) this.#watch();
    }, this.#idleTimeout);
    // Node: not a reason to keep a process alive. A worker's timer has none.
    this.#timer.unref?.();
  }
}

module.exports = { UNREAD, Holds };
