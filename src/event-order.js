'use strict';

// The order of the events of one connection, in one direction, where hooks
// are awaited between an event and its handler (or the wire): five events
// behind a hook that takes longer for the first arrived as 2, 3, 4, 5, 1.
// An event waits for the one before it to START — its handler, its write —
// and no longer: handlers run side by side, as without hooks.
//
//   'all'      one queue a direction
//   'event'    a queue per event name
//   'none'     none: each event goes as soon as its hooks are done
//   (name) =>  the queue's key, or null for none
//
// What waits is bounded by the connection's own `limit` and `bytes`, whatever
// the names: they are the peer's, and so is the size of an event — a thousand
// of them at the largest message a server takes was gigabytes behind one hook
// that hung. An event past either is dropped before its first phase — the
// newest one, or the ones that waited longest (`drop`).
//
// Browser-budgeted, and one for both ends.

const { ConfigError } = require('./errors.js');

const MODES = new Set(['all', 'event', 'none']);
const DEFAULT_LIMIT = 1024;
const DEFAULT_BYTES = 16 * 1024 * 1024;

const isBound = (value) => (Number.isInteger(value) && value > 0) || value === Infinity;

const isOrder = (value) => typeof value === 'function' || MODES.has(value);

const orderOf = (value, name, label) => {
  if (value === undefined) return 'all';
  if (isOrder(value)) return value;
  throw new ConfigError(`${label}: ${name} must be 'all', 'event', 'none' or a function (name) => key`);
};

/**
 * The `eventOrder` option, checked: `{ in, out, limit, bytes, drop }`. A mode or a
 * function alone is both directions'. `out: false` where an end has no
 * hooks on what it sends (a server): naming that direction is refused.
 */
const normalizeEventOrder = (value, label, { out = true } = {}) => {
  const name = 'eventOrder';
  const object = value !== undefined && value !== null && !isOrder(value);
  if (object && (typeof value !== 'object' || Array.isArray(value))) return orderOf(value, name, label);
  const given = object ? value : { in: value ?? undefined, out: out ? (value ?? undefined) : undefined };
  if (!out && given.out !== undefined) {
    throw new ConfigError(`${label}: ${name}.out is not an option here — a server's outbound events have no hooks`);
  }
  const keys = Object.keys(given);
  for (let i = 0; i < keys.length; i++) {
    if (!['in', 'out', 'limit', 'bytes', 'drop'].includes(keys[i])) {
      throw new ConfigError(`${label}: unknown key ${name}.${keys[i]} — it takes { in?, out?, limit?, bytes?, drop? }`);
    }
  }
  const { limit = DEFAULT_LIMIT, bytes = DEFAULT_BYTES, drop = 'new' } = given;
  if (!isBound(limit)) throw new ConfigError(`${label}: ${name}.limit must be a positive integer or Infinity`);
  if (!isBound(bytes)) throw new ConfigError(`${label}: ${name}.bytes must be a positive integer or Infinity`);
  if (drop !== 'new' && drop !== 'old') throw new ConfigError(`${label}: ${name}.drop must be 'new' or 'old'`);
  return Object.freeze({
    in: orderOf(given.in, `${name}.in`, label),
    out: orderOf(given.out, `${name}.out`, label),
    limit,
    bytes,
    drop,
  });
};

// The key of every queue that has no name of its own — a mode's, and what a
// key function that failed falls back to.
const SHARED = Symbol('shared');

class EventOrder {
  #order;
  #limit;
  #bytes;
  // The bytes of everything that waits.
  #held = 0;
  #drop;
  #dropped;
  #failed;
  // key → { items, head, busy }: read from its head by a cursor, and gone
  // once it is empty — the names are the peer's to invent.
  #queues = new Map();
  // Everything that waits, in the order it came: a Set gives up its oldest
  // and any other alike.
  #waiting = new Set();

  /**
   * `dropped(name)` hears of every event that found no room, `failed(name,
   * error)` of a key function that threw or answered no key.
   */
  constructor(order, { limit = Infinity, bytes = Infinity, drop = 'new', dropped = null, failed = null } = {}) {
    this.#order = order;
    this.#limit = limit;
    this.#bytes = bytes;
    this.#drop = drop;
    this.#dropped = dropped;
    this.#failed = failed;
  }

  /** How many events wait. */
  get size() {
    return this.#waiting.size;
  }

  #keyOf(name) {
    if (this.#order === 'all') return SHARED;
    if (this.#order === 'none') return null;
    if (this.#order === 'event') return name;
    let error = null;
    try {
      const key = this.#order(name);
      if (key === null || typeof key === 'string') return key;
    } catch (thrown) {
      error = thrown;
    }
    this.#failed?.(name, error);
    return SHARED;
  }

  /**
   * Runs `task(started)` in its turn: the next event of the same queue goes
   * once `started()` was called. It is called for every task, whatever
   * became of it. A task whose queue is free runs in this turn. `size`: the
   * bytes it holds while it waits; one larger than all that may wait does so
   * alone.
   */
  push(name, task, size = 0) {
    const key = this.#keyOf(name);
    if (key === null) return void task(() => {});
    let queue = this.#queues.get(key);
    if (queue === undefined) {
      queue = { items: [], head: 0 };
      this.#queues.set(key, queue);
      if (this.#run(key, queue, task)) this.#next(key, queue);
      return;
    }
    while (this.#waiting.size > 0 && (this.#waiting.size >= this.#limit || this.#held + size > this.#bytes)) {
      if (this.#drop === 'new') return void this.#dropped?.(name);
      const oldest = this.#waiting.values().next().value;
      this.#leave(oldest);
      this.#dropped?.(oldest.name);
      oldest.task = null;
    }
    const item = { name, task, size };
    this.#waiting.add(item);
    this.#held += size;
    queue.items.push(item);
  }

  #leave(item) {
    this.#waiting.delete(item);
    this.#held -= item.size;
  }

  // Whether the task gave its turn up at once: then whoever called goes on
  // to the next one — a loop, where a call from here would be a level of the
  // stack for each event that waited.
  #run(key, queue, task) {
    let free = false;
    let running = true;
    task(() => {
      if (free) return;
      free = true;
      if (!running) this.#next(key, queue);
    });
    running = false;
    return free;
  }

  #next(key, queue) {
    while (queue.head < queue.items.length) {
      const item = queue.items[queue.head];
      queue.items[queue.head++] = null;
      if (item.task === null) continue;
      this.#leave(item);
      // What was read is let go of once it is half of the list.
      if (queue.head * 2 > queue.items.length) {
        queue.items = queue.items.slice(queue.head);
        queue.head = 0;
      }
      if (!this.#run(key, queue, item.task)) return;
    }
    this.#queues.delete(key);
  }

  /** Forgets what waits: the connection is gone. */
  clear() {
    for (const item of this.#waiting) item.task = null;
    this.#waiting.clear();
    this.#held = 0;
  }
}

module.exports = { normalizeEventOrder, EventOrder };
