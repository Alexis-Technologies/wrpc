'use strict';

// One thread of a group as its owner sees it, and the right to it that work
// is given. Who gets one is queue.js', how it comes and goes pool.js'.

const { MessageChannel } = require('node:worker_threads');

// One thread of a group, from its start to its end; the thread that replaces
// it is another. `state`: 'starting' → 'loaded' → 'ready' → 'draining' →
// 'gone'.
class Thread {
  state = 'starting';
  worker = null;
  link = null;
  calls = 0;
  feeds = 0;
  sessions = 0;
  // The ticket of the exclusive call that has the thread to itself, or null.
  captor = null;
  // An exclusive call waits for the calls of this thread to end.
  isReserved = false;
  // Asked whether it is alive, and not answered for yet.
  isSuspect = false;
  // Silent, but for a computation nobody gave up on: asked again after it.
  isDoubted = false;
  readyAt = 0;
  // Where its server listens, when it said.
  address = null;
  // Why it died, when it said so before it did.
  error = null;
  // Ended by its group, which it did not answer.
  isStalled = false;
  // Settled once the thread is really over.
  exited = null;
  // The promise of its end, once it is being let go of.
  retired = null;
  // Told when the last call of a thread that is let go of ends.
  onIdle = null;
  // What it said of itself once it had loaded.
  facts = null;
  // The threads that hold a link of their own to this one, by their keys.
  peers = new Set();

  constructor(group, slot, serial) {
    this.group = group;
    this.slot = slot;
    this.serial = serial;
    this.key = `${group}-${slot}#${serial}`;
  }

  get threadId() {
    return this.worker?.threadId ?? this.facts?.threadId ?? 0;
  }

  /**
   * How busy its loop has been since it started, as node:perf_hooks says it,
   * or null for a thread that is no Worker of the group's.
   */
  get eventLoop() {
    return this.worker?.performance?.eventLoopUtilization() ?? null;
  }

  /** What it died of, for a meter. */
  get reason() {
    if (this.isStalled) return 'stalled';
    if (this.error === null) return 'exit';
    return this.error.code === 'ERR_WORKER_OUT_OF_MEMORY' ? 'memory' : 'error';
  }

  get isIdle() {
    return this.calls === 0;
  }

  get isCaptured() {
    return this.captor !== null;
  }

  /** Whether it is silent for a reason: an exclusive call that somebody waits for. */
  get isComputing() {
    return this.captor !== null && !this.captor.isOverdue;
  }

  /**
   * The way to this thread for `asker`, another one: the key it keeps its
   * link under, and the port of a new one, or null where it has one.
   */
  share(asker) {
    if (this.peers.has(asker)) return { key: this.key, port: null };
    const { port1, port2 } = new MessageChannel();
    this.peers.add(asker);
    this.link.notify('peer', { port: port2 }, [port2]);
    return { key: this.key, port: port1 };
  }
}

/** The right to `thread` for one piece of work (port.js); `owner` is told what becomes of it. */
class Ticket {
  #owner;
  #thread;
  #use;
  #isReleased = false;
  /** Whoever it was given to waits for its work no more. */
  isOverdue = false;

  constructor(owner, thread, use) {
    this.#owner = owner;
    this.#thread = thread;
    this.#use = use;
  }

  get link() {
    return this.#thread.link;
  }

  release() {
    if (this.#isReleased) return;
    this.#isReleased = true;
    this.#owner.released(this.#thread, this.#use);
  }

  overdue() {
    if (this.#isReleased) return;
    this.isOverdue = true;
    this.#owner.suspect(this.#thread);
  }

  /** The way to its thread for another one (Thread#share). */
  share(asker) {
    return this.#thread.share(asker);
  }
}

module.exports = { Thread, Ticket };
