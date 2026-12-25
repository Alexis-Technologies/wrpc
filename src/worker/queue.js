'use strict';

// Who gets a thread of a group, and who waits for one.
//
// Work shares a thread, up to `concurrency` calls of it, and an `exclusive`
// call waits for one with no other call. It gets there because the group
// stops giving a thread new calls once an exclusive one waits for it: without
// that a steady stream of shared calls would hold it off for good. Feeds and
// sessions have no end to wait for, so nothing waits for them.

const { unavailable } = require('./errors.js');
const { Ticket } = require('./thread.js');

class Queue {
  #threads;
  #limits;
  #metrics;
  #owner;
  #cursor = 0;
  // Who waits, in the order they came, by what they wait for.
  #calls = new Map();
  #exclusive = new Map();
  #others = new Map();
  #sequence = 0;

  /** `threads` are the group's by their slots, `owner` is who its tickets answer to (thread.js). */
  constructor({ threads, limits, metrics, owner }) {
    this.#threads = threads;
    this.#limits = limits;
    this.#metrics = metrics;
    this.#owner = owner;
  }

  /** How many wait. */
  get size() {
    return this.#calls.size + this.#exclusive.size + this.#others.size;
  }

  /** A ticket for a thread that is free for it, or null where whoever asks has to wait. */
  take(use, exclusive) {
    if (this.#queueOf(use, exclusive).size > 0) return null;
    const thread = this.#threadFor(use, exclusive);
    return thread === null ? null : this.#grant(thread, use, exclusive);
  }

  /** A place in the queue: a promise of the ticket. */
  wait(use, exclusive, signal, onLeft) {
    const queue = this.#queueOf(use, exclusive);
    return new Promise((resolve, reject) => {
      const id = ++this.#sequence;
      const waiting = { use, exclusive, resolve, reject, signal, onAbort: null, timer: null, since: performance.now() };
      const leave = (reason) => {
        this.#leave(queue, id, waiting);
        reject(reason);
        onLeft();
      };
      if (signal !== null) {
        waiting.onAbort = () => leave(signal.reason);
        signal.addEventListener('abort', waiting.onAbort, { once: true });
      }
      const { queueTimeout } = this.#limits;
      if (queueTimeout > 0) {
        waiting.timer = setTimeout(() => {
          this.#metrics.refused('worker-queue-timeout');
          leave(unavailable('worker-queue-timeout'));
        }, queueTimeout);
      }
      queue.set(id, waiting);
      this.#metrics.queued(1);
    });
  }

  /** The work of a ticket is over. */
  released(thread, use) {
    this.#metrics.active(use, -1);
    if (use === 'call') {
      thread.calls--;
      if (thread.isIdle) thread.captor = null;
    } else if (use === 'feed') thread.feeds--;
    else thread.sessions--;
  }

  /** Gives what came free to whoever waits for it. */
  pump() {
    this.#serveAll(this.#others);
    do this.#unreserve();
    while (this.#serveCalls());
    this.#reserve();
  }

  /** Nobody is to wait any more: each is told `reason`. */
  refuseAll(reason) {
    const queues = [this.#calls, this.#exclusive, this.#others];
    for (let i = 0; i < queues.length; i++) {
      // A copy: whoever is refused may come again at once.
      const entries = Array.from(queues[i]);
      for (let j = 0; j < entries.length; j++) {
        this.#leave(queues[i], entries[j][0], entries[j][1]);
        this.#metrics.refused(reason);
        entries[j][1].reject(unavailable(reason));
      }
    }
  }

  // Waits no more, for whatever reason.
  #leave(queue, id, waiting) {
    queue.delete(id);
    clearTimeout(waiting.timer);
    waiting.signal?.removeEventListener('abort', waiting.onAbort);
    this.#metrics.queued(-1);
  }

  #queueOf(use, exclusive) {
    if (use !== 'call') return this.#others;
    return exclusive ? this.#exclusive : this.#calls;
  }

  // The least busy thread that may take it, in turn among the equals.
  #threadFor(use, exclusive) {
    const threads = Array.from(this.#threads.values());
    let best = null;
    this.#cursor++;
    for (let i = 0; i < threads.length; i++) {
      const thread = threads[(this.#cursor + i) % threads.length];
      if (thread.state !== 'ready' || !this.#takes(thread, use, exclusive)) continue;
      if (best === null || this.#load(thread, use) < this.#load(best, use)) best = thread;
    }
    return best;
  }

  #takes(thread, use, exclusive) {
    if (use === 'session') return true;
    if (use === 'feed') return thread.feeds < this.#limits.maxFeeds;
    if (thread.isCaptured) return false;
    if (exclusive) return thread.isIdle;
    return !thread.isReserved && thread.calls < this.#limits.concurrency;
  }

  #load(thread, use) {
    return use === 'call' ? thread.calls : thread.feeds + thread.sessions;
  }

  #grant(thread, use, exclusive) {
    if (use === 'call') thread.calls++;
    else if (use === 'feed') thread.feeds++;
    else thread.sessions++;
    const ticket = new Ticket(this.#owner, thread, use);
    if (exclusive && use === 'call') {
      thread.captor = ticket;
      thread.isReserved = false;
    }
    this.#metrics.active(use, 1);
    return ticket;
  }

  #serve(queue, id, waiting, thread) {
    this.#leave(queue, id, waiting);
    this.#metrics.waited(waiting.since);
    waiting.resolve(this.#grant(thread, waiting.use, waiting.exclusive));
  }

  #serveAll(queue) {
    for (const entry of queue) {
      const thread = this.#threadFor(entry[1].use, false);
      if (thread === null) return;
      this.#serve(queue, entry[0], entry[1], thread);
    }
  }

  // The calls that share and the exclusive ones, by who came first: either
  // kind served ahead of the other would starve it in a group of one. True
  // once an exclusive one got its thread, which may leave another reserved
  // for nobody.
  #serveCalls() {
    let isShareable = true;
    while (this.#calls.size + this.#exclusive.size > 0) {
      const shared = isShareable ? this.#calls.entries().next().value : undefined;
      const exclusive = this.#exclusive.entries().next().value;
      const isShared = shared !== undefined && (exclusive === undefined || shared[0] < exclusive[0]);
      if (isShared) {
        const thread = this.#threadFor('call', false);
        if (thread === null) isShareable = false;
        else this.#serve(this.#calls, shared[0], shared[1], thread);
        continue;
      }
      const thread = exclusive === undefined ? null : this.#threadFor('call', true);
      if (thread === null) return void (isShareable && this.#serveAll(this.#calls));
      this.#serve(this.#exclusive, exclusive[0], exclusive[1], thread);
      return true;
    }
    return false;
  }

  // A thread for each exclusive call that waits, the least busy first — all
  // but one of the threads, so that the calls that share still have one. A
  // group of one gives it up: the calls and the exclusive ones take turns.
  #reserve() {
    let wanted = this.#exclusive.size;
    let taken = 0;
    let ready = 0;
    for (const thread of this.#threads.values()) {
      if (thread.state !== 'ready') continue;
      ready++;
      if (thread.isReserved) wanted--;
      if (thread.isReserved || thread.isCaptured) taken++;
    }
    while (wanted > 0 && taken < Math.max(1, ready - 1)) {
      const thread = this.#threadFor('call', false);
      if (thread === null) return;
      thread.isReserved = true;
      taken++;
      wanted--;
    }
  }

  #unreserve() {
    let wanted = this.#exclusive.size;
    for (const thread of this.#threads.values()) {
      if (!thread.isReserved) continue;
      if (wanted === 0) thread.isReserved = false;
      else wanted--;
    }
  }
}

module.exports = { Queue };
