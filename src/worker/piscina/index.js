'use strict';

// @alexify/wrpc/worker/piscina — a group of threads that a Piscina of the
// application's runs. The instance is handed in and never closed here: its
// size, its queue and its limits are its own options, and it may go on
// running tasks of the application's beside wRPC's.
//
// A call is a task, given to a thread by Piscina and counted by it. What has
// no end of its own — a subscription, a client's session — cannot be one: it
// runs on `links` threads, each held by one long task, which are a group like
// wRPC's own (pool.js) but for who started them.

const path = require('node:path');
const { MessageChannel } = require('node:worker_threads');

const { checkLimit } = require('../../utils.js');
const { checkKeys } = require('../../options.js');
const { ConfigError } = require('../../errors.js');
const { createLoggerWriter } = require('../../logging.js');
const { hasFunctions, checkUse } = require('../port.js');
const { WorkerPool } = require('../pool.js');
const { Link } = require('../link.js');
const { runTarget } = require('../handlers.js');
const { pathOf } = require('../files.js');
const { OFF } = require('../metrics.js');
const { WorkerError, unavailable } = require('../errors.js');

const THREAD = path.join(__dirname, 'thread.js');
const POOL_KEYS = new Set(['piscina', 'file', 'links', 'maxFeeds', 'readyTimeout', 'stallTimeout', 'logger']);
const DEFAULT_STALL_TIMEOUT = 10_000;

const noop = () => {};

// The loop has read what came while it was held up: it runs its timers before
// that, and a deadline may be one of them.
const caughtUp = () => new Promise((resolve) => setImmediate(() => setImmediate(resolve)));

const isPiscina = (value) =>
  hasFunctions(value, ['run']) && Number.isInteger(value.maxThreads) && Array.isArray(value.threads);

// Piscina's refusals are plain errors with a message: which it was goes by
// that, and only into the reason — every one of them is a 503.
const refusalOf = (error) => unavailable(/queue/i.test(error?.message) ? 'worker-queue-full' : 'worker-lost', error);

// One call: a task of Piscina from the moment it is asked for.
class TaskTicket {
  #pool;
  #link;
  // Ends the thread the task runs on, or takes the task out of the queue; an
  // exclusive one's only — a task with a signal has its thread to itself.
  #kill;
  #threadId = 0;
  #isSuspect = false;
  // Given up on before its thread is known, and asked about once it is.
  #isAwaited = false;
  #isReleased = false;
  isOver = false;

  constructor(pool, link, kill) {
    this.#pool = pool;
    this.#link = link;
    this.#kill = kill;
    link.serve = {
      __proto__: null,
      started: (threadId) => {
        this.#threadId = threadId;
        if (this.#isAwaited) void this.overdue();
      },
    };
  }

  get link() {
    return this.#link;
  }

  release() {
    if (this.#isReleased) return;
    this.#isReleased = true;
    if (!this.isOver) this.#link.notify('released');
    this.#pool.released();
  }

  // Started: the thread has to answer, or is ended. Not started yet: it is
  // taken out of the queue, or — sharing a thread, so with no signal of its
  // own — ends as it starts (thread.js), unless its handler was ahead of that.
  async overdue() {
    if (this.isOver || this.#isSuspect) return;
    this.#isSuspect = true;
    if (this.#threadId === 0) await caughtUp();
    if (this.isOver) return;
    if (this.#threadId === 0) {
      this.#isSuspect = false;
      this.#isAwaited = true;
      return void this.#kill?.abort();
    }
    const isAlive = await this.#link.ping(this.#pool.stallTimeout);
    this.#isSuspect = false;
    if (isAlive || this.isOver) return;
    this.#pool.end(this.#threadId, this.#kill);
  }

  /** The way to the task for another thread: a port of its own, for this call alone. */
  share() {
    const { port1, port2 } = new MessageChannel();
    this.#link.notify('peer', { port: port2 }, [port2]);
    return { key: this.#pool.nextKey(), port: port1 };
  }
}

class PiscinaPool {
  #piscina;
  #file;
  #options;
  #log;
  #links = null;
  #supervisor = {};
  #metrics = OFF;
  #tasks = new Set();
  #calls = 0;
  #sequence = 0;
  #isClosed = false;
  #onIdle = null;
  name = '';

  constructor(options) {
    checkKeys(options, POOL_KEYS, 'createPiscinaPool: options');
    const { piscina, file, links = 0, stallTimeout = DEFAULT_STALL_TIMEOUT } = options;
    if (!isPiscina(piscina)) throw new ConfigError('createPiscinaPool: options.piscina must be a Piscina instance');
    checkLimit('createPiscinaPool', 'links', links);
    if (links > piscina.maxThreads) {
      throw new ConfigError(
        `createPiscinaPool: ${links} links need more than the ${piscina.maxThreads} threads there are`,
      );
    }
    checkLimit('createPiscinaPool', 'stallTimeout', stallTimeout);
    this.#piscina = piscina;
    this.#file = file === undefined || file === null ? null : pathOf(file, 'createPiscinaPool: file');
    this.#options = { ...options, links };
    this.stallTimeout = stallTimeout;
    this.bind({ name: 'piscina', supervisor: {}, logger: undefined });
  }

  /** createWorkers()': the name of the group, and what its threads may ask. */
  bind({ name, supervisor, logger, metrics = OFF, announce = null }) {
    this.name = name;
    this.#metrics = metrics;
    this.#supervisor = supervisor;
    const own = this.#options.logger ?? logger;
    this.#log = createLoggerWriter(own ?? globalThis.console).child({ component: 'worker', group: name });
    if (this.#options.links === 0) return;
    const { links, maxFeeds, readyTimeout } = this.#options;
    const group = { spawn: () => this.#hold(), size: links, maxFeeds, readyTimeout, stallTimeout: this.stallTimeout };
    const init = (thread) => ({ groups: [name], fallback: name, ...supervisor.init?.(thread), file: this.#file });
    this.#links = new WorkerPool(name, group, { logger: own, supervisor: { ...supervisor, init }, metrics });
    if (announce === null) return;
    this.#links.on('spawn', announce.spawn);
    this.#links.on('lost', announce.lost);
  }

  // A thread for good: one task that ends with its link.
  #hold() {
    const { port1, port2 } = new MessageChannel();
    const kill = new AbortController();
    const held = this.#run('link', { port: port2 }, [port2], kill.signal);
    const exited = held.then(
      () => null,
      (error) => error,
    );
    return { port: port1, exited, terminate: () => kill.abort() };
  }

  #run(name, task, transferList, signal = null) {
    return this.#piscina.run(task, { filename: THREAD, name, transferList, signal });
  }

  #init() {
    const { name } = this;
    return {
      groups: [name],
      fallback: name,
      ...this.#supervisor.init?.(null),
      group: this.name,
      slot: 0,
      file: this.#file,
    };
  }

  /** Loads the file in a thread, so that one that does not load fails the start. */
  async load() {
    if (this.#links !== null) return void (await this.#links.load());
    try {
      await this.ask('check', []);
    } catch (error) {
      throw new WorkerError(`Worker group '${this.name}': its file did not load: ${error.message}`, { cause: error });
    }
  }

  async ready() {
    await this.#links?.ready();
  }

  async start() {
    await this.load();
    await this.ready();
  }

  /** What the group lacks of what is meant to run in it. */
  async ask(_name, expected) {
    // Nothing to load, and nothing to look for in it.
    if (this.#file === null && expected.length === 0) return [];
    const missing = [];
    const { links } = this.#options;
    let calls = 0;
    for (let i = 0; i < expected.length; i++) {
      if (this.#file === null && expected[i].file === null) return ['it was given no file'];
      if (!expected[i].isFeed) calls++;
      else if (links === 0) missing.push(`'${expected[i].target}' is a subscription, and needs links: 1 or more`);
    }
    if (calls > 0 && links >= this.#piscina.maxThreads) missing.push('its links leave no thread for a call');
    if (missing.length > 0) return missing;
    // Asked of a link where there is one: they may hold every thread.
    if (this.#links !== null) return this.#links.ask('check', expected);
    return await this.#run('check', { init: this.#init(), expected }, []);
  }

  async claim({ use = 'call', exclusive = false, signal = null } = {}) {
    checkUse(use);
    if (this.#isClosed) throw unavailable('worker-closed');
    signal?.throwIfAborted();
    if (use !== 'call') {
      if (this.#links !== null) return this.#links.claim({ use, signal });
      throw new ConfigError(
        `The worker group '${this.name}' has no links: a ${use} needs createPiscinaPool({ links })`,
      );
    }
    return this.#start(exclusive);
  }

  #start(exclusive) {
    const { port1, port2 } = new MessageChannel();
    const link = new Link(port1, { isOwner: true, logger: this.#log });
    // The port hears of a thread that died before Piscina does, which would
    // give the next task to it: the call fails once the task has.
    link.onGone = noop;
    const kill = exclusive ? new AbortController() : null;
    const ticket = new TaskTicket(this, link, kill);
    this.#calls++;
    this.#metrics.active('call', 1);
    this.#tasks.add(ticket);
    // Piscina reads the end of a task ahead of the messages of any other port,
    // the answer of the call among them.
    const over = () => {
      link.drain();
      ticket.isOver = true;
      this.#tasks.delete(ticket);
      link.close();
      ticket.release();
      if (this.#tasks.size === 0) this.#onIdle?.();
    };
    this.#run('job', { port: port2, init: this.#init() }, [port2], kill?.signal ?? null).then(over, (error) => {
      link.drain();
      const refusal = refusalOf(error);
      if (refusal.details.reason === 'worker-queue-full') this.#metrics.refused(refusal.details.reason);
      link.fail(refusal);
      over();
    });
    return ticket;
  }

  /** A ticket's: its call is over. */
  released() {
    this.#calls--;
    this.#metrics.active('call', -1);
  }

  nextKey() {
    return `${this.name}#${++this.#sequence}`;
  }

  /** A ticket's: the thread of its task does not answer. Piscina puts another in its place. */
  end(threadId, kill) {
    this.#log.error({ event: 'worker.stalled', threadId, ms: this.stallTimeout });
    if (kill !== null) return void kill.abort();
    const { threads } = this.#piscina;
    for (let i = 0; i < threads.length; i++) if (threads[i].threadId === threadId) void threads[i].terminate();
  }

  run(target, args, options) {
    return runTarget(this, target, args, options);
  }

  /** A runner's: the trace that is active here. */
  carrier() {
    return this.#supervisor.carrier?.() ?? null;
  }

  get size() {
    return this.#piscina.maxThreads;
  }

  get stats() {
    const held = this.#links?.stats ?? { feeds: 0, sessions: 0, restarts: 0 };
    return {
      size: this.size,
      ready: this.#piscina.threads.length,
      calls: this.#calls,
      feeds: held.feeds,
      sessions: held.sessions,
      queued: this.#piscina.queueSize,
      restarts: held.restarts,
    };
  }

  /** The threads its links hold; those of its calls are Piscina's to tell of. */
  get threads() {
    return this.#links?.threads ?? [];
  }

  get healthy() {
    return !this.#isClosed && (this.#links?.healthy ?? true);
  }

  async restart(options) {
    await this.#links?.restart(options);
  }

  /** Lets go of its threads; the instance is its owner's to close, after this. */
  async close({ drain = 0 } = {}) {
    this.#isClosed = true;
    // The tasks and not the calls: one lasts until the streams its call left are over.
    if (this.#tasks.size > 0 && drain > 0) {
      let timer = null;
      const idle = new Promise((resolve) => {
        this.#onIdle = resolve;
        timer = setTimeout(resolve, drain);
      });
      await idle;
      clearTimeout(timer);
    }
    for (const { link } of this.#tasks) link.fail(unavailable('worker-closed'));
    await this.#links?.close({ drain });
  }
}

/**
 * A group of threads over a Piscina of yours: `createWorkers({ reports:
 * createPiscinaPool({ piscina, file, links }) })`.
 */
const createPiscinaPool = (options) => new PiscinaPool(options);

module.exports = { createPiscinaPool };
