'use strict';

// A group of threads wRPC runs itself: started together, given work by how
// busy each is (queue.js), replaced when one dies or stops answering, let go
// of in turn.

const path = require('node:path');
const { fileURLToPath } = require('node:url');
const { availableParallelism } = require('node:os');
const { Worker, MessageChannel, MessagePort } = require('node:worker_threads');

const { Emitter, checkLimit } = require('../utils.js');
const { checkKeys } = require('../options.js');
const { ConfigError, ClosedError } = require('../errors.js');
const { createLoggerWriter, emitterWarning } = require('../logging.js');
const { checkUse } = require('./port.js');
const { Link, LINK_VERSION } = require('./link.js');
const { listeningOf } = require('./listen.js');
const { WorkerError, unavailable } = require('./errors.js');
const { Thread } = require('./thread.js');
const { Queue } = require('./queue.js');
const { runTarget } = require('./handlers.js');
const { OFF } = require('./metrics.js');

const ENTRY = path.join(__dirname, 'entry.js');

const GROUP_KEYS = new Set([
  'file',
  'spawn',
  'size',
  'listen',
  'concurrency',
  'queue',
  'maxFeeds',
  'readyTimeout',
  'stallTimeout',
  'restart',
  'workerData',
  'env',
  'execArgv',
  'resourceLimits',
]);
const QUEUE_KEYS = new Set(['size']);
const RESTART_KEYS = new Set(['min', 'max']);

const DEFAULT_CONCURRENCY = 64;
const DEFAULT_QUEUE_SIZE = 1024;
const DEFAULT_MAX_FEEDS = 256;
const DEFAULT_READY_TIMEOUT = 10_000;
const DEFAULT_STALL_TIMEOUT = 10_000;
// A thread that listens is asked whether it is alive with no work of the
// group's to be late: a connection waits for it that nobody here knows of.
const DEFAULT_LISTEN_STALL_TIMEOUT = 30_000;
const DEFAULT_RESTART = { min: 100, max: 30_000 };
// How long a thread that said it is done may take to end by itself before it
// is ended: enough for what it printed to come through.
const EXIT_GRACE = 100;
// And one that was asked to stop, past the drain it was given, to say so.
const STOP_GRACE = 1000;

const wait = (ms) =>
  new Promise((resolve) => {
    setTimeout(resolve, ms).unref();
  });

const positive = (name, key, value) => {
  if (Number.isInteger(value) && value > 0 && value < 2 ** 31) return value;
  throw new ConfigError(`Worker group '${name}': ${key} must be a positive integer`);
};

const defaultSize = () => Math.max(1, availableParallelism() - 1);

const fileOf = (name, file) => {
  if (file instanceof URL) return fileURLToPath(file);
  if (typeof file === 'string' && file.startsWith('file:')) return fileURLToPath(file);
  if (typeof file === 'string' && path.isAbsolute(file)) return file;
  throw new ConfigError(`Worker group '${name}': file must be an absolute path or a file: URL`);
};

const normalizeGroup = (name, options) => {
  if (typeof options !== 'object' || options === null) {
    throw new ConfigError(`Worker group '${name}': options must be an object`);
  }
  checkKeys(options, GROUP_KEYS, `Worker group '${name}'`);
  checkKeys(options.queue, QUEUE_KEYS, `Worker group '${name}': queue`);
  checkKeys(options.restart, RESTART_KEYS, `Worker group '${name}': restart`);
  const { file, spawn } = options;
  if ((file === undefined) === (spawn === undefined)) {
    throw new ConfigError(`Worker group '${name}': give it a file or a spawn function`);
  }
  if (spawn !== undefined && typeof spawn !== 'function') {
    throw new ConfigError(`Worker group '${name}': spawn must be a function that answers a Worker or a MessagePort`);
  }
  const label = `Worker group '${name}'`;
  const restart = { ...DEFAULT_RESTART, ...options.restart };
  const { listening, size } = listeningOf(label, options.listen, options.size, defaultSize());
  const stallTimeout = listening === null ? DEFAULT_STALL_TIMEOUT : DEFAULT_LISTEN_STALL_TIMEOUT;
  return {
    file: file === undefined ? null : fileOf(name, file),
    spawn: spawn ?? null,
    size: positive(name, 'size', size),
    listening,
    concurrency: positive(name, 'concurrency', options.concurrency ?? DEFAULT_CONCURRENCY),
    queueSize: checkLimit(label, 'queue.size', options.queue?.size ?? DEFAULT_QUEUE_SIZE),
    maxFeeds: checkLimit(label, 'maxFeeds', options.maxFeeds ?? DEFAULT_MAX_FEEDS),
    readyTimeout: positive(name, 'readyTimeout', options.readyTimeout ?? DEFAULT_READY_TIMEOUT),
    stallTimeout: positive(name, 'stallTimeout', options.stallTimeout ?? stallTimeout),
    restart: {
      min: positive(name, 'restart.min', restart.min),
      max: positive(name, 'restart.max', restart.max),
    },
    worker: {
      workerData: options.workerData,
      env: options.env,
      execArgv: options.execArgv,
      resourceLimits: options.resourceLimits,
    },
  };
};

class WorkerPool extends Emitter {
  #options;
  #log;
  #threads = new Map(); // slot -> Thread
  // The ones on their way up: in no slot, so given no work, until they are.
  #starts = new Set();
  #failures = new Map(); // slot -> deaths in a row
  #timers = new Set();
  #watch = null;
  #serials = 0;
  #restarts = 0;
  #queue;
  #state = 'idle'; // 'idle' → 'starting' → 'started' → 'closing' → 'closed'
  #closing = null;
  // What the threads are told and may ask: the supervisor's (workers.js).
  #supervisor;
  #metrics;

  constructor(name, options, { logger = globalThis.console, supervisor = {}, metrics = OFF } = {}) {
    super({ warn: emitterWarning(logger) });
    this.name = name;
    this.#options = normalizeGroup(name, options);
    this.#log = createLoggerWriter(logger).child({ component: 'worker', group: name });
    this.#supervisor = supervisor;
    this.#metrics = metrics;
    this.#queue = new Queue({ threads: this.#threads, limits: this.#options, metrics, owner: this });
  }

  get size() {
    return this.#options.size;
  }

  /** Whether its threads listen for connections: a group that does so does no work it was not named for. */
  get listens() {
    return this.#options.listening !== null;
  }

  /** What the group is doing now. */
  get stats() {
    const stats = { size: this.size, ready: 0, calls: 0, feeds: 0, sessions: 0, queued: 0, restarts: this.#restarts };
    for (const thread of this.#threads.values()) {
      if (thread.state === 'ready') stats.ready++;
      stats.calls += thread.calls;
      stats.feeds += thread.feeds;
      stats.sessions += thread.sessions;
    }
    stats.queued = this.#queue.size;
    return stats;
  }

  /** The threads as they are now: `{ slot, threadId, state, calls, feeds, sessions, address }` each. */
  get threads() {
    const threads = [];
    for (const { slot, threadId, state, calls, feeds, sessions, address } of this.#threads.values()) {
      threads.push({ slot, threadId, state, calls, feeds, sessions, address });
    }
    return threads;
  }

  /** False while no thread is up, or one of them dies again and again. */
  get healthy() {
    if (this.#state !== 'started') return false;
    for (const failures of this.#failures.values()) if (failures > 1) return false;
    return this.stats.ready > 0;
  }

  /**
   * Starts every thread, and answers what each said once all have loaded;
   * `ready()` lets them work. The first that fails ends the group.
   */
  async load() {
    if (this.#state !== 'idle') throw new ConfigError(`Worker group '${this.name}' was started already`);
    this.#state = 'starting';
    try {
      await this.#options.listening?.prepare();
      if (this.#state !== 'starting') throw new ClosedError(`Worker group '${this.name}' was closed as it started`);
      const starting = [];
      for (let slot = 0; slot < this.size; slot++) starting.push(this.#start(slot));
      const threads = await Promise.all(starting);
      const facts = [];
      for (let i = 0; i < threads.length; i++) {
        this.#threads.set(threads[i].slot, threads[i]);
        facts.push(threads[i].facts);
      }
      return facts;
    } catch (error) {
      await this.close();
      throw error;
    }
  }

  /** The threads that loaded take work from now on. */
  async ready() {
    if (this.#state !== 'starting') return;
    const admitting = [];
    for (const thread of this.#threads.values()) admitting.push(this.#admit(thread));
    try {
      await Promise.all(admitting);
    } catch (error) {
      await this.close();
      throw error;
    }
    this.#state = 'started';
    if (this.listens) {
      await this.#options.listening.settle();
      this.#watch = setInterval(() => this.#lookAfter(), this.#options.stallTimeout / 2);
      this.#watch.unref();
    }
    this.#pump();
  }

  async start() {
    await this.load();
    await this.ready();
  }

  /** Asks one thread of a group that has loaded; they are all alike. */
  ask(name, payload) {
    const thread = this.#threads.values().next().value;
    return thread.link.request(name, payload, { timeout: this.#options.readyTimeout });
  }

  // Giving work

  claim({ use = 'call', exclusive = false, signal = null } = {}) {
    checkUse(use);
    if (this.#state === 'closing' || this.#state === 'closed') return this.#refuse('worker-closed');
    if (signal?.aborted) return Promise.reject(signal.reason);
    if (this.#isDown()) return this.#refuse('worker-unavailable');
    const ticket = this.#queue.take(use, exclusive);
    if (ticket !== null) return Promise.resolve(ticket);
    if (use === 'feed' && this.stats.ready > 0) return this.#refuse('worker-feeds-full');
    if (this.#queue.size >= this.#options.queueSize) return this.#refuse('worker-queue-full');
    const waiting = this.#queue.wait(use, exclusive, signal, () => this.#pump());
    this.#pump();
    return waiting;
  }

  #refuse(reason) {
    this.#metrics.refused(reason);
    return Promise.reject(unavailable(reason));
  }

  /** Runs a procedure of the group, or the export of a file, for the code of this thread. */
  run(target, args, options) {
    return runTarget(this, target, args, options);
  }

  // Every thread died twice in a row or more: a call that waited for the next
  // one would wait out its deadline, and one with no deadline for good.
  #isDown() {
    if (this.#state !== 'started') return false;
    if (this.stats.ready > 0) return false;
    for (const failures of this.#failures.values()) if (failures > 1) return true;
    return false;
  }

  /** A ticket's: its work is over. */
  released(thread, use) {
    this.#queue.released(thread, use);
    if (thread.state === 'draining' && thread.isIdle) thread.onIdle?.();
    this.#pump();
  }

  // Gives what came free to whoever waits for it.
  #pump() {
    if (this.#state !== 'started') return;
    if (this.#isDown()) return this.#queue.refuseAll('worker-unavailable');
    this.#queue.pump();
  }

  // One that listens and hangs has no work the group would miss.
  #lookAfter() {
    for (const thread of this.#threads.values()) if (thread.state === 'ready') void this.suspect(thread);
  }

  // The life of a thread

  // A thread that has loaded, in no slot yet.
  async #start(slot) {
    const thread = new Thread(this.name, slot, ++this.#serials);
    this.#starts.add(thread);
    try {
      this.#spawn(thread);
      const options = { timeout: this.#options.readyTimeout };
      thread.facts = await thread.link.request('load', this.#initOf(thread), options);
      const { version } = thread.facts;
      if (version !== LINK_VERSION) {
        throw new ConfigError(`it runs another version of @alexify/wrpc (link ${version}, not ${LINK_VERSION})`);
      }
      thread.state = 'loaded';
      return thread;
    } catch (error) {
      await this.#end(thread);
      // What the thread said as it died says more than that it is gone.
      const cause = thread.error ?? error;
      throw new WorkerError(`Worker group '${this.name}': thread ${slot} did not start: ${cause.message}`, { cause });
    } finally {
      this.#starts.delete(thread);
    }
  }

  #initOf(thread) {
    const { group, slot } = thread;
    const { file, listening } = this.#options;
    const listen = listening?.optionsFor(slot) ?? null;
    return { group, slot, file, listen, ...this.#supervisor.init?.(thread) };
  }

  #spawn(thread) {
    const { spawn, worker: options } = this.#options;
    const given = spawn === null ? new Worker(ENTRY, { ...options, name: `${thread.group}-${thread.slot}` }) : null;
    const worker = given ?? spawn(thread.slot);
    const isPort = worker instanceof MessagePort;
    // A thread somebody else runs (piscina/index.js): the port of its link,
    // and how it is ended and known to be over.
    const isHeld = worker?.port instanceof MessagePort;
    if (!isPort && !isHeld && typeof worker?.postMessage !== 'function') {
      throw new ConfigError('spawn must answer a Worker or a MessagePort');
    }
    if (isPort) thread.link = new Link(worker, { isOwner: true, logger: this.#log });
    else if (isHeld) {
      thread.worker = worker;
      thread.link = new Link(worker.port, { isOwner: true, logger: this.#log });
      thread.exited = worker.exited.then((error) => {
        thread.error ??= error;
        this.#lost(thread);
      });
    } else {
      const { port1, port2 } = new MessageChannel();
      thread.worker = worker;
      this.#follow(thread, worker);
      worker.postMessage({ type: 'wrpc:thread', port: port2 }, [port2]);
      thread.link = new Link(port1, { isOwner: true, logger: this.#log });
    }
    thread.link.serve = { __proto__: null, ...this.#supervisor.serve?.(thread) };
    thread.link.onClose = () => this.#lost(thread);
    if (thread.exited === null) thread.exited = Promise.resolve();
    void this.emit('spawn', { group: thread.group, slot: thread.slot, worker }).catch((error) => {
      this.#log.error({ err: error, event: 'listener.spawn' });
    });
  }

  #follow(thread, worker) {
    thread.exited = new Promise((resolve) => {
      worker.once('exit', resolve);
    });
    worker.on('error', (error) => {
      thread.error = error;
      this.#log.error({ err: error, event: 'worker.error', slot: thread.slot, threadId: worker.threadId });
    });
    // The port closes with its thread; this one only for a thread that lets
    // go of its port and lives on, or never had it.
    void thread.exited.then(() => this.#lost(thread));
  }

  // The thread takes work — and, in a group that listens, connections.
  async #admit(thread) {
    thread.address = await thread.link.request('ready', null, { timeout: this.#options.readyTimeout });
    this.#options.listening?.accept(thread.slot, thread.address);
    if (thread.state !== 'loaded') throw new ClosedError(`Worker group '${this.name}': the thread is gone`);
    thread.state = 'ready';
    this.#metrics.threads(1);
    thread.readyAt = Date.now();
  }

  // Everything the thread was doing fails with its link (link.js): what is
  // left here is to have another in its place.
  #lost(thread) {
    if (thread.state === 'gone') return;
    const { state, slot } = thread;
    thread.state = 'gone';
    if (state === 'ready') this.#metrics.threads(-1);
    thread.link.close();
    this.#supervisor.gone?.(thread);
    thread.onIdle?.();
    // One that dies on its way up fails its start, which knows what to do.
    if (this.#state !== 'started' || state !== 'ready' || this.#threads.get(slot) !== thread) return;
    this.#threads.delete(slot);
    this.#restarts++;
    this.#metrics.died();
    const isStable = thread.readyAt > 0 && Date.now() - thread.readyAt >= this.#options.restart.max;
    if (isStable) this.#failures.delete(slot);
    this.#replace(slot, thread.error);
    this.#pump();
  }

  // The first death is taken for an accident and replaced at once; one that
  // follows it is a reason, and every next waits twice as long. Started again
  // without a pause, a thread that dies as it starts took a core for itself.
  #replace(slot, error) {
    const failures = (this.#failures.get(slot) ?? 0) + 1;
    this.#failures.set(slot, failures);
    const { min, max } = this.#options.restart;
    const delay = failures === 1 ? 0 : Math.min(max, min * 2 ** (failures - 2));
    const level = failures === 1 ? 'warn' : 'error';
    this.#log[level]({ event: 'worker.lost', slot, failures, delay, err: error });
    void this.emit('lost', { group: this.name, slot, failures, error }).catch((thrown) => {
      this.#log.error({ err: thrown, event: 'listener.lost' });
    });
    const timer = setTimeout(() => {
      this.#timers.delete(timer);
      void this.#revive(slot);
    }, delay);
    this.#timers.add(timer);
  }

  async #revive(slot) {
    try {
      const thread = await this.#start(slot);
      await this.#place(thread);
      this.#log.info({ event: 'worker.ready', slot, threadId: thread.threadId });
    } catch (error) {
      if (this.#state === 'started') this.#replace(slot, error);
    }
    this.#pump();
  }

  // Admitted, and in its slot from then on.
  async #place(thread) {
    if (this.#state !== 'started') {
      await this.#end(thread);
      throw unavailable('worker-closed');
    }
    try {
      await this.#admit(thread);
    } catch (error) {
      await this.#end(thread);
      throw error;
    }
    this.#threads.set(thread.slot, thread);
    this.#pump();
  }

  /**
   * A ticket's: work in this thread is past its deadline, or was taken back,
   * and goes on. A handler that waits for something is let be. A thread that
   * does not even answer is in a loop no signal reaches, and there is one way
   * out of it.
   */
  async suspect(thread) {
    // One that is no Worker of the group's cannot be ended by it.
    if (thread.isSuspect || thread.state === 'gone' || thread.worker === null) return;
    thread.isSuspect = true;
    const isAlive = await thread.link.ping(this.#options.stallTimeout);
    thread.isSuspect = false;
    if (isAlive || thread.state === 'gone') return;
    this.#log.error({ event: 'worker.stalled', slot: thread.slot, ms: this.#options.stallTimeout });
    void this.#end(thread);
  }

  // Ends a thread whatever it is doing.
  async #end(thread) {
    thread.link?.close();
    if (thread.worker !== null) await thread.worker.terminate();
    await thread.exited;
  }

  #idle(thread, drain) {
    const idle = new Promise((resolve) => {
      thread.onIdle = resolve;
    });
    return Promise.race([idle, wait(drain)]);
  }

  // Lets a thread finish: no new work, `drain` ms for the calls it has, its
  // own stop, and its end.
  async #retire(thread, drain) {
    if (thread.state === 'gone') return this.#end(thread);
    if (thread.state === 'ready') this.#metrics.threads(-1);
    thread.state = 'draining';
    const finished = thread.isIdle || drain === 0 ? null : this.#idle(thread, drain);
    // One that listens is told at once: what it takes in is its own to end.
    if (!this.listens) await finished;
    try {
      await thread.link.request('stop', { drain }, { timeout: drain + STOP_GRACE });
    } catch (error) {
      this.#log.warn({ err: error, event: 'worker.stop', slot: thread.slot });
    }
    await finished;
    // Its place is another's, or nobody's: this is no death.
    if (this.#threads.get(thread.slot) === thread) this.#threads.delete(thread.slot);
    thread.link.close();
    if (thread.worker !== null) await Promise.race([thread.exited, wait(EXIT_GRACE)]);
    await this.#end(thread);
  }

  /**
   * Replaces the threads one by one, each only once the one that takes its
   * place is ready: new code, or memory given back, with nobody turned away.
   * Where a thread has its port to itself the next one, loaded, waits for the
   * old one to be done with it.
   */
  async restart({ drain = 0 } = {}) {
    if (this.#state !== 'started') throw new ConfigError(`Worker group '${this.name}' is not started`);
    for (let slot = 0; slot < this.size && this.#state === 'started'; slot++) {
      const old = this.#threads.get(slot);
      // One that just died is being replaced anyway.
      if (old === undefined || old.state !== 'ready') continue;
      const next = await this.#start(slot);
      if (this.listens && !this.#options.listening.isShared) await this.#swap(old, next, drain);
      else {
        await this.#place(next);
        this.#failures.delete(slot);
        await this.#retire(old, drain);
      }
    }
  }

  async #swap(old, next, drain) {
    await this.#retire(old, drain);
    try {
      await this.#place(next);
      this.#failures.delete(old.slot);
    } catch (error) {
      // Its place is nobody's now.
      if (this.#state === 'started') this.#replace(old.slot, error);
      throw error;
    }
  }

  close({ drain = 0 } = {}) {
    this.#closing ??= this.#close(drain);
    return this.#closing;
  }

  async #close(drain) {
    this.#state = 'closing';
    for (const timer of this.#timers) clearTimeout(timer);
    this.#timers.clear();
    clearInterval(this.#watch);
    this.#queue.refuseAll('worker-closed');
    const ending = [];
    for (const thread of this.#starts) ending.push(this.#end(thread));
    for (const thread of this.#threads.values()) ending.push(this.#retire(thread, drain));
    await Promise.all(ending);
    await this.#options.listening?.settle();
    this.#threads.clear();
    this.#state = 'closed';
  }
}

module.exports = { GROUP_KEYS, WorkerPool };
