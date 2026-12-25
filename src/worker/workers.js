'use strict';

// The threads of a process, described in one place and by name:
//
//   const threads = createWorkers({
//     cpu: { file: require.resolve('./cpu.js'), size: 3 },
//     reports: createPiscinaPool({ … }),
//   });
//   await threads.start();
//
// They come up together: every group loads before any of them takes work, and
// one that cannot start ends the start of all. The thread that created them
// keeps the queues and nothing else — a call from a thread of one group to
// another is only let through here (claim, below); what it carries goes from
// one to the other.

const { MessageChannel } = require('node:worker_threads');

const { Emitter, resolveGenerateId } = require('../utils.js');
const { ConfigError, ClosedError } = require('../errors.js');
const { checkKeys } = require('../options.js');
const { createLoggerWriter, emitterWarning } = require('../logging.js');
const { isWorkerPool } = require('./port.js');
const { WorkerPool } = require('./pool.js');
const { Moved } = require('./link.js');
const { isEntry } = require('./host.js');
const { createRunner } = require('./handlers.js');
const { Shared } = require('./shared.js');
const { createCarrier, createWorkerMetrics } = require('./metrics.js');

const WORKERS_KEYS = new Set(['logger', 'telemetry', 'sessions', 'backplane', 'instanceId', 'generateId']);
// The name is part of a thread's address (`worker://<group>`) and of its
// instance's id, where a dot separates.
const NAME = /^[A-Za-z][A-Za-z0-9_-]*$/;

// A group of one that is this very thread: its calls and connections pass the
// same way as another thread's, values cloned and all.
const inThisThread = (entry) => ({
  spawn: () => {
    const { port1, port2 } = new MessageChannel();
    entry.attach(port2);
    return port1;
  },
  size: 1,
});

class Workers extends Emitter {
  #groups = new Map();
  #log;
  #state = 'idle';
  #closing = null;
  // What the threads hold of the groups, or wait for, by who asked and the id
  // it asked under: `{ controller, ticket }`.
  #held = new Map();
  #stops = new Map();
  // The threads there are, by their keys.
  #threads = new Map();
  // What the routers of this thread mean to run in the groups.
  #expected = [];
  // What the servers of the threads have in common, and the id of the
  // instance each of theirs begins with.
  #shared;
  #instanceId;
  #carrier;

  constructor(groups, options = {}) {
    super({ warn: emitterWarning(options.logger) });
    checkKeys(options, WORKERS_KEYS, 'createWorkers: options');
    this.#log = createLoggerWriter(options.logger ?? globalThis.console).child({ component: 'worker' });
    if (typeof groups !== 'object' || groups === null || Array.isArray(groups)) {
      throw new ConfigError('createWorkers: groups must be an object, a group by its name');
    }
    const { sessions, backplane, instanceId = null, generateId = null } = options;
    if (instanceId !== null && (typeof instanceId !== 'string' || instanceId === '' || instanceId.includes('.'))) {
      throw new ConfigError('createWorkers: options.instanceId must be a non-empty string without "."');
    }
    const { first } = resolveGenerateId(generateId, 'createWorkers');
    if (instanceId === null && first.includes('.')) {
      throw new ConfigError('createWorkers: generateId must not return "."');
    }
    this.#instanceId = instanceId ?? first;
    this.#shared = new Shared({ sessions, backplane, logger: this.#log });
    this.#carrier = createCarrier(options.telemetry);
    const metrics = createWorkerMetrics(options.telemetry);
    const names = Object.keys(groups);
    if (names.length === 0) throw new ConfigError('createWorkers: at least one group is required');
    for (let i = 0; i < names.length; i++) this.#add(names[i], groups[names[i]], options.logger, metrics(names[i]));
  }

  #add(name, given, logger, metrics) {
    if (!NAME.test(name)) {
      throw new ConfigError(`createWorkers: '${name}' is no name for a group: letters, digits, '-' and '_'`);
    }
    const supervisor = {
      init: (thread) => ({
        groups: this.groups,
        fallback: this.#fallback(),
        store: this.#shared.facts,
        // Another one for every thread: the one that takes the place of a
        // thread lives beside it for a while.
        instanceId: thread === null ? null : `${this.#instanceId}-${thread.group}${thread.slot}-${thread.serial}`,
      }),
      serve: (thread) => this.#serve(thread),
      gone: (thread) => this.#gone(thread),
      carrier: this.#carrier,
    };
    const announce = { spawn: (thread) => this.emit('spawn', thread), lost: (thread) => this.emit('lost', thread) };
    if (isWorkerPool(given)) {
      given.bind?.({ name, supervisor, logger, metrics, announce });
      return void this.#groups.set(name, given);
    }
    const pool = new WorkerPool(name, isEntry(given) ? inThisThread(given) : given, { logger, supervisor, metrics });
    pool.on('spawn', announce.spawn);
    pool.on('lost', announce.lost);
    this.#groups.set(name, pool);
  }

  // What a thread may ask for (remote.js).
  #serve(thread) {
    const held = new Map();
    const { serve, stop } = this.#shared.serve(thread);
    this.#threads.set(thread.key, thread);
    this.#held.set(thread.key, held);
    this.#stops.set(thread.key, stop);
    return {
      ...serve,
      claim: (asked) => this.#claim(thread.key, held, asked),
      unclaim: (id) => held.get(id)?.controller.abort(new ClosedError('Taken back')),
      overdue: (id) => held.get(id)?.ticket?.overdue(),
      release: (id) => {
        held.get(id)?.ticket?.release();
        held.delete(id);
      },
      // It has no link to that one any more: the next claim gives it another.
      parted: (key) => this.#threads.get(key)?.peers.delete(thread.key),
    };
  }

  async #claim(asker, held, { id, group, use, exclusive }) {
    const claim = { controller: new AbortController(), ticket: null };
    held.set(id, claim);
    try {
      const { signal } = claim.controller;
      const ticket = await this.pool(group).claim({ use, exclusive, signal });
      if (typeof ticket.share !== 'function') {
        ticket.release();
        throw new ConfigError(`The worker group '${group}' works only for the thread that created it`);
      }
      // Its asker died while it waited: nobody will let go of it.
      if (this.#held.get(asker) !== held) {
        ticket.release();
        throw new ClosedError('The thread is gone');
      }
      claim.ticket = ticket;
      const way = ticket.share(asker);
      return new Moved(way, way.port === null ? [] : [way.port]);
    } catch (error) {
      held.delete(id);
      throw error;
    }
  }

  #gone(thread) {
    this.#stops.get(thread.key)?.();
    this.#stops.delete(thread.key);
    this.#threads.delete(thread.key);
    for (const other of this.#threads.values()) other.peers.delete(thread.key);
    const held = this.#held.get(thread.key);
    if (held === undefined) return;
    this.#held.delete(thread.key);
    for (const { controller, ticket } of held.values()) {
      if (ticket === null) controller.abort(new ClosedError('The thread is gone'));
      else ticket.release();
    }
  }

  // The group of a procedure that names none: the only one there is for work,
  // if it is. The threads that listen are kept from it.
  #fallback() {
    let only = null;
    for (const group of this.#groups) {
      if (group[1].listens === true) continue;
      if (only !== null) return null;
      only = group[0];
    }
    return only;
  }

  /** What a router's plan runs in the place of a procedure's handler (`workers` of an RpcServer). */
  runner(proc, label) {
    return createRunner(this, null, proc, label);
  }

  /** A runner's: the group of a procedure that names none. */
  defaultGroup(label) {
    const fallback = this.#fallback();
    if (fallback !== null) return fallback;
    throw new ConfigError(`${label}: worker needs a group: there are ${this.groups.join(', ')}`);
  }

  /** A runner's: a group has to hold what is to run in it. One made after the start is asked at once. */
  expect(group, call) {
    if (this.#state !== 'started') return void this.#expected.push({ group, ...call });
    this.#check([{ group, ...call }]).catch((error) => {
      this.#log.error({ err: error, event: 'worker.missing', group, target: call.target });
    });
  }

  // Found as the process starts and not by the first call that needs it.
  async #check(expected) {
    const byGroup = Map.groupBy(expected, ({ group }) => group);
    for (const entry of byGroup) {
      const pool = this.pool(entry[0]);
      if (typeof pool.ask !== 'function') continue;
      const missing = await pool.ask('check', entry[1]);
      if (missing.length === 0) continue;
      throw new ConfigError(`The worker group '${entry[0]}' cannot run what is meant for it: ${missing.join(', ')}`);
    }
  }

  /** The names of the groups, as they were given. */
  get groups() {
    return Array.from(this.#groups.keys());
  }

  /**
   * The sessions and the backplane of the threads, for a server of this one:
   * `new Server({ router, ...threads.shared })` is one more instance of them.
   */
  get shared() {
    const { store, backplane } = this.#shared;
    return { sessions: { store }, backplane };
  }

  /** True once started, while every group has a thread that stays up. */
  get healthy() {
    if (this.#state !== 'started') return false;
    for (const pool of this.#groups.values()) if (pool.healthy === false) return false;
    return true;
  }

  /** One group, by its name. */
  pool(name) {
    const pool = this.#groups.get(name);
    if (pool === undefined) {
      throw new ConfigError(`There is no worker group '${name}': there are ${this.groups.join(', ')}`);
    }
    return pool;
  }

  /** Starts every group: all of them are up when it answers, or none is. */
  async start() {
    if (this.#state !== 'idle') throw new ConfigError('The worker groups were started already');
    this.#state = 'starting';
    try {
      const loaded = await this.#each((pool) => (pool.load ?? pool.start).call(pool));
      for (let i = 0; i < loaded.length; i++) {
        // The threads of a group are alike: one speaks for them.
        const expected = Array.isArray(loaded[i]) ? loaded[i][0].expected : [];
        for (let j = 0; j < expected.length; j++) this.#expected.push(expected[j]);
      }
      await this.#check(this.#expected);
      // Nobody is let in before there is somebody to do the work.
      await this.#each((pool) => pool.ready?.(), false);
      await this.#each((pool) => pool.ready(), true);
    } catch (error) {
      await this.close();
      throw error;
    }
    if (this.#state !== 'starting') throw new ConfigError('The worker groups were closed as they started');
    this.#state = 'started';
    return this;
  }

  // Of every group, or of those that listen, or of those that do not.
  #each(work, isListening = null) {
    const working = [];
    for (const pool of this.#groups.values()) {
      if (isListening === null || (pool.listens === true) === isListening) working.push(work(pool));
    }
    return Promise.all(working);
  }

  #isListening() {
    for (const pool of this.#groups.values()) if (pool.listens === true) return true;
    return false;
  }

  /** Replaces the threads of one group, or of each in turn, one at a time. */
  async restart(name = undefined, options = {}) {
    if (name !== undefined) return void (await this.#restart(name, options));
    for (const group of this.#groups.keys()) await this.#restart(group, options);
  }

  async #restart(name, options) {
    const pool = this.pool(name);
    if (typeof pool.restart !== 'function') throw new ConfigError(`The worker group '${name}' cannot be restarted`);
    await pool.restart(options);
  }

  /** Ends every group, those that listen first; `drain` ms for what they are doing. */
  close(options = {}) {
    this.#closing ??= this.#close(options);
    return this.#closing;
  }

  async #close(options) {
    this.#state = 'closed';
    // What came in is done with before whoever does it goes.
    if (this.#isListening()) await this.#each((pool) => pool.close(options), true);
    await this.#each((pool) => pool.close(options), false);
  }
}

/** The threads of this process, a group by its name. */
const createWorkers = (groups, options) => new Workers(groups, options);

module.exports = { createWorkers };
