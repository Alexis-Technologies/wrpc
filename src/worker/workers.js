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

const { Emitter } = require('../utils.js');
const { ConfigError, ClosedError } = require('../errors.js');
const { checkKeys } = require('../options.js');
const { emitterWarning } = require('../logging.js');
const { isWorkerPool } = require('./port.js');
const { WorkerPool } = require('./pool.js');
const { Moved } = require('./link.js');
const { isEntry } = require('./host.js');

const WORKERS_KEYS = new Set(['logger']);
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
  #state = 'idle';
  #closing = null;
  // What the threads hold of the groups, or wait for, by who asked and the id
  // it asked under: `{ controller, ticket }`.
  #held = new Map();

  constructor(groups, options = {}) {
    super({ warn: emitterWarning(options.logger) });
    checkKeys(options, WORKERS_KEYS, 'createWorkers: options');
    if (typeof groups !== 'object' || groups === null || Array.isArray(groups)) {
      throw new ConfigError('createWorkers: groups must be an object, a group by its name');
    }
    const names = Object.keys(groups);
    if (names.length === 0) throw new ConfigError('createWorkers: at least one group is required');
    for (let i = 0; i < names.length; i++) this.#add(names[i], groups[names[i]], options);
  }

  #add(name, given, { logger }) {
    if (!NAME.test(name)) {
      throw new ConfigError(`createWorkers: '${name}' is no name for a group: letters, digits, '-' and '_'`);
    }
    if (isWorkerPool(given)) return void this.#groups.set(name, given);
    const supervisor = {
      init: () => ({ groups: this.groups }),
      serve: (thread) => this.#serve(thread),
      gone: (thread) => this.#gone(thread),
    };
    const pool = new WorkerPool(name, isEntry(given) ? inThisThread(given) : given, { logger, supervisor });
    pool.on('spawn', (thread) => this.emit('spawn', thread));
    pool.on('lost', (thread) => this.emit('lost', thread));
    this.#groups.set(name, pool);
  }

  // What a thread may ask for (remote.js).
  #serve(thread) {
    const held = new Map();
    this.#held.set(thread.key, held);
    return {
      claim: (asked) => this.#claim(thread.key, held, asked),
      unclaim: (id) => held.get(id)?.controller.abort(new ClosedError('Taken back')),
      overdue: (id) => held.get(id)?.ticket?.overdue(),
      release: (id) => {
        held.get(id)?.ticket?.release();
        held.delete(id);
      },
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
    const held = this.#held.get(thread.key);
    if (held === undefined) return;
    this.#held.delete(thread.key);
    for (const { controller, ticket } of held.values()) {
      if (ticket === null) controller.abort(new ClosedError('The thread is gone'));
      else ticket.release();
    }
  }

  /** The names of the groups, as they were given. */
  get groups() {
    return Array.from(this.#groups.keys());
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
      await this.#each((pool) => (pool.load ?? pool.start).call(pool));
      await this.#each((pool) => pool.ready?.());
    } catch (error) {
      await this.close();
      throw error;
    }
    if (this.#state !== 'starting') throw new ConfigError('The worker groups were closed as they started');
    this.#state = 'started';
    return this;
  }

  async #each(work) {
    const working = [];
    for (const pool of this.#groups.values()) working.push(work(pool));
    return Promise.all(working);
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

  /** Ends every group; `drain` ms for what they are doing. */
  close(options = {}) {
    this.#closing ??= this.#close(options);
    return this.#closing;
  }

  async #close(options) {
    this.#state = 'closed';
    await this.#each((pool) => pool.close(options));
  }
}

/** The threads of this process, a group by its name. */
const createWorkers = (groups, options) => new Workers(groups, options);

module.exports = { createWorkers };
