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

const { Emitter } = require('../utils.js');
const { ConfigError } = require('../errors.js');
const { checkKeys } = require('../options.js');
const { emitterWarning } = require('../logging.js');
const { isWorkerPool } = require('./port.js');
const { WorkerPool } = require('./pool.js');

const WORKERS_KEYS = new Set(['logger']);
// The name is part of a thread's address (`worker://<group>`) and of its
// instance's id, where a dot separates.
const NAME = /^[A-Za-z][A-Za-z0-9_-]*$/;

class Workers extends Emitter {
  #groups = new Map();
  #state = 'idle';
  #closing = null;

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
    const pool = new WorkerPool(name, given, { logger });
    pool.on('spawn', (thread) => this.emit('spawn', thread));
    pool.on('lost', (thread) => this.emit('lost', thread));
    this.#groups.set(name, pool);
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
