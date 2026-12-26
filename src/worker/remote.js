'use strict';

// The groups of the process as a thread of one of them sees them:
// `host.workers`. The thread that created the groups keeps their queues, so
// it is asked for every piece of work (`claim`), and answers with the way to
// the thread that may do it: the key of a link this one has already, or the
// port of a new one. What the work is never passes through it.

const { ConfigError } = require('../errors.js');
const { checkUse } = require('./port.js');
const { unavailable } = require('./errors.js');
const { Link } = require('./link.js');
const { createRunner, runTarget, traceOf } = require('./handlers.js');

class RemoteTicket {
  #workers;
  #id;
  #isReleased = false;

  constructor(workers, id, link) {
    this.#workers = workers;
    this.#id = id;
    this.link = link;
  }

  release() {
    if (this.#isReleased) return;
    this.#isReleased = true;
    this.#workers.say('release', this.#id);
  }

  overdue() {
    if (!this.#isReleased) this.#workers.say('overdue', this.#id);
  }
}

class RemotePool {
  #workers;

  constructor(workers, name) {
    this.#workers = workers;
    this.name = name;
  }

  claim(options) {
    return this.#workers.claim(this.name, options);
  }

  run(target, args, options) {
    return runTarget(this, target, args, options);
  }

  /** A runner's: the trace that is active here, by the telemetry of this thread's server. */
  carrier() {
    return this.#workers.carrier();
  }

  // The thread that created the group starts it and ends it.
  async start() {}

  async close() {}
}

class RemoteWorkers {
  #link;
  #own;
  #names;
  #fallback;
  #isListening;
  #host;
  // What the routers of this thread mean to run in other groups: what the
  // start of the process holds those to.
  expected = [];
  #pools = new Map();
  #links = new Map(); // a thread's key -> the Link to it
  #sequence = 0;

  constructor(link, { group, groups, fallback, listen = null }, host) {
    this.#link = link;
    this.#own = group;
    this.#names = groups;
    this.#fallback = fallback;
    this.#isListening = listen !== null;
    this.#host = host;
  }

  // `link` is null in a task of Piscina, which is gone before an answer to
  // anything of its own could come.

  /** What a router's plan runs in the place of a procedure's handler. */
  runner(proc, label) {
    return createRunner(this, this.#own, proc, label);
  }

  // In a thread of a group the routers are the group's: what they leave
  // unsaid is it. A thread that listens is what the work is kept from.
  defaultGroup(label) {
    if (this.#fallback !== null) return this.#fallback;
    if (!this.#isListening) return this.#own;
    throw new ConfigError(`${label}: worker needs a group that does not listen: there are ${this.#names.join(', ')}`);
  }

  expect(group, call) {
    this.expected.push({ group, ...call });
  }

  carrier() {
    return traceOf(this.#host.rpc?.otel);
  }

  get groups() {
    return this.#names.slice();
  }

  pool(name) {
    let pool = this.#pools.get(name);
    if (pool !== undefined) return pool;
    if (!this.#names.includes(name)) {
      throw new ConfigError(`There is no worker group '${name}': there are ${this.#names.join(', ')}`);
    }
    pool = new RemotePool(this, name);
    this.#pools.set(name, pool);
    return pool;
  }

  /** A ticket's: a word about one this thread holds. */
  say(word, id) {
    this.#link.notify(word, id);
  }

  async claim(group, { use = 'call', exclusive = false, signal = null } = {}) {
    checkUse(use);
    if (this.#link === null) {
      throw new ConfigError(`A task of Piscina gives no work to other groups: '${group}' needs a thread that stays`);
    }
    signal?.throwIfAborted();
    const id = ++this.#sequence;
    const asked = this.#link.request('claim', { id, group, use, exclusive });
    // The answer is taken whatever became of who asked: it may hold the port
    // of a link the next one will be told this thread has.
    const granted = asked.then(({ key, port }) => {
      try {
        return new RemoteTicket(this, id, this.linkTo(key, port));
      } catch (error) {
        this.say('release', id);
        throw error;
      }
    });
    if (signal === null) return granted;
    let giveUp = null;
    const aborted = new Promise((_resolve, reject) => {
      giveUp = () => {
        this.say('unclaim', id);
        reject(signal.reason);
      };
      signal.addEventListener('abort', giveUp, { once: true });
    });
    try {
      return await Promise.race([granted, aborted]);
    } catch (error) {
      if (signal.aborted) void granted.then((ticket) => ticket.release()).catch(() => {});
      throw error;
    } finally {
      signal.removeEventListener('abort', giveUp);
    }
  }

  /** The host's: its thread is let go of. */
  leave() {
    for (const link of Array.from(this.#links.values())) link.close();
  }

  /** The link to a thread, by what the owner of the groups answered of the way to it. */
  linkTo(key, port) {
    if (port === null) {
      const held = this.#links.get(key);
      // It died, and this thread heard of it before the owner did.
      if (held === undefined) throw unavailable('worker-lost');
      return held;
    }
    const link = new Link(port, { isOwner: true, logger: this.#host.log });
    link.onClose = () => {
      this.#links.delete(key);
      // Dead, or lost to a message nobody could read: the owner would go on
      // telling this one that it has a link there.
      this.say('parted', key);
    };
    this.#links.set(key, link);
    return link;
  }
}

module.exports = { RemoteWorkers };
