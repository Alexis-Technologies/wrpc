'use strict';

// A session store behind a network, in process: every row is a copy on the
// way in and on the way out — unlike MemorySessionStore, which answers with
// the object it was given — and each command can be slow, failing, or never
// answer. What the suites of sessions and of the per-call auth gate drive a
// store's worst days with.

const timers = require('node:timers/promises');

class RemoteStore {
  constructor() {
    this.rows = new Map();
    // Milliseconds each command takes, read when it starts.
    this.getDelay = 0;
    this.setDelay = 0;
    this.deleteDelay = 0;
    // `fail`: reads reject. `hang`: reads never answer.
    this.fail = false;
    this.hang = false;
    // When each read was asked for (epoch ms).
    this.reads = [];
  }

  async get(token) {
    this.reads.push(Date.now());
    if (this.fail) throw new Error('store down');
    if (this.hang) await new Promise(() => {});
    const row = this.rows.get(token);
    const answer = row === undefined ? null : structuredClone(row);
    if (this.getDelay > 0) await timers.setTimeout(this.getDelay);
    return answer;
  }

  async set(token, data, { create = true } = {}) {
    const row = structuredClone({ ...data });
    if (this.setDelay > 0) await timers.setTimeout(this.setDelay);
    if (!create && !this.rows.has(token)) return false;
    this.rows.set(token, row);
    return true;
  }

  async delete(token) {
    if (this.deleteDelay > 0) await timers.setTimeout(this.deleteDelay);
    this.rows.delete(token);
  }
}

// The sorted-set commands `createRedisSessionStore({ subjects: true })` adds,
// for an ioredis-shaped fake: key -> Map(member -> score).
const sortedSets = (sets = new Map()) => {
  const of = (key) => sets.get(key) ?? new Map();
  return {
    sets,
    zadd: async (key, score, member) => {
      const set = of(key);
      set.set(member, score === '+inf' ? Infinity : Number(score));
      sets.set(key, set);
      return 1;
    },
    zrange: async (key) => [...of(key).keys()],
    zrem: async (key, member) => (of(key).delete(member) ? 1 : 0),
    zremrangebyscore: async (key, min, max) => {
      let removed = 0;
      for (const [member, score] of of(key)) if (score <= Number(max) && of(key).delete(member)) removed++;
      return removed;
    },
  };
};

module.exports = { RemoteStore, sortedSets };
