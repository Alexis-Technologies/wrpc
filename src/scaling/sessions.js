'use strict';

// A Redis session store, modelled on the ioredis API — `get(key)`,
// `set(key, value, 'PX', ttl)`, `del(key)` and `pexpire(key, ttl)` — for
// the `sessions: { store }` injection. The backplane carries room events
// between instances, not sessions: without a shared store a client that
// reconnects to another instance arrives anonymous, and the load balancer
// has to pin it (docs/guide/scaling.md). With this one, no instance owns a
// session and nothing needs pinning.
//
// Per the zero-dependency rule nothing is required here: the caller injects
// its own client and it is validated structurally, so anything with that
// shape plugs in.
//
//   const { createRedisSessionStore } = require('@alexify/wrpc/scaling');
//   const Redis = require('ioredis');
//   new Server({ router, sessions: { store: createRedisSessionStore({ client: new Redis(url) }) } });
//
// node-redis v4 spells the expiring set differently — `set(key, value,
// { PX: ttl, XX: true })` — so it needs a small wrapper that carries the
// conditions this store passes (PX, and XX for an update):
//   const client = { get: (k) => redis.get(k), del: (k) => redis.del(k),
//     set: (k, v, ...args) => redis.set(k, v, {
//       ...(args[0] === 'PX' ? { PX: args[1] } : {}), ...(args.includes('XX') ? { XX: true } : {}) }),
//     pexpire: (k, ttl) => redis.pExpire(k, ttl) };
//
// State is stored as JSON: a session's state is the plain data the
// application assigns, which is JSON by construction (it crosses the
// Session proxy as own enumerable properties).

const { createLoggerWriter } = require('../logging.js');
const { ConfigError } = require('../errors.js');

const DEFAULT_PREFIX = 'wrpc:session:';
const DEFAULT_TTL = 24 * 60 * 60 * 1000; // 24h, like MemorySessionStore

// What `subjects: true` adds to the client: the commands of a sorted set.
const SUBJECT_COMMANDS = ['zadd', 'zrange', 'zrem', 'zremrangebyscore'];
// How many rows of one subject are deleted at a time.
const DELETE_BATCH = 64;

const isFunction = (value) => typeof value === 'function';

const checkClient = (client) => {
  if (!client || !isFunction(client.get) || !isFunction(client.set) || !isFunction(client.del)) {
    throw new ConfigError(
      'createRedisSessionStore: options.client must be a Redis client with get(key), set(key, value, ...), del(key)',
    );
  }
  return client;
};

const checkSubjects = (client, subjects, ttl) => {
  if (typeof subjects !== 'boolean') {
    throw new ConfigError('createRedisSessionStore: options.subjects must be a boolean');
  }
  if (!subjects) return;
  for (let i = 0; i < SUBJECT_COMMANDS.length; i++) {
    if (isFunction(client[SUBJECT_COMMANDS[i]])) continue;
    throw new ConfigError(`createRedisSessionStore: options.subjects needs a client with ${SUBJECT_COMMANDS[i]}()`);
  }
  if (ttl > 0 && !isFunction(client.pexpire)) {
    throw new ConfigError('createRedisSessionStore: options.subjects needs a client with pexpire()');
  }
};

// Which tokens a subject holds — `subjects: true`, what `deleteBySubject`
// reads: a sorted set per subject, each token scored by when its row
// expires, so the rows that went on their own leave it on the next sign-in.
const createSubjectIndex = (client, prefix, ttl) => {
  const key = (subject) => `${prefix}subject:${subject}`;
  const expiry = () => (ttl > 0 ? Date.now() + ttl : '+inf');
  return {
    async add(subject, token, create) {
      const name = key(subject);
      await client.zadd(name, expiry(), token);
      if (ttl === 0) return;
      await client.pexpire(name, ttl);
      if (create) await client.zremrangebyscore(name, '-inf', Date.now());
    },
    remove: (subject, token) => client.zrem(key(subject), token),
    list: (subject) => client.zrange(key(subject), 0, -1),
  };
};

const createRedisSessionStore = (options = {}) => {
  const { client, prefix = DEFAULT_PREFIX, ttl = DEFAULT_TTL, logger = globalThis.console } = options;
  const { subjects = false } = options;
  // This store sits BELOW SessionManager, which never sees a row it
  // rejected, so a corrupt entry would otherwise be invisible from above.
  const log = createLoggerWriter(logger).child({ component: 'sessions', store: 'redis' });
  checkClient(client);
  if (typeof prefix !== 'string') throw new ConfigError('createRedisSessionStore: options.prefix must be a string');
  if (!(Number.isFinite(ttl) && ttl >= 0)) {
    throw new ConfigError('createRedisSessionStore: options.ttl must be >= 0 ms');
  }
  checkSubjects(client, subjects, ttl);
  const index = subjects ? createSubjectIndex(client, prefix, ttl) : null;
  const key = (token) => prefix + token;
  // Sliding expiry needs PEXPIRE; a client without it keeps absolute TTLs,
  // which SessionManager treats as a valid policy (no touch()).
  const sliding = ttl > 0 && isFunction(client.pexpire);

  const store = {
    name: 'redis',
    async get(token) {
      const raw = await client.get(key(token));
      if (raw === null || raw === undefined) return null;
      try {
        const data = JSON.parse(raw);
        if (typeof data === 'object' && data !== null && !Array.isArray(data)) return data;
        log.warn({ event: 'session.corrupt', reason: 'not an object' });
        return null;
      } catch (error) {
        // A corrupt entry is a missing session, not a thrown request — but
        // "missing" here means a signed-in user is silently signed out, and
        // that is worth one line. The token is NOT logged: it is the
        // credential, and a log pipeline is not where credentials go.
        log.warn({ err: error, event: 'session.corrupt' });
        return null;
      }
    },
    // `create: false` (every write after the first) is SET … XX: a row that
    // is gone — a logout on another instance — is not brought back, and
    // Redis's null answer becomes the false the session manager reads.
    async set(token, data, { create = true, subject } = {}) {
      const value = JSON.stringify(data);
      const args = [];
      if (ttl > 0) args.push('PX', ttl);
      if (!create) args.push('XX');
      const result = await client.set(key(token), value, ...args);
      const written = create || (result !== null && result !== undefined);
      if (written && index !== null && subject !== undefined) await index.add(subject, token, create);
      return written;
    },
    async delete(token, { subject } = {}) {
      await client.del(key(token));
      if (index !== null && subject !== undefined) await index.remove(subject, token);
    },
  };
  if (sliding) {
    store.touch = async (token, { subject } = {}) => {
      await client.pexpire(key(token), ttl);
      if (index !== null && subject !== undefined) await index.add(subject, token, false);
    };
  }
  if (index !== null) {
    // Row by row, a batch at a time: a token signed in meanwhile stays in
    // the index, where deleting the set whole would lose sight of it.
    store.deleteBySubject = async (subject, exceptToken) => {
      const tokens = await index.list(subject);
      const drop = async (token) => {
        const deleted = await client.del(key(token));
        await index.remove(subject, token);
        return Number(deleted) > 0 ? 1 : 0;
      };
      let rows = 0;
      for (let at = 0; at < tokens.length; at += DELETE_BATCH) {
        const pending = [];
        for (let i = at; i < tokens.length && i < at + DELETE_BATCH; i++) {
          if (tokens[i] !== exceptToken) pending.push(drop(tokens[i]));
        }
        const counts = await Promise.all(pending);
        for (let i = 0; i < counts.length; i++) rows += counts[i];
      }
      return rows;
    };
  }
  return store;
};

module.exports = { DEFAULT_SESSION_PREFIX: DEFAULT_PREFIX, createRedisSessionStore };
