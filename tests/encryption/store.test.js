'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const { setImmediate: settle } = require('node:timers/promises');

const { sealedStore, generateKey } = require('../../src/encryption/index.js');
const { createRedisSessionStore } = require('../../src/scaling/index.js');
const { MemorySessionStore } = require('../../index.js');
const { SessionManager } = require('../../src/rpc/sessions.js');
const { normalizeEnvelopeEncryption, createEnvelopeSealer } = require('../../src/encryption/envelope.js');

// ioredis-shaped, for the commands the Redis session store uses.
class FakeRedis {
  constructor() {
    this.entries = new Map();
    this.commands = [];
  }

  async get(key) {
    this.commands.push(['get', key]);
    return this.entries.get(key) ?? null;
  }

  async set(key, value, ...args) {
    this.commands.push(['set', key]);
    if (args.includes('XX') && !this.entries.has(key)) return null;
    if (args.includes('NX') && this.entries.has(key)) return null;
    this.entries.set(key, value);
    return 'OK';
  }

  async del(key) {
    this.commands.push(['del', key]);
    return this.entries.delete(key) ? 1 : 0;
  }

  async pexpire(key) {
    this.commands.push(['pexpire', key]);
    return this.entries.has(key) ? 1 : 0;
  }

  dump() {
    return JSON.stringify([...this.entries]);
  }
}

// A store we can look into: rows as the objects they are.
const mapStore = () => {
  const rows = new Map();
  return {
    rows,
    get: async (key) => rows.get(key) ?? null,
    set: async (key, data) => void rows.set(key, data),
    delete: async (key) => void rows.delete(key),
  };
};

const logs = () => {
  const warnings = [];
  const logger = {
    log() {},
    info() {},
    debug() {},
    error() {},
    warn: (entry) => warnings.push(entry),
    child: () => logger,
  };
  return { logger, warnings };
};

const TOKEN = '0f1e2d3c-4b5a-4978-8695-a4b3c2d1e0f9';
const STATE = { userId: 42, email: 'ada@example.com', roles: ['admin'] };

const redisStore = (redis) => createRedisSessionStore({ client: redis, logger: false });

describe('sealedStore', () => {
  it('should rest neither the token nor the state in the store', async () => {
    const redis = new FakeRedis();
    const store = sealedStore(redisStore(redis), { keys: generateKey(), logger: false });
    await store.set(TOKEN, STATE);
    assert.deepStrictEqual(await store.get(TOKEN), STATE);
    const dump = redis.dump();
    for (const needle of [TOKEN, TOKEN.slice(0, 8), 'ada@example.com', 'userId', 'admin']) {
      assert.ok(!dump.includes(needle), needle);
    }
    const [[key, value]] = [...redis.entries];
    assert.match(key, /^wrpc:session:[A-Za-z0-9_-]{43}$/);
    assert.deepStrictEqual(Object.keys(JSON.parse(value)), ['v', 'kid', 's']);
    assert.strictEqual(store.name, 'sealed(redis)');
    // Another token, another row; an unknown one, nothing
    assert.strictEqual(await store.get('another-token'), null);
    await store.delete(TOKEN);
    assert.strictEqual(redis.entries.size, 0);
    assert.strictEqual(await store.get(TOKEN), null);
  });

  it('should let a process read back what it wrote, and what another process wrote', async () => {
    const redis = new FakeRedis();
    const keys = generateKey();
    const a = sealedStore(redisStore(redis), { keys, logger: false });
    const b = sealedStore(redisStore(redis), { keys, logger: false });
    await a.set(TOKEN, STATE);
    assert.deepStrictEqual(await a.get(TOKEN), STATE);
    assert.deepStrictEqual(await a.get(TOKEN), STATE, 'twice: a store has no replay to refuse');
    assert.deepStrictEqual(await b.get(TOKEN), STATE);
    await b.set(TOKEN, { ...STATE, roles: [] });
    assert.deepStrictEqual(await a.get(TOKEN), { ...STATE, roles: [] });
  });

  it('should keep the key an injected cipher was handed', async () => {
    // The guide's shape — the key by reference, read at seal time — under
    // which a sealer wiping the bytes after key() sealed every row with zeros.
    const handed = [];
    const xor = {
      id: 'test-xor',
      keyLength: 32,
      nonceLength: 24,
      tagLength: 4,
      key: (raw) => {
        handed.push(raw);
        const tag = () => Buffer.from(raw.subarray(0, 4));
        return {
          seal: (nonce, plaintext) =>
            Buffer.concat([Buffer.from(plaintext).map((byte) => byte ^ raw[0] ^ nonce[23]), tag()]),
          open: (nonce, sealed) => {
            const bytes = Buffer.from(sealed);
            if (!bytes.subarray(-4).equals(tag())) throw new Error('bad tag');
            return Buffer.from(bytes.subarray(0, -4).map((byte) => byte ^ raw[0] ^ nonce[23]));
          },
        };
      },
    };
    const redis = new FakeRedis();
    const keys = generateKey();
    const a = sealedStore(redisStore(redis), { keys, cipher: xor, logger: false });
    const b = sealedStore(redisStore(redis), { keys, cipher: xor, logger: false });
    await a.set(TOKEN, STATE);
    assert.deepStrictEqual(await b.get(TOKEN), STATE);
    assert.ok(handed.length >= 2);
    for (const raw of handed) {
      assert.ok(
        raw.some((byte) => byte !== 0),
        'the cipher saw the derived key, not zeros',
      );
    }
    assert.ok(!redis.dump().includes('ada@example.com'), 'and the row is not readable as it rests');
  });

  it('should not open a row moved into another session slot', async () => {
    const redis = new FakeRedis();
    const { logger, warnings } = logs();
    const store = sealedStore(redisStore(redis), { keys: generateKey(), logger });
    await store.set('victim', { userId: 1, role: 'admin' });
    await store.set('attacker', { userId: 2, role: 'guest' });
    const rows = [...redis.entries];
    // Whoever can write to the store copies the admin's row over their own
    redis.entries.set(rows[1][0], rows[0][1]);
    assert.strictEqual(await store.get('attacker'), null);
    assert.deepStrictEqual(warnings, [{ event: 'session.open', kid: '0', reason: 'open' }]);
    assert.deepStrictEqual(await store.get('victim'), { userId: 1, role: 'admin' });
  });

  it('should treat a row that is not a sealed record as a missing session and one line', async () => {
    const inner = mapStore();
    const { logger, warnings } = logs();
    const store = sealedStore(inner, { keys: generateKey(), logger });
    await store.set(TOKEN, STATE);
    const [key] = [...inner.rows.keys()];
    const original = inner.rows.get(key);
    for (const row of [{ userId: 1 }, { v: 2, kid: '0', s: 'AAAA' }, { v: 1, kid: 'other', s: 'AAAA' }, 'text']) {
      inner.rows.set(key, row);
      assert.strictEqual(await store.get(TOKEN), null);
    }
    // A record in shape, with a body too short to be a sealed frame
    inner.rows.set(key, { v: 1, kid: '0', s: 'AAAA' });
    assert.strictEqual(await store.get(TOKEN), null);
    inner.rows.set(key, original);
    assert.deepStrictEqual(await store.get(TOKEN), STATE, 'the untouched row still opens');
    assert.deepStrictEqual(
      warnings.map((w) => [w.event, w.reason]),
      [
        ['session.unsealed', undefined],
        ['session.unsealed', undefined],
        ['session.unsealed', undefined],
        ['session.unsealed', undefined],
        ['session.open', 'format'],
      ],
    );
    assert.ok(
      warnings.every((w) => !JSON.stringify(w).includes(TOKEN)),
      'the token is a credential: never logged',
    );
  });

  it('should require what opens to be the state of a session — an object', async () => {
    const { logger, warnings } = logs();
    const store = sealedStore(mapStore(), { keys: generateKey(), logger });
    // The contract says objects; a caller that breaks it cannot poison a later read
    await store.set(TOKEN, ['not', 'a', 'state']);
    assert.strictEqual(await store.get(TOKEN), null);
    await store.set(TOKEN, 'text');
    assert.strictEqual(await store.get(TOKEN), null);
    assert.deepStrictEqual(
      warnings.map((w) => [w.event, w.reason]),
      [
        ['session.open', 'format'],
        ['session.open', 'format'],
      ],
    );
  });

  it('should treat a row sealed under the right key and slot that is not JSON as only a missing session', async () => {
    const inner = mapStore();
    const { logger, warnings } = logs();
    const keys = generateKey();
    const store = sealedStore(inner, { keys, logger });
    await store.set(TOKEN, STATE);
    const [slot] = [...inner.rows.keys()];
    const encryption = normalizeEnvelopeEncryption({ keys, replayWindow: false }, 'x');
    const { kid, sealed } = createEnvelopeSealer({ encryption, layer: 'store' }).seal(Buffer.from('{not json'), slot);
    inner.rows.set(slot, { v: 1, kid, s: sealed.toString('base64') });
    assert.strictEqual(await store.get(TOKEN), null);
    assert.deepStrictEqual(warnings, [{ event: 'session.open', kid: '0', reason: 'format' }]);
  });

  it('should sign nobody out on a rotation — the row moves to the current key on its next read', async () => {
    const redis = new FakeRedis();
    const [k1, k2] = [generateKey(), generateKey()];
    const before = sealedStore(redisStore(redis), { keys: { current: 'k1', ring: { k1 } }, logger: false });
    await before.set(TOKEN, STATE);
    const [oldKey] = [...redis.entries.keys()];
    const after = sealedStore(redisStore(redis), { keys: { current: 'k2', ring: { k1, k2 } }, logger: false });
    assert.deepStrictEqual(await after.get(TOKEN), STATE);
    const [newKey] = [...redis.entries.keys()];
    assert.strictEqual(redis.entries.size, 1, 'moved, not copied');
    assert.notStrictEqual(newKey, oldKey, 'the index key rotates too');
    assert.strictEqual(JSON.parse(redis.entries.get(newKey)).kid, 'k2');
    // Once k1 is dropped the moved row still reads; one never moved would be gone
    const dropped = sealedStore(redisStore(redis), { keys: { current: 'k2', ring: { k2 } }, logger: false });
    assert.deepStrictEqual(await dropped.get(TOKEN), STATE);
    // delete reaches a row wherever it still is
    await before.set('straggler', { n: 1 });
    await after.delete('straggler');
    assert.strictEqual(redis.entries.size, 1);
  });

  it('should read once with acceptPlaintext a row the unwrapped store wrote, and seal it', async () => {
    const redis = new FakeRedis();
    const plain = redisStore(redis);
    await plain.set(TOKEN, STATE);
    const strict = sealedStore(redisStore(redis), { keys: generateKey(), logger: false });
    assert.strictEqual(await strict.get(TOKEN), null, 'off by default');
    const store = sealedStore(redisStore(redis), { keys: generateKey(), acceptPlaintext: true, logger: false });
    assert.deepStrictEqual(await store.get(TOKEN), STATE);
    assert.strictEqual(redis.entries.size, 1);
    assert.ok(!redis.dump().includes(TOKEN), 'the plaintext row is gone');
    assert.deepStrictEqual(await store.get(TOKEN), STATE);
    await plain.set('legacy', { n: 1 });
    await store.delete('legacy');
    assert.strictEqual(await plain.get('legacy'), null);
    assert.strictEqual(await store.get('nobody'), null);
  });

  it('should cost a retry, not the session, on a failed migration', async () => {
    const redis = new FakeRedis();
    const [k1, k2] = [generateKey(), generateKey()];
    await sealedStore(redisStore(redis), { keys: { current: 'k1', ring: { k1 } }, logger: false }).set(TOKEN, STATE);
    const { logger, warnings } = logs();
    const flaky = { ...redisStore(redis), set: async () => Promise.reject(new Error('READONLY')) };
    const store = sealedStore(flaky, { keys: { current: 'k2', ring: { k1, k2 } }, logger });
    assert.deepStrictEqual(await store.get(TOKEN), STATE);
    assert.strictEqual(warnings[0].event, 'session.migrate');
    assert.strictEqual(redis.entries.size, 1, 'the old row is still there');
  });

  it('should forward touch to the current slot, and only when the store has one', async () => {
    const redis = new FakeRedis();
    const store = sealedStore(redisStore(redis), { keys: generateKey(), logger: false });
    await store.set(TOKEN, STATE);
    redis.commands.length = 0;
    await store.touch(TOKEN);
    assert.deepStrictEqual(
      redis.commands.map(([command]) => command),
      ['pexpire'],
    );
    assert.ok(!redis.commands[0][1].includes(TOKEN));
    const bare = sealedStore(mapStore(), { keys: generateKey(), logger: false });
    assert.strictEqual(bare.touch, undefined);
    assert.strictEqual(bare.name, 'sealed(store)');
  });

  it('should log a provider that throws on a read as an error line under session.keys, and an adopted plaintext row as an info line', async () => {
    const { recorder } = require('../helpers/recorder.js');
    const master = generateKey();
    let down = false;
    const keys = {
      current: () => 'a',
      get: (kid) => {
        if (down) throw new Error('vault unreachable');
        return kid === 'a' ? master : null;
      },
      kids: () => ['a'],
    };
    const log = recorder();
    const store = sealedStore(mapStore(), { keys, logger: log.writer });
    await store.set(TOKEN, STATE);
    down = true;
    assert.strictEqual(await store.get(TOKEN), null);
    const line = log.find('session.keys');
    assert.deepStrictEqual([line.level, line.err.message, line.kid], ['error', 'vault unreachable', 'a']);
    assert.ok(!JSON.stringify(log.entries).includes(TOKEN), 'the token is a credential: never logged');
    down = false;
    assert.deepStrictEqual(await store.get(TOKEN), STATE);
    // Adoption under acceptPlaintext is said, once per row.
    const redis = new FakeRedis();
    await redisStore(redis).set(TOKEN, STATE);
    const adopting = recorder();
    const lenient = sealedStore(redisStore(redis), {
      keys: generateKey(),
      acceptPlaintext: true,
      logger: adopting.writer,
    });
    assert.deepStrictEqual(await lenient.get(TOKEN), STATE);
    assert.deepStrictEqual(await lenient.get(TOKEN), STATE);
    assert.deepStrictEqual(
      adopting.all('session.adopt').map((e) => e.level),
      ['info'],
    );
  });

  it('should fail the write loudly and the read quietly when a provider lost its current key', async () => {
    let current = 'a';
    const held = { a: generateKey() };
    const keys = { current: () => current, get: (kid) => held[kid] ?? null, kids: () => ['a', 'gone'] };
    const touched = [];
    const inner = { ...mapStore(), touch: async (key) => void touched.push(key) };
    const store = sealedStore(inner, { keys, logger: false });
    await store.set(TOKEN, STATE);
    current = 'gone';
    await assert.rejects(async () => store.set(TOKEN, STATE), /does not hold its current key "gone"/);
    assert.deepStrictEqual(await store.get(TOKEN), STATE, 'still found under the kid that holds it');
    await store.touch(TOKEN);
    assert.deepStrictEqual(touched, [], 'nothing to touch under a key that is not held');
    await store.delete(TOKEN);
    current = 'a';
    assert.strictEqual(await store.get(TOKEN), null);
  });

  it('should validate the injection where it is built', () => {
    const inner = new MemorySessionStore();
    assert.throws(() => sealedStore(), /store must be a session store/);
    assert.throws(() => sealedStore({ get() {}, set() {} }, { keys: generateKey() }), /store must be a session store/);
    assert.throws(() => sealedStore(inner), /sealedStore: options: encryption must be \{ keys/);
    assert.throws(() => sealedStore(inner, { keys: 'short' }), /encryption\.keys must be 32 bytes/);
    assert.throws(() => sealedStore(inner, { keys: generateKey(), acceptPlaintext: 'yes' }), /acceptPlaintext/);
    assert.throws(() => sealedStore(inner, { keys: generateKey(), cipher: 'rot13' }), /unknown cipher/);
  });

  it('should plug into SessionManager — a session survives an "instance switch", sealed at rest', async () => {
    const redis = new FakeRedis();
    const keys = generateKey();
    const manager = () => new SessionManager({ store: sealedStore(redisStore(redis), { keys, logger: false }) }, false);
    const [first, second] = [manager(), manager()];
    const session = first.create(TOKEN, { userId: 42 });
    session.state.email = 'ada@example.com';
    await settle();
    assert.ok(!redis.dump().includes('ada@example.com') && !redis.dump().includes(TOKEN));
    const restored = await second.restore(TOKEN);
    assert.deepStrictEqual({ ...restored.state }, { userId: 42, email: 'ada@example.com' });
    await settle();
    assert.ok(
      redis.commands.some(([command]) => command === 'pexpire'),
      'restoring is active use: the sliding expiry ran',
    );
    await second.destroy(TOKEN);
    assert.strictEqual(await first.restore(TOKEN), null);
    assert.strictEqual(redis.entries.size, 0);
  });

  it('should not adopt a row under the raw token that is not a session — a sealed record least of all', async () => {
    // While acceptPlaintext is on, the raw token is a name the store answers
    // to; a sealed record moved there — what someone holding one would try —
    // used to be adopted as the session's state, re-sealed and the original
    // deleted.
    const redis = new FakeRedis();
    const keys = generateKey();
    const donor = sealedStore(redisStore(redis), { keys, logger: false });
    await donor.set('victim', STATE);
    const [rowKey] = [...redis.entries.keys()];
    const record = JSON.parse(redis.entries.get(rowKey));
    await redisStore(redis).set(TOKEN, record);
    const { logger, warnings } = logs();
    const store = sealedStore(redisStore(redis), { keys, acceptPlaintext: true, logger });
    assert.strictEqual(await store.get(TOKEN), null);
    assert.strictEqual(warnings.filter((w) => w.event === 'session.unsealed').length, 1);
    assert.strictEqual(redis.entries.size, 2, 'nothing migrated, nothing deleted');
    assert.deepStrictEqual(JSON.parse(redis.entries.get(`wrpc:session:${TOKEN}`)), record, 'left as it was');
    // A scalar or an array under the token is no session either.
    const plain = mapStore();
    plain.rows.set('t1', [1, 2]);
    plain.rows.set('t2', 'yes');
    const over = sealedStore(plain, { keys, acceptPlaintext: true, logger: false });
    assert.strictEqual(await over.get('t1'), null);
    assert.strictEqual(await over.get('t2'), null);
    assert.strictEqual(plain.rows.size, 2);
  });

  it('should keep one row per token in a fleet mid-rotation and read the latest write', async () => {
    const redis = new FakeRedis();
    const [k1, k2] = [generateKey(), generateKey()];
    const a = sealedStore(redisStore(redis), { keys: { current: 'k1', ring: { k1, k2 } }, logger: false });
    const b = sealedStore(redisStore(redis), { keys: { current: 'k2', ring: { k1, k2 } }, logger: false });
    const state = (n) => ({ ...STATE, n });
    await a.set(TOKEN, state(1));
    assert.strictEqual(redis.entries.size, 1);
    assert.deepStrictEqual(await b.get(TOKEN), state(1));
    assert.strictEqual(redis.entries.size, 1, 'moved under k2');
    // a, still on k1, writes: the k2 row goes with it — two rows for one
    // token used to stay, and b then read its own kid's stale one.
    await a.set(TOKEN, state(2));
    assert.strictEqual(redis.entries.size, 1);
    assert.deepStrictEqual(await b.get(TOKEN), state(2));
    assert.strictEqual(redis.entries.size, 1);
    await b.set(TOKEN, state(3));
    assert.strictEqual(redis.entries.size, 1);
    assert.deepStrictEqual(await a.get(TOKEN), state(3));
    assert.strictEqual(redis.entries.size, 1);
  });

  it('should delete the stale row in a migration only while it is the row it read', async () => {
    const [k1, k2] = [generateKey(), generateKey()];
    const rows = mapStore();
    const old = sealedStore(rows, { keys: { current: 'k1', ring: { k1 } }, logger: false });
    await old.set(TOKEN, { ...STATE, n: 1 });
    const [staleKey] = [...rows.rows.keys()];
    // Between the read and the migration's delete, an instance still on k1
    // writes a newer state under the stale key.
    let reads = 0;
    const racing = {
      get: async (key) => {
        if (key === staleKey && ++reads === 2) await old.set(TOKEN, { ...STATE, n: 2 });
        return rows.get(key);
      },
      set: rows.set,
      delete: rows.delete,
    };
    const current = sealedStore(racing, { keys: { current: 'k2', ring: { k1, k2 } }, logger: false });
    assert.deepStrictEqual(await current.get(TOKEN), { ...STATE, n: 1 }, 'what was read');
    // The newer state was moved instead, and the stale row is gone.
    assert.strictEqual(rows.rows.size, 1);
    assert.deepStrictEqual(await current.get(TOKEN), { ...STATE, n: 2 });
    assert.ok(!rows.rows.has(staleKey));
  });

  it('should require a key provider to answer kids() — a rotation is walked through it', () => {
    const key = generateKey();
    const provider = { current: () => 'k1', get: () => Buffer.from(key, 'base64') };
    assert.throws(() => sealedStore(mapStore(), { keys: provider, logger: false }), /must implement kids\(\)/);
    const store = sealedStore(mapStore(), { keys: { ...provider, kids: () => ['k1'] }, logger: false });
    assert.strictEqual(typeof store.get, 'function');
    assert.throws(() => sealedStore(mapStore(), { keys: key, seal: 'later' }), /options\.seal must be a boolean/);
  });

  it('should treat seal: false as the first deploy — read sealed rows where they are, write plaintext, touch and delete both', async () => {
    const redis = new FakeRedis();
    const keys = generateKey();
    // A row sealed by an instance already on the last deploy.
    const sealing = sealedStore(redisStore(redis), { keys, logger: false });
    await sealing.set(TOKEN, STATE);
    const [sealedKey] = [...redis.entries.keys()];
    const first = sealedStore(redisStore(redis), { keys, seal: false, acceptPlaintext: true, logger: false });
    // Read where it is, never moved: an instance rolled back to plaintext
    // must still find it there.
    assert.deepStrictEqual(await first.get(TOKEN), STATE);
    assert.strictEqual(redis.entries.size, 1);
    assert.ok(redis.entries.has(sealedKey), 'not migrated');
    // A write is plaintext, and the sealed slot goes with it: one row.
    await first.set(TOKEN, { ...STATE, n: 2 });
    assert.strictEqual(redis.entries.size, 1);
    assert.ok(!redis.entries.has(sealedKey));
    assert.ok(redis.dump().includes(TOKEN), 'plaintext, under the token');
    assert.deepStrictEqual(await first.get(TOKEN), { ...STATE, n: 2 });
    // The sealing instance still reads it (acceptPlaintext), and migrates it.
    const later = sealedStore(redisStore(redis), { keys, acceptPlaintext: true, logger: false });
    assert.deepStrictEqual(await later.get(TOKEN), { ...STATE, n: 2 });
    assert.ok(!redis.dump().includes(TOKEN), 'sealed by the second deploy');
    // touch and delete reach the row on either side.
    const touched = redis.commands.length;
    await first.touch(TOKEN);
    assert.ok(redis.commands.slice(touched).some(([command, key]) => command === 'pexpire' && key !== undefined));
    await first.delete(TOKEN);
    assert.strictEqual(redis.entries.size, 0);
  });

  it('should not resurrect the session on a write after a logout elsewhere, and move a row under an older kid by it', async () => {
    const redis = new FakeRedis();
    const [k1, k2] = [generateKey(), generateKey()];
    const keys = { current: 'k2', ring: { k1, k2 } };
    const first = new SessionManager({ store: sealedStore(redisStore(redis), { keys, logger: false }) }, false);
    const second = new SessionManager({ store: sealedStore(redisStore(redis), { keys, logger: false }) }, false);
    first.create('tok', { userId: 7 });
    const restored = await second.restore('tok');
    await first.destroy('tok');
    restored.state.role = 'admin';
    await settle();
    assert.strictEqual(await first.restore('tok'), null, 'not resurrected');
    assert.strictEqual(restored.ended, true);
    assert.strictEqual(redis.entries.size, 0);
    // A row still under the older kid: an update finds it there and moves it.
    const older = sealedStore(redisStore(redis), { keys: { current: 'k1', ring: { k1 } }, logger: false });
    await older.set('rotating', STATE);
    const current = sealedStore(redisStore(redis), { keys, logger: false });
    assert.strictEqual(await current.set('rotating', { ...STATE, n: 2 }, { create: false }), true);
    assert.strictEqual(redis.entries.size, 1, 'one row, under the current kid');
    assert.deepStrictEqual(await current.get('rotating'), { ...STATE, n: 2 });
    assert.strictEqual(await current.set('nobody', STATE, { create: false }), false);
    assert.strictEqual(redis.entries.size, 1);
    // Adopting: a plaintext row is what an update moves, too.
    const plain = redisStore(redis);
    await plain.set('legacy', STATE);
    const adopting = sealedStore(redisStore(redis), { keys, acceptPlaintext: true, logger: false });
    assert.strictEqual(await adopting.set('legacy', { ...STATE, n: 3 }, { create: false }), true);
    assert.ok(!redis.dump().includes('legacy'), 'sealed and the plaintext gone');
    assert.deepStrictEqual(await adopting.get('legacy'), { ...STATE, n: 3 });
  });
});

describe('sealedStore: deleteBySubject', () => {
  const ring = (current, kids) => ({ current, ring: kids });

  it('should tell the store beneath an HMAC of the subject, never the subject', async () => {
    const seen = [];
    const inner = new MemorySessionStore();
    const set = inner.set.bind(inner);
    inner.set = (token, data, options) => {
      seen.push(options.subject);
      return set(token, data, options);
    };
    const store = sealedStore(inner, { keys: ring('k1', { k1: generateKey() }), logger: false });
    const sessions = new SessionManager({ store }, false);
    sessions.create('x', { id: 'user-1' });
    sessions.create('y', { id: 'user-1' });
    sessions.create('z', { id: 'user-2' });
    await settle();
    assert.strictEqual(seen[0], seen[1]);
    assert.notStrictEqual(seen[0], seen[2]);
    assert.ok(!seen.includes('user-1'));
    assert.strictEqual(await sessions.destroySubject('user-1', 'y'), 1);
    assert.strictEqual(await store.get('x'), null);
    assert.deepStrictEqual(await store.get('y'), { id: 'user-1' });
    assert.deepStrictEqual(await store.get('z'), { id: 'user-2' });
  });

  it('should find the rows an older key still holds', async () => {
    const inner = new MemorySessionStore();
    const k1 = generateKey();
    const before = sealedStore(inner, { keys: ring('k1', { k1 }), logger: false });
    await before.set('x', { id: 'u1' });
    const after = sealedStore(inner, { keys: ring('k2', { k1, k2: generateKey() }), logger: false });
    await after.set('y', { id: 'u1' });
    assert.strictEqual(await after.deleteBySubject('u1'), 2);
    assert.strictEqual(inner.size, 0);
  });

  it('should not offer it over a store that cannot', () => {
    const store = sealedStore(mapStore(), { keys: ring('k1', { k1: generateKey() }), logger: false });
    assert.strictEqual(store.deleteBySubject, undefined);
  });
});
