'use strict';

// The two rights of a call (`auth.preAuthorize`, `auth.authorize`, since
// 4.0): when they are asked, what of the payload is parsed for them, and what they are asked with
// again while what the call left behind lasts. Every carrier's half is in
// rights-contract.js; the identity in front of them in auth-admission.test.js.

const timers = require('node:timers/promises');
const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { defineRouter, procedure, Server } = require('../../index.js');
const { bearerTransport } = require('../../src/auth/index.js');
const { bootServer, connectClient, waitFor } = require('../helpers/server.js');
const { createMetrics, point } = require('../helpers/metrics.js');
const { recorder } = require('../helpers/recorder.js');
const { RemoteStore } = require('../helpers/store.js');

const bearer = { headers: { authorization: 'Bearer t' } };

const boot = async (t, units, { auth, hooks, options = {} } = {}) => {
  const store = new RemoteStore();
  store.rows.set('t', { id: 'u1', role: 'admin' });
  const booted = await bootServer(t, {
    router: defineRouter(units, { hooks }),
    sessions: { store, transport: bearerTransport() },
    auth,
    ...options,
  });
  return { ...booted, store };
};

// What is parsed while `work` runs, of the texts that hold `mark`.
const parsesOf = async (mark, work) => {
  const { parse } = JSON;
  const parsed = [];
  JSON.parse = (text, ...rest) => {
    if (`${text}`.includes(mark)) parsed.push(`${text}`);
    return parse(text, ...rest);
  };
  try {
    await work();
  } finally {
    JSON.parse = parse;
  }
  return parsed;
};

describe('auth.preAuthorize: the args it reads', () => {
  const endpoint = (options) => procedure({ http: { method: 'POST', path: '/p/:id' }, ...options });
  const post = (origin, body, path = '/api/p/7?q=1') =>
    fetch(`${origin}${path}`, {
      method: 'POST',
      headers: { ...bearer.headers, 'content-type': 'application/json' },
      body,
    });

  it('should parse a body once, and only for a function that reads it', async (t) => {
    const seen = [];
    const get = endpoint({ handler: async (_context, args) => args });
    for (const isRead of [true, false]) {
      const preAuthorize = (_context, _principal, _authz, extra) => {
        if (isRead) seen.push(extra.args, extra.args);
        return isRead;
      };
      const { origin } = await boot(t, { p: { get } }, { auth: { preAuthorize } });
      let answer = null;
      const parsed = await parsesOf('MARK', async () => (answer = await post(origin, '{"a":"MARK"}')));
      assert.equal(answer.status, isRead ? 200 : 403);
      assert.deepEqual(parsed, isRead ? ['{"a":"MARK"}'] : []);
    }
    const args = { params: { id: '7' }, query: { q: '1' }, body: { a: 'MARK' } };
    assert.deepEqual(seen, [args, args]);
  });

  it('should give a conventional call the bag of its query and its body', async (t) => {
    const seen = [];
    const preAuthorize = (_context, _principal, _authz, extra) => seen.push(extra.args) > 0;
    const { origin } = await boot(t, { p: { get: procedure({ handler: async () => 1 }) } }, { auth: { preAuthorize } });
    assert.equal((await post(origin, '{"a":1}', '/api/p/get?q=1')).status, 200);
    assert.deepEqual(seen, [{ q: '1', a: 1 }]);
  });

  it('should answer 400 for a payload only a preParsing hook can open, and leave what it opened to the call', async (t) => {
    const open = (_context, raw) => Buffer.from(`${Buffer.from(raw)}`, 'base64').toString();
    const units = { p: { get: endpoint({ preParsing: open, handler: async (_context, { body }) => body }) } };
    const sealed = Buffer.from('{"a":1}').toString('base64');
    const reads = await boot(t, units, { auth: { preAuthorize: (_c, _p, _a, extra) => extra.args !== null } });
    assert.equal((await post(reads.origin, sealed)).status, 400);
    const blind = await boot(t, units, { auth: { preAuthorize: () => true } });
    const answer = await post(blind.origin, sealed);
    assert.deepEqual([answer.status, await answer.json()], [200, { a: 1 }]);
  });

  it('should ask an inbound event and a feed the same way', async (t) => {
    const seen = [];
    const preAuthorize = (context, _principal, _authz, extra) => {
      seen.push([context.method, extra.args]);
      return extra.args.ok;
    };
    const heard = [];
    const feed = async function* (_context, args) {
      yield args;
    };
    const units = {
      p: {
        feed: procedure({ handler: feed }),
        on: { said: procedure({ handler: async (_context, data) => void heard.push(data) }) },
      },
    };
    const { url } = await boot(t, units, { auth: { preAuthorize } });
    const client = await connectClient(t, url, bearer);
    client.sendEvent('p/said', { ok: false });
    client.sendEvent('p/said', { ok: true });
    await waitFor(() => heard.length === 1);
    assert.deepEqual(heard, [{ ok: true }]);
    await client.load('p');
    const ends = [];
    for (const ok of [false, true]) {
      client.api.p.feed.subscribe({ ok }, { onError: ({ code }) => ends.push(code), onEnd: () => ends.push('end') });
      await waitFor(() => ends.length === (ok ? 2 : 1));
    }
    assert.deepEqual(ends, [403, 'end']);
    assert.deepEqual(
      seen.filter(([method]) => method.startsWith('p/')).map(([method, { ok }]) => [method, ok]),
      [
        ['p/said', false],
        ['p/said', true],
        ['p/feed', false],
        ['p/feed', true],
      ],
    );
  });

  it('should read the args again at every look, and hold on to nothing else of a call that is over', async (t) => {
    const looks = [];
    const preAuthorize = (context, _principal, _authz, extra) => {
      if (context.method === 'p/watch') looks.push(extra);
      return true;
    };
    const handler = async (context) => {
      context.watch();
      return { big: 'x'.repeat(100) };
    };
    const units = { p: { watch: procedure({ handler }) } };
    // With a hook that reads the result, the call's own `extra` has it.
    const results = [];
    const hooks = { onResponse: (_context, _head, extra) => void results.push(extra.result) };
    const { server, url } = await boot(t, units, { auth: { preAuthorize, revalidate: 0 }, hooks });
    const client = await connectClient(t, url, bearer);
    await client.call('p/watch', { org: 'o1' });
    await server.rpc.recheck({ subject: 'u1' });
    await waitFor(() => looks.length === 2);
    const [, look] = looks;
    assert.deepEqual([look.args, look.transport, look.via], [{ org: 'o1' }, 'ws', 'packet']);
    assert.deepEqual([look.source, look.result], [undefined, undefined]);
    assert.equal(results[0].big.length, 100);
  });
});

const outcomeOf = (promise) =>
  promise.then(
    (value) => value,
    ({ code, details }) => [code, details?.reason],
  );

describe('auth.authorize: a refusal, and what comes while it is asked', () => {
  // `authorize` waits for `gate`, and says so by `asked`.
  const held = async (t, extra = {}) => {
    const asked = Promise.withResolvers();
    const gate = Promise.withResolvers();
    const ran = [];
    const authorize = async () => {
      asked.resolve();
      return gate.promise;
    };
    const feed = async function* () {
      ran.push('feed');
      yield 1;
    };
    const units = {
      p: {
        get: procedure({ preHandler: async () => ran.push('preHandler'), handler: async () => ran.push('get') }),
        feed: procedure({ handler: feed }),
      },
    };
    const booted = await boot(t, units, { auth: { authorize, ...extra } });
    const client = await connectClient(t, booted.url, bearer);
    return { ...booted, client, asked: asked.promise, answer: gate.resolve, ran };
  };

  it('should refuse as the gate does: 403 forbidden, no refresh, one warning and no stack for each', async (t) => {
    const log = recorder();
    let refreshes = 0;
    const get = procedure({ handler: async () => 1 });
    const auth = { authorize: () => false };
    const { url } = await boot(t, { p: { get } }, { auth, options: { logger: log.writer } });
    const refresh = { on: [401, 403], handler: async () => void refreshes++ };
    const client = await connectClient(t, url, { ...bearer, refresh });
    for (let i = 0; i < 3; i++) assert.deepEqual(await outcomeOf(client.call('p/get')), [403, 'forbidden']);
    assert.equal(refreshes, 0);
    const levels = log.entries.filter(({ code }) => code === 403).map(({ level }) => level);
    assert.deepEqual(levels, ['warn', 'debug', 'debug']);
  });

  it('should say which right could not decide, and refuse', async (t) => {
    const log = recorder();
    const get = procedure({ handler: async () => 1 });
    const auth = { authorize: async (_context, _principal, _authz, args) => args.missing.id };
    const { url } = await boot(t, { p: { get } }, { auth, options: { logger: log.writer } });
    const client = await connectClient(t, url, bearer);
    assert.deepEqual(await outcomeOf(client.call('p/get', {})), [503, 'undecided']);
    const line = log.find('auth.authorize.failed');
    assert.deepEqual([line.stage, line.method, line.err.name], ['authorize', 'p/get', 'TypeError']);
  });

  it('should tell the caller nothing of what threw, and say it once in a while: an outage is every call', async (t) => {
    const log = recorder();
    const metrics = createMetrics();
    const feed = async function* () {
      yield 1;
    };
    const units = { p: { get: procedure({ handler: async () => 1 }), feed: procedure({ handler: feed }) } };
    const auth = {
      authorize: async () => {
        throw new Error('connect ECONNREFUSED 10.1.2.3:27017');
      },
    };
    const { url } = await boot(t, units, {
      auth,
      options: { logger: log.writer, telemetry: { meter: metrics.meter } },
    });
    const client = await connectClient(t, url, bearer);
    await client.load('p');
    const errors = [];
    for (let i = 0; i < 20; i++) errors.push(await client.call('p/get', {}).catch((error) => error));
    for (let i = 0; i < 20; i++) {
      errors.push(
        await new Promise((resolve) => void client.api.p.feed.subscribe({}, { onData() {}, onError: resolve })),
      );
    }
    assert.equal(errors.length, 40);
    for (const { code, message, details } of errors) {
      assert.deepEqual([code, message, details], [503, 'Authorization unavailable', { reason: 'undecided' }]);
    }
    const loud = log.loud();
    // One of the right itself, one of the calls it refused, one of the feeds.
    assert.ok(loud.length <= 3, `${loud.length} lines above debug`);
    assert.equal(loud.filter(({ event }) => event === 'auth.authorize.failed').length, 1);
    const isOurs = (attributes) => attributes['wrpc.auth.stage'] === 'authorize';
    assert.equal(point(await metrics.collect(), 'wrpc.server.auth.undecided', isOurs)?.value, 40);
  });

  it('should be asked again by a client that retries: 503 is what retry goes by', async (t) => {
    let asked = 0;
    const auth = {
      authorize: async () => {
        if (++asked < 3) throw new Error('a database that restarts');
        return true;
      },
    };
    const { url } = await boot(t, { p: { get: procedure({ handler: async () => 'ran' }) } }, { auth });
    const client = await connectClient(t, url, { ...bearer, retry: { attempts: 5, minDelay: 1, maxDelay: 5 } });
    assert.equal(await client.call('p/get', {}), 'ran');
    assert.equal(asked, 3);
  });

  it('should let nothing run for a session that was revoked while the right was asked about', async (t) => {
    const { server, client, asked, answer, ran } = await held(t);
    const settled = outcomeOf(client.call('p/get'));
    await asked;
    await server.rpc.revoke({ token: 't' });
    answer(true);
    assert.deepEqual(await settled, [401, 'revoked']);
    assert.deepEqual(ran, []);
  });

  it('should start no hook and no handler for a call that was cancelled meanwhile', async (t) => {
    const { server, client, asked, answer, ran } = await held(t);
    const controller = new AbortController();
    const settled = outcomeOf(client.call('p/get', {}, { signal: controller.signal }));
    await asked;
    controller.abort();
    assert.deepEqual(await settled, [499, undefined]);
    const [connection] = server.rpc.clients;
    await waitFor(() => connection.calls.size === 0);
    answer(true);
    await timers.setTimeout(20);
    assert.deepEqual(ran, []);
  });

  it('should ask no right of a session that was revoked between the two', async (t) => {
    const waiting = Promise.withResolvers();
    const go = Promise.withResolvers();
    const ran = [];
    const preValidation = async () => {
      waiting.resolve();
      await go.promise;
    };
    const get = procedure({ preValidation, handler: async () => ran.push('handler') });
    // Answers at once: nothing is awaited that would look at the session.
    const auth = { authorize: () => ran.push('authorize') > 0 };
    const { server, url } = await boot(t, { p: { get } }, { auth });
    const client = await connectClient(t, url, bearer);
    const settled = outcomeOf(client.call('p/get'));
    await waiting.promise;
    await server.rpc.revoke({ token: 't' });
    go.resolve();
    assert.deepEqual(await settled, [401, 'revoked']);
    assert.deepEqual(ran, []);
  });

  it('should ask who the caller is again, where a recheck came between the two rights', async (t) => {
    const roles = [];
    const waiting = Promise.withResolvers();
    const go = Promise.withResolvers();
    const auth = {
      preAuthorize: (_context, { role }) => roles.push(`pre ${role}`) > 0,
      authorize: (_context, { role }) => roles.push(role) > 0 && role === 'admin',
    };
    const preValidation = async () => {
      waiting.resolve();
      await go.promise;
    };
    const get = procedure({ preValidation, handler: async () => 1 });
    const { server, store, url } = await boot(t, { p: { get } }, { auth });
    const client = await connectClient(t, url, bearer);
    const settled = outcomeOf(client.call('p/get'));
    await waiting.promise;
    store.rows.set('t', { id: 'u1', role: 'guest' });
    await server.rpc.recheck({ subject: 'u1' });
    go.resolve();
    assert.deepEqual(await settled, [403, 'forbidden']);
    assert.deepEqual(roles, ['pre admin', 'pre guest', 'guest']);
  });

  it('should end a feed with its refusal, and start no generator', async (t) => {
    const { client, asked, answer, ran } = await held(t);
    await client.load('p');
    let ended = null;
    client.api.p.feed.subscribe({}, { onError: ({ code, details }) => (ended = [code, details?.reason]) });
    await asked;
    answer(false);
    await waitFor(() => ended !== null);
    assert.deepEqual(ended, [403, 'forbidden']);
    assert.deepEqual(ran, []);
  });

  it('should leave what it loaded on context.state for the handler', async (t) => {
    const auth = {
      authorize: async (context, principal, authz, { id }) => {
        context.state.record = { id, owner: principal.id };
        return true;
      },
    };
    const get = procedure({ handler: async (context) => context.state.record });
    const { url } = await boot(t, { p: { get } }, { auth });
    const client = await connectClient(t, url, bearer);
    assert.deepEqual(await client.call('p/get', { id: 'r1' }), { id: 'r1', owner: 'u1' });
  });
});

describe('auth.authorize: the queue', () => {
  // One slot, taken by a first call until `free`; the second waits for it.
  const queued = async (t, { before, auth = {}, own }) => {
    const order = [];
    const free = Promise.withResolvers();
    const say = (name) => (_context, args) => void order.push(`${name}${args.n}`);
    const get = procedure({
      queue: { concurrency: 1, size: 8, timeout: 5000, ...(before === undefined ? {} : { before }) },
      auth: own,
      input: (args) => {
        order.push(`validate${args.n}`);
        return args;
      },
      preValidation: say('preValidation'),
      preHandler: say('preHandler'),
      handler: async (_context, { n }) => {
        order.push(`handler${n}`);
        if (n === 1) await free.promise;
        return n;
      },
    });
    const policy = {
      revalidate: 0,
      authorize: (_context, { role }, _authz, { n }) => order.push(`authorize${n}`) > 0 && role === 'admin',
      ...auth,
    };
    const booted = await boot(t, { p: { get } }, { auth: policy });
    const client = await connectClient(t, booted.url, bearer);
    const first = outcomeOf(client.call('p/get', { n: 1 }));
    await waitFor(() => order.includes('handler1'));
    order.length = 0;
    const second = outcomeOf(client.call('p/get', { n: 2 }));
    await timers.setTimeout(20);
    const waited = order.splice(0);
    const finish = async () => {
      free.resolve();
      return [await first, await second, order];
    };
    return { ...booted, client, waited, finish };
  };

  const PHASES = ['preValidation2', 'validate2', 'authorize2', 'preHandler2', 'handler2'];
  const places = { preValidation: 0, authorize: 2, preHandler: 3, handler: 4 };
  for (const [before, at] of Object.entries(places)) {
    it(`should stand before ${before} where queue.before says so`, async (t) => {
      const { waited, finish } = await queued(t, { before });
      assert.deepEqual(waited, PHASES.slice(0, at));
      assert.deepEqual(await finish(), [1, 2, PHASES.slice(at)]);
    });
  }

  it('should stand behind authorize by default, and refuse a place that is none', async (t) => {
    const { waited } = await queued(t, {});
    assert.deepEqual(waited, PHASES.slice(0, 3));
    const queue = { concurrency: 1, before: 'access' };
    const message = /queue\.before must be one of 'preValidation', 'authorize', 'preHandler', 'handler'/;
    assert.throws(() => procedure({ queue, handler: async () => 1 }), message);
  });

  // What came while the second call waited, and what it comes to under each
  // `afterQueue`: the handler's answer, or a refusal.
  const revoked = ({ server }) => server.rpc.revoke({ token: 't' });
  const demoted = async ({ server, store }) => {
    store.rows.set('t', { id: 'u1', role: 'guest' });
    await server.rpc.recheck({ subject: 'u1' });
  };
  const nothing = async () => {};
  const cases = [
    ['by default', undefined, revoked, [401, 'revoked'], []],
    ['by default', undefined, demoted, [403, 'forbidden'], ['authorize2']],
    ['by default', undefined, nothing, 2, ['preHandler2', 'handler2']],
    ['with a maxAge', { maxAge: 10 }, nothing, 2, ['authorize2', 'preHandler2', 'handler2']],
    ['with a maxAge', { maxAge: 10 }, revoked, [401, 'revoked'], []],
    ['with a maxAge that has not passed', { maxAge: 60_000 }, nothing, 2, ['preHandler2', 'handler2']],
    ['with a maxAge alone', { recheck: false, maxAge: 60_000 }, revoked, 2, ['preHandler2', 'handler2']],
    ['with a maxAge alone', { recheck: false, maxAge: 10 }, demoted, [403, 'forbidden'], ['authorize2']],
    ['under false', false, revoked, 2, ['preHandler2', 'handler2']],
    ['under false', false, demoted, 2, ['preHandler2', 'handler2']],
  ];
  for (const before of ['preHandler', 'handler']) {
    for (const [title, afterQueue, happen, expected, order] of cases) {
      const name = `${title}, ${happen.name}, before ${before}`;
      it(`should answer ${JSON.stringify(expected)} to a call that waited ${name}`, async (t) => {
        const world = await queued(t, { before, auth: afterQueue === undefined ? {} : { afterQueue } });
        await happen(world);
        const [, second, ran] = await world.finish();
        assert.deepEqual(second, expected);
        // The hook in front of the queue has run already.
        assert.deepEqual(ran, before === 'handler' ? order.filter((phase) => phase !== 'preHandler2') : order);
      });
    }
  }
  it('should give the slot of a refused call to the next one', async (t) => {
    const world = await queued(t, {});
    const third = outcomeOf(world.client.call('p/get', { n: 3 }));
    await demoted(world);
    world.store.rows.set('t', { id: 'u1', role: 'admin' });
    const [, second] = await world.finish();
    assert.deepEqual(
      [second, await third],
      [
        [403, 'forbidden'],
        [403, 'forbidden'],
      ],
    );
    await world.server.rpc.recheck({ subject: 'u1' });
    assert.equal(await world.client.call('p/get', { n: 4 }), 4, 'both gave their slots back');
  });

  it('should ask again only what was asked in front of the queue', async (t) => {
    const asked = [];
    const auth = {
      preAuthorize: () => asked.push('preAuthorize') > 0,
      authorize: () => asked.push('authorize') > 0,
      afterQueue: { maxAge: 10 },
    };
    const world = await queued(t, { before: 'authorize', auth });
    asked.length = 0;
    await world.finish();
    assert.deepEqual(asked, ['preAuthorize', 'authorize']);
  });

  it('should hold a call of a policy that asks no right to its session as well', async (t) => {
    const world = await queued(t, { auth: { authorize: false } });
    await revoked(world);
    assert.deepEqual((await world.finish())[1], [401, 'revoked']);
  });

  it('should take each field of afterQueue from the lowest level that says it', async (t) => {
    const world = await queued(t, { auth: { afterQueue: false }, own: { afterQueue: { maxAge: 10 } } });
    await revoked(world);
    // By age the right is asked again, and the session is over.
    assert.deepEqual((await world.finish())[1], [401, 'revoked']);
  });
});

describe('auth: the options of the two rights', () => {
  const refused = (auth, message) =>
    assert.rejects(async () => {
      const router = defineRouter({ p: { get: procedure({ auth, handler: async () => 1 }) } });
      await new Server({ router, protocol: 'http', logger: false }).close();
    }, message);

  it('should refuse by name what is no function, no age and no key', async () => {
    await refused({ authorize: true }, /auth\.authorize must be a function or false/);
    await refused({ preAuthorize: 'x' }, /auth\.preAuthorize must be a function or false/);
    await refused({ afterQueue: true }, /auth\.afterQueue must be false or \{ recheck\?, maxAge\? \}/);
    await refused({ afterQueue: { recheck: 1 } }, /auth\.afterQueue\.recheck must be a boolean/);
    await refused({ afterQueue: { maxAge: -1 } }, /auth\.afterQueue\.maxAge must be 'revalidate' or milliseconds/);
    await refused({ afterQueue: { age: 1 } }, /unknown key auth\.afterQueue\.age/);
  });

  it('should take one right back and leave the other, and chain each by itself under compose', async (t) => {
    const asked = [];
    const say =
      (name, word = true) =>
      () =>
        asked.push(name) > 0 && word;
    const server = { preAuthorize: say('server pre'), authorize: say('server'), merge: 'compose' };
    const units = {
      p: {
        both: procedure({ auth: { authorize: say('own') }, handler: async () => 1 }),
        blind: procedure({ auth: { preAuthorize: false }, handler: async () => 1 }),
        coarse: procedure({ auth: { authorize: false }, handler: async () => 1 }),
        denied: procedure({ auth: { preAuthorize: say('own pre', false) }, handler: async () => 1 }),
      },
    };
    const { url } = await boot(t, units, { auth: server });
    const client = await connectClient(t, url, bearer);
    const askedBy = async (method) => {
      asked.length = 0;
      await outcomeOf(client.call(method));
      return asked.slice();
    };
    assert.deepEqual(await askedBy('p/both'), ['server pre', 'server', 'own']);
    assert.deepEqual(await askedBy('p/blind'), ['server']);
    assert.deepEqual(await askedBy('p/coarse'), ['server pre']);
    assert.deepEqual(await askedBy('p/denied'), ['server pre', 'own pre']);
  });
});
