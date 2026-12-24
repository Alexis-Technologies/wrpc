'use strict';

// Who the per-call gate lets in beside a session (since 4.0): a connection
// token no store knows, credentials nobody owns, an application's own
// refusals — and what it says in the log.

const timers = require('node:timers/promises');
const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { defineRouter, procedure, WrpcError } = require('../../index.js');
const { bearerTransport } = require('../../src/auth/index.js');
const { createAuthGate } = require('../../src/auth/gate.js');
const { MemoryBroker, attachConsumers } = require('../../src/broker/index.js');
const { MemoryBackplane } = require('../../src/scaling/index.js');
const { bootServer, connectClient, waitFor } = require('../helpers/server.js');
const { recorder } = require('../helpers/recorder.js');
const { RemoteStore } = require('../helpers/store.js');

const definition = () => ({
  p: {
    whoami: procedure({ handler: async (context) => context.principal?.id ?? null }),
    on: { note: async () => {} },
    feed: procedure({
      handler: async function* () {
        yield 1;
        await new Promise(() => {});
      },
    }),
  },
});

const boot = async (t, { auth = {}, store = new RemoteStore(), units = definition(), ...rest } = {}) => {
  const booted = await bootServer(t, {
    router: defineRouter(units),
    sessions: { store, transport: bearerTransport() },
    auth,
    ...rest,
  });
  return { ...booted, store };
};

const bearer = (token) => ({ headers: { authorization: `Bearer ${token}` } });

const answer = async (promise) => {
  try {
    return await promise;
  } catch (error) {
    return [error.code, error.details?.reason];
  }
};

// A signed token, for a function that needs no store to read it.
const verify = (context, { credential, principal }) => {
  if (principal !== null) return principal;
  return credential?.startsWith('jwt:') ? { id: credential.slice(4) } : null;
};

describe('per-call auth: a connection token the store does not know', () => {
  it('should be handed to an authenticate function, over a socket and over HTTP', async (t) => {
    const { server, url, origin } = await boot(t, { auth: { authenticate: verify } });
    for (const at of [url, `${origin}${server.rpc.basePath}`]) {
      assert.equal(await (await connectClient(t, at, bearer('jwt:ada'))).call('p/whoami'), 'ada');
      assert.deepEqual(await answer((await connectClient(t, at, bearer('forged'))).call('p/whoami')), [401, 'invalid']);
      assert.deepEqual(await answer((await connectClient(t, at)).call('p/whoami')), [401, 'missing']);
    }
  });

  it('should be decided by the function while the store is down, and be 503 without one', async (t) => {
    const store = new RemoteStore();
    store.fail = true;
    const signed = await boot(t, { auth: { authenticate: verify }, store });
    assert.equal(await (await connectClient(t, signed.url, bearer('jwt:ada'))).call('p/whoami'), 'ada');
    const plain = await boot(t, { store });
    assert.deepEqual(await answer((await connectClient(t, plain.url, bearer('jwt:ada'))).call('p/whoami')), [
      503,
      undefined,
    ]);
  });

  it('should be refused once revoked, and not be let in by the function again', async (t) => {
    const { server, url } = await boot(t, { auth: { authenticate: verify } });
    const byToken = await connectClient(t, url, bearer('jwt:ada'));
    const bySubject = await connectClient(t, url, bearer('jwt:bob'));
    assert.equal(await bySubject.call('p/whoami'), 'bob');
    await server.rpc.revoke({ token: 'jwt:ada' });
    await server.rpc.revoke({ subject: 'bob' });
    assert.deepEqual(await answer(byToken.call('p/whoami')), [401, 'revoked']);
    assert.deepEqual(await answer(bySubject.call('p/whoami')), [401, 'revoked']);
  });
});

describe('per-call auth: credentials that are nobody’s', () => {
  const flood = async (t, count) => {
    const { url, store, ...booted } = await boot(t);
    store.rows.set('t', { id: 'u1' });
    const socket = new WebSocket(url, ['wrpc.v2']);
    t.after(() => socket.close());
    const codes = [];
    socket.onmessage = ({ data }) => {
      for (const packet of [].concat(JSON.parse(data))) codes.push(packet.error?.code ?? 200);
    };
    await new Promise((resolve) => (socket.onopen = resolve));
    const call = (id, auth) => socket.send(JSON.stringify({ type: 'call', id, method: 'p/whoami', args: {}, auth }));
    for (let i = 0; i < count; i++) call(`c${i}`, `x${i}`);
    await waitFor(() => codes.length === count);
    return { ...booted, store, codes, call };
  };

  it('should stop asking the store for a connection that keeps presenting them', async (t) => {
    const { store, codes } = await flood(t, 500);
    assert.ok(store.reads.length <= 64, `${store.reads.length} reads`);
    assert.ok(codes.filter((code) => code === 429).length > 400);
    assert.ok(!codes.includes(200));
  });

  it('should go on serving a credential it knows', async (t) => {
    const { url, store } = await boot(t);
    store.rows.set('t', { id: 'u1' });
    let credential = 't';
    const client = await connectClient(t, url, { credential: () => credential });
    assert.equal(await client.call('p/whoami'), 'u1');
    const as = async (next) => {
      credential = next;
      await client.reauthenticate();
      return answer(client.call('p/whoami'));
    };
    for (let i = 0; i < 32; i++) assert.deepEqual(await as(`x${i}`), [401, 'invalid']);
    store.rows.set('new', { id: 'u2' });
    assert.deepEqual(await as('new'), [429, undefined]);
    const asked = store.reads.length;
    assert.equal(await as('t'), 'u1');
    assert.equal(store.reads.length, asked, 'it was not pushed out by the made-up ones');
  });

  it('should admit many credentials at once when they are somebody’s', async (t) => {
    const { server, origin, store } = await boot(t);
    const calls = [];
    for (let i = 0; i < 100; i++) {
      store.rows.set(`t${i}`, { id: `u${i}` });
      calls.push({ type: 'call', id: `${i}`, method: 'p/whoami', args: {}, auth: `t${i}` });
    }
    const response = await fetch(`${origin}${server.rpc.basePath}`, { method: 'POST', body: JSON.stringify(calls) });
    const results = (await response.json()).map((packet) => packet.result);
    assert.equal(results.filter((id) => /^u\d+$/.test(id)).length, 100);
  });

  it('should find the row of a sign-in that was still being written', async (t) => {
    const { url, store } = await boot(t, { auth: { revalidate: 0 } });
    const client = await connectClient(t, url, { credential: () => 't' });
    assert.deepEqual(await answer(client.call('p/whoami')), [401, 'invalid']);
    store.rows.set('t', { id: 'u1' });
    await timers.setTimeout(1_010);
    assert.equal(await client.call('p/whoami'), 'u1');
  });
});

describe('per-call auth: what an operator reads', () => {
  it('should say a routine expiry once, not once a feed, and why', async (t) => {
    const log = recorder();
    const { url, store } = await boot(t, { logger: log.writer });
    store.rows.set('t', { id: 'u1', expiresAt: Date.now() + 250 });
    const client = await connectClient(t, url, { ...bearer('t'), logger: false });
    await client.load('p');
    let ended = 0;
    let open = 0;
    const feed = { onData: () => open++, onError: () => ended++ };
    for (let i = 0; i < 20; i++) client.api.p.feed.subscribe({}, feed);
    await waitFor(() => open === 20);
    await waitFor(() => ended === 20);
    for (let i = 0; i < 20; i++) client.api.p.feed.subscribe({}, feed);
    await waitFor(() => ended === 40);
    for (const event of ['subscribe.end', 'subscribe.refused']) {
      const lines = log.all(event).filter((line) => line.reason === 'expired');
      assert.equal(lines.length, 20, event);
      assert.equal(lines.filter((line) => line.level === 'warn').length, 1, event);
    }
  });

  it('should leave a line for a revocation, with no token in it', async (t) => {
    const log = recorder();
    const { server, url, store } = await boot(t, { logger: log.writer });
    store.rows.set('secret', { id: 'u1' });
    const client = await connectClient(t, url, { ...bearer('secret'), logger: false });
    await client.call('p/whoami');
    await server.rpc.revoke({ subject: 'u1' });
    const line = log.find('session.revoked');
    assert.deepEqual([line.level, line.by, line.subject, line.ended], ['info', 'subject', 'u1', 1]);
    assert.ok(!JSON.stringify(log.entries.map(({ err, ...rest }) => rest)).includes('secret'));
  });

  it('should name the procedures whose own policy nothing runs', async (t) => {
    const log = recorder();
    const deny = () => false;
    await boot(t, {
      logger: log.writer,
      units: {
        off: {
          auth: false,
          a: procedure({ auth: { preAuthorize: deny }, handler: async () => 1 }),
          b: procedure({ auth: { enabled: true, preAuthorize: deny }, handler: async () => 1 }),
          c: procedure({ auth: false, handler: async () => 1 }),
        },
        on: { d: procedure({ auth: { preAuthorize: deny }, handler: async () => 1 }) },
      },
    });
    const lines = log.all('auth.inactive');
    assert.equal(lines.length, 1);
    assert.deepEqual([lines[0].methods, lines[0].count], [['off/a'], 1]);
  });

  it('should name the consumers a broker binding without auth leaves unchecked', async (t) => {
    const log = recorder();
    const consume = { queue: 'work', identity: { trust: 'service' } };
    const work = procedure({ auth: { preAuthorize: () => false }, consume, handler: async () => {} });
    const { server } = await boot(t, { units: { orders: { consumes: { work } } } });
    const unchecked = await attachConsumers(server, new MemoryBroker(), {}, { logger: log.writer });
    t.after(() => unchecked.stop());
    const line = log.find('auth.inactive');
    assert.deepEqual([line.level, line.reason, line.methods], ['warn', 'binding', ['orders/work']]);
    log.entries.length = 0;
    const checked = await attachConsumers(server, new MemoryBroker(), {}, { auth: true, logger: log.writer });
    t.after(() => checked.stop());
    assert.equal(log.find('auth.inactive'), undefined);
  });
});

describe('per-call auth: a cluster ask on behalf of a caller', () => {
  const pair = async (t, auth) => {
    const backplane = new MemoryBackplane();
    t.after(() => backplane.close());
    const log = recorder();
    const options = { router: defineRouter(definition()), backplane, auth };
    const cluster = { secret: 'a-shared-secret', identity: 'principal' };
    const a = await bootServer(t, { ...options, cluster, instanceId: 'a' });
    const b = await bootServer(t, { ...options, cluster, instanceId: 'b', logger: log.writer });
    return { ask: a.server.rpc.cluster, respond: b.server.rpc.cluster, log };
  };

  it('should answer 403 for a preAuthorize that threw, and keep its message on the node', async (t) => {
    const { ask, respond, log } = await pair(t, {
      preAuthorize: () => {
        throw new Error('db password=hunter2');
      },
    });
    respond.respond('x', async () => 'ran');
    const { answers, errors } = await ask.ask('x', 1, { as: { id: 'u1' } });
    assert.deepEqual([answers, errors], [[], ['403 forbidden']]);
    assert.ok(log.find('auth.authorize.failed'));
    const line = log.find('cluster.ask.refused');
    assert.deepEqual([line.name, line.from, line.code, line.reason], ['x', 'a', 403, 'forbidden']);
  });

  it('should say nothing of an authenticate that threw but that it did', async (t) => {
    const { ask, respond } = await pair(t, {
      authenticate: () => {
        throw new Error('db password=hunter2');
      },
    });
    respond.respond('x', async () => 'ran');
    const { errors } = await ask.ask('x', 1, { as: { id: 'u1' } });
    assert.deepEqual(errors, ['500 authentication failed']);
  });

  it('should trust the asking node for a responder with auth: false', async (t) => {
    const { ask, respond } = await pair(t, {});
    respond.respond('x', async () => 'ran', { auth: false });
    respond.respond('y', async () => 'ran');
    assert.deepEqual((await ask.ask('x', 1)).answers, ['ran']);
    assert.deepEqual((await ask.ask('y', 1)).errors, ['401 missing']);
  });
});

describe('createAuthGate: a synchronous verdict', () => {
  const client = () => ({
    session: { token: 't', state: { id: 'u1' }, ended: false },
    authState: null,
    log: { warn() {}, error() {} },
  });

  const check = (options) => {
    const gate = createAuthGate(options);
    const policy = {
      identity: 'call',
      revalidate: 0,
      authenticate: [],
      asksRights: options.preAuthorize !== undefined,
      preAuthorize: options.preAuthorize ? [].concat(options.preAuthorize) : [],
    };
    return gate.check(client(), {}, policy);
  };

  it('should add no promise for functions that answer at once', () => {
    assert.equal(check({ preAuthorize: () => true }), null);
    const refused = check({ preAuthorize: () => false });
    assert.ok(refused instanceof WrpcError);
    assert.equal(refused.code, 403);
  });

  it('should deny a function that forgot to answer, and wait for one that promised', async () => {
    assert.equal(check({ preAuthorize: () => undefined }).code, 403);
    assert.equal(await check({ preAuthorize: async () => true }), null);
    assert.equal((await check({ preAuthorize: async () => 'yes' })).code, 403);
  });
});
