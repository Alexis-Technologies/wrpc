'use strict';

// The per-call gate over a store behind a network: what a revocation, a
// slow read, a lost write and an outage do to a live connection.

const timers = require('node:timers/promises');
const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { defineRouter, procedure, MemorySessionStore } = require('../../index.js');
const { bearerTransport } = require('../../src/auth/index.js');
const { bootServer, connectClient } = require('../helpers/server.js');
const { RemoteStore } = require('../helpers/store.js');

const router = () =>
  defineRouter({
    profile: {
      open: procedure({ access: 'public', handler: async () => 'open' }),
      whoami: procedure({ handler: async (context) => context.principal.id }),
      add: procedure({ handler: async (context) => void (context.session.state.cart = 'x') }),
      cart: procedure({ handler: async (context) => context.session.state.cart ?? null }),
      touch: procedure({ handler: async (context) => void (context.session.state.seen = 1) }),
      logout: procedure({ handler: async (context) => context.client.finalizeSession() }),
    },
  });

const boot = async (t, { auth = {}, store = new RemoteStore(), rows = { t: { id: 'u1' } } } = {}) => {
  if (store.rows) for (const token of Object.keys(rows)) store.rows.set(token, rows[token]);
  const options = auth === null ? {} : { auth };
  const booted = await bootServer(t, {
    router: router(),
    sessions: { store, transport: bearerTransport() },
    ...options,
  });
  return { ...booted, store };
};

const bearer = (token) => ({ headers: { authorization: `Bearer ${token}` } });

const refusal = async (promise) => {
  try {
    await promise;
  } catch (error) {
    return [error.code, error.details?.reason];
  }
  return assert.fail('the call was not refused');
};

describe('per-call auth: a revocation races the store', () => {
  for (const spec of [{ subject: 'u1' }, { token: 't' }]) {
    it(`should hold a revoke(${JSON.stringify(spec)}) that lands while the row is being read again`, async (t) => {
      const { server, url, store } = await boot(t, { auth: { revalidate: 'call' } });
      const client = await connectClient(t, url, bearer('t'));
      assert.equal(await client.call('profile/whoami'), 'u1');
      store.getDelay = 60;
      const asked = refusal(client.call('profile/whoami'));
      await timers.setTimeout(20);
      await server.rpc.revoke(spec);
      assert.deepEqual(await asked, [401, 'revoked']);
      assert.deepEqual(await refusal(client.call('profile/whoami')), [401, 'revoked']);
    });
  }

  it('should let nobody restore the session between the first word and the delete', async (t) => {
    const { server, url, store } = await boot(t);
    store.deleteDelay = 80;
    const revoked = server.rpc.revoke({ token: 't' });
    const client = await connectClient(t, url, bearer('t'));
    assert.deepEqual(await refusal(client.call('profile/whoami')), [401, 'invalid']);
    assert.deepEqual(await revoked, { rows: 1 });
    assert.deepEqual(await refusal(client.call('profile/whoami')), [401, 'invalid']);
  });

  it('should delete the rows of a subject where the store can, so nothing lets them in again', async (t) => {
    const { server, url, origin } = await boot(t, { store: new MemorySessionStore() });
    server.rpc.sessions.create('x', { id: 'u1' });
    server.rpc.sessions.create('y', { id: 'u1' });
    await timers.setImmediate();
    const overHttp = await connectClient(t, `${origin}${server.rpc.basePath}`, bearer('x'));
    assert.equal(await overHttp.call('profile/whoami'), 'u1');
    assert.deepEqual(await server.rpc.revoke({ subject: 'u1', except: 'y' }), { rows: 1 });
    assert.deepEqual(await refusal(overHttp.call('profile/whoami')), [401, 'invalid']);
    assert.equal(await (await connectClient(t, url, bearer('y'))).call('profile/whoami'), 'u1');
  });

  it('should say that the rows of a subject stayed where the store cannot', async (t) => {
    const { server } = await boot(t);
    assert.deepEqual(await server.rpc.revoke({ subject: 'u1' }), { rows: null });
  });

  it("should end a packet credential of the token a logout ends, under revocation: 'local' too", async (t) => {
    const { url } = await boot(t, { auth: { revocation: 'local', revalidate: 0 } });
    const own = await connectClient(t, url, bearer('t'));
    const viaPacket = await connectClient(t, url, { credential: () => 't' });
    assert.equal(await viaPacket.call('profile/whoami'), 'u1');
    await own.call('profile/logout');
    assert.deepEqual(await refusal(viaPacket.call('profile/whoami')), [401, 'revoked']);
  });
});

describe('per-call auth: how fresh a session is', () => {
  it('should count revalidate from the store read, not from the first gated call', async (t) => {
    const { url, store } = await boot(t, { auth: { revalidate: 50 } });
    const client = await connectClient(t, url, bearer('t'));
    assert.equal(await client.call('profile/open'), 'open');
    store.rows.delete('t');
    await timers.setTimeout(80);
    assert.deepEqual(await refusal(client.call('profile/whoami')), [401, 'expired']);
  });

  it("should read the row once for an HTTP request under revalidate: 'call'", async (t) => {
    const { server, origin, store } = await boot(t, { auth: { revalidate: 'call' } });
    const client = await connectClient(t, `${origin}${server.rpc.basePath}`, bearer('t'));
    store.reads.length = 0;
    assert.equal(await client.call('profile/whoami'), 'u1');
    assert.equal(store.reads.length, 1);
  });

  it('should not lose a state write to the revalidation beside it', async (t) => {
    const { url, store } = await boot(t, { auth: { revalidate: 'call' } });
    const client = await connectClient(t, url, bearer('t'));
    await client.call('profile/whoami');
    store.setDelay = 30;
    await client.call('profile/add');
    assert.equal(await client.call('profile/cart'), 'x');
    await client.call('profile/touch');
    await timers.setTimeout(80);
    assert.deepEqual(store.rows.get('t'), { id: 'u1', cart: 'x', seen: 1 });
  });
});

describe('a store that was down when the connection came', () => {
  for (const auth of [{}, null]) {
    it(`should restore the session once the store is back, ${auth ? 'with' : 'without'} auth`, async (t) => {
      const { url, store } = await boot(t, { auth });
      store.fail = true;
      const client = await connectClient(t, url, bearer('t'));
      assert.deepEqual(await refusal(client.call('profile/cart')), [503, undefined]);
      store.fail = false;
      // Not asked again at once: the first wait is a second.
      assert.deepEqual(await refusal(client.call('profile/cart')), [503, undefined]);
      assert.equal(store.reads.length, 1);
      await timers.setTimeout(1_050);
      assert.equal(await client.call('profile/cart'), null);
      assert.equal(store.reads.length, 2);
    });
  }
});
