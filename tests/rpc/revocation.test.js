'use strict';

// Revocation across the instances of a cluster (per-call auth, since 4.0):
// two Servers on one MemoryBackplane and one session store — the way two
// processes share Redis — and a user signed in on two devices.

const timers = require('node:timers/promises');
const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { defineRouter, procedure, MemorySessionStore } = require('../../index.js');
const { MemoryBackplane } = require('../../src/scaling/index.js');
const { bearerTransport } = require('../../src/auth/index.js');
const { bootServer, connectClient, waitFor } = require('../helpers/server.js');

const router = () =>
  defineRouter({
    profile: {
      whoami: procedure({ handler: async (context) => context.principal.device }),
      logout: procedure({ handler: async (context) => context.client.finalizeSession() }),
      feed: procedure({
        handler: async function* () {
          yield 'first';
          await new Promise(() => {});
        },
      }),
    },
  });

const cluster = async (t, { auth = {}, store = new MemorySessionStore() } = {}) => {
  const backplane = new MemoryBackplane();
  t.after(() => backplane.close());
  const options = { router: router(), backplane, sessions: { store, transport: bearerTransport() }, auth };
  const a = await bootServer(t, { ...options, instanceId: 'a' });
  const b = await bootServer(t, { ...options, instanceId: 'b' });
  return { a, b, store };
};

const signIn = async (server, token, state) => {
  server.rpc.sessions.create(token, state);
  await timers.setImmediate();
  return token;
};

const bearer = (token) => ({ headers: { authorization: `Bearer ${token}` } });

const refusal = async (promise) => {
  try {
    await promise;
  } catch (error) {
    return error;
  }
  return assert.fail('the call was not refused');
};

describe('revocation across instances', () => {
  it("should end a logout's token on the other instance, and leave the user's other device alone", async (t) => {
    const { a, b } = await cluster(t);
    await signIn(a.server, 'x', { id: 'u1', device: 'x' });
    await signIn(a.server, 'y', { id: 'u1', device: 'y' });
    const xOnA = await connectClient(t, a.url, bearer('x'));
    const xOnB = await connectClient(t, b.url, bearer('x'));
    const yOnB = await connectClient(t, b.url, bearer('y'));
    assert.equal(await xOnB.call('profile/whoami'), 'x');
    await xOnA.call('profile/logout');
    const error = await refusal(xOnB.call('profile/whoami'));
    assert.deepEqual([error.code, error.details], [401, { reason: 'revoked' }]);
    assert.equal(await yOnB.call('profile/whoami'), 'y');
  });

  it('should end every session of a subject with revoke({ subject }), but the one `except` names', async (t) => {
    const { a, b } = await cluster(t);
    await signIn(a.server, 'x', { id: 'u1', device: 'x' });
    await signIn(a.server, 'y', { id: 'u1', device: 'y' });
    await signIn(a.server, 'z', { id: 'u2', device: 'z' });
    const x = await connectClient(t, b.url, bearer('x'));
    const y = await connectClient(t, a.url, bearer('y'));
    const z = await connectClient(t, b.url, bearer('z'));
    for (const client of [x, y, z]) await client.call('profile/whoami');
    await a.server.rpc.revoke({ subject: 'u1', except: 'y' });
    assert.equal((await refusal(x.call('profile/whoami'))).details.reason, 'revoked');
    assert.equal(await y.call('profile/whoami'), 'y');
    assert.equal(await z.call('profile/whoami'), 'z');
    await a.server.rpc.revoke({ subject: 'u1' });
    assert.equal((await refusal(y.call('profile/whoami'))).details.reason, 'revoked');
  });

  it('should delete the row of revoke({ token }), so a reconnect restores nothing', async (t) => {
    const { a, b, store } = await cluster(t);
    await signIn(a.server, 'x', { id: 'u1', device: 'x' });
    const x = await connectClient(t, b.url, bearer('x'));
    await x.call('profile/whoami');
    await a.server.rpc.revoke({ token: 'x' });
    assert.equal(await store.get('x'), null);
    assert.equal((await refusal(x.call('profile/whoami'))).details.reason, 'revoked');
    const again = await connectClient(t, b.url, bearer('x'));
    assert.equal((await refusal(again.call('profile/whoami'))).details.reason, 'invalid');
  });

  it('should refuse a revoked packet credential on the other instance, and end the feeds it opened', async (t) => {
    const { a, b } = await cluster(t);
    await signIn(a.server, 'x', { id: 'u1', device: 'x' });
    const owner = await connectClient(t, a.url, bearer('x'));
    const viaPacket = await connectClient(t, b.url, { credential: () => 'x' });
    await viaPacket.load('profile');
    const values = [];
    const ended = new Promise((resolve) => {
      viaPacket.api.profile.feed.subscribe({}, { onData: (value) => values.push(value), onError: resolve });
    });
    await waitFor(() => values.length === 1, 'the feed is open');
    await owner.call('profile/logout');
    const error = await ended;
    assert.deepEqual([error.code, error.details], [401, { reason: 'revoked' }]);
    assert.equal((await refusal(viaPacket.call('profile/whoami'))).details.reason, 'revoked');
  });

  it("should keep a logout on its instance under revocation: 'local'", async (t) => {
    const { a, b } = await cluster(t, { auth: { revocation: 'local', revalidate: 0 } });
    await signIn(a.server, 'x', { id: 'u1', device: 'x' });
    const xOnA = await connectClient(t, a.url, bearer('x'));
    const xOnB = await connectClient(t, b.url, bearer('x'));
    await xOnA.call('profile/logout');
    assert.equal(await xOnB.call('profile/whoami'), 'x');
  });

  it('should not carry a logout to other instances without auth, as 3.1 did not', async (t) => {
    const backplane = new MemoryBackplane();
    t.after(() => backplane.close());
    const store = new MemorySessionStore();
    const legacy = defineRouter({
      profile: {
        whoami: procedure({ handler: async (context) => context.session.state.device }),
        logout: procedure({ handler: async (context) => context.client.finalizeSession() }),
      },
    });
    const options = { router: legacy, backplane, sessions: { store, transport: bearerTransport() } };
    const a = await bootServer(t, { ...options, instanceId: 'a' });
    const b = await bootServer(t, { ...options, instanceId: 'b' });
    await signIn(a.server, 'x', { id: 'u1', device: 'x' });
    const xOnA = await connectClient(t, a.url, bearer('x'));
    const xOnB = await connectClient(t, b.url, bearer('x'));
    await xOnA.call('profile/logout');
    assert.equal(await xOnB.call('profile/whoami'), 'x');
  });

  it('should refuse a revoke that names neither a token nor a subject', async (t) => {
    const { a } = await cluster(t);
    await assert.rejects(a.server.rpc.revoke({}), /RpcServer\.revoke/);
    await assert.rejects(a.server.rpc.revoke({ token: 'x', subject: 'u1' }), /RpcServer\.revoke/);
    assert.throws(() => a.server.rpc.cluster.revoke({ except: 'h' }), /Cluster\.revoke/);
  });
});
