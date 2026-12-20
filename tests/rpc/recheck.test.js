'use strict';

// `RpcServer#recheck({ subject })` (since 4.0): a subject's identities asked
// about now — on every instance — rather than at their next `revalidate`.

const timers = require('node:timers/promises');
const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { defineRouter, procedure } = require('../../index.js');
const { MemoryBackplane } = require('../../src/scaling/index.js');
const { bearerTransport } = require('../../src/auth/index.js');
const { bootServer, connectClient, waitFor } = require('../helpers/server.js');
const { RemoteStore } = require('../helpers/store.js');

const ticking = async function* () {
  for (let i = 0; ; i++) {
    yield i;
    await timers.setTimeout(10);
  }
};

const router = (seen) =>
  defineRouter({
    p: {
      feed: procedure({ handler: ticking }),
      role: procedure({ handler: async (context) => context.principal.role }),
      watch: procedure({
        handler: async (context) => {
          const { signal } = context.watch((principal) => seen.admitted.push(principal.role));
          signal.addEventListener('abort', () => seen.ended.push([signal.reason.code, signal.reason.details?.reason]));
        },
      }),
    },
  });

// Guests may do nothing.
const authorize = (context, principal) => principal.role !== 'guest';

const boot = async (t, { auth = {}, store = new RemoteStore(), options = {} } = {}) => {
  if (!store.rows.has('t')) store.rows.set('t', { id: 'u1', role: 'admin' });
  const seen = { admitted: [], ended: [] };
  const booted = await bootServer(t, {
    router: router(seen),
    sessions: { store, transport: bearerTransport() },
    auth: { authorize, ...auth },
    ...options,
  });
  return { ...booted, store, seen };
};

const bearer = { headers: { authorization: 'Bearer t' } };

// A feed and a watch of the connection, both running.
const running = async (t, url) => {
  const client = await connectClient(t, url, bearer);
  await client.load('p');
  const feed = { values: 0, error: null };
  client.api.p.feed.subscribe(
    {},
    { onData: () => feed.values++, onError: (error) => (feed.error = [error.code, error.details?.reason]) },
  );
  await waitFor(() => feed.values > 0, 'the feed is open');
  await client.call('p/watch');
  return { client, feed };
};

describe('RpcServer#recheck', () => {
  for (const revalidate of [60_000, 0]) {
    it(`should end at once what a right taken away no longer admits, under revalidate: ${revalidate}`, async (t) => {
      const booted = await boot(t, { auth: { revalidate } });
      const { client, feed } = await running(t, booted.url);
      booted.store.rows.set('t', { id: 'u1', role: 'guest' });
      assert.deepEqual(await booted.server.rpc.recheck({ subject: 'u1' }), { checked: 1 });
      await waitFor(() => feed.error !== null && booted.seen.ended.length === 1, 'both ended', { timeout: 500 });
      assert.deepEqual(feed.error, [403, 'forbidden']);
      assert.deepEqual(booted.seen.ended, [[403, 'forbidden']]);
      await assert.rejects(client.call('p/role'), { code: 403 });
    });
  }

  it('should make a changed role the principal from here on, and tell onAdmitted', async (t) => {
    const booted = await boot(t);
    const { client, feed } = await running(t, booted.url);
    assert.equal(await client.call('p/role'), 'admin');
    booted.store.rows.set('t', { id: 'u1', role: 'editor' });
    await booted.server.rpc.recheck({ subject: 'u1' });
    assert.equal(await client.call('p/role'), 'editor');
    assert.ok(booted.seen.admitted.includes('editor'));
    assert.equal(feed.error, null);
  });

  it('should not take a read that was on its way for the fresh one, nor let a call that waited for it', async (t) => {
    const booted = await boot(t, { auth: { revalidate: 'call' } });
    const client = await connectClient(t, booted.url, bearer);
    booted.store.getDelay = 150;
    const reads = booted.store.reads.length;
    const waiting = client.call('p/role');
    await waitFor(() => booted.store.reads.length > reads, 'a read of the old row is on its way');
    booted.store.rows.set('t', { id: 'u1', role: 'editor' });
    const rechecked = booted.server.rpc.recheck({ subject: 'u1' });
    const after = client.call('p/role');
    await rechecked;
    assert.equal(await waiting, 'editor', 'the call that waited for the old read takes the fresh one');
    assert.equal(await after, 'editor');
    assert.equal(booted.store.reads.length, reads + 2, 'the old read, and one after the recheck');
  });

  it('should end nothing when the store cannot be asked', async (t) => {
    const booted = await boot(t);
    const { client, feed } = await running(t, booted.url);
    booted.store.fail = true;
    await booted.server.rpc.recheck({ subject: 'u1' });
    const { values } = feed;
    await waitFor(() => feed.values > values + 2, 'the feed goes on');
    assert.equal(feed.error, null);
    assert.deepEqual(booted.seen.ended, []);
    assert.equal(await client.call('p/role'), 'admin');
  });

  it("should leave another subject's identities alone", async (t) => {
    const booted = await boot(t);
    const { feed } = await running(t, booted.url);
    const reads = booted.store.reads.length;
    assert.deepEqual(await booted.server.rpc.recheck({ subject: 'u2' }), { checked: 0 });
    assert.equal(booted.store.reads.length, reads);
    assert.equal(feed.error, null);
  });

  it('should refuse a recheck that names no subject', async (t) => {
    const booted = await boot(t);
    await assert.rejects(booted.server.rpc.recheck({}), { name: 'ArgumentError' });
    await assert.rejects(booted.server.rpc.recheck({ subject: '' }), { name: 'ArgumentError' });
  });
});

describe('RpcServer#recheck across instances', () => {
  const cluster = async (t, auth = {}) => {
    const backplane = new MemoryBackplane();
    t.after(() => backplane.close());
    const store = new RemoteStore();
    const a = await boot(t, { auth, store, options: { backplane, instanceId: 'a' } });
    const b = await boot(t, { auth, store, options: { backplane, instanceId: 'b' } });
    return { a, b, store };
  };

  it('should reach the identities another instance holds', async (t) => {
    const { a, b, store } = await cluster(t);
    const { feed } = await running(t, a.url);
    store.rows.set('t', { id: 'u1', role: 'guest' });
    assert.deepEqual(await b.server.rpc.recheck({ subject: 'u1' }), { checked: 0 });
    await waitFor(() => feed.error !== null, 'the feed on the other instance ended');
    assert.deepEqual(feed.error, [403, 'forbidden']);
  });

  it("should stay on its instance under revocation: 'local'", async (t) => {
    const { a, b, store } = await cluster(t, { revocation: 'local' });
    const { feed } = await running(t, a.url);
    store.rows.set('t', { id: 'u1', role: 'guest' });
    await b.server.rpc.recheck({ subject: 'u1' });
    await timers.setTimeout(60);
    assert.equal(feed.error, null);
  });
});
