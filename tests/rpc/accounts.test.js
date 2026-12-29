'use strict';

// One connection per account (docs/guide/accounts.md): two accounts of one
// browser, each behind a worker of its own, hear nothing of each other — the
// rooms of one, the end of the other.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { defineRouter, procedure, WrpcClient } = require('../../index.js');
const { WrpcClientProxy, ClientEventTransport } = require('../../src/worker/index.js');
const { bearerTransport } = require('../../src/auth/index.js');
const { bootServer, waitFor } = require('../helpers/server.js');
const { RemoteStore } = require('../helpers/store.js');

// A worker of its own, in process: the proxy listens on the `self` it was
// made under, and a page posts to it. Each keeps its own listeners; the
// `self` it reads its location from at open stays until the test ends.
const workerOf = (t, url) => {
  const listeners = [];
  const saved = globalThis.self;
  globalThis.self = {
    addEventListener: (type, listener) => listeners.push({ type, listener }),
    location: { protocol: 'http:', host: '127.0.0.1' },
  };
  const proxy = new WrpcClientProxy({ url, logger: false });
  t.after(() => {
    proxy.close();
    if (saved === undefined) delete globalThis.self;
    else globalThis.self = saved;
  });
  return {
    postMessage: (data, transfer = []) => {
      for (const { type, listener } of listeners) if (type === 'message') listener({ data, ports: transfer });
    },
  };
};

// A page of one account: its credential in every packet, as behind a worker.
const pageOf = async (t, url, token) => {
  const page = await WrpcClient.connect('ws://page.test', {
    transport: ClientEventTransport,
    worker: workerOf(t, url),
    credential: () => token,
    heartbeat: false,
    reconnect: false,
  });
  t.after(() => void page.close());
  const heard = { said: [], left: [] };
  page.on('unhandled-event', ({ name, data }) => name === 'x/said' && heard.said.push(data));
  page.on('rooms-left', (data) => heard.left.push(data));
  return { page, heard };
};

describe('accounts: one connection each', () => {
  it("should keep each account's rooms and end to its own worker", async (t) => {
    const store = new RemoteStore();
    store.rows.set('a', { id: 'uA' });
    store.rows.set('b', { id: 'uB' });
    const router = defineRouter({
      account: { enter: procedure({ handler: async (context) => context.join(`user:${context.principal.id}`) }) },
    });
    const { server, url } = await bootServer(t, {
      router,
      sessions: { store, transport: bearerTransport() },
      auth: {},
    });
    const alice = await pageOf(t, url, 'a');
    const bob = await pageOf(t, url, 'b');
    await alice.page.call('account/enter');
    await bob.page.call('account/enter');
    assert.equal(server.rpc.clients.size, 2, 'two workers, two connections');
    server.rpc.to('user:uA').emit('x/said', 'for A');
    server.rpc.to('user:uB').emit('x/said', 'for B');
    await waitFor(() => alice.heard.said.length === 1 && bob.heard.said.length === 1);
    assert.deepEqual(alice.heard.said, ['for A']);
    assert.deepEqual(bob.heard.said, ['for B']);
    await server.rpc.revoke({ token: 'a' });
    await waitFor(() => alice.heard.left.length === 1, "A's room was left");
    server.rpc.to('user:uB').emit('x/said', 'B again');
    await waitFor(() => bob.heard.said.length === 2, 'B still hears its room');
    assert.deepEqual(bob.heard.left, []);
    assert.equal(await bob.page.call('account/enter'), false, 'and is still in it');
  });
});
