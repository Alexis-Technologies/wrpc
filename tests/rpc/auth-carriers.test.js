'use strict';

// The per-call auth gate behind the other ways a packet reaches the core
// (since 4.0): an SSE channel, a WebTransport session, a broker's RPC
// binding, and a page behind a worker. (The hosts are in
// tests/adapters/auth.test.js.)

const timers = require('node:timers/promises');
const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { defineRouter, procedure, RpcServer, WrpcClient } = require('../../index.js');
const { WrpcClientProxy, ClientEventTransport } = require('../../src/worker/index.js');
const { bearerTransport } = require('../../src/auth/index.js');
const { MemoryBroker, attachBrokerRpc, attachConsumers, ClientBrokerTransport } = require('../../src/broker/index.js');
const { acceptSessions, ClientWtTransport } = require('../../src/webtransport/index.js');
// Registers the client transport.
const { ClientSseTransport } = require('../../src/sse/index.js');
const { createFakeWt } = require('../wt/fake-web-transport.js');
const { bootServer, connectClient, waitFor } = require('../helpers/server.js');
const { keepAlive } = require('../helpers/wait.js');
const { RemoteStore } = require('../helpers/store.js');

// The broker's close and idle timers are unref'd, over a fake: see keepAlive.
keepAlive();

const router = () =>
  defineRouter({
    p: {
      whoami: procedure({ handler: async (context) => context.principal.id }),
      feed: procedure({
        handler: async function* () {
          yield 1;
          await new Promise(() => {});
        },
      }),
    },
  });

const options = () => ({ router: router(), sessions: { transport: bearerTransport() }, auth: {} });
const bearer = (token) => ({ headers: { authorization: `Bearer ${token}` } });

const signIn = async (rpc) => {
  rpc.sessions.create('t', { id: 'u1' });
  rpc.sessions.create('t2', { id: 'u2' });
  await timers.setImmediate();
};

// What holds on every carrier: no token, the connection's, a packet's, and
// a feed that ends with its session.
const holds = async (rpc, connect) => {
  await assert.rejects((await connect({})).call('p/whoami'), { code: 401, details: { reason: 'missing' } });
  const client = await connect(bearer('t'));
  assert.equal(await client.call('p/whoami'), 'u1');
  const viaPacket = await connect({ ...bearer('t'), credential: () => 't2' });
  assert.equal(await viaPacket.call('p/whoami'), 'u2');
  await client.load('p');
  let open = false;
  let ended = null;
  client.api.p.feed.subscribe({}, { onData: () => (open = true), onError: (error) => (ended = error) });
  await waitFor(() => open);
  await rpc.revoke({ token: 't' });
  await waitFor(() => ended !== null, 'the feed ended');
  assert.deepEqual([ended.code, ended.details], [401, { reason: 'revoked' }]);
  assert.equal(await viaPacket.call('p/whoami'), 'u2', 'another credential is another session');
};

describe('per-call auth over the other carriers', () => {
  it('should hold on an SSE channel', async (t) => {
    const { server, origin } = await bootServer(t, options());
    await signIn(server.rpc);
    const url = `${origin}${server.rpc.basePath}`;
    await holds(server.rpc, (extra) =>
      connectClient(t, url, { transport: ClientSseTransport, logger: false, ...extra }),
    );
  });

  it('should hold on a WebTransport session', async (t) => {
    const { server, url } = await bootServer(t, options());
    await signIn(server.rpc);
    const world = createFakeWt();
    const acceptor = acceptSessions(server, world.sessions);
    t.after(() => acceptor.stop());
    const wt = { WebTransport: world.WebTransport };
    await holds(server.rpc, (extra) => connectClient(t, url, { transport: ClientWtTransport, wt, ...extra }));
  });

  it("should hold on a broker's RPC binding, which the server's auth reaches", async (t) => {
    const broker = new MemoryBroker({ logger: false });
    const rpc = new RpcServer({ ...options(), logger: false, sse: false });
    const handle = await attachBrokerRpc(rpc, broker, { service: 'p', logger: false });
    t.after(async () => {
      await handle.stop();
      await rpc.close();
    });
    await signIn(rpc);
    await holds(rpc, (extra) =>
      connectClient(t, 'broker://p', { transport: ClientBrokerTransport, broker, mode: 'session', ...extra }),
    );
  });

  it('should check a page behind a worker by the credential in its own packets', async (t) => {
    const { server, url } = await bootServer(t, options());
    await signIn(server.rpc);
    const listeners = [];
    const own = Object.getOwnPropertyDescriptor(globalThis, 'self');
    globalThis.self = {
      addEventListener: (type, listener) => void (type === 'message' && listeners.push(listener)),
      location: { protocol: 'http:', host: '127.0.0.1' },
    };
    const proxy = new WrpcClientProxy({ url, logger: false });
    t.after(() => {
      proxy.close();
      if (own) Object.defineProperty(globalThis, 'self', own);
      else delete globalThis.self;
    });
    const worker = {
      postMessage: (data, ports = []) => {
        for (const listener of listeners) listener({ data, ports });
      },
    };
    const page = async (token) => {
      const client = await WrpcClient.connect('ws://page.test', {
        transport: ClientEventTransport,
        worker,
        heartbeat: false,
        reconnect: false,
        credential: () => token,
      });
      t.after(() => void client.close());
      return client;
    };
    const pages = [await page('t'), await page('t2'), await page('nobody')];
    assert.equal(await pages[0].call('p/whoami'), 'u1');
    assert.equal(await pages[1].call('p/whoami'), 'u2');
    await assert.rejects(pages[2].call('p/whoami'), { code: 401, details: { reason: 'invalid' } });
    await server.rpc.revoke({ token: 't' });
    await assert.rejects(pages[0].call('p/whoami'), { code: 401, details: { reason: 'revoked' } });
    assert.deepEqual([pages[0].signedOut, pages[1].signedOut], [true, false]);
    assert.equal(await pages[1].call('p/whoami'), 'u2');
  });
});

describe('per-call auth: the policy a watch is looked at under', () => {
  it('should be the one its call was admitted under, on a socket and on a broker binding', async (t) => {
    // What every preAuthorize was asked with: the call's admission first, then the watch's looks.
    const asked = new Map();
    const preAuthorize = (context, principal, authz) => {
      const list = asked.get(context.method) ?? [];
      list.push(authz);
      asked.set(context.method, list);
      return true;
    };
    const watch = async (context) => void context.watch();
    const units = defineRouter({
      acct: {
        auth: { authz: { resource: 'acct' } },
        watch: procedure({ auth: { authz: { action: 'watch' } }, handler: watch }),
        consumes: {
          work: procedure({
            auth: { authz: { action: 'work' } },
            consume: { identity: { trust: 'token' }, retry: false },
            handler: watch,
          }),
        },
      },
    });
    const store = new RemoteStore();
    store.rows.set('t', { id: 'u1' });
    const { server, url } = await bootServer(t, {
      router: units,
      sessions: { store, transport: bearerTransport() },
      auth: { preAuthorize, revalidate: 30 },
    });
    const broker = new MemoryBroker({ logger: false });
    t.after(() => broker.close());
    await attachConsumers(server.rpc, broker, {}, { auth: true, logger: false });
    const client = await connectClient(t, url, { headers: { authorization: 'Bearer t' } });
    await client.call('acct/watch');
    await broker.queue.produce('work', '{}', { headers: { authorization: 'Bearer t' } });
    await waitFor(() => asked.size === 2 && [...asked.values()].every((list) => list.length >= 3), 'looks were taken');
    for (const [method, list] of asked) {
      for (const authz of list) assert.deepEqual(authz, list[0], `${method}: a look under another policy`);
    }
    assert.deepEqual([...asked.values()].map((list) => list[0].action).sort(), ['watch', 'work']);
  });
});
