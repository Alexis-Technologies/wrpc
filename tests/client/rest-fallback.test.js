'use strict';

// A client whose connection fell back to plain requests: the methods it
// learnt over its socket go to their endpoints, with its credential.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { WrpcClient, defineRouter, procedure, ClientHttpTransport, ClientWsTransport } = require('../../index.js');
const { bearerAuth, bearerTransport } = require('../../src/auth/index.js');
const { bootServer, connectClient, waitFor } = require('../helpers/server.js');
const { defineHooks } = require('../../src/client/hooks.js');

const PUBLIC = Object.freeze({ access: 'public' });
const FAST = Object.freeze({ minDelay: 1, maxDelay: 2, retries: 1, stableAfter: 10 });

// What the endpoints saw of each request, and the client over a server
// whose RPC a test switches off.
const boot = async (t, { units = {}, client = {}, server = {} } = {}) => {
  let isOn = true;
  const router = defineRouter({
    items: {
      get: procedure({
        ...PUBLIC,
        http: { method: 'GET', path: '/items/:id' },
        handler: async (context, { params, query }) => ({
          id: params.id,
          query: { ...query },
          over: context.client.transportKind,
        }),
      }),
      list: procedure({ ...PUBLIC, handler: async () => ['over packets'] }),
    },
    ...units,
  });
  const booted = await bootServer(t, { router, acceptRpc: () => isOn, ...server });
  const options = {
    reconnect: FAST,
    heartbeat: false,
    transport: [ClientWsTransport, ClientHttpTransport],
    logger: false,
    ...client,
  };
  const connected = await connectClient(t, booted.url, options);
  const fall = async () => {
    isOn = false;
    const fell = new Promise((resolve) => connected.on('transport-fallback', resolve));
    await connected.call('items/list').catch(() => {});
    await fell;
    await waitFor(() => connected.active);
  };
  return { ...booted, client: connected, fall, on: () => void (isOn = true) };
};

describe('a client that fell back to plain requests', () => {
  it('should send a method it learnt over its socket to its endpoint, the args as they were', async (t) => {
    const { client, fall } = await boot(t);
    await client.load('items');
    const { get } = client.api.items;
    const args = { params: { id: 7 }, query: { tag: ['a', 'b'], page: 2, none: undefined } };
    assert.equal((await get(args)).over, 'ws');
    const failed = [];
    client.on('restore-failed', ({ error }) => void failed.push(error.code));
    const back = new Promise((resolve) => client.on('reconnect', resolve));
    await fall();
    // The server refuses the introspection too: what is known stays known,
    // and the client does not go round in reconnects.
    assert.deepEqual((await back).units, ['items']);
    assert.deepEqual(failed, [503]);
    assert.equal(client.active, true);
    // The very function it held before.
    assert.deepEqual(await get(args), { id: '7', query: { tag: ['a', 'b'], page: '2' }, over: 'http' });
    await assert.rejects(client.api.items.list(), { code: 503, message: 'RPC is switched off' });
  });

  it('should do so for the units of a static introspection', async (t) => {
    const { client, fall } = await boot(t);
    client.use({ items: { get: { http: { method: 'GET', path: '/items/:id' } } } });
    assert.equal((await client.api.items.get({ params: { id: 1 } })).over, 'ws');
    await fall();
    assert.equal((await client.api.items.get({ params: { id: 1 } })).over, 'http');
  });

  it('should carry its credential as a Bearer token, and refresh one that ran out', async (t) => {
    const seen = [];
    const tokens = { live: 'one' };
    const auth = {
      authenticate: async (context, { credential }) => {
        const { authorization = null } = context.client.meta.headers;
        seen.push([context.client.transportKind, credential, authorization]);
        return credential === tokens.live ? { id: 'ada' } : null;
      },
    };
    const units = {
      me: {
        who: procedure({ http: { method: 'GET', path: '/me' }, handler: async (context) => context.principal.id }),
      },
    };
    let held = 'one';
    const client = {
      credential: () => held,
      refresh: async () => void (held = tokens.live),
    };
    const world = await boot(t, { units, client, server: { auth } });
    await world.client.load('me');
    assert.equal(await world.client.api.me.who(), 'ada');
    await world.fall();
    seen.length = 0;
    assert.equal(await world.client.api.me.who(), 'ada');
    assert.deepEqual(seen, [['http', 'one', 'Bearer one']]);
    tokens.live = 'two';
    seen.length = 0;
    assert.equal(await world.client.api.me.who(), 'ada');
    assert.deepEqual(
      seen.map(([, , authorization]) => authorization),
      ['Bearer one', 'Bearer two'],
    );
  });

  it('should leave an authorization the application declared alone', async (t) => {
    const seen = [];
    const fetched = async (url, init) => {
      seen.push(init.headers.Authorization ?? null, init.headers.authorization ?? null);
      return globalThis.fetch(url, init);
    };
    const { origin } = await bootServer(t, {
      router: defineRouter({
        items: { get: procedure({ ...PUBLIC, http: { method: 'GET', path: '/items' }, handler: async () => 1 }) },
      }),
    });
    const options = { fetch: fetched, credential: () => 'mine', headers: { authorization: 'Basic abc' } };
    const client = await connectClient(t, `${origin}/api`, options);
    client.use({ items: { get: { http: { method: 'GET', path: '/items' } } } });
    assert.equal(await client.api.items.get(), 1);
    assert.deepEqual(seen, [null, 'Basic abc']);
  });
});

describe('the deadline of a call to an endpoint', () => {
  const open = async (t, options = {}) => {
    const state = { aborted: 0 };
    const router = defineRouter({
      items: {
        hang: procedure({
          ...PUBLIC,
          http: { method: 'GET', path: '/hang' },
          handler: ({ signal }) =>
            new Promise((resolve) => {
              signal.addEventListener('abort', () => {
                state.aborted++;
                resolve();
              });
            }),
        }),
        get: procedure({ ...PUBLIC, http: { method: 'GET', path: '/items' }, handler: async () => 'done' }),
      },
    });
    const { origin } = await bootServer(t, { router });
    const client = await connectClient(t, `${origin}/api`, { logger: false, ...options });
    client.use({
      items: { hang: { http: { method: 'GET', path: '/hang' } }, get: { http: { method: 'GET', path: '/items' } } },
    });
    return { state, items: client.api.items };
  };

  it("should be callTimeout, or the call's own, as a packet's is — and end the request", async (t) => {
    const { state, items } = await open(t, { callTimeout: 40 });
    await assert.rejects(items.hang(), { code: 408, message: 'Request timeout' });
    await waitFor(() => state.aborted === 1, 'the server was never told');
    const patient = await open(t);
    await assert.rejects(patient.items.hang({}, { timeout: 40 }), { code: 408 });
    assert.equal(await patient.items.get({}, { timeout: 1000 }), 'done');
    // Said where the call is made, as for a packet.
    assert.throws(() => patient.items.get({}, { timeout: '1s' }), { code: 'ALX_ERR_CONFIG' });
    const controller = new AbortController();
    const cancelled = assert.rejects(patient.items.hang({}, { signal: controller.signal }), { code: 499 });
    setTimeout(() => controller.abort(), 20);
    await cancelled;
  });

  it('should pass onTimeout, the hooks included in the time', async (t) => {
    const phases = [];
    const hooks = {};
    for (const phase of ['onRequest', 'preHandler', 'onTimeout', 'onError', 'onResponse', 'onRequestAbort']) {
      hooks[phase] = async () => void phases.push(phase);
    }
    const { items } = await open(t, { callTimeout: 40, hooks: defineHooks(hooks) });
    await assert.rejects(items.hang(), { code: 408 });
    assert.deepEqual(phases, ['onRequest', 'preHandler', 'onTimeout', 'onError', 'onResponse']);
    phases.length = 0;
    hooks.onRequest = () => new Promise((resolve) => setTimeout(resolve, 80));
    const slow = await open(t, { callTimeout: 40, hooks: defineHooks(hooks) });
    await assert.rejects(slow.items.get(), { code: 408 });
    await new Promise((resolve) => setTimeout(resolve, 60));
    assert.deepEqual(phases, ['onTimeout', 'onError', 'onResponse'], 'nothing goes on behind the hook');
  });
});

describe('the token of plain requests', () => {
  // `t1` is what the store of the client holds; the server knows `live`.
  const world = async (t) => {
    const state = { live: 't1', refreshed: 0, row: { id: 'ada' } };
    const store = {
      get: async (token) => (token === state.live ? { ...state.row } : null),
      set: async () => {},
      delete: async () => {},
    };
    const router = defineRouter({
      me: {
        who: procedure({ http: { method: 'GET', path: '/me' }, handler: async (context) => context.session.state.id }),
        same: procedure({ handler: async (context) => context.session.state.id }),
      },
    });
    const sessions = { transport: bearerTransport(), store };
    const { origin } = await bootServer(t, { router, sessions, auth: true });
    const connected = async (tokens, perCall) => {
      const refresh = async () => {
        state.refreshed++;
        return { access: state.live, refresh: 'r' };
      };
      const signIn = async () => ({ access: state.live, refresh: 'r' });
      const options = { logger: false, ...bearerAuth({ store: tokens, perCall, refresh, signIn }) };
      const client = await connectClient(t, `${origin}/api`, options);
      return client.use({ me: { who: { http: { method: 'GET', path: '/me' } }, same: {} } });
    };
    return { state, connected };
  };

  for (const perCall of [false, true]) {
    it(`should be the renewed one from the request after its refresh on (perCall: ${perCall})`, async (t) => {
      const { state, connected } = await world(t);
      const client = await connected(new Map([['tokens', { access: 't1', refresh: 'r' }]]), perCall);
      assert.equal(await client.api.me.who(), 'ada');
      state.live = 't2';
      assert.equal(await client.api.me.who(), 'ada');
      assert.equal(await client.api.me.same(), 'ada');
      assert.equal(await client.api.me.who(), 'ada');
      assert.equal(state.refreshed, 1);
    });

    it(`should be the one a sign-in got, from the first request on (perCall: ${perCall})`, async (t) => {
      const { state, connected } = await world(t);
      const client = await connected(new Map(), perCall);
      assert.equal(await client.api.me.who(), 'ada');
      assert.equal(state.refreshed, 0);
    });
  }
});

describe('an endpoint that answers in a format of its own', () => {
  it('should give an error the status as its code, and keep the name the application wrote there', async (t) => {
    const answers = [
      [409, { statusCode: 409, code: 'ITEM_LOCKED', error: 'Conflict', message: 'Locked' }],
      [401, { code: 'NO_TOKEN', message: 'Who?', details: { realm: 'x' } }],
      [418, { code: 402, message: 'As it says' }],
      [500, { message: 'No code' }],
    ];
    const fetched = async () => {
      const [status, body] = answers.shift();
      return new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json' } });
    };
    const client = await WrpcClient.connect('http://127.0.0.1:1/api', { fetch: fetched });
    t.after(() => void client.close());
    client.use({ items: { get: { http: { method: 'GET', path: '/items' } } } });
    const refused = async () => {
      const error = await client.api.items.get().catch((thrown) => thrown);
      return [error.code, error.message, error.details];
    };
    assert.deepEqual(await refused(), [409, 'Locked', { code: 'ITEM_LOCKED' }]);
    assert.deepEqual(await refused(), [401, 'Who?', { realm: 'x' }]);
    assert.deepEqual(await refused(), [402, 'As it says', undefined]);
    assert.deepEqual(await refused(), [500, 'No code', undefined]);
  });
});
