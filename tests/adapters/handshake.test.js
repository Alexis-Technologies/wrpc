'use strict';

// A connection's handshake is a request of fastify's: it passes the
// application's hooks, on one address, and stays behind `context.request`
// for every call of the connection.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const http = require('node:http');
const timers = require('node:timers/promises');

const { defineRouter, procedure, WrpcClient, RpcServer } = require('../../index.js');
const { ClientSseTransport } = require('../../src/sse/index.js');
const { wrpcFastify } = require('../../src/adapters/fastify.js');
const { acceptSessions, ClientWtTransport } = require('../../src/webtransport/index.js');
const { bootServer, connectClient, waitFor } = require('../helpers/server.js');
const { recorder } = require('../helpers/recorder.js');
const { createFakeWt } = require('../wt/fake-web-transport.js');
const { browserBuild } = require('../interop/peers.js');
const { optional, requireUws } = require('./boots.js');
const { ClientEventTransport } = require('../../src/worker/index.js');

const uws = requireUws();
const fastify = optional('fastify');
const fastifyUws = optional('fastify-uws');
const fastifyWebsocket = optional('@fastify/websocket');
const noFastify = fastify ? false : 'fastify unavailable';
const noUws = fastify && fastifyUws && uws ? false : 'fastify-uws / uWebSockets.js unavailable';
const PUBLIC = Object.freeze({ access: 'public' });

const boot = async (t, options, { onUws = false, setup = null, after = null } = {}) => {
  const app = fastify({ logger: false, ...(onUws ? { serverFactory: fastifyUws.serverFactory } : {}) });
  t.after(() => app.close());
  if (setup) await setup(app);
  await app.register(wrpcFastify, { logger: false, ...options });
  if (after) await after(app);
  await app.listen({ host: '127.0.0.1', port: 0 });
  const { port } = app.server.address();
  return { app, port, origin: `http://127.0.0.1:${port}`, url: `ws://127.0.0.1:${port}/api` };
};
const connect = (t, url, options = {}, Client = WrpcClient) =>
  Client.connect(url, { heartbeat: false, reconnect: false, ...options }).then((client) => {
    t.after(() => void client.close());
    return client;
  });

// A raw upgrade: the answer of a server that does not upgrade is a response.
const upgrade = (port, path, headers = {}) =>
  new Promise((resolve, reject) => {
    const req = http.request({
      port,
      path,
      headers: {
        connection: 'Upgrade',
        upgrade: 'websocket',
        'sec-websocket-version': '13',
        'sec-websocket-key': 'dGhlIHNhbXBsZSBub25jZQ==',
        'sec-websocket-protocol': 'wrpc.v2',
        ...headers,
      },
    });
    req.on('response', (res) => {
      let body = '';
      res.on('data', (chunk) => (body += chunk));
      res.on('end', () => resolve({ status: res.statusCode, body, headers: res.headers }));
    });
    req.on('upgrade', (res, socket) => {
      socket.destroy();
      resolve({ status: 101 });
    });
    req.on('error', reject);
    req.end();
  });

// What an application has for its routes: the user of a request, by the
// token in its headers.
const TOKENS = { 'Bearer ada': 'ada', 'Bearer grace': 'grace' };
const authenticate = async (request) => {
  const user = TOKENS[request.headers.authorization];
  // As fastify's own plugins say it: the status beside a name, no number in `code`.
  if (user === undefined) throw Object.assign(new Error('who are you'), { statusCode: 401, code: 'FST_NO_TOKEN' });
  request.user = user;
};
const whoami = (seen = []) =>
  defineRouter(
    {
      me: {
        who: procedure({
          ...PUBLIC,
          http: { method: 'GET', path: '/me' },
          handler: async (context) => {
            seen.push(context.request);
            return context.request.user;
          },
        }),
      },
    },
    { hooks: { preValidation: async (context) => authenticate(context.request) } },
  );

for (const [backend, onUws, skip] of [
  ['a node server', false, noFastify],
  ['uWebSockets.js', true, noUws],
]) {
  describe(`a WebSocket handshake on fastify over ${backend}`, () => {
    const caseOptions = { skip };

    it("should pass the application's hooks, which refuse it in their own words", caseOptions, async (t) => {
      const seen = [];
      const setup = (app) => {
        app.addHook('onRequest', async (request) => void seen.push([request.url, request.wrpc?.transport ?? null]));
        app.addHook('preValidation', authenticate);
        app.setErrorHandler((error, _request, reply) => reply.code(error.statusCode).send({ oops: error.message }));
      };
      const { port, url } = await boot(t, { router: whoami() }, { onUws, setup });
      const refused = await upgrade(port, '/api?x=1');
      assert.deepEqual([refused.status, JSON.parse(refused.body)], [401, { oops: 'who are you' }]);
      const client = await connect(t, url, { headers: { authorization: 'Bearer ada' } });
      assert.equal(await client.call('me/who'), 'ada');
      assert.deepEqual(
        seen.map(([, transport]) => transport),
        ['ws', 'ws'],
      );
      assert.ok(seen[0][0].startsWith('/api'));
    });

    it('should be accepted at one address: the base path, or ws.path', caseOptions, async (t) => {
      const router = whoami();
      const plain = await boot(t, { router }, { onUws });
      assert.equal((await upgrade(plain.port, '/api')).status, 101);
      for (const path of ['/', '/api/any/thing', '/api/', '/nowhere']) {
        assert.notEqual((await upgrade(plain.port, path)).status, 101, path);
      }
      const moved = await boot(t, { router, ws: { path: '/ws' } }, { onUws });
      assert.equal((await upgrade(moved.port, '/ws')).status, 101);
      for (const path of ['/api', '/', '/ws/x']) assert.notEqual((await upgrade(moved.port, path)).status, 101, path);
      // A plain GET of it is no request the route can answer.
      const get = await fetch(`${moved.origin}/ws`);
      assert.deepEqual([get.status, get.headers.get('upgrade')], [426, 'websocket']);
    });

    it('should show a hook the token of a page, whichever carrier brought it', caseOptions, async (t) => {
      const { WrpcClient: Page } = await browserBuild();
      const setup = (app) => void app.addHook('preValidation', authenticate);
      const { url } = await boot(t, { router: whoami() }, { onUws, setup });
      const headers = { authorization: 'Bearer grace' };
      for (const options of [
        { headers },
        { headers, carrier: 'query' },
        { headers: { 'x-other': '1' }, protocols: ['wrpc.v2', 'wrpc.bearer.grace'] },
      ]) {
        const page = await connect(t, url, options, Page);
        assert.equal(await page.call('me/who'), 'grace');
      }
      await assert.rejects(connect(t, url, { headers: { authorization: 'Bearer nobody' } }, Page));
    });
  });
}

describe('context.request inside fastify', () => {
  const caseOptions = { skip: noFastify };

  it(
    'should let one function authenticate every way in, and follow a token renewed on a live socket',
    caseOptions,
    async (t) => {
      const router = whoami();
      const { app, origin, url } = await boot(t, { router });
      // The token a connection opened with runs out while it lives; the
      // client's refresh gives the calls after it another.
      let token = 'ada';
      const live = await connect(t, url, {
        credential: () => token,
        refresh: async () => void (token = 'grace'),
      });
      assert.equal(await live.call('me/who'), 'ada');
      delete TOKENS['Bearer ada'];
      try {
        assert.equal(await live.call('me/who'), 'grace', 'the token of the call, not of the handshake');
      } finally {
        TOKENS['Bearer ada'] = 'ada';
      }

      const packet = await connect(t, `${origin}/api`, { headers: { authorization: 'Bearer ada' } });
      assert.equal(await packet.call('me/who'), 'ada');
      const rest = await fetch(`${origin}/api/me`, { headers: { authorization: 'Bearer grace' } });
      assert.equal(await rest.json(), 'grace');
      assert.equal((await fetch(`${origin}/api/me`)).status, 401);
      const stream = await connect(t, `${origin}/api`, {
        transport: ClientSseTransport,
        headers: { authorization: 'Bearer ada' },
      });
      assert.equal(await stream.call('me/who'), 'ada');

      const world = createFakeWt();
      const acceptor = acceptSessions(app.wrpc, world.sessions);
      t.after(() => acceptor.stop());
      const wt = { WebTransport: world.WebTransport };
      const session = await connect(t, url, {
        transport: ClientWtTransport,
        wt,
        headers: { authorization: 'Bearer ada' },
      });
      assert.equal(await session.call('me/who'), 'ada');
    },
  );

  it(
    "should show the call's args as the parts of its request, until something is written there",
    caseOptions,
    async (t) => {
      const seen = [];
      const parts = ({ request }) => ({
        body: request.body,
        params: { ...request.params },
        query: { ...request.query },
      });
      const hooks = {
        onRequest: async (context) => void seen.push(['onRequest', parts(context).body]),
        preValidation: async (context, args) => {
          args.query = { page: 2 };
          seen.push(['preValidation', parts(context)]);
        },
        preHandler: async (context) => {
          context.request.body = 'mine';
          seen.push(['preHandler', context.request.body]);
        },
      };
      const router = defineRouter(
        {
          items: {
            save: procedure({
              ...PUBLIC,
              http: { method: 'POST', path: '/items/:id' },
              handler: async (_c, args) => args,
            }),
          },
        },
        { hooks },
      );
      const { url } = await boot(t, { router });
      const client = await connect(t, url);
      const args = { params: { id: '7' }, query: { page: 1 }, body: { n: 1 } };
      // What is written on the request is not what the handler is handed.
      assert.deepEqual(await client.call('items/save', args), { ...args, query: { page: 2 } });
      assert.deepEqual(seen, [
        ['onRequest', undefined],
        ['preValidation', { body: { n: 1 }, params: { id: '7' }, query: { page: 2 } }],
        ['preHandler', 'mine'],
      ]);
    },
  );

  it(
    "should answer a call by the status of a fastify function's error, a gate's and a feed's too",
    caseOptions,
    async (t) => {
      const refusal = Object.assign(new Error('Not yours'), { statusCode: 403, code: 'FST_NOT_YOURS' });
      const refuse = async () => {
        throw refusal;
      };
      const seen = [];
      const onError = async (_context, error) => void seen.push(error === refusal);
      const router = defineRouter({
        items: {
          hooked: procedure({
            ...PUBLIC,
            http: { method: 'GET', path: '/hooked' },
            preHandler: refuse,
            onError,
            handler: refuse,
          }),
          thrown: procedure({ ...PUBLIC, http: { method: 'GET', path: '/thrown' }, onError, handler: refuse }),
          gated: procedure({ http: { method: 'GET', path: '/gated' }, handler: async (context) => context.principal }),
          feed: procedure.subscription({
            ...PUBLIC,
            // oxlint-disable-next-line require-yield
            async *handler() {
              throw refusal;
            },
          }),
        },
      });
      const auth = {
        authenticate: async (context) => {
          await authenticate(context.request);
          return { id: context.request.user };
        },
      };
      const { origin, url } = await boot(t, { router, auth });
      const client = await connect(t, url);
      for (const name of ['hooked', 'thrown']) {
        await assert.rejects(client.call(`items/${name}`), { code: 403, message: 'Not yours' });
        assert.equal((await fetch(`${origin}/api/${name}`)).status, 403);
      }
      assert.deepEqual(seen, [true, true, true, true], "the application's own error is what onError is handed");
      await assert.rejects(client.call('items/gated'), { code: 401, details: { reason: 'missing' } });
      const unknown = await connect(t, url, { credential: () => 'nobody' });
      await assert.rejects(unknown.call('items/gated'), { code: 401, message: 'who are you' });
      assert.equal((await fetch(`${origin}/api/gated`)).status, 401);
      const known = await fetch(`${origin}/api/gated`, { headers: { authorization: 'Bearer ada' } });
      assert.deepEqual(await known.json(), { id: 'ada' });
      client.use({ items: { feed: { kind: 'subscription' } } });
      const code = await new Promise((resolve) =>
        client.api.items.feed.subscribe({}, { onError: (e) => resolve(e.code) }),
      );
      assert.equal(code, 403);
    },
  );

  it('should keep what one call writes from another, and fall back to the handshake', caseOptions, async (t) => {
    const router = defineRouter({
      me: {
        be: procedure({
          ...PUBLIC,
          handler: async (context, { name, wait }) => {
            const { request } = context;
            const before = request.user;
            if (name) request.user = name;
            await timers.setTimeout(wait ?? 0);
            return [before, request.user, request.wrpc.transport, context.request === request];
          },
        }),
      },
    });
    const setup = (app) => {
      app.decorateRequest('user', null);
      app.addHook('preValidation', async (request) => void (request.user = 'handshake'));
    };
    const { url } = await boot(t, { router }, { setup });
    const client = await connect(t, url);
    const [ada, grace] = await Promise.all([
      client.call('me/be', { name: 'ada', wait: 20 }),
      client.call('me/be', { name: 'grace', wait: 5 }),
    ]);
    assert.deepEqual(ada, ['handshake', 'ada', 'ws', true]);
    assert.deepEqual(grace, ['handshake', 'grace', 'ws', true]);
    assert.deepEqual(await client.call('me/be', {}), ['handshake', 'handshake', 'ws', true]);
  });

  it(
    "should be the request itself where it carries one call: the application's own hooks read what was put there",
    caseOptions,
    async (t) => {
      const seen = [];
      const router = defineRouter({
        items: {
          save: procedure({
            ...PUBLIC,
            http: { method: 'POST', path: '/items/:id' },
            onRequest: async (context) => void (context.request.tenant = 'acme'),
            preHandler: async (context, args) => {
              const { body, params, query } = context.request;
              seen.push([body, { ...params }, { ...query }]);
              args.body = { replaced: true };
            },
            handler: async (context) => context.request.body,
          }),
        },
      });
      const tenants = [];
      const setup = (app) => {
        app.decorateRequest('tenant', null);
        app.addHook('onResponse', async (request) => void tenants.push(request.tenant));
      };
      const { origin } = await boot(t, { router }, { setup });
      const headers = { 'content-type': 'application/json' };
      const post = async (path, body) =>
        (await fetch(origin + path, { method: 'POST', headers, body: JSON.stringify(body) })).json();
      assert.deepEqual(await post('/api/items/7?a=1', { n: 1 }), { replaced: true });
      const args = { params: { id: '8' }, query: { b: 2 }, body: { n: 2 } };
      const packet = (id) => ({ type: 'call', id, method: 'items/save', args });
      assert.deepEqual((await post('/api', packet('1'))).result, { replaced: true });
      assert.deepEqual(seen, [
        [{ n: 1 }, { id: '7' }, { a: '1' }],
        [{ n: 2 }, { id: '8' }, { b: 2 }],
      ]);
      await waitFor(() => tenants.length === 2);
      assert.deepEqual(tenants, ['acme', 'acme']);
      // Two calls of one batch are two requests to their hooks.
      await post('/api', [packet('1'), packet('2')]);
      await waitFor(() => tenants.length === 3);
      assert.equal(tenants[2], null);
    },
  );

  it(
    'should have no body before the args are parsed, all of them for a procedure that is no endpoint',
    caseOptions,
    async (t) => {
      const seen = [];
      const keep = async (context) => void seen.push(context.request.body);
      const router = defineRouter({
        u: {
          run: procedure({
            ...PUBLIC,
            onRequest: keep,
            preValidation: keep,
            handler: async (context) => context.request.body,
          }),
        },
      });
      const { url } = await boot(t, { router });
      const client = await connect(t, url);
      assert.deepEqual(await client.call('u/run', { n: 1 }), { n: 1 });
      assert.deepEqual(seen, [undefined, { n: 1 }]);
    },
  );

  it('should reach the handler of a feed and of an event', caseOptions, async (t) => {
    const seen = [];
    const router = defineRouter({
      u: {
        feed: procedure.subscription({
          ...PUBLIC,
          async *handler(context) {
            yield context.request.user;
          },
        }),
        on: { note: procedure({ ...PUBLIC, handler: async (context) => void seen.push(context.request.user) }) },
      },
    });
    const setup = (app) => void app.addHook('preValidation', authenticate);
    const { url } = await boot(t, { router }, { setup });
    const client = await connect(t, url, { headers: { authorization: 'Bearer ada' } });
    await client.load('u');
    const values = [];
    for await (const value of client.api.u.feed.iterate()) values.push(value);
    client.sendEvent('u/note', {});
    await waitFor(() => seen.length === 1);
    assert.deepEqual([values, seen], [['ada'], ['ada']]);
  });

  it('should be null where the host has no request, or what the application said of the channel', async (t) => {
    const router = defineRouter({
      u: { run: procedure({ ...PUBLIC, handler: async (context) => context.request?.user ?? null }) },
    });
    const { server, url, origin } = await bootServer(t, { router });
    const client = await connectClient(t, url);
    assert.equal(await client.call('u/run'), null);
    const res = await fetch(`${origin}/api/u/run`);
    assert.equal((await res.json()).result, null);
    const worker = {
      postMessage(message, transfer) {
        if (message?.type !== 'wrpc:connect') return;
        server.rpc.attachPort(transfer[0], { hostRequest: { user: 'signalled' } });
      },
    };
    const page = await connectClient(t, 'local:bridge', { transport: ClientEventTransport, worker });
    assert.equal(await page.call('u/run'), 'signalled');
  });
});

describe('the route of a handshake', () => {
  const caseOptions = { skip: noFastify };

  it(
    'should take hooks and a config of its own, per transport where they have a route each',
    caseOptions,
    async (t) => {
      const seen = [];
      const handshake = (transport) => ({
        config: { note: transport },
        preValidation: async (request) =>
          void seen.push([request.url.split('?')[0], request.routeOptions.config.note, request.wrpc.transport]),
      });
      for (const [options, expected] of [
        [
          { wt: { path: '/wt' } },
          [
            ['/api', 'ws', 'ws'],
            ['/wt', 'wt', 'wt'],
          ],
        ],
        [
          {},
          [
            ['/api', 'ws', 'ws'],
            ['/api', 'ws', 'wt'],
          ],
        ],
      ]) {
        seen.length = 0;
        const world = createFakeWt();
        const wt = { WebTransport: world.WebTransport };
        const { app, url } = await boot(t, { router: whoami(), handshake, ...options });
        const acceptor = acceptSessions(app.wrpc, world.sessions);
        await connect(t, url);
        const session = await connect(t, url, { transport: ClientWtTransport, wt });
        assert.deepEqual(seen, expected);
        await session.close();
        await acceptor.stop();
      }
      await assert.rejects(
        boot(t, { router: whoami(), handshake: { handler: async () => {} } }),
        /unknown key handshake\.handler/,
      );
      await assert.rejects(boot(t, { router: whoami(), handshake: [] }), /handshake must be an object of route hooks/);
      await assert.rejects(boot(t, { router: whoami(), wt: { path: 'wt' } }), /wt\.path must be a string/);
    },
  );

  it('should close a WebTransport session with the status its hook refused it with', caseOptions, async (t) => {
    const { app, url } = await boot(t, { router: whoami(), handshake: { preValidation: authenticate } });
    const world = createFakeWt();
    const log = recorder();
    const acceptor = acceptSessions(app.wrpc, world.sessions, { logger: log.writer });
    t.after(() => acceptor.stop());
    const wt = { WebTransport: world.WebTransport };
    const refused = await connect(t, url, { transport: ClientWtTransport, wt });
    await waitFor(() => !refused.active, 'the session was not closed');
    assert.equal(app.wrpc.clients.size, 0);
    assert.deepEqual([log.find('wt.refused').status, log.find('wt.refused').reason], [401, 'host']);
    // Handshakes that run side by side are each their own request.
    const sessions = await Promise.all(
      Array.from({ length: 10 }, (_, i) =>
        connect(t, url, {
          transport: ClientWtTransport,
          wt,
          headers: { authorization: i % 2 ? 'Bearer ada' : 'Bearer grace' },
        }),
      ),
    );
    const names = await Promise.all(sessions.map((session) => session.call('me/who')));
    assert.deepEqual(
      names,
      Array.from({ length: 10 }, (_, i) => (i % 2 ? 'ada' : 'grace')),
    );
  });

  it('should not take a ticket named from the network', caseOptions, async (t) => {
    const { origin } = await boot(t, { router: whoami() });
    const res = await fetch(`${origin}/api`, { headers: { 'x-wrpc-handshake': 'guess' } });
    assert.equal(res.status, 426);
  });

  it(
    'should stand beside @fastify/websocket, whichever was registered first',
    { skip: noFastify || (fastifyWebsocket ? false : '@fastify/websocket unavailable') },
    async (t) => {
      const echo = (app) =>
        void app.register(async (scope) => {
          scope.get('/chat', { websocket: true }, (socket) =>
            socket.on('message', (data) => socket.send(`echo ${data}`)),
          );
        });
      const plugin = async (app) => {
        await app.register(fastifyWebsocket);
        echo(app);
      };
      for (const order of [{ setup: plugin }, { after: plugin }]) {
        const setup = async (app) => {
          app.addHook('preValidation', async (request) => {
            if (request.url.startsWith('/api')) await authenticate(request);
          });
          await order.setup?.(app);
        };
        const { port, url } = await boot(t, { router: whoami() }, { ...order, setup });
        const client = await connect(t, url, { headers: { authorization: 'Bearer ada' } });
        assert.equal(await client.call('me/who'), 'ada');
        assert.equal(await client.call('me/who'), 'ada', 'and the socket stays');
        assert.equal((await upgrade(port, '/api')).status, 401);
        const socket = new WebSocket(`ws://127.0.0.1:${port}/chat`);
        t.after(() => socket.close());
        await new Promise((resolve) => socket.addEventListener('open', resolve, { once: true }));
        const answer = new Promise((resolve) => socket.addEventListener('message', ({ data }) => resolve(data)));
        socket.send('hi');
        assert.equal(await answer, 'echo hi');
      }
    },
  );

  it('should refuse a hosted engine it cannot hand an upgrade to', caseOptions, async () => {
    const { EventEmitter } = require('node:events');
    const engine = { name: 'own', attach: () => new EventEmitter(), close: () => {} };
    const app = fastify({ logger: false });
    await assert.rejects(async () => {
      await app.register(wrpcFastify, { router: whoami(), logger: false, engine });
    }, /no handleUpgrade on its source/);
    assert.ok(new RpcServer({ router: whoami(), logger: false }).viewRequest === null);
  });
});

describe('a packet whose args are broken, through fastify', () => {
  it(
    'should be answered under its id once a preParsing hook reads bodies as they arrive',
    { skip: noFastify },
    async (t) => {
      const router = defineRouter({
        u: { run: procedure({ ...PUBLIC, preParsing: async () => {}, handler: async () => 1 }) },
      });
      const { origin } = await boot(t, { router });
      const headers = { 'content-type': 'application/json' };
      const body = '{"type":"call","id":"7","method":"u/run","args":{"n":}}';
      const res = await fetch(`${origin}/api`, { method: 'POST', headers, body });
      assert.deepEqual(
        [res.status, await res.json()],
        [400, { type: 'callback', id: '7', error: { message: 'Bad Request', code: 400 } }],
      );
    },
  );
});
