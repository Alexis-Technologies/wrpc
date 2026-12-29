'use strict';

// The way out: declared REST routes that fastify runs alone, and RPC
// switched off beside them.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const timers = require('node:timers/promises');
const { Readable } = require('node:stream');

const { defineRouter, procedure, WrpcClient, ClientHttpTransport, ClientWsTransport } = require('../../index.js');
const { wrpcFastify } = require('../../src/adapters/fastify.js');
require('../../src/sse/client.js'); // registers the 'sse' transport
const { bearerTransport } = require('../../src/auth/index.js');
const { acceptSessions, ClientWtTransport } = require('../../src/webtransport/index.js');
const { createFakeWt } = require('../wt/fake-web-transport.js');
const { waitFor } = require('../helpers/server.js');
const { recorder } = require('../helpers/recorder.js');
const { buildBoots, optional } = require('./boots.js');
const { ClientSseTransport } = require('../../src/sse/index.js');

const fastify = optional('fastify');
const caseOptions = { skip: fastify ? false : 'fastify unavailable' };
const PUBLIC = Object.freeze({ access: 'public' });
const coded = (message, code) => Object.assign(new Error(message), { code });

const boot = async (t, options, setup = null) => {
  const app = fastify({ logger: false });
  t.after(() => app.close());
  if (setup) await setup(app);
  await app.register(wrpcFastify, { logger: false, ...options });
  await app.ready();
  const call = async (method, url, { payload, headers } = {}) => {
    const res = await app.inject({ method, url, payload, headers });
    return { status: res.statusCode, headers: res.headers, body: res.payload === '' ? undefined : res.json() };
  };
  return { app, call };
};
const never = () => {
  throw new Error('the lifecycle of wRPC ran');
};
const route = (method, path, options) => procedure({ ...PUBLIC, http: { method, path }, ...options });

describe('a declared route that fastify runs alone', () => {
  it("should run the handler behind fastify's own checks, and nothing of wRPC's", caseOptions, async (t) => {
    const seen = [];
    const schema = {
      body: { type: 'object', properties: { name: { type: 'string' } }, required: ['name'] },
      response: { 201: { type: 'object', properties: { name: { type: 'string' } } } },
    };
    const router = defineRouter(
      {
        items: {
          make: procedure({
            http: { method: 'POST', path: '/items/:id', status: 201, headers: { 'X-Kind': 'item' } },
            schema,
            queue: { concurrency: 1, size: 0 },
            handler: async (context, { params, query, body }) => {
              seen.push([context.method, context.session, context.client, context.principal, context.role]);
              seen.push([params.id, query.a, context.http.params.id, { ...context.callMeta }, context.meta.url]);
              context.http.setHeader('X-Own', '1');
              assert.throws(() => context.http.setHeader('Content-Length', '1'), { code: 'ALX_ERR_ARGUMENT' });
              return { name: `${body.name} of ${context.tenant}`, secret: 'trimmed' };
            },
          }),
        },
      },
      { hooks: { onRequest: never, onSend: never, onResponse: never } },
    );
    const { app, call } = await boot(t, {
      router,
      validatorCompiler: () => never,
      routeCompilers: 'fastify',
      rest: {
        lifecycle: 'fastify',
        hooks: { preValidation: async (request) => void (request.who = request.headers.who) },
        context: async (request) => ({ tenant: request.who }),
      },
    });
    app.wrpc.handleRoute = never;
    app.wrpc.handleHttpCall = never;
    const headers = { who: 'acme', 'x-wrpc-meta-trace': 't1' };
    const made = await call('POST', '/api/items/7?a=1', { payload: { name: 'x' }, headers });
    assert.deepEqual([made.status, made.body], [201, { name: 'x of acme' }]);
    assert.deepEqual([made.headers['x-kind'], made.headers['x-own']], ['item', '1']);
    assert.deepEqual(seen, [
      ['items/make', null, null, null, 'handler'],
      ['7', '1', '7', { trace: 't1' }, '/api/items/7?a=1'],
    ]);
    const wrong = await call('POST', '/api/items/7', { payload: {} });
    assert.equal(wrong.status, 400);
    assert.equal(wrong.body.code, 400);
    assert.equal(wrong.body.details.issues.length, 1);
  });

  it(
    'should answer as the endpoint does in the other mode: a string, a null, an error, a 204',
    caseOptions,
    async (t) => {
      const router = defineRouter({
        items: {
          text: route('GET', '/text', { handler: async () => 'plain' }),
          nothing: route('GET', '/nothing', { handler: async () => null }),
          silent: route('GET', '/silent', { handler: async () => {} }),
          number: route('GET', '/number', { handler: async () => 7 }),
          gone: route('DELETE', '/gone', {
            http: { method: 'DELETE', path: '/gone', status: 204 },
            handler: async () => 1,
          }),
          coded: route('GET', '/coded', {
            handler: async () => {
              throw Object.assign(coded('No plan', 402), { details: { plan: 'free' } });
            },
          }),
          broken: route('GET', '/broken', {
            handler: async () => {
              throw new Error('a secret');
            },
          }),
          status: route('GET', '/status', {
            handler: async (context) => {
              context.http.status(202);
              return {};
            },
          }),
        },
      });
      const answers = [];
      for (const lifecycle of ['wrpc', 'fastify']) {
        const { call } = await boot(t, { router, rest: { lifecycle } });
        const got = [];
        for (const path of ['text', 'nothing', 'silent', 'number', 'coded', 'broken', 'status']) {
          const { status, headers, body } = await call('GET', `/api/${path}`);
          got.push([path, status, body, headers['content-type']]);
        }
        const gone = await call('DELETE', '/api/gone');
        got.push([gone.status, gone.body]);
        answers.push(got);
      }
      assert.deepEqual(answers[1], answers[0]);
      assert.deepEqual(answers[0][0].slice(0, 3), ['text', 200, 'plain']);
      assert.deepEqual(answers[0][4].slice(1, 3), [402, { message: 'No plan', code: 402, details: { plan: 'free' } }]);
    },
  );

  it('should send what is no JSON as the handler made it, in either mode', caseOptions, async (t) => {
    const typed = (path, type, handler) =>
      route('GET', `/${path}`, {
        http: { method: 'GET', path: `/${path}`, headers: { 'content-type': type } },
        handler,
      });
    const router = defineRouter({
      files: {
        csv: typed('csv', 'text/csv', async () => 'a,b'),
        own: route('GET', '/own', {
          handler: async (context) => {
            context.http.setHeader('Content-Type', 'text/html');
            return '<p>';
          },
        }),
        problem: typed('problem', 'application/problem+json', async () => 'a JSON string'),
        image: typed('image', 'image/png', async () => Buffer.from([0, 1, 0, 0])),
        plain: route('GET', '/plain', { handler: async () => Uint8Array.of(104, 105) }),
        stream: typed('stream', 'text/plain', async () => Readable.from(['one ', 'two'])),
        web: route('GET', '/web', { handler: async () => new Response('three').body }),
        failed: typed('failed', 'text/csv', async () => {
          throw coded('No rows', 404);
        }),
      },
    });
    const expected = {
      csv: ['text/csv', 'a,b'],
      own: ['text/html', '<p>'],
      problem: ['application/problem+json', '"a JSON string"'],
      image: ['image/png', '\u0000\u0001\u0000\u0000'],
      plain: ['application/octet-stream', 'hi'],
      stream: ['text/plain', 'one two'],
      web: ['application/octet-stream', 'three'],
      failed: ['application/json', '{"message":"No rows","code":404}'],
    };
    for (const lifecycle of ['wrpc', 'fastify']) {
      const { app } = await boot(t, { router, rest: { lifecycle } });
      for (const [path, [type, text]] of Object.entries(expected)) {
        const res = await app.inject(`/api/${path}`);
        // fastify names the charset of the JSON it wrote itself.
        const [media] = res.headers['content-type'].split(';');
        assert.deepEqual([media, res.payload], [type, text], `${lifecycle}: ${path}`);
      }
    }
  });

  it(
    "should leave the format of an error to the application under restErrors 'app', its status kept",
    caseOptions,
    async (t) => {
      const router = defineRouter({
        items: {
          coded: route('GET', '/coded', {
            handler: async () => {
              throw coded('No plan', 402);
            },
          }),
        },
      });
      const { call } = await boot(t, { router, rest: { lifecycle: 'fastify' }, restErrors: 'app' });
      const { status, body } = await call('GET', '/api/coded');
      assert.deepEqual([status, body.message, body.statusCode], [402, 'No plan', 402]);
    },
  );

  it(
    "should answer another's status as a 500 without its text, and say what a handler threw",
    caseOptions,
    async (t) => {
      const log = recorder();
      const throwing = (options) => async () => {
        throw Object.assign(new Error('arn:aws:iam::1:role/api'), options);
      };
      const router = defineRouter({
        items: {
          foreign: route('GET', '/foreign', { handler: throwing({ statusCode: 401, code: 'AccessDenied' }) }),
          meant: route('GET', '/meant', { handler: throwing({ statusCode: 404, expose: true }) }),
          bug: route('GET', '/bug', { handler: throwing({}) }),
        },
      });
      const { call } = await boot(t, { router, rest: { lifecycle: 'fastify' }, logger: log.writer });
      const answers = {};
      for (const name of ['foreign', 'meant', 'bug']) answers[name] = (await call('GET', `/api/${name}`)).body;
      assert.deepEqual(answers, {
        foreign: { message: 'Internal Server Error', code: 500 },
        meant: { message: 'arn:aws:iam::1:role/api', code: 404 },
        bug: { message: 'Internal Server Error', code: 500 },
      });
      assert.deepEqual(
        log.all('rest.failed').map(({ level, method, code, err }) => [level, method, code, err.message]),
        [
          ['error', 'items/foreign', 500, 'arn:aws:iam::1:role/api'],
          ['debug', 'items/meant', 404, 'arn:aws:iam::1:role/api'],
          ['error', 'items/bug', 500, 'arn:aws:iam::1:role/api'],
        ],
      );
    },
  );

  it('should abort the signal of a handler whose caller left', caseOptions, async (t) => {
    let aborted = false;
    let entered = false;
    const router = defineRouter({
      items: {
        slow: route('GET', '/slow', {
          handler: async (context) => {
            entered = true;
            await new Promise((resolve) => context.signal.addEventListener('abort', resolve));
            aborted = true;
          },
        }),
      },
    });
    const { app } = await boot(t, { router, rest: { lifecycle: 'fastify' } });
    await app.listen({ host: '127.0.0.1', port: 0 });
    const controller = new AbortController();
    const left = fetch(`http://127.0.0.1:${app.server.address().port}/api/slow`, { signal: controller.signal });
    await waitFor(() => entered);
    controller.abort();
    await assert.rejects(left);
    await waitFor(() => aborted);
  });
});

describe('the switch between the two', () => {
  const which = async (context) => (context.client === null ? 'fastify' : 'wrpc');
  const router = () =>
    defineRouter({
      a: { get: route('GET', '/a', { handler: which }) },
      b: { get: route('GET', '/b', { handler: which }) },
    });

  it(
    'should be asked for every request, before any hook, with the route and the raw request',
    caseOptions,
    async (t) => {
      const asked = [];
      const modes = [];
      const setup = (app) =>
        void app
          .get('/own', async () => 'own')
          .addHook('onRequest', async (request) => void modes.push(request.routeOptions.config.wrpc?.lifecycle));
      const lifecycle = (info, raw) => {
        asked.push([info.unit, info.method, info.http.path, typeof info.procedure.handler]);
        if (raw.headers['x-canary']) return 'fastify';
        return info.unit === 'b' ? 'fastify' : 'wrpc';
      };
      const { app, call } = await boot(t, { router: router(), rest: { lifecycle } }, setup);
      assert.equal((await call('GET', '/api/a')).body, 'wrpc');
      assert.equal((await call('GET', '/api/a', { headers: { 'x-canary': '1' } })).body, 'fastify');
      assert.equal((await call('GET', '/api/b')).body, 'fastify');
      assert.deepEqual(modes, ['wrpc', 'fastify', 'fastify']);
      assert.deepEqual(asked[0], ['a', 'get', '/a', 'function']);
      asked.length = 0;
      assert.equal((await app.inject('/own')).payload, 'own');
      await call('POST', '/api', { payload: { type: 'call', id: '1', method: 'a/get' } });
      assert.deepEqual(asked, [], 'neither a packet nor a route of the application has such a choice');
    },
  );

  it('should keep the lifecycle of wRPC where it fails, and say a change of its mind once', caseOptions, async (t) => {
    const log = recorder();
    let answer = () => 'wrpc';
    const lifecycle = () => answer();
    const { call } = await boot(t, { router: router(), logger: log.writer, rest: { lifecycle } });
    const get = async () => (await call('GET', '/api/a')).body;
    assert.equal(await get(), 'wrpc');
    assert.deepEqual(log.all('rest.lifecycle'), [], 'nothing changed yet');
    answer = () => 'fastify';
    assert.deepEqual([await get(), await get()], ['fastify', 'fastify']);
    answer = () => 'wrpc';
    assert.equal(await get(), 'wrpc');
    assert.deepEqual(
      log.all('rest.lifecycle').map(({ level, mode }) => [level, mode]),
      [
        ['warn', 'fastify'],
        ['warn', 'wrpc'],
      ],
    );
    answer = never;
    assert.equal(await get(), 'wrpc');
    answer = () => 'off';
    assert.equal(await get(), 'wrpc');
    const failed = log.all('rest.lifecycle').slice(2);
    assert.deepEqual([failed[0].level, failed[0].err.message], ['warn', 'the lifecycle of wRPC ran']);
    assert.equal(failed[1].answered, 'off');
  });
});

describe('what the mode leaves open', () => {
  const guardedRouter = () =>
    defineRouter(
      {
        items: {
          mine: procedure({ http: { method: 'GET', path: '/mine' }, timeout: 50, handler: async () => 'mine' }),
          yours: procedure({ http: { method: 'GET', path: '/yours' }, handler: async () => 'yours' }),
          open: route('GET', '/open', { handler: async () => 'open' }),
        },
      },
      { hooks: { preHandler: async () => {} } },
    );

  it(
    'should be refused when the plugin is registered, not in the hour the switch is thrown',
    caseOptions,
    async (t) => {
      for (const lifecycle of ['fastify', () => 'wrpc']) {
        const build = (rest) => boot(t, { router: guardedRouter(), rest: { lifecycle, ...rest } });
        await assert.rejects(build({}), (error) => {
          assert.equal(error.code, 'ALX_ERR_CONFIG');
          assert.match(error.message, /none of items\/mine, items\/yours —/);
          return true;
        });
        await assert.rejects(build({ hooks: { onSend: async () => {} } }), /guards none of/);
        const some = ({ method }) => (method === 'mine' ? { preHandler: [async () => {}] } : null);
        await assert.rejects(build({ hooks: some }), /none of items\/yours —/);
        await build({ hooks: { onRequest: async () => {} } });
      }
      await boot(t, { router: guardedRouter(), rest: { hooks: null } });
    },
  );

  it(
    'should be said where the application guards them itself, with what does not run there',
    caseOptions,
    async (t) => {
      const log = recorder();
      const rest = { lifecycle: 'fastify', unguarded: true };
      const { call } = await boot(t, { router: guardedRouter(), logger: log.writer, rest }, (app) => {
        app.addHook('preHandler', async (request) => {
          const { wrpc } = request.routeOptions.config;
          if (wrpc?.lifecycle === 'fastify' && wrpc.procedure.access !== 'public' && !request.headers.who) {
            throw Object.assign(new Error('no'), { statusCode: 401 });
          }
        });
      });
      assert.deepEqual(log.find('rest.unguarded').procedures, ['items/mine', 'items/yours']);
      assert.equal(log.find('rest.unguarded').level, 'warn');
      assert.deepEqual(log.find('rest.bypass').procedures, [
        'items/mine: timeout, hooks',
        'items/yours: hooks',
        'items/open: hooks',
      ]);
      assert.equal((await call('GET', '/api/mine')).status, 401);
      assert.equal((await call('GET', '/api/mine', { headers: { who: 'ada' } })).body, 'mine');
      assert.equal((await call('GET', '/api/open')).body, 'open');
    },
  );

  it('should refuse options it does not know', caseOptions, async (t) => {
    const refused = (rest, pattern) => assert.rejects(boot(t, { router: guardedRouter(), rest }), pattern);
    await refused({ lifecycle: 'none' }, /rest\.lifecycle must be/);
    await refused({ mode: 'fastify' }, /unknown key rest\.mode/);
    await refused({ hooks: 1 }, /rest\.hooks must be/);
    await refused({ context: {} }, /rest\.context must be a function/);
    await refused({ unguarded: 1 }, /rest\.unguarded must be a boolean/);
    await refused(
      { lifecycle: 'fastify', hooks: { preHandlre: async () => {} } },
      /unknown hook rest\.hooks\.preHandlre/,
    );
    await refused([], /rest must be an object/);
  });

  it('should show swagger each route once', caseOptions, async (t) => {
    const shown = [];
    const setup = (app) =>
      void app.addHook('onRoute', ({ url, method, schema }) => {
        if (url === '/api/open' && method === 'GET') shown.push(schema?.hide === true);
      });
    await boot(t, { router: guardedRouter(), rest: { lifecycle: () => 'wrpc', unguarded: true } }, setup);
    assert.deepEqual(shown, [false, true]);
  });
});

describe('an incident, from its first minute to its last', () => {
  it('should move a connected client to its endpoints and serve it there without wRPC', caseOptions, async (t) => {
    const flags = { bypass: false, rpc: true };
    const tokens = { live: 'one' };
    const authenticate = async (request) => {
      if (request.headers.authorization !== `Bearer ${tokens.live}`) {
        throw Object.assign(new Error('Who are you?'), { statusCode: 401, code: 401 });
      }
      request.user = { id: 'ada' };
    };
    let isStoreDown = false;
    const auth = {
      authenticate: async (_context, { credential }) => {
        if (isStoreDown) throw new Error('the store is down');
        return credential === tokens.live ? { id: 'ada' } : null;
      },
    };
    const router = defineRouter({
      orders: {
        mine: procedure({
          http: { method: 'GET', path: '/orders/:id' },
          handler: async ({ principal, session, client }, { params, query }) => ({
            id: params.id,
            tags: query.tag,
            user: principal?.id ?? session.state.user.id,
            by: client === null ? 'fastify' : client.transportKind,
          }),
        }),
      },
    });
    const { app } = await boot(
      t,
      {
        router,
        auth,
        rest: {
          lifecycle: () => (flags.bypass ? 'fastify' : 'wrpc'),
          hooks: { preValidation: authenticate },
          context: (request) => ({ session: { state: { user: request.user } } }),
        },
        acceptRpc: () => flags.rpc,
      },
      (instance) => void instance.decorateRequest('user', null),
    );
    await app.listen({ host: '127.0.0.1', port: 0 });
    let token = 'one';
    let refreshed = 0;
    const client = await WrpcClient.connect(`ws://127.0.0.1:${app.server.address().port}/api`, {
      transport: [ClientWsTransport, ClientHttpTransport],
      reconnect: { retries: 1, minDelay: 1, maxDelay: 2 },
      heartbeat: false,
      logger: false,
      credential: () => token,
      refresh: async () => {
        refreshed++;
        token = tokens.live;
      },
    });
    t.after(() => void client.close());
    client.use({ orders: { mine: { http: { method: 'GET', path: '/orders/:id' } } } });
    const mine = () => client.api.orders.mine({ params: { id: '7' }, query: { tag: ['a', 'b'] } });
    const answer = { id: '7', tags: ['a', 'b'], user: 'ada' };
    assert.deepEqual(await mine(), { ...answer, by: 'ws' });

    // What wRPC checks a caller with is down, and it answers nobody.
    isStoreDown = true;
    await assert.rejects(mine());
    flags.bypass = true;
    flags.rpc = false;
    const fell = new Promise((resolve) => client.on('transport-fallback', resolve));
    await assert.rejects(mine(), { code: 503 });
    await fell;
    await waitFor(() => client.active);
    assert.deepEqual(await mine(), { ...answer, by: 'fastify' });
    tokens.live = 'two';
    assert.deepEqual(await mine(), { ...answer, by: 'fastify' }, 'a 401 there starts a refresh too');
    assert.equal(refreshed, 1);

    // Over: nothing is restarted.
    isStoreDown = false;
    flags.bypass = false;
    flags.rpc = true;
    assert.deepEqual(await mine(), { ...answer, by: 'http' });
    const back = await WrpcClient.connect(`ws://127.0.0.1:${app.server.address().port}/api`, {
      credential: () => tokens.live,
      reconnect: false,
      heartbeat: false,
    });
    t.after(() => void back.close());
    assert.equal((await back.call('orders/mine', { params: { id: '7' }, query: {} })).by, 'ws');
  });
});

describe('RPC switched off', () => {
  const router = () =>
    defineRouter({
      items: {
        get: route('GET', '/things/:id', { handler: async (_context, { params }) => ({ id: params.id }) }),
        slow: procedure({ ...PUBLIC, handler: async () => timers.setTimeout(20, 'done') }),
        feed: procedure.subscription({
          ...PUBLIC,
          async *handler() {
            yield 1;
          },
        }),
      },
    });
  const post = async (url, packet) => {
    const res = await fetch(url, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(packet),
    });
    return { status: res.status, body: await res.json() };
  };
  const raw = async (t, url) => {
    const socket = new WebSocket(url, ['wrpc.v2']);
    t.after(() => socket.close());
    const answers = [];
    socket.addEventListener('message', ({ data }) => answers.push(JSON.parse(data)));
    const closed = new Promise((resolve) => socket.addEventListener('close', ({ code }) => resolve(code)));
    await new Promise((resolve, reject) => {
      socket.addEventListener('open', resolve, { once: true });
      socket.addEventListener('error', reject, { once: true });
    });
    return { socket, answers, closed, send: (packet) => socket.send(JSON.stringify(packet)) };
  };

  for (const entry of buildBoots()) {
    it(
      `should answer 503 to every packet and connection, and the endpoints as before: ${entry.name}`,
      { skip: entry.skip ?? false },
      async (t) => {
        let isOn = true;
        const { port, close } = await entry.boot({ router: router(), acceptRpc: () => isOn });
        t.after(close);
        const base = `http://127.0.0.1:${port}/api`;
        const url = `ws://127.0.0.1:${port}/api`;
        const calling = await raw(t, url);
        const beating = await raw(t, url);
        calling.send({ type: 'call', id: '0', method: 'items/slow' });
        await waitFor(() => calling.answers.length === 1);
        // The uws engine alone cannot stream a response: no SSE there.
        const options = { transport: ClientSseTransport, reconnect: false, heartbeat: false, logger: false };
        const events = entry.name === 'Server + uws engine' ? null : await WrpcClient.connect(base, options);
        t.after(() => void events?.close());
        if (events !== null) assert.equal(await events.call('items/slow'), 'done');
        isOn = false;
        const refusal = { message: 'RPC is switched off', code: 503 };
        calling.send([
          { type: 'call', id: '1', method: 'items/slow' },
          { type: 'subscribe', id: '2', method: 'items/feed' },
        ]);
        assert.equal(await calling.closed, 1013);
        assert.deepEqual(calling.answers.slice(1), [
          { type: 'callback', id: '1', error: refusal },
          { type: 'end', id: '2', error: refusal },
        ]);
        beating.send({ type: 'ping' });
        assert.equal(await beating.closed, 1013);
        assert.deepEqual(beating.answers, [{ type: 'callback', id: '', error: refusal }]);
        await assert.rejects(raw(t, url));
        const one = await post(base, { type: 'call', id: '3', method: 'items/slow' });
        assert.deepEqual([one.status, one.body], [503, { type: 'callback', id: '3', error: refusal }]);
        const batch = await post(
          base,
          ['4', '5'].map((id) => ({ type: 'call', id, method: 'items/slow' })),
        );
        assert.deepEqual(
          batch.body.map(({ id, error }) => [id, error.code]),
          [
            ['4', 503],
            ['5', 503],
          ],
        );
        assert.equal((await fetch(`${base}/items/slow`, { method: 'POST' })).status, 503);
        assert.equal((await fetch(`${base}/events`)).status, 503);
        if (events !== null) {
          await assert.rejects(events.call('items/slow'), { code: 503 });
          await waitFor(() => !events.active, 'the event stream was not ended');
        }
        // Its endpoints are not RPC.
        assert.deepEqual(await (await fetch(`${base}/things/7`)).json(), { id: '7' });
        isOn = true;
        const client = await WrpcClient.connect(url, { heartbeat: false, reconnect: false });
        t.after(() => void client.close());
        assert.equal(await client.call('items/slow'), 'done');
      },
    );
  }

  it('should take no WebTransport session', caseOptions, async (t) => {
    let isOn = true;
    const { app } = await boot(t, { router: router(), acceptRpc: () => isOn });
    const world = createFakeWt();
    const log = recorder();
    const acceptor = acceptSessions(app.wrpc, world.sessions, { logger: log.writer });
    t.after(() => acceptor.stop());
    const options = {
      transport: ClientWtTransport,
      wt: { WebTransport: world.WebTransport },
      reconnect: false,
      heartbeat: false,
    };
    const open = await WrpcClient.connect('https://127.0.0.1/api', options);
    assert.equal(await open.call('items/slow'), 'done');
    isOn = false;
    await assert.rejects(open.call('items/slow'), { code: 503, message: 'RPC is switched off' });
    await waitFor(() => !open.active, 'the session was not ended');
    const refused = await WrpcClient.connect('https://127.0.0.1/api', options).catch(() => null);
    await waitFor(() => refused === null || !refused.active);
    assert.deepEqual([log.find('wt.refused').status, log.find('wt.refused').reason], [503, 'off']);
    assert.equal(app.wrpc.clients.size, 0);
  });

  it('should be on where its switch fails, and refuse one that is none', caseOptions, async (t) => {
    const { call } = await boot(t, { router: router(), acceptRpc: never, sessions: { transport: bearerTransport() } });
    const { body } = await call('POST', '/api', { payload: { type: 'call', id: '1', method: 'items/slow' } });
    assert.equal(body.result, 'done');
    await assert.rejects(boot(t, { router: router(), acceptRpc: 'no' }), /acceptRpc must be a boolean or a function/);
  });
});

describe('the rights of a route that fastify runs alone', () => {
  const ADA = Object.freeze({ id: 'ada', orgs: ['o1'] });
  // Whoever the header names; the application's own `authenticate`.
  const authenticate = async (request) => {
    request.user = request.headers.who === 'ada' ? ADA : null;
  };
  const guarded = (asked, auth, rest = {}, options = {}) => ({
    router: defineRouter({
      orgs: {
        auth: { authz: { resource: 'org' } },
        read: procedure({
          http: { method: 'POST', path: '/orgs/:id' },
          auth: { authz: { action: 'read' } },
          handler: async (context, { body }) => ({ ...context.state.org, ...body }),
        }),
        open: procedure({ ...PUBLIC, http: { method: 'GET', path: '/open' }, handler: async () => 'open' }),
        off: procedure({ auth: false, http: { method: 'GET', path: '/off' }, handler: async () => 'off' }),
      },
    }),
    sessions: { transport: bearerTransport() },
    auth,
    rest: {
      hooks: { preValidation: authenticate },
      context: (request) => ({ principal: request.user }),
      ...rest,
    },
    ...options,
  });
  const ask = (call, id, who = 'ada') =>
    call('POST', `/api/orgs/${id}`, { headers: { who, authorization: 'Bearer t' }, payload: { a: 1 } });
  const isMember = (principal, args) => principal.orgs.includes(args.params.id);

  it('should answer as the lifecycle of wRPC does, in either mode', caseOptions, async (t) => {
    const asked = [];
    const auth = {
      preAuthorize: (context, principal, authz, extra) => {
        asked.push(['preAuthorize', principal, authz, extra.args, extra.via, extra.transport]);
        return true;
      },
      authorize: async (context, principal, authz, args, extra) => {
        asked.push(['authorize', principal, authz, args, extra.via, extra.transport]);
        context.state.org = { id: args.params.id };
        return isMember(principal, args);
      },
    };
    let mode = 'wrpc';
    const { app, call } = await boot(t, guarded(asked, auth, { lifecycle: () => mode }));
    app.wrpc.sessions.create('t', ADA);
    await timers.setImmediate();
    const answers = {};
    const words = {};
    for (mode of ['wrpc', 'fastify']) {
      asked.length = 0;
      const [mine, other] = [await ask(call, 'o1'), await ask(call, 'o2')];
      answers[mode] = [mine.status, mine.body, other.status, other.body];
      words[mode] = JSON.parse(JSON.stringify(asked));
    }
    assert.deepEqual(answers.wrpc, [
      200,
      { id: 'o1', a: 1 },
      403,
      { message: 'Forbidden', code: 403, details: { reason: 'forbidden' } },
    ]);
    assert.deepEqual(answers.fastify, answers.wrpc);
    assert.deepEqual(words.fastify, words.wrpc);
    assert.equal(words.wrpc.length, 4);
  });

  it(
    'should refuse a caller nobody named, one that expired, and a function that did not say yes',
    caseOptions,
    async (t) => {
      const log = recorder();
      let word = () => true;
      const principals = { ada: ADA, late: { id: 'late', expiresAt: 1 } };
      const rest = {
        lifecycle: 'fastify',
        context: (request) => ({ principal: principals[request.headers.who] ?? null }),
      };
      const auth = { authorize: (...args) => word(...args) };
      const { call } = await boot(t, guarded([], auth, rest, { logger: log.writer }));
      const said = async (who) => {
        const { status, body } = await ask(call, 'o1', who);
        return [status, body.details?.reason];
      };
      assert.deepEqual(await said('nobody'), [403, 'forbidden']);
      assert.deepEqual(await said('late'), [401, 'expired']);
      const throws = (error) => () => {
        throw error;
      };
      const words = [
        [() => undefined, [403, 'forbidden']],
        [async () => 'yes', [403, 'forbidden']],
        // What a function written for a call reads of its connection.
        [(context) => context.client.id !== null, [503, 'undecided']],
        [throws(coded('No such org', 404)), [404, undefined]],
        [throws(Object.assign(new Error('Gone'), { statusCode: 410 })), [410, undefined]],
        [() => true, [200, undefined]],
      ];
      for (const [own, expected] of words) {
        word = own;
        assert.deepEqual(await said('ada'), expected);
      }
      const line = log.find('auth.authorize.failed');
      assert.deepEqual([line.stage, line.method, line.err.name], ['authorize', 'orgs/read', 'TypeError']);
    },
  );

  it('should ask nothing for what is public or keeps no policy', caseOptions, async (t) => {
    const auth = { authorize: never };
    const { call } = await boot(t, guarded([], auth, { lifecycle: 'fastify' }));
    assert.deepEqual((await call('GET', '/api/open')).body, 'open');
    assert.deepEqual((await call('GET', '/api/off')).body, 'off');
  });

  it(
    'should refuse to start where nobody says whose the rights are, unless told that the hooks ask',
    caseOptions,
    async (t) => {
      const auth = { authorize: () => false };
      for (const lifecycle of ['fastify', () => 'wrpc']) {
        await assert.rejects(boot(t, guarded([], auth, { lifecycle, context: undefined })), {
          name: 'ConfigError',
          message: /orgs\/read ask a right .* give rest\.context/,
        });
      }
      // Neither the mode of wRPC alone nor a policy without rights needs it.
      await boot(t, guarded([], auth, { lifecycle: 'wrpc', context: undefined }));
      await boot(t, guarded([], {}, { lifecycle: 'fastify', context: undefined }));
      const log = recorder();
      const rest = { lifecycle: 'fastify', context: undefined, authorize: false };
      const { call } = await boot(t, guarded([], auth, rest, { logger: log.writer }));
      const line = log.find('rest.unauthorized');
      assert.deepEqual([line.level, line.procedures], ['warn', ['orgs/read']]);
      assert.equal((await ask(call, 'o1')).status, 200);
      await assert.rejects(
        boot(t, guarded([], auth, { lifecycle: 'fastify', authorize: 'no' })),
        /rest\.authorize must be/,
      );
    },
  );
});
