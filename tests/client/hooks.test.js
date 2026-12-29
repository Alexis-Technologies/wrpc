'use strict';

// The hooks of a client: the lifecycle of a server's invocation at the end
// that calls, over every carrier, and at the end that handles — an ask the
// server sent, an event — the same way.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const timers = require('node:timers/promises');

const protoarray = require('@alexify/protoarray');
const binary = require('@alexify/protoarray/binary');
const { Schema } = require('@alexify/metaschema');

const {
  WrpcClient,
  defineRouter,
  procedure,
  tracked,
  ClientHttpTransport,
  ClientWsTransport,
} = require('../../index.js');
const { ClientSseTransport } = require('../../src/sse/index.js');
const { protoarrayCodec } = require('../../src/protoarray/index.js');
const { acceptSessions, ClientWtTransport } = require('../../src/webtransport/index.js');
const { WrpcPeer } = require('../../src/webrtc/index.js');
const { bootServer, connectClient, waitFor } = require('../helpers/server.js');
const { defineHooks } = require('../../src/client/hooks.js');
const { recorder: logRecorder } = require('../helpers/recorder.js');
const { browserBuild } = require('../interop/peers.js');
const { createFakeWt } = require('../wt/fake-web-transport.js');
const { createFakeRtc } = require('../webrtc/fake-rtc.js');
const { FakeSignalHub } = require('../webrtc/fake-signal-hub.js');
const { ClientEventTransport } = require('../../src/worker/index.js');

const PUBLIC = Object.freeze({ access: 'public' });
const FAST = Object.freeze({ minDelay: 1, maxDelay: 2, jitter: false });
const coded = (message, code) => Object.assign(new Error(message), { code, expose: true });
const isText = (value) => value === null || typeof value === 'string' || value instanceof Uint8Array;

const RECORD = {
  onRequest: (context, head) => [head.type, head.method, Object.keys(head)],
  onSubscribe: (context, head) => [head.type],
  onUnsubscribe: (context, packet) => [packet.type, packet.error?.code ?? null],
  preParsing: (context, raw, extra) => [isText(raw), extra.part],
  preValidation: (context, args) => [args],
  preHandler: (context, args) => [args],
  preSerialization: (context, value, extra) => [value, extra.part],
  onSend: (context, head, payload, extra) => [head.type, head.error?.code ?? null, isText(payload), extra.part],
  onResponse: (context, head, extra) => [head.type, head.error?.code ?? null, extra.result ?? null],
  onRequestAbort: (context, head) => [head.type, head.error.code],
  onError: (context, error) => [error.code],
  onTimeout: (context, error) => [error.code],
};
const recorder = (trace, only = () => true) => {
  const hooks = {};
  for (const phase of Object.keys(RECORD)) {
    hooks[phase] = async (context, ...args) => {
      if (only(context)) trace.push([phase, ...RECORD[phase](context, ...args)]);
    };
  }
  return hooks;
};
const over = (trace) => trace.some(([phase]) => phase === 'onResponse' || phase === 'onRequestAbort');

const itemsRouter = (schemas = {}) =>
  defineRouter({
    items: {
      save: procedure({
        ...PUBLIC,
        ...schemas,
        http: { method: 'POST', path: '/items' },
        handler: async (_context, { body }) => ({ n: body.n }),
      }),
      fail: procedure({
        ...PUBLIC,
        http: { method: 'POST', path: '/fail' },
        handler: async () => {
          throw coded('Boom', 418);
        },
      }),
      hang: procedure({
        ...PUBLIC,
        http: { method: 'POST', path: '/hang' },
        handler: (context) => new Promise((resolve) => context.signal.addEventListener('abort', () => resolve('gone'))),
      }),
      short: procedure({
        ...PUBLIC,
        http: { method: 'POST', path: '/short' },
        timeout: 10,
        handler: () => new Promise(() => {}),
      }),
    },
  });

const overServer = (options, serverOptions = {}) => ({
  async open(t, hooks) {
    const { url, origin } = await bootServer(t, { router: itemsRouter(), ...serverOptions });
    const address = [ClientHttpTransport, ClientSseTransport].includes(options.transport) ? `${origin}/api` : url;
    return connectClient(t, address, { ...options, hooks: defineHooks(hooks), logger: false });
  },
});
const codec = (form) => protoarrayCodec({ forms: [form], protoarray, binary });
const Args = new Schema('SaveArgs', { body: { n: 'number' } });
const Saved = new Schema('Saved', { n: 'number' });

const carriers = {
  'a WebSocket': overServer({}),
  'plain requests': overServer({ transport: ClientHttpTransport }),
  'an event stream': overServer({ transport: ClientSseTransport }),
  'an endpoint': {
    part: 'body',
    async open(t, hooks) {
      const client = await overServer({ transport: ClientHttpTransport }).open(t, hooks);
      return client.use({
        items: {
          save: { http: { method: 'POST', path: '/items' } },
          fail: { http: { method: 'POST', path: '/fail' } },
          hang: { http: { method: 'POST', path: '/hang' } },
          short: { http: { method: 'POST', path: '/short' } },
        },
      });
    },
  },
  "a worker's port": {
    async open(t, hooks) {
      const { server } = await bootServer(t, { router: itemsRouter() });
      const worker = {
        postMessage(message, transfer) {
          if (message?.type === 'wrpc:connect') server.rpc.attachPort(transfer[0]);
        },
      };
      return connectClient(t, 'local:bridge', { transport: ClientEventTransport, worker, hooks: defineHooks(hooks) });
    },
  },
  WebTransport: {
    async open(t, hooks) {
      const { server, url } = await bootServer(t, { router: itemsRouter() });
      const world = createFakeWt();
      const acceptor = acceptSessions(server, world.sessions);
      t.after(() => acceptor.stop());
      return connectClient(t, url, {
        transport: ClientWtTransport,
        wt: { WebTransport: world.WebTransport },
        hooks: defineHooks(hooks),
      });
    },
  },
  'a WebRTC peer': {
    async open(t, hooks) {
      const fake = createFakeRtc();
      const hub = new FakeSignalHub();
      t.after(() => fake.world.close());
      const peer = (id, options) => {
        const client = { heartbeat: false, reconnect: false, ...options.client };
        const signaler = hub.signaler(id);
        const instance = new WrpcPeer({ ...options, client, signaler, rtc: fake.adapter, logger: false });
        t.after(() => instance.close());
        return instance;
      };
      const caller = peer('a', { router: defineRouter({}), client: { hooks: defineHooks(hooks) } });
      const callee = peer('b', { router: itemsRouter(), host: { trust: 'none' } });
      const link = await caller.connect('b');
      await callee.link('a').ready();
      return link.remote ?? link;
    },
  },
};
for (const form of ['text', 'binary']) {
  carriers[`the ${form} form of a codec`] = overServer({ codec: codec(form) }, { codec: codec(form) });
  carriers[`a typed payload, the ${form} form`] = {
    async open(t, hooks) {
      const router = itemsRouter({ input: Args, output: Saved }).merge(defineRouter({}, { codec: { payloads: true } }));
      const { url } = await bootServer(t, { router, codec: codec(form), introspection: { snapshots: true } });
      const client = await connectClient(t, url, { codec: codec(form), hooks: defineHooks() });
      await client.load('items');
      await waitFor(() => client.codec?.payloads?.size > 0, 'no payload was ever agreed');
      await timers.setTimeout(10);
      for (const phase of Object.keys(hooks)) client.addHook(phase, hooks[phase]);
      return client;
    },
  };
}

describe('a call and its hooks', () => {
  for (const [name, carrier] of Object.entries(carriers)) {
    const { part = 'args' } = carrier;
    const argsOf = (body) => ({ body });
    const request = (method) => ['onRequest', 'call', `items/${method}`, ['type', 'id', 'method', 'meta']];
    const sent = (method, args) => [
      request(method),
      ['preValidation', args],
      ['preHandler', args],
      ['preSerialization', args, part],
      ['onSend', 'call', null, true, part],
    ];
    const boot = async (t) => {
      const trace = [];
      const client = await carrier.open(t, recorder(trace));
      trace.length = 0;
      const call = (method, args, options) =>
        client.api.items?.[method]
          ? client.api.items[method](args, options)
          : client.call(`items/${method}`, args, options);
      return { client, call, trace };
    };
    const traced = async (trace, expected) => {
      await waitFor(() => over(trace), 'the call was never over for its hooks');
      assert.deepEqual(trace, expected);
      trace.length = 0;
    };

    describe(`over ${name}`, () => {
      it('should pass every phase in order, whatever the carrier', async (t) => {
        const { call, trace } = await boot(t);
        const args = argsOf({ n: 1 });
        assert.deepEqual(await call('save', args), { n: 1 });
        await traced(trace, [
          ...sent('save', args),
          ['preParsing', true, 'result'],
          ['onResponse', 'callback', null, { n: 1 }],
        ]);
      });

      it("should pass the server's refusal through preParsing and onError", async (t) => {
        const { call, trace } = await boot(t);
        const args = argsOf({});
        await assert.rejects(call('fail', args), { code: 418, message: 'Boom' });
        await traced(trace, [
          ...sent('fail', args),
          ['preParsing', true, 'error'],
          ['onError', 418],
          ['onResponse', 'callback', 418, null],
        ]);
      });

      it("should pass the server's 408 through onTimeout as well as this end's", async (t) => {
        const { call, trace } = await boot(t);
        const args = argsOf({});
        await assert.rejects(call('short', args), { code: 408 });
        await traced(trace, [
          ...sent('short', args),
          ['preParsing', true, 'error'],
          ['onTimeout', 408],
          ['onError', 408],
          ['onResponse', 'callback', 408, null],
        ]);
      });

      it('should end a call its caller took back with onRequestAbort', async (t) => {
        const { call, trace } = await boot(t);
        const args = argsOf({});
        const controller = new AbortController();
        const settled = assert.rejects(call('hang', args, { signal: controller.signal }), { code: 499 });
        await waitFor(() => trace.some(([phase]) => phase === 'onSend'));
        await timers.setTimeout(10);
        controller.abort();
        await settled;
        await timers.setTimeout(10);
        await traced(trace, [...sent('hang', args), ['onRequestAbort', 'callback', 499]]);
      });
    });
  }

  it('should end it on its own deadline with onTimeout, hooks included in the time', async (t) => {
    const trace = [];
    const { url } = await bootServer(t, { router: itemsRouter() });
    // Not the call's own `timeout`: that one goes to the server as well, and
    // whose clock is up first is anybody's guess.
    const client = await connectClient(t, url, { callTimeout: 40, hooks: defineHooks(recorder(trace)) });
    await assert.rejects(client.call('items/hang', { body: {} }), { code: 408 });
    await waitFor(() => over(trace));
    assert.deepEqual(trace.slice(5), [
      ['onTimeout', 408],
      ['onError', 408],
      ['onResponse', 'callback', 408, null],
    ]);
    // A hook that never settles is no reason to wait for good — and what it
    // answers later starts nothing.
    let release = null;
    client.addHook('onRequest', () => new Promise((resolve) => (release = resolve)));
    trace.length = 0;
    await assert.rejects(client.call('items/save', { body: { n: 1 } }, { timeout: 40 }), { code: 408 });
    release();
    await timers.setTimeout(10);
    assert.deepEqual(
      trace.map(([phase]) => phase),
      ['onRequest', 'onTimeout', 'onError', 'onResponse'],
    );
  });

  it("should tell onTimeout of a call's own timeout once, whichever end's clock was up first", async (t) => {
    const { url } = await bootServer(t, { router: itemsRouter() });
    const heard = [];
    const hooks = {
      onTimeout: async () => void heard.push('onTimeout'),
      onError: async () => void heard.push('onError'),
    };
    const client = await connectClient(t, url, { hooks: defineHooks(hooks) });
    // The bucket this end's deadline is in grows with it: past a few hundred
    // milliseconds the server's word is nearly always the first.
    for (const timeout of [20, 400]) {
      heard.length = 0;
      await assert.rejects(client.call('items/hang', { body: {} }, { timeout }), { code: 408 });
      assert.deepEqual(heard, ['onTimeout', 'onError'], `${timeout} ms`);
    }
  });

  it('should end what a closed connection carried with onRequestAbort', async (t) => {
    const trace = [];
    const { url, server } = await bootServer(t, { router: itemsRouter() });
    const client = await connectClient(t, url, { hooks: defineHooks(recorder(trace)) });
    const settled = assert.rejects(client.call('items/hang', { body: {} }), { code: 503 });
    await waitFor(() => trace.some(([phase]) => phase === 'onSend'));
    await timers.setTimeout(10);
    for (const connected of server.rpc.clients) connected.close();
    await settled;
    await waitFor(() => over(trace));
    assert.deepEqual(trace.at(-1), ['onRequestAbort', 'callback', 503]);
  });

  it('should validate between preValidation and preHandler, on every attempt, and send nothing it refused', async (t) => {
    const phases = [];
    const seen = [];
    const router = defineRouter(
      {
        items: {
          save: procedure({
            ...PUBLIC,
            schema: { body: { type: 'object' } },
            handler: async (_context, args) => void seen.push(args),
          }),
        },
      },
      { validatorCompiler: () => () => true },
    );
    const { url } = await bootServer(t, { router });
    const validatorCompiler = () => (body) => {
      phases.push('validation');
      return typeof body.n === 'number' ? true : { error: new Error('n must be a number') };
    };
    const client = await connectClient(t, url, { validatorCompiler, hooks: defineHooks() });
    await client.load('items');
    for (const phase of ['preValidation', 'preHandler']) client.addHook(phase, async () => void phases.push(phase));
    // A field a hook puts there is what is validated and sent; the caller's
    // own object stays as it was.
    client.addHook('preValidation', async (_context, args) => {
      if (args.body.n === undefined && !args.bad) args.body = { n: 7 };
    });
    const args = { body: {} };
    await client.api.items.save(args);
    assert.deepEqual([args, seen], [{ body: {} }, [{ body: { n: 7 } }]]);
    assert.deepEqual(phases, ['preValidation', 'validation', 'preHandler']);
    phases.length = 0;
    await assert.rejects(client.api.items.save({ body: {}, bad: true }), { code: 400 });
    assert.deepEqual([phases, seen.length], [['preValidation', 'validation'], 1]);
  });

  it('should ask each right at its stage, and refuse locally', async (t) => {
    const phases = [];
    const { url } = await bootServer(t, { router: itemsRouter() });
    let refused = null;
    const right = (name) => () => {
      phases.push(name);
      return name !== refused;
    };
    const hooks = {};
    for (const phase of ['onRequest', 'preValidation', 'preHandler', 'onError', 'onResponse']) {
      hooks[phase] = async () => void phases.push(phase);
    }
    const rights = { preAuthorize: right('preAuthorize'), authorize: right('authorize') };
    const client = await connectClient(t, url, { ...rights, hooks: defineHooks(hooks) });
    client.use({ items: { save: { authz: { action: 'save' } } } });
    await client.api.items.save({ body: { n: 1 } });
    await timers.setTimeout(5);
    const passed = ['onRequest', 'preAuthorize', 'preValidation', 'authorize', 'preHandler'];
    assert.deepEqual(phases, [...passed, 'onResponse']);
    for (refused of ['preAuthorize', 'authorize']) {
      phases.length = 0;
      const error = { code: 403, details: { reason: 'forbidden', local: true } };
      await assert.rejects(client.api.items.save({ body: { n: 1 } }), error);
      assert.deepEqual(phases, [...passed.slice(0, passed.indexOf(refused) + 1), 'onError', 'onResponse']);
    }
  });
});

describe('what a hook of a client may change', () => {
  it('should send what preSerialization and onSend answer, and read what preParsing does', async (t) => {
    const seen = [];
    const hooks = {
      onRequest: async (_context, _head, extra) => void seen.push(['args', extra.args]),
      preSerialization: async (_context, args) => ({ ...args, shaped: true }),
      onSend: async (_context, _head, payload) => JSON.stringify({ ...JSON.parse(payload), sent: true }),
      preParsing: async (_context, raw) => raw.replace('"secret"', '"open"'),
      onResponse: async (_context, _head, extra) => void seen.push(['result', extra.result, extra.args]),
    };
    const router = defineRouter({
      items: { echo: procedure({ ...PUBLIC, handler: async (_context, args) => ({ ...args, said: 'secret' }) }) },
    });
    for (const form of [null, 'text', 'binary']) {
      seen.length = 0;
      const options = form === null ? {} : { codec: codec(form) };
      const { url } = await bootServer(t, { router, ...options });
      const client = await connectClient(t, url, { ...options, hooks: defineHooks(hooks) });
      const result = { a: 1, shaped: true, sent: true, said: 'open' };
      assert.deepEqual(await client.call('items/echo', { a: 1 }), result);
      await timers.setTimeout(5);
      assert.deepEqual(seen, [
        ['args', { a: 1 }],
        ['result', result, { a: 1 }],
      ]);
    }
  });

  it('should send as JSON what a hook gave a shape the schema of the payload cannot read', async (t) => {
    for (const form of ['text', 'binary']) {
      const log = logRecorder();
      const seen = [];
      const router = itemsRouter({ input: Args, output: Saved }).merge(defineRouter({}, { codec: { payloads: true } }));
      const { url } = await bootServer(t, { router, codec: codec(form), introspection: { snapshots: true } });
      const client = await connectClient(t, url, { codec: codec(form), logger: log.writer, hooks: defineHooks() });
      await client.load('items');
      await waitFor(() => client.codec?.payloads?.size > 0);
      await timers.setTimeout(10);
      client.addHook('onSend', async (_context, _head, payload) => void seen.push(payload));
      const args = { body: { n: 1, hidden: true } };
      assert.deepEqual(await client.call('items/save', args), { n: 1 });
      assert.deepEqual(seen, ['{"body":{"n":1}}'], 'what the server will read, and no more');
      client.addHook('preSerialization', async () => ({ wrapped: 1 }));
      await assert.rejects(client.call('items/save', args), { code: 400 });
      assert.equal(seen[1], '{"wrapped":1}');
      assert.equal(log.find('payload.untyped').key, 'a:items/save');
    }
  });

  it('should fail a call whose answer a preParsing hook left unreadable, and not the connection', async (t) => {
    const { url } = await bootServer(t, { router: itemsRouter() });
    let isBroken = true;
    const hooks = { preParsing: async (_context, raw) => (isBroken ? raw.slice(1) : raw) };
    const client = await connectClient(t, url, { hooks: defineHooks(hooks) });
    await assert.rejects(client.call('items/save', { body: { n: 1 } }), (error) => {
      assert.deepEqual([error.code, error.message], [500, 'Invalid result']);
      assert.equal(error.cause.name, 'SyntaxError');
      return true;
    });
    isBroken = false;
    assert.deepEqual(await client.call('items/save', { body: { n: 1 } }), { n: 1 });
  });

  it('should hand onSend the bytes of a payload that holds some, and the body of an endpoint', async (t) => {
    const seen = [];
    const hooks = { onSend: async (_context, _head, payload, extra) => void seen.push([typeof payload, extra.format]) };
    const router = defineRouter({
      items: {
        size: procedure({ ...PUBLIC, handler: async (_context, { file }) => file.length }),
        get: procedure({ ...PUBLIC, http: { method: 'GET', path: '/items' }, handler: async () => 1 }),
        put: procedure({ ...PUBLIC, http: { method: 'PUT', path: '/items' }, handler: async (_c, { body }) => body }),
      },
    });
    const { url, origin } = await bootServer(t, { router });
    const client = await connectClient(t, url, { hooks: defineHooks(hooks) });
    assert.equal(await client.call('items/size', { file: new Uint8Array(3) }), 3);
    const plain = await connectClient(t, `${origin}/api`, { hooks: defineHooks(hooks) });
    plain.use({
      items: { get: { http: { method: 'GET', path: '/items' } }, put: { http: { method: 'PUT', path: '/items' } } },
    });
    assert.equal(await plain.api.items.get(), 1);
    assert.deepEqual(await plain.api.items.put({ body: { a: 1 } }), { a: 1 });
    assert.deepEqual(seen, [
      ['object', 'frame'],
      ['object', 'json'],
      ['string', 'json'],
    ]);
    plain.addHook('onSend', async () => '{"b":2}');
    assert.deepEqual(await plain.api.items.put({ body: { a: 1 } }), { b: 2 });
    await assert.rejects(plain.api.items.get(), { code: 500, message: /a body for a request that has none/ });
  });

  it('should fail the call with what a hook threw, and refuse a payload that is no JSON', async (t) => {
    const { url } = await bootServer(t, { router: itemsRouter() });
    const client = await connectClient(t, url, { hooks: defineHooks() });
    let hook = async () => {
      throw coded('Not today', 451);
    };
    client.addHook('onSend', (...args) => hook(...args));
    await assert.rejects(client.call('items/save', { body: { n: 1 } }), { code: 451, message: 'Not today' });
    hook = async () => 'no JSON';
    await assert.rejects(client.call('items/save', { body: { n: 1 } }), { code: 500 });
    hook = async () => {
      throw 'a string'; // oxlint-disable-line no-throw-literal
    };
    await assert.rejects(client.call('items/save', { body: { n: 1 } }), { code: 500, message: 'a string' });
  });
});

describe('the attempts of a call', () => {
  const flaky = (codes) =>
    defineRouter({
      items: {
        get: procedure({
          ...PUBLIC,
          http: { method: 'GET', path: '/items' },
          handler: async () => {
            const code = codes.shift();
            if (code) throw coded('Not yet', code);
            return 'done';
          },
        }),
      },
    });

  it('should each be a lifecycle of its own, for a retry and after a refresh, on packets and on an endpoint', async (t) => {
    for (const transport of [ClientWsTransport, ClientHttpTransport]) {
      const attempts = [];
      const contexts = new Set();
      const hooks = {
        onRequest: async (context) => {
          contexts.add(context);
          attempts.push(['onRequest', context.attempt, context.role]);
        },
        onResponse: async (context, head) =>
          void attempts.push(['onResponse', context.attempt, head.error?.code ?? null]),
      };
      const { url, origin } = await bootServer(t, { router: flaky([503, 401]) });
      const refresh = async () => {};
      const options = { retry: { attempts: 2, ...FAST }, refresh, hooks: defineHooks(hooks), transport };
      const client = await connectClient(t, transport === ClientWsTransport ? url : `${origin}/api`, options);
      client.use({ items: { get: { http: { method: 'GET', path: '/items' } } } });
      assert.equal(await client.api.items.get(), 'done');
      await timers.setTimeout(5);
      assert.deepEqual(attempts, [
        ['onRequest', 1, 'caller'],
        ['onResponse', 1, 503],
        ['onRequest', 2, 'caller'],
        ['onResponse', 2, 401],
        ['onRequest', 3, 'caller'],
        ['onResponse', 3, null],
      ]);
      assert.equal(contexts.size, 3);
    }
  });

  it("should not be repeated, nor refreshed, for what this side's own hook said", async (t) => {
    let refreshed = 0;
    let requests = 0;
    const code = { value: 503 };
    const hooks = {
      onRequest: async () => {
        requests++;
        throw coded('Mine', code.value);
      },
    };
    const { url } = await bootServer(t, { router: flaky([]) });
    const refresh = async () => void refreshed++;
    const client = await connectClient(t, url, { retry: { attempts: 3, ...FAST }, refresh, hooks: defineHooks(hooks) });
    await assert.rejects(client.call('items/get'), { code: 503, message: 'Mine' });
    code.value = 401;
    await assert.rejects(client.call('items/get'), { code: 401, message: 'Mine' });
    assert.deepEqual([requests, refreshed], [2, 0]);
  });
});

describe('a feed and its hooks', () => {
  const feedRouter = (state = {}) =>
    defineRouter({
      feed: {
        ticks: procedure.subscription({
          ...PUBLIC,
          async *handler(_context, args, { signal, lastEventId }) {
            state.opened?.push(lastEventId ?? null);
            const { fail = 0, wait = false } = args;
            const count = state.count ?? args.count ?? 3;
            const from = lastEventId === undefined || lastEventId === null ? 1 : Number(lastEventId) + 1;
            for (let i = from; i <= count; i++) yield tracked(String(i), { i });
            if (fail) throw coded('Over', fail);
            if (wait) await new Promise((resolve) => signal.addEventListener('abort', resolve));
          },
        }),
      },
    });
  const boot = async (t, options = {}, state = {}) => {
    const trace = [];
    const { url, server } = await bootServer(t, { router: feedRouter(state), ...options.server });
    const client = await connectClient(t, url, {
      hooks: defineHooks(recorder(trace)),
      logger: false,
      ...options.client,
    });
    client.use({ feed: { ticks: { kind: 'subscription' } } });
    const feed = (args, handlers = {}) => {
      const got = [];
      const ended = [];
      const handle = client.api.feed.ticks.subscribe(args, {
        onData: ({ i }) => void got.push(i),
        onEnd: () => void ended.push('end'),
        onError: (error) => void ended.push(error.code),
        ...handlers,
      });
      return { got, ended, handle };
    };
    return { client, server, trace, feed };
  };
  const opening = (args) => [
    ['onRequest', 'subscribe', 'feed/ticks', ['type', 'id', 'method', 'meta', 'lastEventId']],
    ['onSubscribe', 'subscribe'],
    ['preValidation', args],
    ['preHandler', args],
    ['preSerialization', args, 'args'],
    ['onSend', 'subscribe', null, true, 'args'],
  ];
  const value = ['preParsing', true, 'data'];

  it('should run the phases of a call, preParsing for every value, and give back what onSubscribe took', async (t) => {
    const { trace, feed } = await boot(t);
    const done = feed({ count: 2 });
    await waitFor(() => trace.some(([phase]) => phase === 'onUnsubscribe'));
    assert.deepEqual([done.got, done.ended], [[1, 2], ['end']]);
    const ending = [
      ['onResponse', 'end', null, null],
      ['onUnsubscribe', 'end', null],
    ];
    assert.deepEqual(trace, [...opening({ count: 2 }), value, value, ...ending]);
    trace.length = 0;
    const failed = feed({ count: 1, fail: 418 });
    await waitFor(() => trace.some(([phase]) => phase === 'onUnsubscribe'));
    assert.deepEqual([failed.got, failed.ended], [[1], [418]]);
    assert.deepEqual(trace.slice(6), [
      value,
      ['preParsing', true, 'error'],
      ['onError', 418],
      ['onResponse', 'end', 418, null],
      ['onUnsubscribe', 'end', 418],
    ]);
    trace.length = 0;
    const left = feed({ count: 1, wait: true });
    await waitFor(() => left.got.length === 1);
    assert.equal(left.handle.unsubscribe(), true);
    await timers.setTimeout(20);
    assert.deepEqual(trace.slice(7), ending);
    assert.deepEqual(left.ended, []);
  });

  it('should hand its values on in the order they came, however long a hook takes for each', async (t) => {
    let turn = 0;
    const hooks = { preParsing: async () => timers.setTimeout(turn++ === 0 ? 30 : 0) };
    const { feed } = await boot(t, { client: { hooks: defineHooks(hooks) } });
    const { got, ended } = feed({ count: 5 });
    await waitFor(() => ended.length === 1);
    assert.deepEqual([got, ended], [[1, 2, 3, 4, 5], ['end']]);
  });

  it('should fail with 413 where more of its values wait than eventOrder.limit', async (t) => {
    const hooks = { preParsing: async () => timers.setTimeout(20) };
    const { server, feed } = await boot(t, { client: { hooks: defineHooks(hooks), eventOrder: { limit: 3 } } });
    const { ended, handle } = feed({ count: 50, wait: true });
    await waitFor(() => ended.length === 1);
    assert.deepEqual([ended, handle.closed], [[413], true]);
    await waitFor(() => [...server.rpc.clients][0].subscriptions.size === 0, 'the server was never told');
  });

  it('should end the attempt that is open now where its values overflow after a reconnect', async (t) => {
    const state = { count: 2 };
    let isSlow = false;
    const failed = [];
    const hooks = {
      preParsing: async (_context, _raw, extra) =>
        extra.part === 'data' && isSlow ? timers.setTimeout(20) : undefined,
      onError: async ({ attempt }, { code }) => void failed.push([attempt, code]),
    };
    const { server, feed } = await boot(
      t,
      { client: { hooks: defineHooks(hooks), reconnect: FAST, eventOrder: { limit: 2 } } },
      state,
    );
    const { got, ended } = feed({ wait: true });
    await waitFor(() => got.length === 2);
    // Resumed on the next connection, the feed has more to say than may wait.
    isSlow = true;
    state.count = 40;
    for (const connected of server.rpc.clients) connected.close();
    await waitFor(() => ended.length === 1);
    assert.deepEqual([ended, failed], [[413], [[2, 413]]]);
  });

  it('should end one a hook refused as failed, before the server hears of it', async (t) => {
    const state = { opened: [] };
    const hooks = {
      onRequest: async () => {
        throw coded('No feeds', 409);
      },
    };
    const { feed } = await boot(t, { client: { hooks: defineHooks(hooks) } }, state);
    const { ended, handle } = feed({});
    await waitFor(() => ended.length === 1);
    assert.deepEqual([ended, handle.closed, state.opened], [[409], true, []]);
  });

  it('should open as another attempt after a reconnect, from where it was', async (t) => {
    const state = { opened: [] };
    const attempts = [];
    const hooks = {
      onRequest: async ({ attempt }, head) => void attempts.push(['onRequest', attempt, head.lastEventId]),
      onRequestAbort: async ({ attempt }) => void attempts.push(['onRequestAbort', attempt]),
      onUnsubscribe: async ({ attempt }) => void attempts.push(['onUnsubscribe', attempt]),
    };
    const { client, server, feed } = await boot(t, { client: { hooks: defineHooks(hooks), reconnect: FAST } }, state);
    const { got } = feed({ count: 2, wait: true });
    await waitFor(() => got.length === 2);
    const back = new Promise((resolve) => client.on('reconnect', resolve));
    for (const connected of server.rpc.clients) connected.close();
    await back;
    await waitFor(() => state.opened.length === 2);
    assert.deepEqual(state.opened, [null, '2']);
    assert.deepEqual(attempts, [
      ['onRequest', 1, null],
      ['onRequestAbort', 1],
      ['onUnsubscribe', 1],
      ['onRequest', 2, '2'],
    ]);
  });

  it('should open again behind a refresh, and iterate() like any other', async (t) => {
    let refused = 1;
    const router = defineRouter({
      feed: {
        ticks: procedure.subscription({
          ...PUBLIC,
          async *handler() {
            if (refused-- > 0) throw coded('Expired', 401);
            yield { i: 1 };
          },
        }),
      },
    });
    const attempts = [];
    const hooks = { onRequest: async ({ attempt }) => void attempts.push(attempt) };
    const { client } = await boot(t, {
      server: { router },
      client: { hooks: defineHooks(hooks), refresh: async () => {} },
    });
    const got = [];
    for await (const { i } of client.api.feed.ticks.iterate({})) got.push(i);
    assert.deepEqual([got, attempts], [[1], [1, 2]]);
  });
});

describe('the events and asks of a client', () => {
  const boot = async (t, options = {}) => {
    const heard = [];
    const router = defineRouter({
      room: {
        say: procedure({ ...PUBLIC, handler: async (context, { name, data }) => context.client.sendEvent(name, data) }),
        ask: procedure({
          ...PUBLIC,
          handler: async (context, { name, data }) =>
            context.client.ask(name, data, { timeout: 1000 }).then(
              (answer) => ({ answer }),
              ({ code, message }) => ({ code, message }),
            ),
        }),
        on: { note: procedure({ ...PUBLIC, handler: async (_context, data) => void heard.push(data) }) },
      },
    });
    const { url, server } = await bootServer(t, { router });
    const client = await connectClient(t, url, { logger: false, ...options });
    client.use({ room: { say: {}, ask: {} } });
    return { client, server, heard };
  };
  const isEvent = (context) => context.role === 'handler' || context.method === 'room/note';

  it('should pass what the client sends and what it hears', async (t) => {
    const trace = [];
    const { client, heard } = await boot(t, { hooks: defineHooks(recorder(trace, isEvent)) });
    client.sendEvent('room/note', { n: 1 });
    await waitFor(() => heard.length === 1);
    await timers.setTimeout(5);
    assert.deepEqual(trace, [
      ['onRequest', 'event', 'room/note', ['type', 'id', 'method', 'meta']],
      ['preValidation', { n: 1 }],
      ['preHandler', { n: 1 }],
      ['preSerialization', { n: 1 }, 'data'],
      ['onSend', 'event', null, true, 'data'],
      ['onResponse', 'event', null, null],
    ]);
    trace.length = 0;
    const got = [];
    client.api.room.on('news', (data) => void got.push(data));
    await client.api.room.say({ name: 'room/news', data: { n: 2 } });
    await waitFor(() => over(trace));
    assert.deepEqual(got, [{ n: 2 }]);
    assert.deepEqual(trace, [
      ['onRequest', 'event', 'room/news', ['type', 'id', 'method', 'meta']],
      ['preParsing', true, 'data'],
      ['preValidation', { n: 2 }],
      ['preHandler', { n: 2 }],
      ['onResponse', 'event', null, null],
    ]);
  });

  it('should pass an ask as the call it is for this side: answered, refused, or with nobody to answer', async (t) => {
    const trace = [];
    const hooks = recorder(trace, ({ role }) => role === 'handler');
    const { client } = await boot(t, { hooks: defineHooks(hooks) });
    const unhandled = [];
    client.on('unhandled-event', ({ name, data }) => void unhandled.push([name, data]));
    const ask = (data) => client.api.room.ask({ name: 'room/q', data });
    client.respond('room/q', async ({ n }) => {
      if (n === 0) throw coded('Zero', 409);
      return { n: n + 1 };
    });
    assert.deepEqual(await ask({ n: 1 }), { answer: { n: 2 } });
    await waitFor(() => over(trace));
    const accepted = (data) => [
      ['onRequest', 'event', 'room/q', ['type', 'id', 'method', 'meta']],
      ['preParsing', true, 'data'],
      ['preValidation', data],
      ['preHandler', data],
    ];
    assert.deepEqual(trace, [
      ...accepted({ n: 1 }),
      ['preSerialization', { n: 2 }, 'result'],
      ['onSend', 'callback', null, true, 'result'],
      ['onResponse', 'callback', null, { n: 2 }],
    ]);
    trace.length = 0;
    const refusal = (code) => [
      ['onError', code],
      ['onSend', 'callback', code, true, 'error'],
      ['onResponse', 'callback', code, null],
    ];
    assert.deepEqual(await ask({ n: 0 }), { code: 409, message: 'Zero' });
    await waitFor(() => over(trace));
    assert.deepEqual(trace, [...accepted({ n: 0 }), ...refusal(409)]);
    trace.length = 0;
    client.unrespond('room/q');
    assert.equal((await ask({ n: 3 })).code, 501);
    await waitFor(() => over(trace));
    assert.deepEqual(trace, [accepted()[0], ...refusal(501)]);
    assert.deepEqual(unhandled, [['room/q', { n: 3 }]]);
  });

  it("should let an ask's hooks rewrite the answer and the error, and keep an error a hook throws on", async (t) => {
    const { client } = await boot(t, { hooks: defineHooks() });
    const ask = (data) => client.api.room.ask({ name: 'room/q', data });
    client.respond('room/q', async ({ n }) => {
      if (n === 0) throw coded('Zero', 409);
      return { n };
    });
    let onSend = async (_context, head, payload) =>
      head.error ? JSON.stringify({ message: 'Hidden', code: 400 }) : payload.replace('1', '10');
    client.addHook('onSend', async (context, ...rest) =>
      context.role === 'handler' ? onSend(context, ...rest) : undefined,
    );
    assert.deepEqual(await ask({ n: 1 }), { answer: { n: 10 } });
    assert.deepEqual(await ask({ n: 0 }), { code: 400, message: 'Hidden' });
    onSend = async () => {
      throw new Error('a secret');
    };
    const { code, message } = await ask({ n: 0 });
    assert.deepEqual([code, message.includes('secret')], [500, false]);
  });

  const delays = { 1: 30, 2: 0, 3: 10 };
  const slow = async (_context, data) => timers.setTimeout(delays[data.n] ?? 0);
  const order = async (t, eventOrder, names) => {
    const { client, heard } = await boot(t, {
      eventOrder,
      hooks: defineHooks({ preHandler: async (c, d) => isEvent(c) && slow(c, d) }),
    });
    const got = [];
    for (const name of new Set(names)) client.api.room.on(name, ({ n }) => void got.push(n));
    for (let i = 0; i < names.length; i++) client.sendEvent('room/note', { n: i + 1 });
    await waitFor(() => heard.length === names.length);
    await Promise.all(names.map((name, i) => client.call('room/say', { name: `room/${name}`, data: { n: i + 1 } })));
    await waitFor(() => got.length === names.length);
    return { out: heard.map(({ n }) => n), in: got };
  };

  it('should go in the order eventOrder says, each way', async (t) => {
    const names = ['a', 'b', 'a'];
    assert.deepEqual(await order(t, undefined, names), { out: [1, 2, 3], in: [1, 2, 3] });
    assert.deepEqual(await order(t, 'none', names), { out: [2, 3, 1], in: [2, 3, 1] });
    assert.deepEqual(await order(t, { in: 'event', out: 'none' }, names), { out: [2, 3, 1], in: [2, 1, 3] });
    const byName = (name) => (name === 'room/b' ? null : name);
    assert.deepEqual(await order(t, byName, names), { out: [1, 2, 3], in: [2, 1, 3] });
    await assert.rejects(boot(t, { eventOrder: 'some', hooks: defineHooks() }), /eventOrder must be/);
  });

  it('should drop an event past the limit, and say so', async (t) => {
    const log = logRecorder();
    const eventOrder = { out: 'all', limit: 2, drop: 'old' };
    const hooks = { onRequest: async (context) => isEvent(context) && timers.setTimeout(10) };
    const { client, heard } = await boot(t, { eventOrder, hooks: defineHooks(hooks), logger: log.writer });
    for (let n = 1; n <= 5; n++) client.sendEvent('room/note', { n });
    await waitFor(() => heard.length === 3);
    assert.deepEqual(
      heard.map(({ n }) => n),
      [1, 4, 5],
    );
    const said = log.all('events.dropped').map(({ level, dropped }) => [level, dropped]);
    assert.deepEqual(said[0], ['warn', 1]);
  });

  it('should not hold the events of the next connection behind a hook of the one before', async (t) => {
    let isStuck = true;
    const hooks = { onRequest: async (context) => isEvent(context) && isStuck && new Promise(() => {}) };
    const { client, server, heard } = await boot(t, { hooks: defineHooks(hooks), reconnect: FAST });
    client.sendEvent('room/note', { n: 1 });
    client.sendEvent('room/note', { n: 2 });
    const back = new Promise((resolve) => client.on('reconnect', resolve));
    for (const connected of server.rpc.clients) connected.close();
    await back;
    isStuck = false;
    client.sendEvent('room/note', { n: 3 });
    await waitFor(() => heard.length === 1);
    assert.deepEqual(heard, [{ n: 3 }]);
  });

  it('should tell the sender of an event a hook refused, and send an unreliable one past the queue', async (t) => {
    const { client, heard } = await boot(t, {
      hooks: defineHooks({
        onRequest: async (context, _head, extra) => {
          if (extra.args.n === 1) await timers.setTimeout(20);
          if (extra.args.n === 0) throw coded('Not this one', 400);
        },
      }),
    });
    const errors = [];
    client.on('error', (error) => void errors.push(error.message));
    client.sendEvent('room/note', { n: 0 });
    client.sendEvent('room/note', { n: 1 });
    client.sendEvent('room/note', { n: 2 }, { unreliable: true });
    await waitFor(() => heard.length === 2);
    assert.deepEqual(
      heard.map(({ n }) => n),
      [2, 1],
    );
    assert.deepEqual(errors, ['Not this one']);
    client.close();
    await waitFor(() => !client.active);
    assert.throws(() => client.sendEvent('room/note', { n: 3 }), { code: 'ALX_ERR_CLOSED' });
  });
});

describe('onConnect and onDisconnect of a client', () => {
  const router = () =>
    defineRouter({
      app: {
        config: procedure({ ...PUBLIC, handler: async () => ({ theme: 'dark' }) }),
        feed: procedure.subscription({
          ...PUBLIC,
          async *handler(_context, _args, { signal }) {
            yield 1;
            await new Promise((resolve) => signal.addEventListener('abort', resolve));
          },
        }),
      },
    });

  it('should be waited for by connect(), and by the feeds of a reconnect', async (t) => {
    const { url, server } = await bootServer(t, { router: router() });
    const seen = [];
    let config = null;
    const hooks = {
      onConnect: async (client, info) => {
        seen.push(['onConnect', info]);
        config = await client.call('app/config');
        await timers.setTimeout(10);
        seen.push(['ready']);
      },
      onDisconnect: async (_client, info) => void seen.push(['onDisconnect', info]),
      onRequest: async (_context, head) => void seen.push([head.type]),
    };
    const client = await connectClient(t, url, { hooks: defineHooks(hooks), reconnect: FAST, logger: false });
    assert.deepEqual(config, { theme: 'dark' });
    client.on('open', () => void seen.push(['open']));
    client.on('close', () => void seen.push(['close']));
    client.use({ app: { feed: { kind: 'subscription' } } });
    let values = 0;
    client.api.app.feed.subscribe({}, { onData: () => void values++ });
    await waitFor(() => values === 1);
    seen.length = 0;
    for (const connected of server.rpc.clients) connected.close();
    await waitFor(() => values === 2);
    assert.deepEqual(seen, [
      ['close'],
      ['onDisconnect', { reconnecting: true }],
      ['onConnect', { reconnected: true, attempts: 1 }],
      ['call'],
      ['ready'],
      ['open'],
      ['subscribe'],
    ]);
    seen.length = 0;
    client.close();
    await waitFor(() => seen.length === 2);
    assert.deepEqual(seen.at(-1), ['onDisconnect', { reconnecting: false }]);
  });

  it('should cost the connection nothing where it throws or takes too long', async (t) => {
    const { url } = await bootServer(t, { router: router() });
    const log = logRecorder();
    const hooks = {
      onConnect: [
        () => {
          throw new Error('at once');
        },
        () => new Promise(() => {}),
      ],
    };
    const client = await connectClient(t, url, { hooks: defineHooks(hooks), connectTimeout: 50, logger: log.writer });
    assert.equal(client.active, true);
    assert.deepEqual(await client.call('app/config'), { theme: 'dark' });
    assert.deepEqual(
      log.all('hook.error').map(({ phase }) => phase),
      ['onConnect', 'onConnect'],
    );
  });
});

describe('one function at both ends', () => {
  it('should be called alike, told apart by its role', async (t) => {
    const seen = [];
    const hooks = defineHooks({
      onRequest: async (context, head) => void seen.push([context.role, context.method, head.type, context.state]),
      onResponse: async (context, head) => void seen.push([context.role, head.type, head.error ?? null]),
    });
    const { url } = await bootServer(t, { router: itemsRouter(), hooks });
    const client = await connectClient(t, url, { hooks });
    await client.call('items/save', { body: { n: 1 } });
    await waitFor(() => seen.length === 4);
    assert.deepEqual(seen, [
      ['caller', 'items/save', 'call', {}],
      ['handler', 'items/save', 'call', {}],
      ['handler', 'callback', null],
      ['caller', 'callback', null],
    ]);
  });

  it("should run in a page's bundle", async (t) => {
    const page = await browserBuild();
    const trace = [];
    const { url } = await bootServer(t, { router: itemsRouter() });
    const options = { hooks: page.defineHooks(recorder(trace)), heartbeat: false, reconnect: false };
    const client = await page.WrpcClient.connect(url, options);
    t.after(() => void client.close());
    assert.deepEqual(await client.call('items/save', { body: { n: 1 } }), { n: 1 });
    await waitFor(() => over(trace));
    assert.deepEqual(
      trace.map(([phase]) => phase),
      ['onRequest', 'preValidation', 'preHandler', 'preSerialization', 'onSend', 'preParsing', 'onResponse'],
    );
  });

  it('should refuse a phase that does not exist, and what is no function', () => {
    const config = (message) => ({ code: 'ALX_ERR_CONFIG', message });
    assert.throws(() => defineHooks({ onRequets: async () => {} }), config(/unknown hook phase 'onRequets'/));
    assert.throws(() => defineHooks({ onRequest: 1 }), config(/hooks\.onRequest must be a function/));
    const transport = new ClientHttpTransport('http://127.0.0.1:1');
    const client = new WrpcClient('http://127.0.0.1:1', transport, { hooks: defineHooks() });
    assert.throws(() => client.addHook('nope', () => {}), config(/unknown hook phase 'nope'/));
    assert.throws(() => client.addHook('onSend', null), config(/must be a function/));
    assert.equal(
      client.addHook('onSend', () => {}),
      client,
    );
  });
});

// The hooks of a client are a subpath's own, handed over as a value: what
// only they run is refused without them, and not ignored.
describe('defineHooks', () => {
  const needed = (name) => ({
    code: 'ALX_ERR_CONFIG',
    message: new RegExp(`${name} needs (a client with )?hooks: defineHooks\\(\\{ … \\}\\) \\('@alexify/wrpc/hooks'\\)`),
  });

  it('should be what a client takes, and nothing else', async () => {
    const connecting = (options) => WrpcClient.connect('ws://127.0.0.1:1', { logger: false, ...options });
    for (const hooks of [{ onRequest: async () => {} }, {}, () => {}, 'hooks', true]) {
      await assert.rejects(connecting({ hooks }), needed('options.hooks'));
    }
    const alone = {
      preAuthorize: () => true,
      authorize: () => true,
      principal: { id: 'ada' },
      eventOrder: 'none',
      observerTimeout: 10,
    };
    for (const name of Object.keys(alone)) {
      await assert.rejects(connecting({ [name]: alone[name] }), needed(`options.${name}`));
    }
    const client = new WrpcClient('http://127.0.0.1:1', new ClientHttpTransport('http://127.0.0.1:1'));
    assert.throws(() => client.addHook('onSend', () => {}), needed('addHook'));
  });

  it('should be what the clients of a peer take, refused at construction', () => {
    const fake = createFakeRtc();
    const options = { signaler: new FakeSignalHub().signaler('a'), rtc: fake.adapter, logger: false };
    assert.throws(
      () => new WrpcPeer({ ...options, client: { hooks: { onRequest: async () => {} } } }),
      needed('options.hooks'),
    );
    fake.world.close();
  });

  it('should keep the clients of one value apart, and the value as it was made', async (t) => {
    const { url } = await bootServer(t, { router: itemsRouter() });
    const heard = [];
    const given = { onRequest: [async (context) => void heard.push(context.client)] };
    const hooks = defineHooks(given);
    given.onRequest.push(async () => void heard.push('added to the list it was made of'));
    const first = await connectClient(t, url, { hooks });
    const second = await connectClient(t, url, { hooks });
    first.addHook('onRequest', async () => void heard.push('added to the first'));
    await second.call('items/save', { body: { n: 1 } });
    assert.deepEqual(heard, [second]);
    heard.length = 0;
    await first.call('items/save', { body: { n: 1 } });
    assert.deepEqual(heard, [first, 'added to the first']);
    assert.ok(Object.isFrozen(hooks) && Object.isFrozen(hooks.phases));
  });

  // A server takes the phases as they are, too.
  it('should mean to a host and to a router what the bare phases do', async (t) => {
    const phasesOf = async (wrap) => {
      const seen = [];
      const at = (level) => wrap({ onRequest: async () => void seen.push(level) });
      const units = { items: { save: procedure({ ...PUBLIC, handler: async () => 1 }) } };
      const { url } = await bootServer(t, { router: defineRouter(units, { hooks: at('router') }), hooks: at('host') });
      const client = await connectClient(t, url);
      await client.call('items/save');
      return seen;
    };
    assert.deepEqual(await phasesOf((phases) => phases), ['host', 'router']);
    assert.deepEqual(await phasesOf(defineHooks), ['host', 'router']);
  });
});
