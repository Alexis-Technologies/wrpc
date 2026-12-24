'use strict';

// A declared route on fastify is the procedure's call like any other: the
// lifecycle contract (tests/rpc/lifecycle-contract.js) over both of its
// ways in, and what fastify's own hooks see around it.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const timers = require('node:timers/promises');

const { defineRouter, procedure, WrpcClient } = require('../../index.js');
const { wrpcFastify } = require('../../src/adapters/fastify.js');
const { waitFor } = require('../helpers/server.js');
const { runLifecycleContract, outcomeOf } = require('../rpc/lifecycle-contract.js');
const { runHostileHooksContract } = require('../rpc/hostile-hooks-contract.js');
const { runRightsContract } = require('../rpc/rights-contract.js');
const { optional, requireUws } = require('./boots.js');

const uws = requireUws();
const fastify = optional('fastify');
const fastifyUws = optional('fastify-uws');
const noFastify = fastify ? false : 'fastify unavailable';
const noUws = fastify && fastifyUws && uws ? false : 'fastify-uws / uWebSockets.js unavailable';

const JSON_TYPE = { 'content-type': 'application/json' };
const PUBLIC = Object.freeze({ access: 'public' });

const boot = async (t, options, { uws: onUws = false, setup = null } = {}) => {
  const app = fastify({ logger: false, ...(onUws ? { serverFactory: fastifyUws.serverFactory } : {}) });
  t.after(() => app.close());
  if (setup) await setup(app);
  await app.register(wrpcFastify, { logger: false, ...options });
  await app.listen({ host: '127.0.0.1', port: 0 });
  return { app, origin: `http://127.0.0.1:${app.server.address().port}` };
};
const post = async (url, body, init = {}) => {
  const res = await fetch(url, { method: 'POST', headers: JSON_TYPE, body, ...init });
  const text = await res.text();
  return { status: res.status, headers: res.headers, body: text === '' ? undefined : JSON.parse(text) };
};
const given = (call) => {
  const controller = new AbortController();
  return { settled: outcomeOf(call({ signal: controller.signal })), cancel: () => controller.abort() };
};

const carriers = (onUws) => ({
  'a packet': {
    bytes: false,
    async open(t, options) {
      const { origin } = await boot(t, options, { uws: onUws });
      const call = async (name, args, init) => {
        const text = `{"type":"call","id":"1","method":"life/${name}","args":${args}}`;
        const { body } = await post(`${origin}/api`, text, init);
        return body.error ? { code: body.error.code } : { value: body.result };
      };
      const argsOf = (body) => JSON.stringify({ params: {}, query: {}, body });
      return {
        call: (name, body) => call(name, argsOf(body)),
        cancel: (name) => given((init) => call(name, argsOf({}), init)),
      };
    },
  },
  'its own route': {
    bytes: false,
    via: 'rest',
    part: 'body',
    async open(t, options) {
      const { origin } = await boot(t, options, { uws: onUws });
      const call = async (name, text, init) => {
        const { status, body } = await post(`${origin}/api/life/${name}`, text, init);
        return status === 200 ? { value: body } : { code: status };
      };
      return {
        call: (name, body) => call(name, JSON.stringify(body)),
        broken: (name) => call(name, '{"n":'),
        cancel: (name) => given((init) => call(name, '{}', init)),
      };
    },
  },
});

describe('the lifecycle of a call on fastify', () => {
  for (const [name, carrier] of Object.entries(carriers(false))) {
    describe(`as ${name}`, () => {
      runLifecycleContract({ ...carrier, caseOptions: { skip: noFastify } });
      runHostileHooksContract({ ...carrier, caseOptions: { skip: noFastify } });
      runRightsContract({ ...carrier, caseOptions: { skip: noFastify } });
    });
  }
  for (const [name, carrier] of Object.entries(carriers(true))) {
    describe(`as ${name}, over uWebSockets.js`, () => {
      runLifecycleContract({ ...carrier, caseOptions: { skip: noUws } });
      runHostileHooksContract({ ...carrier, caseOptions: { skip: noUws } });
      runRightsContract({ ...carrier, caseOptions: { skip: noUws } });
    });
  }
});

describe('a route of fastify and the hooks around it', () => {
  const caseOptions = { skip: noFastify };
  const APP_PHASES = [
    'onRequest',
    'preParsing',
    'preValidation',
    'preHandler',
    'preSerialization',
    'onSend',
    'onResponse',
  ];
  // fastify reads the arity of a hook that answers a promise.
  const appHooks = (trace) => (app) => {
    for (const phase of APP_PHASES) {
      const shaping = phase === 'preParsing' || phase === 'preSerialization' || phase === 'onSend';
      const passing = async (_request, _reply, payload) => {
        trace.push(`app.${phase}`);
        return payload;
      };
      app.addHook(phase, shaping ? passing : async () => void trace.push(`app.${phase}`));
    }
  };
  const item = (options) =>
    defineRouter({ items: { save: procedure({ ...PUBLIC, http: { method: 'POST', path: '/items' }, ...options }) } });

  it(
    "should run the application's hooks first and wRPC's behind them, as a packet and as a route",
    caseOptions,
    async (t) => {
      const trace = [];
      const mark = (phase) => async () => void trace.push(phase);
      const hooks = Object.fromEntries(
        ['onRequest', 'preValidation', 'preHandler', 'onSend', 'onResponse'].map((p) => [p, mark(p)]),
      );
      const router = item({ ...hooks, handler: async (_context, { body }) => body });
      const { origin } = await boot(t, { router }, { setup: appHooks(trace) });
      const own = ['onRequest', 'preValidation', 'preHandler', 'onSend', 'onResponse'];
      const before = ['app.onRequest', 'app.preParsing', 'app.preValidation', 'app.preHandler'];
      const sorted = (list) => list.toSorted();
      const args = { params: {}, query: {}, body: { n: 1 } };
      const packet = JSON.stringify({ type: 'call', id: '1', method: 'items/save', args });
      for (const [url, body] of [
        ['/api', packet],
        ['/api/items', '{"n":1}'],
      ]) {
        trace.length = 0;
        await post(origin + url, body);
        await waitFor(() => trace.includes('app.onResponse') && trace.includes('onResponse'));
        assert.deepEqual(trace.slice(0, 8), [...before, ...own.slice(0, 4)], url);
        assert.deepEqual(sorted(trace.slice(8)), sorted(['app.onSend', 'app.onResponse', 'onResponse']), url);
      }
    },
  );

  // What a handler lets through may be anybody's: the SDK of a store, an HTTP
  // client. Its status is of another conversation, and its text too.
  it(
    "should take a statusCode from a hook, and from a handler's error only where it is meant",
    caseOptions,
    async (t) => {
      const errors = {
        foreign: { statusCode: 401, code: 'AccessDenied' },
        exposed: { statusCode: 404, expose: true },
        framework: { statusCode: 409, code: 'FST_MINE' },
        coded: { statusCode: 401, code: 410 },
      };
      const throwing = (options) => async () => {
        throw Object.assign(new Error('arn:aws:iam::1:role/api'), options);
      };
      const units = {};
      for (const [name, options] of Object.entries(errors)) {
        const http = { method: 'POST', path: `/${name}` };
        units[name] = procedure({ ...PUBLIC, http, handler: throwing(options) });
        units[`${name}Feed`] = procedure.subscription({
          ...PUBLIC,
          handler: async function* () {
            yield 1;
            await throwing(options)();
          },
        });
        units[`${name}Hook`] = procedure({
          ...PUBLIC,
          http: { method: 'POST', path: `/${name}-hook` },
          preValidation: throwing(options),
          handler: async () => 1,
        });
      }
      const { origin } = await boot(t, { router: defineRouter({ u: units }) });
      const client = await WrpcClient.connect(`${origin.replace('http', 'ws')}/api`, { reconnect: false });
      t.after(() => void client.close());
      await client.load('u');
      const said = ({ code, message }) => [code, message === 'arn:aws:iam::1:role/api'];
      const seen = {};
      for (const name of Object.keys(errors)) {
        const call = said(await client.api.u[name]({}).catch((error) => error));
        const route = await post(`${origin}/api/${name}`, '{}');
        assert.deepEqual([route.status, said(route.body)], [call[0], call], `${name}: a route answers as a call`);
        const feed = await new Promise((resolve) => client.api.u[`${name}Feed`].subscribe({}, { onError: resolve }));
        assert.deepEqual(said(feed), call, `${name}: a feed ends as a call`);
        const hooked = said(await client.api.u[`${name}Hook`]({}).catch((error) => error));
        seen[name] = { handler: call, hook: hooked };
      }
      assert.deepEqual(seen, {
        foreign: { handler: [500, false], hook: [401, true] },
        exposed: { handler: [404, true], hook: [404, true] },
        framework: { handler: [409, true], hook: [409, true] },
        coded: { handler: [410, true], hook: [410, true] },
      });
    },
  );

  it('should answer an error with a code HTTP does not have, in either format', caseOptions, async (t) => {
    const error = () => Object.assign(new Error('Mine'), { code: 1001 });
    const router = () =>
      item({
        handler: async () => {
          throw error();
        },
      });
    for (const restErrors of ['wrpc', 'app']) {
      const { origin } = await boot(t, { router: router(), restErrors });
      const { status } = await post(`${origin}/api/items`, '{}');
      assert.equal(status, 500, restErrors);
    }
  });

  it(
    'should run what a route used to leave out: input, args a hook replaced, callMeta, a signal',
    caseOptions,
    async (t) => {
      const seen = {};
      const router = item({
        input: ({ body }) => {
          if (body.n < 0) throw new Error('n must not be negative');
          return { body: { n: Number(body.n) } };
        },
        preHandler: async (_context, args) => void (args.body = { ...args.body, added: true }),
        handler: async (context, { body }) => {
          seen.meta = { ...context.callMeta };
          seen.signal = context.signal instanceof AbortSignal;
          return body;
        },
      });
      const { app, origin } = await boot(t, { router });
      const headers = { ...JSON_TYPE, 'x-wrpc-meta-trace': 't1' };
      const ok = await post(`${origin}/api/items`, '{"n":"1"}', { headers });
      assert.deepEqual(ok.body, { n: 1, added: true });
      assert.deepEqual(seen, { meta: { trace: 't1' }, signal: true });
      const refused = await post(`${origin}/api/items`, '{"n":-1}');
      assert.deepEqual([refused.status, refused.body.message], [400, 'Invalid arguments: n must not be negative']);
      // A draining host takes no new call, whichever way it comes.
      await app.wrpc.drain(1);
      assert.equal((await post(`${origin}/api/items`, '{"n":1}')).status, 503);
    },
  );

  it(
    'should answer a string and a null as JSON, which is what a client of the endpoint reads',
    caseOptions,
    async (t) => {
      const router = item({ handler: async (_context, { body }) => body.answer });
      const { origin } = await boot(t, { router });
      const client = await WrpcClient.connect(`${origin}/api`, { reconnect: false });
      t.after(() => void client.close());
      await client.load('items');
      for (const answer of ['plain', '', null, 7]) {
        assert.equal(await client.api.items.save({ body: { answer } }), answer);
      }
    },
  );

  it("should let no broken body past the application's hooks, nor run anything for one", caseOptions, async (t) => {
    // A body a preParsing hook opens is no JSON to fastify: refused by its
    // parser, it would never have met the hook that asks who sent it.
    for (const raw of [false, true]) {
      const ran = [];
      const guard = (app) =>
        app.addHook('preValidation', async (request) => {
          if (request.headers.authorization === 'Bearer t') return;
          throw Object.assign(new Error('who are you'), { statusCode: 401 });
        });
      const open = async (_context, text) => {
        ran.push('preParsing');
        return Buffer.from(text.toString(), 'base64').toString();
      };
      const router = item({
        ...(raw ? { preParsing: open } : {}),
        handler: async (_context, { body }) => {
          ran.push('handler');
          return body;
        },
      });
      const { origin } = await boot(t, { router }, { setup: guard });
      const url = `${origin}/api/items`;
      const sealed = Buffer.from('{"n":1}').toString('base64');
      const signed = { headers: { ...JSON_TYPE, authorization: 'Bearer t' } };
      assert.equal((await post(url, sealed)).status, raw ? 401 : 400);
      assert.deepEqual(ran, []);
      const known = await post(url, sealed, signed);
      assert.deepEqual(
        [known.status, known.body],
        raw ? [200, { n: 1 }] : [400, { message: 'Bad Request', code: 400 }],
      );
      assert.deepEqual(ran, raw ? ['preParsing', 'handler'] : []);
    }
  });

  // An application that forces a field of a body in its own preValidation is
  // guarding it: a preParsing hook that only looks must not undo that.
  const forcing = (app) =>
    app.addHook('preValidation', async (request) => {
      const { body } = request;
      for (const packet of Array.isArray(body) ? body : [body]) {
        if (packet?.args?.body) packet.args.body.role = 'user';
        else if (packet && 'role' in packet) packet.role = 'user';
      }
    });
  const asked = { role: 'admin', n: 1 };
  const forced = { role: 'user', n: 1 };

  it(
    "should take a body as the application's hooks left it, whatever a preParsing hook reads",
    caseOptions,
    async (t) => {
      const seen = [];
      const looks = async (_context, raw, extra) => void seen.push([extra.part, raw.toString()]);
      const whole = (_context, raw) => raw;
      for (const [name, options] of Object.entries({
        none: {},
        looks: { preParsing: looks },
        whole: { preParsing: whole },
      })) {
        const router = item({ ...options, handler: async (_context, args) => args.body ?? args });
        const { origin } = await boot(t, { router }, { setup: forcing });
        const args = { params: {}, query: {}, body: asked };
        const packet = { type: 'call', id: '1', method: 'items/save', args };
        const send = async (path, body) => (await post(origin + path, JSON.stringify(body))).body;
        assert.deepEqual(await send('/api/items', asked), forced, `${name}: its route`);
        assert.deepEqual((await send('/api/items/save', asked)).result, forced, `${name}: the conventional endpoint`);
        assert.deepEqual((await send('/api', packet)).result, forced, `${name}: a packet`);
        const batch = await send('/api', [packet, { ...packet, id: '2' }]);
        assert.deepEqual(
          batch.map(({ result }) => result),
          [forced, forced],
          `${name}: a batch`,
        );
      }
      // The hook is still handed what arrived.
      const args = JSON.stringify({ params: {}, query: {}, body: asked });
      assert.deepEqual(seen, [
        ['body', JSON.stringify(asked)],
        ['body', JSON.stringify(asked)],
        ['args', args],
        ['args', args],
        ['args', args],
      ]);
    },
  );

  it('should take the word of a preParsing hook that answers another body', caseOptions, async (t) => {
    const reads = [];
    const open = async (_context, raw) => {
      const { sealed } = JSON.parse(raw.toString());
      return Buffer.from(sealed, 'base64').toString();
    };
    const router = item({
      preParsing: open,
      handler: async (_context, { body }) => {
        reads.push(body);
        return body;
      },
    });
    const { origin } = await boot(t, { router }, { setup: forcing });
    const sealed = Buffer.from(JSON.stringify(asked)).toString('base64');
    assert.deepEqual((await post(`${origin}/api/items`, JSON.stringify({ sealed }))).body, asked);
    assert.deepEqual(reads, [asked]);
  });

  it('should read a JSON body of codec.rest as the application left it', caseOptions, async (t) => {
    const rest = {
      contentType: 'application/json',
      encode: (value) => JSON.stringify({ value }),
      decode: (bytes) => JSON.parse(bytes.toString()).value,
    };
    const codec = { encode: JSON.stringify, decode: JSON.parse, rest };
    const router = item({ handler: async (_context, { body }) => body });
    const setup = (app) =>
      app.addHook('preValidation', async (request) => {
        request.body.value.role = 'user';
      });
    const { origin } = await boot(t, { router, codec }, { setup });
    const { body } = await post(`${origin}/api/items`, JSON.stringify({ value: asked }));
    assert.deepEqual(body, { value: forced });
  });

  it(
    'should hand preParsing the bytes as they arrived, null for none, and hold them to the body limit',
    caseOptions,
    async (t) => {
      const seen = [];
      const preParsing = async (_context, body, extra) => void seen.push([body?.toString() ?? null, extra.format]);
      const router = item({ preParsing, handler: async (_context, { body }) => body ?? 'none' });
      const { origin } = await boot(
        t,
        { router },
        {
          setup: (app) =>
            void app.addContentTypeParser('text/csv', { parseAs: 'string' }, async (_request, text) => text.split(',')),
        },
      );
      const url = `${origin}/api/items`;
      assert.deepEqual((await post(url, '{ "n": 1.0 }')).body, { n: 1 });
      assert.deepEqual((await post(url, undefined, { headers: {} })).body, 'none');
      // An empty JSON body is fastify's to refuse; the call says so.
      assert.equal((await post(url, '')).status, 400);
      // What a parser of the application's read has no text to hand on.
      assert.deepEqual((await post(url, 'a,b', { headers: { 'content-type': 'text/csv' } })).body, ['a', 'b']);
      assert.deepEqual(seen, [
        ['{ "n": 1.0 }', 'json'],
        [null, 'json'],
        [null, 'json'],
        [null, 'parsed'],
      ]);
      const small = await fastify({ logger: false, bodyLimit: 16 });
      t.after(() => small.close());
      await small.register(wrpcFastify, { router, logger: false });
      const big = await small.inject({ method: 'POST', url: '/api/items', payload: { pad: 'x'.repeat(64) } });
      assert.deepEqual([big.statusCode, big.json().code], [413, 413]);
    },
  );

  it(
    "should hand the application its own error under restErrors 'app', past wRPC's onError and onResponse",
    caseOptions,
    async (t) => {
      const phases = [];
      const boom = Object.freeze(Object.assign(new Error('frozen'), { code: 402 }));
      const own = Object.assign(new Error('mine'), { code: 409, field: 'kept' });
      const router = item({
        onError: async (_context, error) => void phases.push(['onError', error.code]),
        onSend: async () => void phases.push(['onSend']),
        onResponse: async (_context, head) => void phases.push(['onResponse', head.error?.code]),
        handler: async (context, { body }) => {
          context.http.setHeader('X-Trace', 't1');
          context.http.setHeader('Content-Type', 'text/csv');
          if (body.frozen) throw boom;
          throw own;
        },
      });
      const caught = [];
      const setup = (app) =>
        void app.setErrorHandler((error, _request, reply) => {
          caught.push(error);
          reply.code(error.statusCode ?? 500).send({ oops: error.message });
        });
      const { origin } = await boot(t, { router, restErrors: 'app' }, { setup });
      const url = `${origin}/api/items`;
      const mine = await post(url, '{}');
      assert.deepEqual([mine.status, mine.body], [409, { oops: 'mine' }]);
      const answered = await fetch(url, {
        method: 'POST',
        body: '{}',
        headers: { 'content-type': 'application/json' },
      });
      const { headers } = answered;
      assert.deepEqual(
        [headers.get('x-trace'), headers.get('content-type')],
        ['t1', 'application/json; charset=utf-8'],
      );
      phases.length = 2;
      caught.length = 1;
      assert.equal(caught[0], own, 'the error it threw, not a copy');
      const frozen = await post(url, '{"frozen":true}');
      assert.deepEqual([frozen.status, frozen.body, caught[1].cause], [402, { oops: 'frozen' }, boom]);
      const broken = await post(url, '{"n":');
      assert.deepEqual([broken.status, broken.body], [400, { oops: 'Bad Request' }]);
      assert.deepEqual(phases, [
        ['onError', 409],
        ['onResponse', 409],
        ['onError', 402],
        ['onResponse', 402],
        ['onError', 400],
        ['onResponse', 400],
      ]);
    },
  );

  it('should serve a route under codec.rest: the body read and written by it', caseOptions, async (t) => {
    const rest = {
      contentType: 'application/x-reversed',
      encode: (value) => [...JSON.stringify(value)].toReversed().join(''),
      decode: (body) => JSON.parse([...body.toString()].toReversed().join('')),
    };
    const router = item({ handler: async (_context, { body }) => ({ got: body }) });
    const { app } = await boot(t, { router, codec: { rest } });
    const headers = { 'content-type': rest.contentType };
    const res = await app.inject({ method: 'POST', url: '/api/items', headers, payload: rest.encode({ n: 1 }) });
    assert.equal(res.headers['content-type'], rest.contentType);
    assert.deepEqual(rest.decode(res.payload), { got: { n: 1 } });
    const bad = await app.inject({ method: 'POST', url: '/api/items', headers, payload: 'nonsense' });
    assert.deepEqual([bad.statusCode, rest.decode(bad.payload)], [400, { message: 'Bad Request', code: 400 }]);
  });

  it('should abort the handler of a request its caller left, and say so to its hooks', caseOptions, async (t) => {
    const phases = [];
    let entered = false;
    const router = item({
      onResponse: async () => void phases.push('onResponse'),
      onRequestAbort: async (_context, head) => void phases.push(head.error.code),
      handler: async (context) => {
        entered = true;
        await new Promise((resolve) => context.signal.addEventListener('abort', resolve));
        phases.push('aborted');
      },
    });
    const { origin } = await boot(t, { router });
    const { settled, cancel } = given((init) => post(`${origin}/api/items`, '{}', init));
    await waitFor(() => entered);
    cancel();
    await settled;
    await waitFor(() => phases.length === 2);
    await timers.setTimeout(20);
    assert.deepEqual(phases.toSorted(), [499, 'aborted']);
  });
});
