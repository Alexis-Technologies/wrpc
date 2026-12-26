'use strict';

// What an invocation's hooks are handed past the contract every carrier
// holds (lifecycle.test.js): the last argument, a feed's and an event's
// phases, where a queue stands, what a typed payload shows them.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const timers = require('node:timers/promises');

const protoarray = require('@alexify/protoarray');
const binary = require('@alexify/protoarray/binary');
const { Schema } = require('@alexify/metaschema');

const { defineRouter, procedure, tracked, RpcServer } = require('../../index.js');
const { protoarrayCodec } = require('../../src/protoarray/index.js');
const { bootServer, connectClient, waitFor } = require('../helpers/server.js');
const { recorder: logRecorder } = require('../helpers/recorder.js');

const coded = (message, code) => Object.assign(new Error(message), { code, expose: true });
const PUBLIC = Object.freeze({ access: 'public' });

describe('extra', () => {
  const probe = (seen, hooks = {}) =>
    defineRouter(
      {
        unit: {
          run: procedure({ ...PUBLIC, handler: async (_context, args) => args }),
          item: procedure({
            ...PUBLIC,
            http: { method: 'GET', path: '/items/:id' },
            handler: async (_context, args) => args,
          }),
          save: procedure({
            ...PUBLIC,
            http: { method: 'POST', path: '/items' },
            handler: async (_context, { body }) => body,
          }),
        },
      },
      { hooks },
    );

  it('should hand onRequest the args parsed when they are read, the same with and without a preParsing hook', async (t) => {
    for (const raw of [false, true]) {
      const seen = [];
      const hooks = { onRequest: async (_context, _head, extra) => void seen.push(extra.args) };
      if (raw) hooks.preParsing = async () => {};
      const { url, origin } = await bootServer(t, { router: probe(seen, hooks) });
      const client = await connectClient(t, url);
      await client.call('unit/run', { n: 1 });
      await client.call('unit/run');
      await (await fetch(`${origin}/api/items/7?a=1&a=2`)).json();
      const body = JSON.stringify({ x: 1 });
      await (await fetch(`${origin}/api/items`, { method: 'POST', body })).json();
      assert.deepEqual(seen.slice(0, 1), [{ n: 1 }]);
      assert.deepEqual(seen.slice(2), [
        { params: { id: '7' }, query: { a: ['1', '2'] }, body: undefined },
        { params: {}, query: {}, body: { x: 1 } },
      ]);
    }
  });

  it('should answer 400 to a hook that reads args it cannot have, and let one that catches go on', async (t) => {
    const ran = [];
    let caught = null;
    const decrypt = (raw) => Buffer.from(JSON.parse(raw), 'base64').toString();
    const router = defineRouter(
      {
        unit: {
          strict: procedure({ ...PUBLIC, handler: async () => void ran.push('strict') }),
          lenient: procedure({ ...PUBLIC, handler: async (_context, args) => args }),
        },
      },
      {
        hooks: {
          onRequest: async (context, _head, extra) => {
            if (context.method === 'unit/strict') return void extra.args;
            try {
              void extra.args.anything;
            } catch (error) {
              caught = error;
            }
          },
          preParsing: async (_context, raw) => (raw === null ? undefined : decrypt(raw)),
        },
      },
    );
    const { url, origin } = await bootServer(t, { router });
    const client = await connectClient(t, url);
    // What travels is not the args: a string that hides them.
    const sealed = Buffer.from('{"n":5}').toString('base64');
    assert.deepEqual(await client.call('unit/lenient', sealed), { n: 5 });
    assert.equal(caught, null, 'a string is JSON');
    const text = '{"type":"call","id":"1","method":"unit/strict","args":{cipher}}';
    const res = await fetch(`${origin}/api`, { method: 'POST', body: text });
    assert.deepEqual([res.status, (await res.json()).error], [400, { message: 'Bad Request', code: 400 }]);
    assert.deepEqual(ran, []);
  });

  it('should show what arrived as its source, until the handler runs, and never a credential', async (t) => {
    const seen = {};
    const keep = (phase) => async (_context, _value, extra) => {
      seen[phase] = extra.source;
    };
    const hooks = {
      onRequest: keep('onRequest'),
      preHandler: keep('preHandler'),
      preSerialization: keep('preSerialization'),
      onSend: async (_context, _head, _payload, extra) => void (seen.onSend = extra.source),
      onResponse: keep('onResponse'),
    };
    const { url, origin } = await bootServer(t, { router: probe(seen, hooks) });
    const client = await connectClient(t, url, { credential: () => 'secret-token' });
    await client.call('unit/run', { n: 1 }, { meta: { trace: 't' } });
    await waitFor(() => 'onResponse' in seen);
    const { id, ...source } = seen.onRequest;
    assert.equal(typeof id, 'string');
    assert.deepEqual({ ...source }, { type: 'call', method: 'unit/run', meta: { trace: 't' }, args: { n: 1 } });
    assert.ok(Object.isFrozen(seen.onRequest));
    assert.ok(!JSON.stringify(seen).includes('secret-token'));
    assert.equal(seen.preHandler, seen.onRequest);
    assert.deepEqual([seen.preSerialization, seen.onSend, seen.onResponse], [undefined, undefined, undefined]);
    // An endpoint's is its packet, the body as it came.
    await (await fetch(`${origin}/api/items`, { method: 'POST', body: '{"x":1}' })).json();
    assert.ok(Buffer.isBuffer(seen.onRequest.args.body));
    assert.equal(seen.onRequest.args.body.toString(), '{"x":1}');
  });

  it('should show the args the call works with once they are parsed, and refuse a write', async (t) => {
    const seen = [];
    const router = defineRouter({
      unit: {
        run: procedure({
          ...PUBLIC,
          input: (args) => ({ n: Number(args.n) }),
          preValidation: async (_context, _args, extra) => void seen.push(extra.args),
          preHandler: async (_context, args, extra) => {
            seen.push(extra.args);
            assert.equal(extra.args, args);
            assert.throws(() => (extra.args = 1), TypeError);
          },
          handler: async (_context, args) => args,
        }),
      },
    });
    const { url } = await bootServer(t, { router });
    const client = await connectClient(t, url);
    await client.call('unit/run', { n: '2' });
    assert.deepEqual(seen, [{ n: '2' }, { n: 2 }]);
  });

  it('should hand preParsing null for a request without a body, and take a body in its place', async (t) => {
    const seen = [];
    const hooks = {
      preParsing: async (context, raw, extra) => {
        seen.push([context.http.method, raw, extra.via, { ...context.http.params }, { ...context.http.query }]);
        return raw === null ? '{"made":"here"}' : undefined;
      },
    };
    const { origin } = await bootServer(t, { router: probe(seen, hooks) });
    const got = await (await fetch(`${origin}/api/items/7?a=1`)).json();
    assert.deepEqual(got, { params: { id: '7' }, query: { a: '1' }, body: { made: 'here' } });
    assert.deepEqual(seen, [['GET', null, 'rest', { id: '7' }, { a: '1' }]]);
  });
});

describe('an answer and its hooks', () => {
  it('should answer a call cancelled while onSend is at work once', async (t) => {
    let entered = false;
    const phases = [];
    const router = defineRouter({
      unit: {
        run: procedure({
          ...PUBLIC,
          onSend: async ({ signal }) => {
            entered = true;
            await new Promise((resolve) => signal.addEventListener('abort', resolve, { once: true }));
          },
          onResponse: async () => void phases.push('onResponse'),
          onRequestAbort: async (_context, head, extra) => void phases.push([head.error.code, extra.error.code]),
          handler: async () => 'late',
        }),
      },
    });
    const { url } = await bootServer(t, { router });
    const socket = new WebSocket(url, ['wrpc.v2']);
    t.after(() => socket.close());
    const answers = [];
    socket.addEventListener('message', ({ data }) => answers.push(JSON.parse(data)));
    await new Promise((resolve) => socket.addEventListener('open', resolve, { once: true }));
    socket.send('{"type":"call","id":"1","method":"unit/run"}');
    await waitFor(() => entered);
    socket.send('{"type":"cancel","id":"1"}');
    await waitFor(() => answers.length > 0 && phases.length > 0);
    // And nothing more arrives.
    await timers.setTimeout(60);
    assert.deepEqual(
      answers.map(({ id, error }) => [id, error?.code]),
      [['1', 499]],
    );
    assert.deepEqual(phases, [[499, 'ALX_ERR_ABORTED']]);
  });

  it('should let onSend rewrite an error, on a call, a batch and an endpoint, its status untouched', async (t) => {
    const router = defineRouter(
      {
        unit: {
          fail: procedure({
            ...PUBLIC,
            http: { method: 'POST', path: '/fail' },
            handler: async () => {
              throw coded('secret detail', 418);
            },
          }),
        },
      },
      {
        hooks: {
          onSend: async (_context, head, payload) =>
            head.error ? JSON.stringify({ ...JSON.parse(payload), message: 'masked' }) : undefined,
        },
      },
    );
    const { url, origin } = await bootServer(t, { router });
    const client = await connectClient(t, url);
    await assert.rejects(client.call('unit/fail'), { code: 418, message: 'masked' });
    const packet = (id) => ({ type: 'call', id, method: 'unit/fail' });
    const batch = await fetch(`${origin}/api`, { method: 'POST', body: JSON.stringify([packet('1'), packet('2')]) });
    assert.deepEqual(
      (await batch.json()).map(({ error }) => error.message),
      ['masked', 'masked'],
    );
    const rest = await fetch(`${origin}/api/fail`, { method: 'POST' });
    assert.deepEqual([rest.status, await rest.json()], [418, { message: 'masked', code: 418 }]);
    for (const form of ['text', 'binary']) {
      const codec = () => protoarrayCodec({ forms: [form] });
      const host = await bootServer(t, { router, codec: codec() });
      const typed = await connectClient(t, host.url, { codec: codec() });
      await assert.rejects(typed.call('unit/fail'), { code: 418, message: 'masked' });
    }
  });

  it('should leave a bare 500 where onSend throws on an error, and say the hook', async (t) => {
    const log = logRecorder();
    const router = defineRouter({
      unit: {
        fail: procedure({
          ...PUBLIC,
          onSend: async (_context, head) => {
            if (head.error) throw new Error('cannot mask it');
          },
          handler: async () => {
            throw coded('secret detail', 418);
          },
        }),
      },
    });
    const { url } = await bootServer(t, { router, logger: log.writer });
    const client = await connectClient(t, url);
    await assert.rejects(client.call('unit/fail'), { code: 500, message: 'Internal Server Error' });
    assert.equal(log.find('hook.error').phase, 'onSend');
  });

  it("should show onSend a typed result's projection, and send JSON for one a hook gave another shape", async (t) => {
    const Out = new Schema('Out', { n: 'number' });
    for (const form of ['text', 'binary']) {
      const codec = () => protoarrayCodec({ forms: [form], protoarray, binary });
      const seen = [];
      const router = defineRouter(
        {
          unit: {
            whole: procedure({
              ...PUBLIC,
              output: Out,
              onSend: async (_context, _head, payload) => void seen.push(payload),
              handler: async () => ({ n: 1, secret: 'x' }),
            }),
            wrapped: procedure({
              ...PUBLIC,
              output: Out,
              preSerialization: async (_context, result) => ({ data: result }),
              handler: async () => ({ n: 1 }),
            }),
          },
        },
        { codec: { payloads: true } },
      );
      const { url } = await bootServer(t, { router, codec: codec(), introspection: { snapshots: true } });
      const typed = await connectClient(t, url, { codec: codec() });
      await typed.load('unit');
      await waitFor(() => typed.codec.payloads.size > 0);
      assert.deepEqual(await typed.call('unit/whole'), { n: 1 });
      assert.deepEqual(seen, ['{"n":1}'], 'nothing the schema does not name');
      const plain = await connectClient(t, url);
      const wrapped = { data: { n: 1 } };
      assert.deepEqual(await typed.call('unit/wrapped'), wrapped);
      assert.deepEqual(await plain.call('unit/wrapped'), wrapped);
    }
  });
});

describe('what no hook is asked about, on a host that reads its messages raw', () => {
  for (const [name, codec] of [
    ['JSON', () => undefined],
    ['the text form of a codec', () => protoarrayCodec({ forms: ['text'], protoarray, binary })],
    ['the binary form of a codec', () => protoarrayCodec({ forms: ['binary'], protoarray, binary })],
  ]) {
    it(`should reach whoever waits for it: ${name}`, async (t) => {
      const sent = [];
      const asked = async (context) => {
        const outcome = context.client.ask('unit/question', { a: 1 }, { timeout: 1000 });
        return outcome.then(
          (answer) => ({ answer }),
          ({ code, message }) => ({ code, message }),
        );
      };
      const router = defineRouter(
        {
          unit: {
            ask: procedure({ ...PUBLIC, handler: asked }),
            download: procedure({
              ...PUBLIC,
              handler: async (context) => {
                const stream = context.client.createStream('file', 1_000_000);
                sent.push(stream);
                return { id: stream.id };
              },
            }),
          },
        },
        { hooks: { preParsing: async () => {} } },
      );
      const { url } = await bootServer(t, { router, codec: codec() });
      const client = await connectClient(t, url, { codec: codec() });
      client.respond('unit/question', async ({ a }) => ({ b: a + 1 }));
      assert.deepEqual(await client.call('unit/ask'), { answer: { b: 2 } });
      client.unrespond('unit/question');
      client.respond('unit/question', async () => {
        throw coded('Not now', 409);
      });
      assert.deepEqual(await client.call('unit/ask'), { code: 409, message: 'Not now' });
      // The receiver's word on a stream travels as an error, too.
      const { id } = await client.call('unit/download');
      await timers.setTimeout(10);
      client.getStream(id).terminate();
      await waitFor(() => sent[0].error !== null, 'the sender was never told');
      assert.equal(sent[0].error.code, 499);
    });
  }
});

describe('the status of an error', () => {
  it("should be its numeric code: a statusCode is a host framework's word, and there is none here", async (t) => {
    const handler = async () => {
      // An upstream's 401, say: not this caller's.
      throw Object.assign(new Error('upstream'), { statusCode: 401, code: 'UND_ERR_RESPONSE_STATUS_CODE' });
    };
    const { url } = await bootServer(t, { router: defineRouter({ unit: { run: procedure({ ...PUBLIC, handler }) } }) });
    const client = await connectClient(t, url);
    await assert.rejects(client.call('unit/run'), { code: 500, message: 'Internal Server Error' });
  });
});

describe('the phases of a feed', () => {
  const traced = (trace) => ({
    onRequest: async (_context, head) => void trace.push(['onRequest', head.type, head.lastEventId]),
    onSubscribe: async (_context, head) => void trace.push(['onSubscribe', head.method, 'args' in head]),
    preParsing: async (_context, raw, extra) => void trace.push(['preParsing', raw, extra.part]),
    preSerialization: async (_context, value, extra) => {
      trace.push(['preSerialization', value, extra.part]);
      return { ...value, shaped: true };
    },
    onSend: async (_context, head, payload, extra) => void trace.push(['onSend', head, payload, extra.part]),
    onError: async (_context, error) => void trace.push(['onError', error.code]),
    onResponse: async (_context, head) => void trace.push(['onResponse', head.type, head.error?.code]),
    onRequestAbort: async (_context, head) => void trace.push(['onRequestAbort', head.type]),
    onUnsubscribe: async (_context, terminal) => void trace.push(['onUnsubscribe', terminal.error?.code]),
  });
  const forever = async function* (_context, _args, { signal }) {
    yield { n: 1 };
    await new Promise((resolve) => signal.addEventListener('abort', resolve));
  };
  const router = (trace) =>
    defineRouter(
      {
        feed: {
          two: procedure.subscription({
            ...PUBLIC,
            async *handler() {
              yield tracked('7', { n: 1 });
              throw coded('dried up', 410);
            },
          }),
          forever: procedure.subscription({ ...PUBLIC, handler: forever }),
          guarded: procedure.subscription({ handler: forever }),
          late: procedure.subscription({
            ...PUBLIC,
            preParsing: async () => {
              throw coded('no', 422);
            },
            handler: forever,
          }),
          once: procedure({ ...PUBLIC, handler: async () => 1 }),
        },
      },
      { hooks: traced(trace) },
    );
  const ends = (client, method, options) =>
    new Promise((resolve) => {
      client.subscribe(method, {}, { onEnd: () => resolve(null), onError: (error) => resolve(error.code), ...options });
    });
  const boot = async (t, trace) => {
    const { url } = await bootServer(t, { router: router(trace) });
    const client = await connectClient(t, url);
    await client.load('feed');
    await timers.setTimeout(10);
    trace.length = 0;
    const subscribe = (name, options) => client.api.feed[name].subscribe({}, options);
    return { client: { ...client, subscribe: (name, _args, options) => subscribe(name, options) }, raw: client };
  };

  it('should be those of a call, preSerialization and onSend for every value', async (t) => {
    const trace = [];
    const { client } = await boot(t, trace);
    assert.equal(await ends(client, 'two'), 410);
    await waitFor(() => trace.at(-1)[0] === 'onUnsubscribe');
    const id = trace.find(([phase]) => phase === 'onSend')[1].id;
    assert.deepEqual(trace, [
      ['onRequest', 'subscribe', null],
      ['onSubscribe', 'feed/two', false],
      ['preParsing', '{}', 'args'],
      ['preSerialization', { n: 1 }, 'data'],
      ['onSend', { type: 'data', id, eventId: '7' }, '{"n":1,"shaped":true}', 'data'],
      ['onError', 410],
      ['onSend', { type: 'end', id, error: { code: 410 } }, '{"message":"dried up","code":410}', 'error'],
      ['onResponse', 'end', 410],
      ['onUnsubscribe', 410],
    ]);
  });

  it('should pass a refusal the same way, and give back what onSubscribe took', async (t) => {
    const trace = [];
    const { client } = await boot(t, trace);
    const phases = () => trace.map(([phase]) => phase);
    for (const [name, code, expected] of [
      ['guarded', 403, ['onRequest', 'onError', 'onSend', 'onResponse']],
      ['late', 422, ['onRequest', 'onSubscribe', 'preParsing', 'onError', 'onSend', 'onResponse', 'onUnsubscribe']],
    ]) {
      trace.length = 0;
      assert.equal(await ends(client, name), code);
      await waitFor(() => trace.length === expected.length);
      assert.deepEqual(phases(), expected);
    }
  });

  it('should tell an unsubscribe, which is answered, from a peer that left', async (t) => {
    const trace = [];
    const { client, raw } = await boot(t, trace);
    let open = false;
    const first = client.subscribe('forever', {}, { onData: () => (open = true) });
    await waitFor(() => open);
    first.unsubscribe();
    await waitFor(() => trace.at(-1)[0] === 'onUnsubscribe');
    assert.deepEqual(trace.slice(-2), [
      ['onResponse', 'end', undefined],
      ['onUnsubscribe', undefined],
    ]);
    open = false;
    client.subscribe('forever', {}, { onData: () => (open = true) });
    await waitFor(() => open);
    trace.length = 0;
    raw.close();
    await waitFor(() => trace.length === 2);
    assert.deepEqual(trace, [
      ['onRequestAbort', 'end'],
      ['onUnsubscribe', undefined],
    ]);
  });

  it("should run the host's hooks for a feed that does not exist, in a slot of the connection's calls", async (t) => {
    const trace = [];
    // The first holds the slot until the second was refused: the two may be
    // read apart, however close they were sent.
    let release = null;
    const refused = new Promise((resolve) => (release = resolve));
    const hooks = { onRequest: () => refused };
    const { url } = await bootServer(t, { router: router(trace), maxCalls: 1, hooks });
    const socket = new WebSocket(url, ['wrpc.v2']);
    t.after(() => socket.close());
    const answers = [];
    socket.addEventListener('message', ({ data }) => answers.push(JSON.parse(data)));
    await new Promise((resolve) => socket.addEventListener('open', resolve, { once: true }));
    for (const id of ['1', '2']) socket.send(JSON.stringify({ type: 'subscribe', id, method: 'feed/nobody' }));
    await waitFor(() => answers.length === 1);
    release();
    await waitFor(() => answers.length === 2);
    assert.deepEqual(answers.map(({ type, id, error }) => [type, id, error.code]).toSorted(), [
      ['end', '1', 404],
      ['end', '2', 429],
    ]);
    await waitFor(() => trace.length === 4);
    assert.deepEqual(
      trace.map(([phase]) => phase),
      ['onRequest', 'onError', 'onSend', 'onResponse'],
    );
    // A method that is no feed is one of the router's: its own hooks hear of it.
    trace.length = 0;
    socket.send(JSON.stringify({ type: 'subscribe', id: '3', method: 'feed/once' }));
    await waitFor(() => trace.length === 4);
    assert.equal(trace[3][2], 400);
  });
});

describe('the phases of an event', () => {
  it('should be those of a call that is not answered', async (t) => {
    const trace = [];
    const phase = (name) => async (_context, value) => void trace.push([name, value?.error?.code ?? value?.code]);
    const names = ['onRequest', 'preParsing', 'preValidation', 'preHandler', 'preSerialization'];
    const hooks = Object.fromEntries([...names, 'onSend', 'onError', 'onResponse'].map((name) => [name, phase(name)]));
    const on = {
      fine: procedure({ ...PUBLIC, handler: async () => ({ ignored: true }) }),
      bad: procedure({
        ...PUBLIC,
        handler: async () => {
          throw coded('no', 422);
        },
      }),
      guarded: procedure({ handler: async () => {} }),
    };
    const { url } = await bootServer(t, { router: defineRouter({ unit: { on } }, { hooks }) });
    const client = await connectClient(t, url);
    for (const [name, code, before] of [
      ['fine', undefined, ['onRequest', 'preParsing', 'preValidation', 'preHandler']],
      ['bad', 422, ['onRequest', 'preParsing', 'preValidation', 'preHandler', 'onError']],
      ['guarded', 403, ['onRequest', 'onError']],
      ['nobody', 404, ['onRequest', 'onError']],
    ]) {
      trace.length = 0;
      client.sendEvent(`unit/${name}`, {});
      await waitFor(() => trace.at(-1)?.[0] === 'onResponse');
      assert.deepEqual(
        trace.map(([entry]) => entry),
        [...before, 'onResponse'],
        name,
      );
      assert.equal(trace.at(-1)[1], code);
    }
  });
});

describe('where a queue stands', () => {
  // The phases of a second call while the first holds the only slot.
  const heldAt = async (t, { queue = {}, router: routerOptions = {}, host = {}, rest = false }) => {
    const seen = [];
    let release = null;
    const held = new Promise((resolve) => (release = resolve));
    const mark = (name) => async (context) => void (context.callMeta.second && seen.push(name));
    const router = defineRouter(
      {
        unit: {
          run: procedure({
            ...PUBLIC,
            http: { method: 'POST', path: '/run' },
            queue: { concurrency: 1, size: 5, ...queue },
            preValidation: mark('preValidation'),
            preHandler: mark('preHandler'),
            handler: async (context) => {
              if (!context.callMeta.second) await held;
              return 'done';
            },
          }),
        },
      },
      routerOptions,
    );
    const { semaphore } = router.getProcedure('unit', undefined, 'run');
    const { mock } = t.mock.method(semaphore, 'enter');
    const { url, origin } = await bootServer(t, { router, ...host });
    const client = await connectClient(t, url);
    const call = (meta) =>
      rest
        ? fetch(`${origin}/api/run`, { method: 'POST', headers: meta ? { 'x-wrpc-meta-second': '1' } : {} })
        : client.call('unit/run', {}, meta ? { meta } : {});
    const first = call(null);
    await waitFor(() => mock.callCount() === 1, 'the first to take the slot');
    const second = call({ second: 1 });
    await waitFor(() => mock.callCount() === 2, 'the second to wait for it');
    const waiting = [...seen];
    release();
    await Promise.all([first, second]);
    return waiting;
  };

  it('should be after validation by default, and where queue.before says', async (t) => {
    for (const rest of [false, true]) {
      assert.deepEqual(await heldAt(t, { rest }), ['preValidation']);
      assert.deepEqual(await heldAt(t, { rest, queue: { before: 'preHandler' } }), ['preValidation']);
      assert.deepEqual(await heldAt(t, { rest, queue: { before: 'preValidation' } }), []);
      assert.deepEqual(await heldAt(t, { rest, queue: { before: 'handler' } }), ['preValidation', 'preHandler']);
    }
  });

  it('should take queueBefore of the router, then of the host, where a procedure says nothing', async (t) => {
    const router = { queueBefore: 'handler' };
    const host = { queueBefore: 'preValidation' };
    assert.deepEqual(await heldAt(t, { host }), []);
    assert.deepEqual(await heldAt(t, { host, router }), ['preValidation', 'preHandler']);
    assert.deepEqual(await heldAt(t, { host, router, queue: { before: 'preHandler' } }), ['preValidation']);
  });

  it('should give the slot back whatever ends the call before its handler', async (t) => {
    for (const before of ['preValidation', 'preHandler', 'handler']) {
      let mode = 'fine';
      const failing = (phase) => async () => {
        if (mode === phase) throw coded(phase, 422);
      };
      const router = defineRouter({
        unit: {
          run: procedure({
            ...PUBLIC,
            queue: { concurrency: 1, size: 0, before },
            input: () => {
              if (mode === 'input') throw new Error('no');
            },
            preValidation: failing('preValidation'),
            preHandler: failing('preHandler'),
            handler: async () => 'done',
          }),
        },
      });
      const { url } = await bootServer(t, { router });
      const client = await connectClient(t, url);
      for (mode of ['preValidation', 'input', 'preHandler']) {
        await assert.rejects(client.call('unit/run'), (error) => error.code === 422 || error.code === 400);
        const failed = mode;
        mode = 'fine';
        assert.equal(await client.call('unit/run'), 'done', `${before}: a slot was lost to ${failed}`);
      }
    }
  });

  it('should count the wait against the deadline wherever it is, and refuse a place that does not exist', async (t) => {
    for (const before of ['preValidation', 'preHandler', 'handler']) {
      let runs = 0;
      const router = defineRouter({
        unit: {
          run: procedure({
            ...PUBLIC,
            timeout: 40,
            queue: { concurrency: 1, size: 5, before },
            handler: async () => {
              runs++;
              await timers.setTimeout(90);
            },
          }),
        },
      });
      const { url } = await bootServer(t, { router });
      const client = await connectClient(t, url);
      const calls = [client.call('unit/run'), client.call('unit/run')];
      for (const { status, reason } of await Promise.allSettled(calls)) {
        assert.deepEqual([status, reason.code], ['rejected', 408]);
      }
      assert.equal(runs, 1);
    }
    const handler = async () => {};
    const queue = { concurrency: 1, before: 'validation' };
    assert.throws(() => procedure({ handler, queue }), /queue\.before must be one of/);
    assert.throws(() => procedure({ handler, queueBefore: 'handler' }), /queue: \{ before \}/);
    assert.throws(() => defineRouter({}, { queueBefore: 'x' }), /queueBefore must be one of/);
    assert.throws(() => defineRouter({ unit: { queueBefore: 'handler' } }), /a router's or a host's/);
  });
});

describe('a phase taken back', () => {
  it('should run what the levels below false add, and say once which guards do not run', async (t) => {
    const log = logRecorder();
    const seen = [];
    const mark = (name) => async () => void seen.push(name);
    const router = defineRouter(
      {
        unit: {
          hooks: { onRequest: false, preHandler: mark('unit') },
          plain: procedure({ ...PUBLIC, handler: async () => 1 }),
          own: procedure({
            ...PUBLIC,
            onRequest: mark('own'),
            preHandler: [false, mark('mine')],
            handler: async () => 1,
          }),
        },
      },
      { hooks: { onRequest: mark('router'), preHandler: mark('router:preHandler') } },
    );
    const { url } = await bootServer(t, { router, hooks: { onRequest: mark('host') }, logger: log.writer });
    const client = await connectClient(t, url);
    await client.call('unit/plain');
    assert.deepEqual(seen.splice(0), ['router:preHandler', 'unit']);
    await client.call('unit/own');
    assert.deepEqual(seen.splice(0), ['own', 'mine']);
    const lines = log.all('hooks.disabled');
    assert.equal(lines.length, 1);
    assert.deepEqual(lines[0].procedures, ['unit/plain: onRequest', 'unit/own: onRequest, preHandler']);
    // Nothing above the router, and nobody above the host, to take back from.
    assert.throws(() => defineRouter({}, { hooks: { onRequest: false } }), /must be a function/);
    assert.throws(() => new RpcServer({ router, hooks: { onSend: false }, logger: false }), /must be a function/);
    assert.throws(() => procedure({ handler: async () => {}, onSend: true }), /or false/);
  });
});
