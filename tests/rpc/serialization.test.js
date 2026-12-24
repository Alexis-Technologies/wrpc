'use strict';

// The Serialization stage (src/rpc/dispatcher.js) and the Parsing stage of a
// REST body: a serializer is the projection of its schema on every path an
// answer takes — one call, an HTTP batch, a REST body, an onSend hook's
// payload, a codec that encodes objects — and a body is parsed after access.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { defineRouter, procedure } = require('../../index.js');
const { bootServer, connectClient } = require('../helpers/server.js');

// fast-json-stringify's shape, by hand: only the properties the schema
// names leave, the rest is dropped.
const projecting = {
  compile: (schema) => (value) => {
    const kept = {};
    for (const key of Object.keys(schema.properties ?? {})) if (value[key] !== undefined) kept[key] = value[key];
    return JSON.stringify(kept);
  },
};
const ajv = { compile: () => () => true };

const RESPONSE = { response: { 200: { type: 'object', properties: { id: { type: 'string' } } } } };
const LEAKY = { id: '7', passwordHash: 'x' };

const units = () => ({
  users: {
    get: procedure({ access: 'public', schema: RESPONSE, handler: async () => LEAKY }),
    rest: procedure({
      access: 'public',
      http: { method: 'GET', path: '/users/7' },
      schema: RESPONSE,
      handler: async () => LEAKY,
    }),
    raw: procedure({ access: 'public', serializer: false, schema: RESPONSE, handler: async () => LEAKY }),
  },
});

const post = async (origin, base, body) => {
  const res = await fetch(`${origin}${base}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(body),
  });
  return res.json();
};

describe('serialization: the projection on every path', () => {
  it('should project one call, an HTTP batch and a REST body, and leave a procedure with serializer: false alone', async (t) => {
    const router = defineRouter(units(), { validatorCompiler: ajv, serializerCompiler: projecting });
    const { server, url, origin } = await bootServer(t, { router });
    const base = server.rpc.basePath;
    const client = await connectClient(t, url);
    await client.load('users');
    assert.deepStrictEqual(await client.api.users.get(), { id: '7' });
    assert.deepStrictEqual(await client.api.users.raw(), LEAKY);
    const batch = await post(origin, base, [
      { type: 'call', id: 'a', method: 'users/get', args: {} },
      { type: 'call', id: 'b', method: 'users/raw', args: {} },
      { type: 'call', id: 'c', method: 'users/none', args: {} },
    ]);
    assert.deepStrictEqual(batch[0], { type: 'callback', id: 'a', result: { id: '7' } });
    assert.deepStrictEqual(batch[1].result, LEAKY);
    assert.strictEqual(batch[2].error.code, 404);
    const rest = await fetch(`${origin}${base}/users/7`);
    assert.deepStrictEqual(await rest.json(), { id: '7' });
    const conventional = await fetch(`${origin}${base}/users/get`, { method: 'POST', body: '{}' });
    assert.deepStrictEqual((await conventional.json()).result, { id: '7' });
  });

  it('should hand a codec that encodes objects the projected result', async (t) => {
    const encoded = [];
    const codec = {
      encode: (packet) => {
        encoded.push(packet);
        return `X${JSON.stringify(packet)}`;
      },
      decode: (text) => JSON.parse(text.slice(1)),
    };
    const router = defineRouter(units(), { validatorCompiler: ajv, serializerCompiler: projecting });
    const { url } = await bootServer(t, { router, codec });
    const client = await connectClient(t, url, { codec });
    await client.load('users');
    assert.deepStrictEqual(await client.api.users.get(), { id: '7' });
    assert.deepStrictEqual(encoded.at(-1), { type: 'callback', id: encoded.at(-1).id, result: { id: '7' } });
  });

  it("should project a REST body under a rest codec, and hand an onSend hook the projection's text", async (t) => {
    const seen = [];
    const router = defineRouter(units(), {
      validatorCompiler: ajv,
      serializerCompiler: projecting,
      hooks: { onSend: async (_context, _packet, payload) => void seen.push(payload) },
    });
    const restCodec = {
      encode: (value) => `R${JSON.stringify(value)}`,
      decode: (body) => JSON.parse(String(body).slice(1)),
      contentType: 'application/x-r',
    };
    const { server, origin } = await bootServer(t, { router, codec: { rest: restCodec } });
    const res = await fetch(`${origin}${server.rpc.basePath}/users/7`);
    assert.strictEqual(await res.text(), 'R{"id":"7"}');
    assert.deepStrictEqual(seen, ['{"id":"7"}']);
  });

  it('should take the server level too, and a procedure turn it off', async (t) => {
    const router = defineRouter(units());
    const { url } = await bootServer(t, { router, validatorCompiler: ajv, serializerCompiler: projecting });
    const client = await connectClient(t, url);
    await client.load('users');
    assert.deepStrictEqual(await client.api.users.get(), { id: '7' });
    assert.deepStrictEqual(await client.api.users.raw(), LEAKY);
  });
});

describe('serialization: a serializer that answers no string', () => {
  // Left unwritten, the packet was stringified whole — the projection
  // skipped — and an object or a promise left an HTTP call unanswered.
  const ANSWERS = [
    ['nothing', () => undefined],
    ['an object', (value) => ({ id: value.id })],
    ['a promise', async (value) => JSON.stringify({ id: value.id })],
  ];
  for (const [what, serialize] of ANSWERS) {
    it(`should answer 500, and nothing of the result, when it answers ${what}`, async (t) => {
      const router = defineRouter(units(), { validatorCompiler: ajv, serializerCompiler: () => serialize });
      const { server, url, origin } = await bootServer(t, { router });
      const base = server.rpc.basePath;
      const client = await connectClient(t, url);
      await assert.rejects(client.call('users/get', {}), (error) => error.code === 500);
      const signal = AbortSignal.timeout(2000);
      const res = await fetch(`${origin}${base}`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ type: 'call', id: 'a', method: 'users/get', args: {} }),
        signal,
      });
      const text = await res.text();
      assert.strictEqual(JSON.parse(text).error.code, 500);
      assert.ok(!text.includes('passwordHash'), text);
      const rest = await fetch(`${origin}${base}/users/7`, { signal });
      assert.strictEqual(rest.status, 500);
      assert.ok(!(await rest.text()).includes('passwordHash'));
    });
  }

  it('should end a feed, and refuse an event, whose serializer answers no string', async (t) => {
    const router = defineRouter(
      {
        feed: {
          ticks: procedure({
            access: 'public',
            subscription: true,
            schema: RESPONSE,
            handler: async function* () {
              yield LEAKY;
            },
          }),
          poke: procedure({
            access: 'public',
            handler: async (context) => context.client.sendEvent('feed/note', LEAKY),
          }),
          emits: { note: { schema: { data: RESPONSE.response[200] } } },
        },
      },
      { validatorCompiler: ajv, serializerCompiler: () => () => undefined },
    );
    const { url } = await bootServer(t, { router });
    const client = await connectClient(t, url);
    await client.load('feed');
    const values = [];
    const ended = new Promise((resolve) => {
      client.api.feed.ticks.subscribe({}, { onData: (value) => values.push(value), onError: resolve, onEnd: resolve });
    });
    const error = await ended;
    assert.strictEqual(error?.code, 500);
    assert.deepStrictEqual(values, []);
    await assert.rejects(client.api.feed.poke(), (refused) => refused.code === 500);
  });
});

describe('parsing: a REST body after access', () => {
  it('should hand preParsing the body as it arrived, parse it after, and answer 400 for one that does not parse', async (t) => {
    const seen = [];
    const router = defineRouter({
      items: {
        create: procedure({
          access: 'public',
          http: { method: 'POST', path: '/items' },
          preParsing: async (_context, raw, extra) => void seen.push([Buffer.isBuffer(raw), extra.format, extra.part]),
          handler: async (_context, { body }) => body,
        }),
        secret: procedure({
          http: { method: 'POST', path: '/secret' },
          handler: async () => 'never',
        }),
      },
    });
    const parsed = [];
    const restCodec = {
      encode: (value) => JSON.stringify(value),
      decode: (body) => {
        parsed.push(String(body));
        if (String(body) === 'bad') throw new Error('not mine');
        return JSON.parse(String(body));
      },
    };
    const { server, origin } = await bootServer(t, { router, codec: { rest: restCodec }, logger: false });
    const base = `${origin}${server.rpc.basePath}`;
    const ok = await fetch(`${base}/items`, { method: 'POST', body: '{"n":1}' });
    assert.deepStrictEqual(await ok.json(), { n: 1 });
    assert.deepStrictEqual(seen, [[true, 'codec', 'body']]);
    const bad = await fetch(`${base}/items`, { method: 'POST', body: 'bad' });
    assert.strictEqual(bad.status, 400);
    assert.deepStrictEqual(await bad.json(), { message: 'Bad Request', code: 400 });
    // A caller the procedure refuses is not parsed for.
    parsed.length = 0;
    const refused = await fetch(`${base}/secret`, { method: 'POST', body: '{"x":1}' });
    assert.strictEqual(refused.status, 403);
    assert.deepStrictEqual(parsed, []);
  });
});

describe('serialization: feeds and outbound events', () => {
  const eventSchema = { type: 'object', properties: { text: { type: 'string' } } };

  it('should project every value of a feed by its schema, with no hook in the loop', async (t) => {
    const router = defineRouter(
      {
        feed: {
          watch: procedure.subscription({
            access: 'public',
            schema: RESPONSE,
            async *handler() {
              yield LEAKY;
              yield { id: '8', passwordHash: 'y' };
            },
          }),
        },
      },
      { validatorCompiler: ajv, serializerCompiler: projecting },
    );
    const { url } = await bootServer(t, { router });
    const client = await connectClient(t, url);
    await client.load('feed');
    const values = await new Promise((resolve, reject) => {
      const seen = [];
      const subscription = client.api.feed.watch.subscribe(
        {},
        {
          onData: (value) => {
            seen.push(value);
            if (seen.length === 2) {
              subscription.unsubscribe();
              resolve(seen);
            }
          },
          onError: reject,
        },
      );
    });
    assert.deepStrictEqual(values, [{ id: '7' }, { id: '8' }]);
  });

  it("should project an event by its emits entry's schema: sent to one client, broadcast, asked", async (t) => {
    const router = defineRouter(
      {
        chat: {
          emits: {
            message: { data: { text: 'string' }, schema: { data: eventSchema } },
            raw: { data: { text: 'string' }, schema: { data: eventSchema }, serializer: false },
          },
          poke: procedure({
            access: 'public',
            handler: async (context) => {
              context.client.sendEvent('chat/message', { text: 'one', secret: 1 });
              context.server.broadcast('chat/message', { text: 'two', secret: 2 });
              context.client.sendEvent('chat/raw', { text: 'three', secret: 3 });
              return context.client.ask('chat/message', { text: 'four', secret: 4 });
            },
          }),
        },
      },
      { validatorCompiler: ajv, serializerCompiler: projecting },
    );
    const { server, url } = await bootServer(t, { router });
    const client = await connectClient(t, url);
    await client.load('chat');
    const seen = [];
    client.api.chat.on('message', (data) => seen.push(data));
    client.api.chat.on('raw', (data) => seen.push(data));
    client.respond('chat/message', (data) => ({ answered: data }));
    assert.deepStrictEqual(await client.api.chat.poke(), { answered: { text: 'four' } });
    assert.deepStrictEqual(seen, [{ text: 'one' }, { text: 'two' }, { text: 'three', secret: 3 }]);
    // Introspection carries the declaration, not this server's schema and settings.
    assert.deepStrictEqual(server.rpc.router.introspect(['chat']).chat.emits, {
      message: { data: { text: 'string' } },
      raw: { data: { text: 'string' } },
    });
  });

  it('should end a feed whose value holds bytes under a serializer with a 500 that names the way out', async (t) => {
    const router = defineRouter(
      {
        feed: {
          blobs: procedure.subscription({
            access: 'public',
            schema: RESPONSE,
            async *handler() {
              yield { id: '1', blob: new Uint8Array(2) };
            },
          }),
        },
      },
      { validatorCompiler: ajv, serializerCompiler: projecting },
    );
    const { url } = await bootServer(t, { router, logger: false });
    const client = await connectClient(t, url);
    await client.load('feed');
    const error = await new Promise((resolve) => {
      client.api.feed.blobs.subscribe({}, { onData: () => resolve(null), onError: resolve });
    });
    assert.strictEqual(error.code, 500);
    assert.match(error.message, /serializer: false/);
  });
});

describe('serialization: a transport built by hand', () => {
  it("should be handed the payload object and make the packet's text with packetText", async () => {
    const { RpcServer, packetText } = require('../../index.js');
    const { Emitter } = require('../../src/utils.js');
    const router = defineRouter(units(), { validatorCompiler: ajv, serializerCompiler: projecting });
    const server = new RpcServer({ router, logger: false });
    const written = [];
    const thirds = [];
    // Structural, not a ServerTransport: what `attach` takes.
    const transport = Object.assign(new Emitter(), {
      connection: true,
      send(packet, _code, serialized) {
        thirds.push(serialized);
        return this.write(packetText(this, packet, serialized));
      },
      error(code, { id = '' } = {}) {
        return this.send({ type: 'callback', id, error: { message: 'x', code } });
      },
      write(data) {
        written.push(JSON.parse(data));
        return true;
      },
      close() {},
    });
    server.attach(transport);
    await transport.emit('packet', JSON.stringify({ type: 'call', id: '1', method: 'users/get', args: {} }));
    const { waitFor } = require('../helpers/wait.js');
    await waitFor(() => written.length === 1);
    assert.deepStrictEqual(written[0], { type: 'callback', id: '1', result: { id: '7' } });
    assert.deepStrictEqual(thirds[0], { field: 'result', payload: '{"id":"7"}', projected: true });
  });
});

describe("ask answers: checked on the server by the event's schema.returns", () => {
  const returnsAjv = {
    compile: (schema) => {
      const validate = (value) => {
        const missing = (schema.required ?? []).filter((key) => value?.[key] === undefined);
        validate.errors = missing.map((key) => ({ message: `must have required property '${key}'`, instancePath: '' }));
        return missing.length === 0;
      };
      return validate;
    },
  };

  it('should resolve a valid answer, refuse an invalid one with 400, and count it in a room ask', async (t) => {
    const router = defineRouter(
      {
        chat: {
          emits: {
            confirm: { data: { q: 'string' }, schema: { returns: { type: 'object', required: ['ok'] } } },
            free: { data: { q: 'string' }, schema: { returns: { required: ['ok'] } }, validation: { input: false } },
          },
          poke: procedure({
            access: 'public',
            handler: async (context, { mode }) => {
              try {
                return {
                  answer: await context.client.ask(mode === 'free' ? 'chat/free' : 'chat/confirm', { q: mode }),
                };
              } catch (error) {
                return { code: error.code, message: error.message };
              }
            },
          }),
          poll: procedure({
            access: 'public',
            handler: async (context) => {
              const { answers, errors } = await context.server.to('all').ask('chat/confirm', { q: 'bad' });
              return { answers, errors };
            },
          }),
          join: procedure({ access: 'public', handler: async (context) => void context.client.join('all') }),
        },
      },
      { validatorCompiler: returnsAjv },
    );
    const { url } = await bootServer(t, { router, logger: false });
    const client = await connectClient(t, url);
    await client.load('chat');
    client.respond('chat/confirm', (data) => (data.q === 'good' ? { ok: true } : { nope: true }));
    client.respond('chat/free', () => ({ anything: 1 }));
    assert.deepStrictEqual(await client.api.chat.poke({ mode: 'good' }), { answer: { ok: true } });
    const refused = await client.api.chat.poke({ mode: 'bad' });
    assert.strictEqual(refused.code, 400);
    assert.match(refused.message, /Invalid answer: .*must have required property 'ok'/);
    // A level that turns the input check off takes the answer as it came.
    assert.deepStrictEqual(await client.api.chat.poke({ mode: 'free' }), { answer: { anything: 1 } });
    await client.api.chat.join();
    const polled = await client.api.chat.poll();
    assert.deepStrictEqual(polled.answers, []);
    assert.strictEqual(polled.errors[0].code, 400);
  });

  it('should refuse at the host a schema.returns no level can compile', () => {
    const { RpcServer } = require('../../index.js');
    const router = defineRouter({ chat: { emits: { confirm: { schema: { returns: { type: 'object' } } } } } });
    assert.throws(() => new RpcServer({ router, logger: false }), /emits chat\/confirm declares schema validation/);
  });
});

describe('ask answers: shaped on the client by the introspected schema.returns', () => {
  const answerSchema = { type: 'object', required: ['ok'], properties: { ok: { type: 'boolean' } } };
  const clientAjv = {
    compile: (schema) => {
      const validate = (value) => {
        const missing = (schema.required ?? []).filter((key) => value?.[key] === undefined);
        validate.errors = missing.map((key) => ({ message: `must have required property '${key}'`, instancePath: '' }));
        return missing.length === 0;
      };
      return validate;
    },
  };
  const askRouter = () =>
    defineRouter({
      chat: {
        emits: { confirm: { data: { q: 'string' }, schema: { returns: answerSchema } } },
        poke: procedure({
          access: 'public',
          handler: async (context) => {
            try {
              return { answer: await context.client.ask('chat/confirm', { q: 1 }) };
            } catch (error) {
              return { code: error.code, message: error.message };
            }
          },
        }),
      },
    });

  it('should carry schema.returns in introspection, and not under { schemas: false }', () => {
    const router = askRouter();
    assert.deepStrictEqual(router.introspect(['chat']).chat.emits.confirm, {
      data: { q: 'string' },
      schema: { returns: answerSchema },
    });
    assert.deepStrictEqual(router.introspect(['chat'], { schemas: false }).chat.emits.confirm, {
      data: { q: 'string' },
    });
  });

  it("should project the responder's answer with the client's serializerCompiler", async (t) => {
    const { url } = await bootServer(t, { router: askRouter(), validatorCompiler: ajv });
    const client = await connectClient(t, url, { serializerCompiler: projecting });
    await client.load('chat');
    client.respond('chat/confirm', () => ({ ok: true, secret: 'kept here' }));
    assert.deepStrictEqual(await client.api.chat.poke(), { answer: { ok: true } });
  });

  it("should check the answer where the client's validation.output is on, and answer 500 when it does not hold", async (t) => {
    const { url } = await bootServer(t, { router: askRouter(), validatorCompiler: ajv, logger: false });
    const checked = await connectClient(t, url, { validatorCompiler: clientAjv, validation: { output: true } });
    await checked.load('chat');
    checked.respond('chat/confirm', () => ({ nope: true }));
    const refused = await checked.api.chat.poke();
    assert.strictEqual(refused.code, 500);
    assert.match(refused.message, /Invalid answer: .*must have required property 'ok'/);
    // Off by default: the answer leaves as the responder wrote it.
    const unchecked = await connectClient(t, url, { validatorCompiler: clientAjv });
    await unchecked.load('chat');
    unchecked.respond('chat/confirm', () => ({ nope: true }));
    assert.deepStrictEqual(await unchecked.api.chat.poke(), { answer: { nope: true } });
  });

  it('should refuse a client validator that answers a promise, which it does not wait for', async (t) => {
    const { url } = await bootServer(t, { router: askRouter(), validatorCompiler: ajv, logger: false });
    const later = () => async () => true;
    const client = await connectClient(t, url, { validatorCompiler: later, validation: { output: true } });
    await client.load('chat');
    client.respond('chat/confirm', () => ({ nope: true }));
    const refused = await client.api.chat.poke();
    assert.strictEqual(refused.code, 500);
    assert.match(refused.message, /Invalid answer: .*must answer synchronously/);
  });

  it("should refuse 3.x's validation: { ajv } on the client, and take the switches", async () => {
    const { WrpcClient } = require('../../index.js');
    await assert.rejects(
      WrpcClient.connect('ws://127.0.0.1:1/api', { validation: { ajv: clientAjv } }),
      /validation takes the switches \{ input\?, output\? \} since 4\.0/,
    );
    await assert.rejects(
      WrpcClient.connect('ws://127.0.0.1:1/api', { serializerCompiler: 'fjs' }),
      /serializerCompiler must be a function or an object with compile/,
    );
  });
});
