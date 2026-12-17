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

describe('parsing: a REST body after access', () => {
  it('should hand preParsing the body as it arrived, parse it after, and answer 400 for one that does not parse', async (t) => {
    const seen = [];
    const router = defineRouter({
      items: {
        create: procedure({
          access: 'public',
          http: { method: 'POST', path: '/items' },
          preParsing: async (_context, raw) => void seen.push(['raw', Buffer.isBuffer(raw.body) || typeof raw.body]),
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
    assert.deepStrictEqual(seen, [['raw', true]]);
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
