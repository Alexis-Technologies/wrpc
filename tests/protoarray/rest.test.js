'use strict';

// REST bodies under the protoarray codec (protocol.md#rest-bodies): a body
// is written by a schema where it IS the value the schema describes — a
// conventional call's args (the request's Content-Type names the schema's
// id), a declared route's result (the request's Accept asks for it) — on a
// level whose `codec.rest` is on. Everything else stays JSON.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const protoarray = require('@alexify/protoarray');
const binary = require('@alexify/protoarray/binary');
const { Schema } = require('@alexify/metaschema');
const { defineRouter, procedure } = require('../../index.js');
const { protoarrayCodec } = require('../../src/protoarray/index.js');
const { bootServer, connectClient } = require('../helpers/server.js');
const { recorder } = require('../helpers/recorder.js');

const In = new Schema('In', { name: 'string', age: 'number' });
const Out = new Schema('Out', { greeting: 'string', at: 'number' });

const router = (rest = true) =>
  defineRouter(
    {
      users: {
        hello: procedure({
          access: 'public',
          input: In,
          output: Out,
          handler: async (_context, { name, age }) => ({ greeting: `hi ${name} ${age}`, at: 1 }),
        }),
        get: procedure({
          access: 'public',
          output: Out,
          http: { method: 'GET', path: '/people/:name' },
          handler: async (_context, { params }) => ({ greeting: `hi ${params.name}`, at: 2 }),
        }),
      },
    },
    { codec: { rest } },
  );

const codec = (extra = {}) => protoarrayCodec({ protoarray, binary, ...extra });
const typeOf = (schema) => `application/x-protoarray; schema=${protoarray.Schema.from(schema).id}`;

describe('REST bodies under the protoarray codec', () => {
  it("should read a conventional call's body written by its args' schema", async (t) => {
    const { origin } = await bootServer(t, { router: router(), codec: codec() });
    const res = await fetch(`${origin}/api/users/hello`, {
      method: 'POST',
      headers: { 'Content-Type': typeOf(In) },
      body: JSON.stringify(['Ada', 36]),
    });
    assert.equal(res.status, 200);
    assert.deepEqual((await res.json()).result, { greeting: 'hi Ada 36', at: 1 });
  });

  it('should answer 415 to a body that names a schema the server does not read it by', async (t) => {
    const { origin } = await bootServer(t, { router: router(), codec: codec() });
    const other = new Schema('In', { name: 'string' });
    const res = await fetch(`${origin}/api/users/hello`, {
      method: 'POST',
      headers: { 'Content-Type': typeOf(other) },
      body: JSON.stringify(['Ada']),
    });
    assert.equal(res.status, 415);
    const off = await bootServer(t, { router: router(false), codec: codec() });
    const refused = await fetch(`${off.origin}/api/users/hello`, {
      method: 'POST',
      headers: { 'Content-Type': typeOf(In) },
      body: JSON.stringify(['Ada', 36]),
    });
    assert.equal(refused.status, 415, 'codec.rest is off');
  });

  it("should write a declared route's result by its schema for a caller that asks, JSON for one that does not", async (t) => {
    const { origin } = await bootServer(t, { router: router(), codec: codec() });
    const typed = await fetch(`${origin}/api/people/ada`, { headers: { Accept: 'application/x-protoarray' } });
    assert.equal(typed.headers.get('content-type'), typeOf(Out));
    assert.deepEqual(await typed.json(), ['hi ada', 2]);
    assert.match(typed.headers.get('vary') ?? '', /Accept/);
    const plain = await fetch(`${origin}/api/people/ada`);
    assert.deepEqual(await plain.json(), { greeting: 'hi ada', at: 2 });
  });

  it('should write a result that does not fit its schema as JSON, to a caller that asked for it typed too', async (t) => {
    const log = recorder();
    const odd = defineRouter(
      {
        users: {
          get: procedure({
            access: 'public',
            output: Out,
            http: { method: 'GET', path: '/people/:name' },
            handler: async () => ['not', 'an', 'Out'],
          }),
        },
      },
      { codec: { rest: true } },
    );
    const { origin } = await bootServer(t, { router: odd, codec: codec(), logger: log.writer });
    const res = await fetch(`${origin}/api/people/ada`, { headers: { Accept: 'application/x-protoarray' } });
    assert.equal(res.status, 200);
    assert.ok(!res.headers.get('content-type').startsWith('application/x-protoarray'));
    assert.deepEqual(await res.json(), ['not', 'an', 'Out']);
    assert.deepEqual(
      log.loud().map((entry) => [entry.level, entry.event, entry.key]),
      [['warn', 'payload.untyped', 'r:users/get']],
    );
  });

  it('should refuse a typed result that does not hold by its schema with a 500, not as a request that failed', async (t) => {
    const { origin } = await bootServer(t, { router: router(), codec: codec() });
    const contract = { 'r:users/get': protoarray.Schema.from(Out) };
    // The typed body, mangled on the way back: its type still names the schema.
    const mangled = async (url, init) => {
      const res = await globalThis.fetch(url, init);
      const type = res.headers.get('content-type') ?? '';
      if (!type.startsWith('application/x-protoarray')) return res;
      await res.arrayBuffer();
      return new Response('"not the wire of Out"', { status: 200, headers: { 'content-type': type } });
    };
    const client = await connectClient(t, `${origin}/api`, { codec: codec({ contract }), fetch: mangled });
    await client.load('users');
    await assert.rejects(client.api.users.get({ params: { name: 'bo' } }), (error) => {
      assert.equal(error.code, 500);
      assert.equal(error.message, 'Invalid typed result');
      return true;
    });
  });

  it('should write what an onSend hook replaced the payload with, whoever asks for the typed body', async (t) => {
    const masked = defineRouter(
      {
        users: {
          get: procedure({
            access: 'public',
            output: Out,
            http: { method: 'GET', path: '/people/:name' },
            handler: async (_context, { params }) => ({ greeting: `hi ${params.name}`, at: 2 }),
          }),
        },
      },
      {
        codec: { rest: true },
        hooks: { onSend: (_context, _packet, payload) => JSON.stringify({ ...JSON.parse(payload), greeting: '***' }) },
      },
    );
    const { origin } = await bootServer(t, { router: masked, codec: codec() });
    // The hook's word is the answer — never the result written again by its
    // schema, which a caller could ask for to read around the hook.
    for (const headers of [{ Accept: 'application/x-protoarray' }, {}]) {
      const res = await fetch(`${origin}/api/people/ada`, { headers });
      assert.ok(!res.headers.get('content-type').startsWith('application/x-protoarray'));
      assert.deepEqual(await res.json(), { greeting: '***', at: 2 });
    }
  });

  it("should read a typed result on the client's REST leg when it holds the schema", async (t) => {
    const { origin } = await bootServer(t, { router: router(), codec: codec() });
    const contract = { 'r:users/get': protoarray.Schema.from(Out) };
    const types = [];
    const tracked = async (url, init) => {
      const res = await globalThis.fetch(url, init);
      types.push(res.headers.get('content-type'));
      return res;
    };
    const client = await connectClient(t, `${origin}/api`, { codec: codec({ contract }), fetch: tracked });
    await client.load('users');
    assert.deepEqual(await client.api.users.get({ params: { name: 'bo' } }), { greeting: 'hi bo', at: 2 });
    assert.ok(types.includes(typeOf(Out)));
  });
});
