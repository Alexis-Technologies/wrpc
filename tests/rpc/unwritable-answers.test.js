'use strict';

// An answer nobody can write — a BigInt in an error's details, a cycle, a
// hook's word that is no JSON — is answered all the same, and says so in the
// log. Over every carrier it is hostile-hooks-contract.js; here is what only
// one of them has.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { defineRouter, procedure, WrpcError } = require('../../index.js');
const { bootServer, connectClient, waitFor } = require('../helpers/server.js');
const { recorder } = require('../helpers/recorder.js');

const JSON_TYPE = { 'content-type': 'application/json' };
const PUBLIC = Object.freeze({ access: 'public' });
const refused = (options) => async () => {
  throw new WrpcError('Refused', options);
};
const post = async (url, body) => {
  const res = await fetch(url, { method: 'POST', headers: JSON_TYPE, body: JSON.stringify(body) });
  return { status: res.status, text: await res.text() };
};
const call = (id, method) => ({ type: 'call', id, method, args: {} });

describe('an answer nobody can write', () => {
  it('should be an error of its own in a batch, and leave the others as they are', async (t) => {
    const log = recorder();
    const router = defineRouter({
      u: {
        big: procedure({ ...PUBLIC, handler: async () => ({ n: 1n }) }),
        details: procedure({ ...PUBLIC, handler: refused({ code: 409, details: { n: 1n } }) }),
        fine: procedure({ ...PUBLIC, handler: async () => 'fine' }),
      },
    });
    const { origin } = await bootServer(t, { router, logger: log.writer });
    const batch = [call('1', 'u/big'), call('2', 'u/fine'), call('3', 'u/details'), call('4', 'u/fine')];
    const { status, text } = await post(`${origin}/api`, batch);
    assert.equal(status, 200);
    assert.deepEqual(JSON.parse(text), [
      { type: 'callback', id: '1', error: { message: 'Internal Server Error', code: 500 } },
      { type: 'callback', id: '2', result: 'fine' },
      { type: 'callback', id: '3', error: { message: 'Refused', code: 409 } },
      { type: 'callback', id: '4', result: 'fine' },
    ]);
    assert.deepEqual(
      log.all('answer.unwritable').map(({ id, level }) => [id, level]),
      [
        ['1', 'warn'],
        ['3', 'debug'],
      ],
    );
  });

  it('should keep back an error an onSend hook had its say on, under a body codec', async (t) => {
    const rest = {
      contentType: 'application/x-app',
      encode: (value) => Buffer.from(JSON.stringify(value)),
      decode: (bytes) => JSON.parse(Buffer.from(bytes).toString()),
    };
    const router = defineRouter({
      u: {
        fail: procedure({
          ...PUBLIC,
          http: { method: 'POST', path: '/fail' },
          onSend: async () => 'sealed',
          handler: refused({ code: 400 }),
        }),
      },
    });
    const { origin } = await bootServer(t, {
      router,
      logger: false,
      codec: { encode: JSON.stringify, decode: JSON.parse, rest },
    });
    assert.deepEqual(await post(`${origin}/api/fail`, {}), {
      status: 400,
      text: '{"message":"Bad Request","code":400}',
    });
  });

  it('should be the end of a feed as of a call', async (t) => {
    const router = defineRouter({
      u: {
        feed: procedure({
          ...PUBLIC,
          handler: async function* () {
            yield 1;
            throw new WrpcError('Refused', { code: 409, details: { n: 1n } });
          },
        }),
      },
    });
    const { url } = await bootServer(t, { router, logger: false });
    const client = await connectClient(t, url);
    await client.load('u');
    const values = [];
    let error = null;
    client.api.u.feed.subscribe({}, { onData: (value) => values.push(value), onError: (thrown) => (error = thrown) });
    await waitFor(() => error !== null);
    assert.deepEqual([values, error.code, error.message], [[1], 409, 'Refused']);
  });
});

describe('the status of an endpoint whose error has a code of its own', () => {
  it('should be a 500 where the code is none of an error in HTTP, the code kept in the body', async (t) => {
    const codes = [42, 101, 204, 302, 400.5, 1001];
    const units = {};
    for (const code of codes) {
      const http = { method: 'POST', path: `/c${String(code).replace('.', '-')}` };
      units[`c${codes.indexOf(code)}`] = procedure({ ...PUBLIC, http, handler: refused({ code, expose: true }) });
    }
    const { origin } = await bootServer(t, { router: defineRouter({ u: units }), logger: false });
    for (const code of codes) {
      const { status, text } = await post(`${origin}/api/c${String(code).replace('.', '-')}`, {});
      assert.deepEqual([status, JSON.parse(text)], [500, { message: 'Refused', code }], `code ${code}`);
    }
  });
});

describe('a host whose RPC is switched off', () => {
  it('should answer a packet under the numeric id a 1.0 client gave it', async (t) => {
    const router = defineRouter({ u: { x: procedure({ ...PUBLIC, handler: async () => 1 }) } });
    const { origin } = await bootServer(t, { router, logger: false, acceptRpc: false });
    const { text } = await post(`${origin}/api`, [call(7, 'u/x'), call('b', 'u/x')]);
    assert.deepEqual(
      JSON.parse(text).map(({ id, error }) => [id, error.code]),
      [
        [7, 503],
        ['b', 503],
      ],
    );
  });
});
