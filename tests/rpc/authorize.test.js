'use strict';

// The two rights of a call (`auth.preAuthorize`, since 4.0): when they are
// asked, what of the payload is parsed for them, and what they are asked with
// again while what the call left behind lasts. Every carrier's half is in
// rights-contract.js; the identity in front of them in auth-admission.test.js.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { defineRouter, procedure } = require('../../index.js');
const { bearerTransport } = require('../../src/auth/index.js');
const { bootServer, connectClient, waitFor } = require('../helpers/server.js');
const { RemoteStore } = require('../helpers/store.js');

const bearer = { headers: { authorization: 'Bearer t' } };

const boot = async (t, units, { auth, hooks, options = {} } = {}) => {
  const store = new RemoteStore();
  store.rows.set('t', { id: 'u1', role: 'admin' });
  const booted = await bootServer(t, {
    router: defineRouter(units, { hooks }),
    sessions: { store, transport: bearerTransport() },
    auth,
    ...options,
  });
  return { ...booted, store };
};

// What is parsed while `work` runs, of the texts that hold `mark`.
const parsesOf = async (mark, work) => {
  const { parse } = JSON;
  const parsed = [];
  JSON.parse = (text, ...rest) => {
    if (`${text}`.includes(mark)) parsed.push(`${text}`);
    return parse(text, ...rest);
  };
  try {
    await work();
  } finally {
    JSON.parse = parse;
  }
  return parsed;
};

describe('auth.preAuthorize: the args it reads', () => {
  const endpoint = (options) => procedure({ http: { method: 'POST', path: '/p/:id' }, ...options });
  const post = (origin, body, path = '/api/p/7?q=1') =>
    fetch(`${origin}${path}`, {
      method: 'POST',
      headers: { ...bearer.headers, 'content-type': 'application/json' },
      body,
    });

  it('should parse a body once, and only for a function that reads it', async (t) => {
    const seen = [];
    const get = endpoint({ handler: async (_context, args) => args });
    for (const isRead of [true, false]) {
      const preAuthorize = (_context, _principal, _authz, extra) => {
        if (isRead) seen.push(extra.args, extra.args);
        return isRead;
      };
      const { origin } = await boot(t, { p: { get } }, { auth: { preAuthorize } });
      let answer = null;
      const parsed = await parsesOf('MARK', async () => (answer = await post(origin, '{"a":"MARK"}')));
      assert.equal(answer.status, isRead ? 200 : 403);
      assert.deepEqual(parsed, isRead ? ['{"a":"MARK"}'] : []);
    }
    const args = { params: { id: '7' }, query: { q: '1' }, body: { a: 'MARK' } };
    assert.deepEqual(seen, [args, args]);
  });

  it('should give a conventional call the bag of its query and its body', async (t) => {
    const seen = [];
    const preAuthorize = (_context, _principal, _authz, extra) => seen.push(extra.args) > 0;
    const { origin } = await boot(t, { p: { get: procedure({ handler: async () => 1 }) } }, { auth: { preAuthorize } });
    assert.equal((await post(origin, '{"a":1}', '/api/p/get?q=1')).status, 200);
    assert.deepEqual(seen, [{ q: '1', a: 1 }]);
  });

  it('should answer 400 for a payload only a preParsing hook can open, and leave what it opened to the call', async (t) => {
    const open = (_context, raw) => Buffer.from(`${Buffer.from(raw)}`, 'base64').toString();
    const units = { p: { get: endpoint({ preParsing: open, handler: async (_context, { body }) => body }) } };
    const sealed = Buffer.from('{"a":1}').toString('base64');
    const reads = await boot(t, units, { auth: { preAuthorize: (_c, _p, _a, extra) => extra.args !== null } });
    assert.equal((await post(reads.origin, sealed)).status, 400);
    const blind = await boot(t, units, { auth: { preAuthorize: () => true } });
    const answer = await post(blind.origin, sealed);
    assert.deepEqual([answer.status, await answer.json()], [200, { a: 1 }]);
  });

  it('should ask an inbound event and a feed the same way', async (t) => {
    const seen = [];
    const preAuthorize = (context, _principal, _authz, extra) => {
      seen.push([context.method, extra.args]);
      return extra.args.ok;
    };
    const heard = [];
    const feed = async function* (_context, args) {
      yield args;
    };
    const units = {
      p: {
        feed: procedure({ handler: feed }),
        on: { said: procedure({ handler: async (_context, data) => void heard.push(data) }) },
      },
    };
    const { url } = await boot(t, units, { auth: { preAuthorize } });
    const client = await connectClient(t, url, bearer);
    client.sendEvent('p/said', { ok: false });
    client.sendEvent('p/said', { ok: true });
    await waitFor(() => heard.length === 1);
    assert.deepEqual(heard, [{ ok: true }]);
    await client.load('p');
    const ends = [];
    for (const ok of [false, true]) {
      client.api.p.feed.subscribe({ ok }, { onError: ({ code }) => ends.push(code), onEnd: () => ends.push('end') });
      await waitFor(() => ends.length === (ok ? 2 : 1));
    }
    assert.deepEqual(ends, [403, 'end']);
    assert.deepEqual(
      seen.filter(([method]) => method.startsWith('p/')).map(([method, { ok }]) => [method, ok]),
      [
        ['p/said', false],
        ['p/said', true],
        ['p/feed', false],
        ['p/feed', true],
      ],
    );
  });

  it('should read the args again at every look, and hold on to nothing else of a call that is over', async (t) => {
    const looks = [];
    const preAuthorize = (context, _principal, _authz, extra) => {
      if (context.method === 'p/watch') looks.push(extra);
      return true;
    };
    const units = { p: { watch: procedure({ handler: async (context) => void context.watch() }) } };
    const { server, url } = await boot(t, units, { auth: { preAuthorize, revalidate: 0 } });
    const client = await connectClient(t, url, bearer);
    await client.call('p/watch', { org: 'o1' });
    await server.rpc.recheck({ subject: 'u1' });
    await waitFor(() => looks.length === 2);
    const [, look] = looks;
    assert.deepEqual([look.args, look.transport, look.via], [{ org: 'o1' }, 'ws', 'packet']);
    assert.deepEqual([look.source, look.result], [undefined, undefined]);
  });
});
