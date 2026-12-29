'use strict';

// The rights a client asks itself (`preAuthorize`, `authorize`, since 4.0):
// the functions of a server's policy, at the same stages and with the same
// arguments, for a method whose `authz` introspection carries. Advice: the
// server asks its own in any case.

const timers = require('node:timers/promises');
const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { defineRouter, procedure, ClientWsTransport, ClientHttpTransport } = require('../../index.js');
const { bearerTransport } = require('../../src/auth/index.js');
const { defineHooks } = require('../../src/client/hooks.js');
const { bootServer, connectClient, waitFor } = require('../helpers/server.js');
const { RemoteStore } = require('../helpers/store.js');

const ADA = Object.freeze({ id: 'ada', orgs: ['o1'] });
const LOCAL = { reason: 'forbidden', local: true };
const bearer = { headers: { authorization: 'Bearer t' } };

const ORG = { type: 'object', required: ['org'] };
// `required` alone, for both ends.
const validatorCompiler = ({ schema }) => {
  const validate = (value) => {
    const missing = (schema.required ?? []).filter((key) => value?.[key] === undefined);
    validate.errors = missing.map((key) => ({ message: `must have '${key}'`, instancePath: '' }));
    return missing.length === 0;
  };
  return validate;
};

const boot = async (t, { auth = {}, client: options = {}, transport = {} } = {}) => {
  // What the server heard of: every call and feed, whatever came of it.
  const heard = [];
  const feed = async function* (_context, { org }) {
    yield org;
    await new Promise(() => {});
  };
  const router = defineRouter(
    {
      orgs: {
        auth: { authz: { resource: 'org' } },
        read: procedure({
          http: { method: 'POST', path: '/orgs/read' },
          schema: { body: ORG },
          auth: { authz: { action: 'read' } },
          handler: async (_context, { body }) => body.org,
        }),
        feed: procedure({ auth: { authz: { action: 'watch' } }, handler: feed }),
      },
      plain: { ping: procedure({ access: 'public', handler: async () => 'pong' }) },
    },
    { hooks: { onRequest: (_context, { type, method }) => void heard.push(`${type} ${method}`) }, validatorCompiler },
  );
  const store = new RemoteStore();
  store.rows.set('t', ADA);
  const sessions = { store, transport: bearerTransport() };
  const booted = await bootServer(t, { router, sessions, auth, introspection: { authz: true } });
  const url = transport.transport === ClientHttpTransport ? `${booted.origin}/api` : booted.url;
  const client = await connectClient(t, url, {
    ...bearer,
    ...transport,
    ...options,
    hooks: defineHooks(options.hooks),
  });
  await client.load('orgs', 'plain');
  heard.length = 0;
  return { ...booted, client, heard };
};
const refusalOf = (promise) =>
  promise.then(
    () => null,
    ({ code, details }) => [code, details],
  );
const args = (org) => ({ params: {}, query: {}, body: { org } });

describe('the rights of a client', () => {
  it('should take the very functions of a server, called alike at both ends', async (t) => {
    const asked = [];
    // One module for both: what a page and a server import.
    const isMember = (principal, body) => principal.orgs.includes(body.org);
    const preAuthorize = (context, principal, authz, extra) => {
      asked.push(['preAuthorize', context.role, context.method, principal, authz, extra.args.body]);
      return isMember(principal, extra.args.body);
    };
    const authorize = (context, principal, authz, { body }) => {
      asked.push(['authorize', context.role, context.method, principal, authz, body]);
      context.state.org = body.org;
      return isMember(principal, body);
    };
    const { client, heard } = await boot(t, {
      auth: { preAuthorize, authorize },
      client: { preAuthorize, authorize, principal: ADA },
    });
    asked.length = 0;
    assert.equal(await client.api.orgs.read(args('o1')), 'o1');
    const authz = { resource: 'org', action: 'read' };
    const word = (stage, role) => [stage, role, 'orgs/read', { ...ADA }, authz, { org: 'o1' }];
    assert.deepEqual(asked, [
      word('preAuthorize', 'caller'),
      word('authorize', 'caller'),
      word('preAuthorize', 'handler'),
      word('authorize', 'handler'),
    ]);
    heard.length = 0;
    assert.deepEqual(await refusalOf(client.api.orgs.read(args('o2'))), [403, LOCAL]);
    assert.deepEqual(heard, [], 'nothing on the wire');
  });

  for (const transport of [ClientWsTransport, ClientHttpTransport]) {
    it(`should refuse by anything but true and undefined, over ${transport.kind}`, async (t) => {
      for (const stage of ['preAuthorize', 'authorize']) {
        let word = null;
        const world = await boot(t, { client: { [stage]: () => word() }, transport: { transport } });
        const { client, heard } = world;
        for (const [own, expected] of [
          [() => true, null],
          [async () => true, null],
          // This end does not know the record: the server says.
          [() => undefined, null],
          [async () => undefined, null],
          [() => false, [403, LOCAL]],
          [async () => false, [403, LOCAL]],
          [() => null, [403, LOCAL]],
          [() => 'yes', [403, LOCAL]],
        ]) {
          word = own;
          heard.length = 0;
          assert.deepEqual(await refusalOf(client.api.orgs.read(args('o1'))), expected, `${stage}: ${own}`);
          assert.equal(heard.length, expected === null ? 1 : 0);
        }
      }
    });
  }

  it('should reject with what a right threw, and neither retry nor refresh for it', async (t) => {
    let asked = 0;
    let refreshes = 0;
    const { client, heard } = await boot(t, {
      client: {
        authorize: () => {
          asked++;
          throw Object.assign(new Error('The cache is gone'), { code: 401 });
        },
        refresh: async () => void refreshes++,
        retry: { attempts: 3, on: [401], minDelay: 1 },
      },
    });
    await assert.rejects(client.api.orgs.read(args('o1')), /The cache is gone/);
    assert.deepEqual([asked, refreshes, heard], [1, 0, []]);
  });

  it('should ask nothing of a method introspection says nothing of, nor of a call by name', async (t) => {
    const never = () => {
      throw new Error('asked');
    };
    const { client } = await boot(t, { client: { preAuthorize: never, authorize: never } });
    assert.equal(await client.api.plain.ping(), 'pong');
    assert.equal(await client.call('orgs/read', args('o1')), 'o1');
  });

  it('should stand around the check of the args, which hooks may have changed', async (t) => {
    const order = [];
    const { client, heard } = await boot(t, {
      client: {
        validatorCompiler,
        preAuthorize: (_context, _principal, _authz, extra) => order.push(['preAuthorize', extra.args.body]) > 0,
        authorize: (_context, _principal, _authz, { body }) => order.push(['authorize', { ...body }]) > 0,
        // A page that knows its organization fills it in for every call.
        hooks: { preValidation: (_context, { body }) => void (body?.isKnown && (body.org = 'o1')) },
      },
    });
    assert.equal(await client.api.orgs.read({ params: {}, query: {}, body: { isKnown: true } }), 'o1');
    assert.deepEqual(
      order.map(([stage]) => stage),
      ['preAuthorize', 'authorize'],
    );
    assert.deepEqual(order[1][1], { isKnown: true, org: 'o1' }, 'the args that leave');
    order.length = 0;
    heard.length = 0;
    const invalid = await refusalOf(client.api.orgs.read({ params: {}, query: {}, body: {} }));
    assert.equal(invalid[0], 400);
    assert.deepEqual([order.length, heard], [1, []], 'authorize is asked of valid args alone');
  });
});

describe('the principal of a client', () => {
  it('should be a value or a function asked for every attempt, and null where there is none', async (t) => {
    let user = { id: 'u1' };
    for (const [principal, expected] of [
      [ADA, 'ada'],
      [() => user, 'u1'],
      [async () => user, 'u1'],
      [() => null, null],
      [undefined, null],
    ]) {
      const seen = [];
      const { client } = await boot(t, {
        client: {
          principal,
          preAuthorize: (context, who) => seen.push([who?.id ?? null, context.principal === who]) > 0,
        },
      });
      await client.api.orgs.read(args('o1'));
      assert.deepEqual(seen, [[expected, true]], String(principal));
    }
    const seen = [];
    const options = { principal: () => user, authorize: (_context, who) => seen.push(who.id) > 0 };
    const { client } = await boot(t, { client: options });
    await client.api.orgs.read(args('o1'));
    user = { id: 'u2' };
    await client.api.orgs.read(args('o1'));
    assert.deepEqual(seen, ['u1', 'u2'], 'an account that was switched');
  });

  it('should be on the context of every hook, on either side', async (t) => {
    const seen = [];
    const hooks = { onRequest: (context) => void seen.push([context.role, context.principal.id]) };
    const { client, server } = await boot(t, { client: { principal: ADA, hooks } });
    seen.length = 0;
    await client.call('plain/ping');
    client.respond('orgs/poll', async () => 1);
    const [peer] = server.rpc.clients;
    await peer.ask('orgs/poll', {});
    assert.deepEqual(seen, [
      ['caller', 'ada'],
      ['handler', 'ada'],
    ]);
  });
});

describe('the rights of a client: a feed', () => {
  const open = (client, org) => {
    const feed = { values: [], error: null };
    const onError = ({ code, details }) => (feed.error = [code, details]);
    feed.handle = client.api.orgs.feed.subscribe({ org }, { onData: (value) => feed.values.push(value), onError });
    return feed;
  };

  it('should refuse it before the server hears of it, by a promise as well', async (t) => {
    const sent = t.mock.method(WebSocket.prototype, 'send');
    const packets = (type) => sent.mock.calls.filter(({ arguments: [text] }) => `${text}`.includes(`"${type}"`)).length;
    for (const isLater of [false, true]) {
      const authorize = (_context, _principal, _authz, { org }) => {
        const word = org === 'o1';
        return isLater ? Promise.resolve(word) : word;
      };
      const { client, heard, server } = await boot(t, { client: { authorize } });
      const [peer] = server.rpc.clients;
      const refused = open(client, 'o2');
      await waitFor(() => refused.error !== null);
      assert.deepEqual(refused.error, [403, LOCAL]);
      assert.equal(refused.handle.closed, true);
      await timers.setTimeout(10);
      assert.deepEqual([heard, peer.subscriptions.size], [[], 0]);
      assert.deepEqual([packets('subscribe'), packets('unsubscribe')], [0, 0]);
      const allowed = open(client, 'o1');
      await waitFor(() => allowed.values.length === 1);
      assert.deepEqual(heard, ['subscribe orgs/feed']);
      allowed.handle.unsubscribe();
      await waitFor(() => peer.subscriptions.size === 0);
      assert.deepEqual([packets('subscribe'), packets('unsubscribe')], [1, 1]);
      sent.mock.resetCalls();
    }
  });

  it('should ask again where it is opened again, and leave nothing behind when it throws', async (t) => {
    let isBroken = false;
    let asked = 0;
    const authorize = () => {
      asked++;
      if (isBroken) throw new Error('boom');
      return true;
    };
    const reconnect = { minDelay: 5, maxDelay: 10 };
    const { client, server } = await boot(t, { client: { authorize, reconnect } });
    const feed = open(client, 'o1');
    await waitFor(() => feed.values.length === 1);
    const cut = async () => {
      const back = new Promise((resolve) => client.once('reconnect', resolve));
      for (const peer of server.rpc.clients) peer.close();
      return back;
    };
    await cut();
    await waitFor(() => feed.values.length === 2);
    assert.equal(asked, 2);
    isBroken = true;
    await cut();
    await waitFor(() => feed.error !== null);
    assert.equal(feed.handle.closed, true);
    assert.equal((await cut()).subscriptions, 0);
    assert.equal(asked, 3);
  });
});
