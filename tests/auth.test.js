'use strict';

const timers = require('node:timers/promises');
const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { Server, WrpcClient, defineRouter, procedure, ClientHttpTransport } = require('../index.js');
const {
  isTokenStore,
  memoryStore,
  webStorage,
  cookieStorage,
  bearerAuth,
  bearerTransport,
  payloadTransport,
} = require('../src/auth/index.js');
const { waitFor } = require('./helpers/wait.js');

// ---------------------------------------------------------------------------
// The store contract, run against every implementation — the engineContract
// pattern: one spec, many implementations.

const fakeWebStorage = () => {
  const map = new Map();
  return {
    getItem: (key) => (map.has(key) ? map.get(key) : null),
    setItem: (key, value) => void map.set(key, String(value)),
    removeItem: (key) => void map.delete(key),
  };
};

const fakeDocument = () => {
  // Enough of document.cookie for the store: an accessor that appends on
  // assignment and serializes name=value pairs on read, honouring Max-Age=0.
  const jar = new Map();
  return {
    get cookie() {
      return [...jar.entries()].map(([name, value]) => `${name}=${value}`).join('; ');
    },
    set cookie(text) {
      const [pair, ...attrs] = String(text).split('; ');
      const eq = pair.indexOf('=');
      const name = pair.slice(0, eq);
      if (attrs.some((attr) => attr === 'Max-Age=0')) jar.delete(name);
      else jar.set(name, pair.slice(eq + 1));
    },
  };
};

const STORES = [
  ['memoryStore', () => memoryStore()],
  ['webStorage', () => webStorage(fakeWebStorage())],
  ['cookieStorage', () => cookieStorage(fakeDocument())],
];

describe('token stores', () => {
  describe('one contract, every implementation', () => {
    for (const [name, build] of STORES) {
      it(`should hold for ${name}`, async () => {
        const store = build();
        assert.strictEqual(isTokenStore(store), true);
        assert.ok((await store.get('tokens')) === undefined || (await store.get('tokens')) === null);
        await store.set('tokens', { access: 'a1', refresh: 'r1' });
        assert.deepStrictEqual(await store.get('tokens'), { access: 'a1', refresh: 'r1' });
        await store.set('tokens', { access: 'a2' });
        assert.deepStrictEqual(await store.get('tokens'), { access: 'a2' }, 'set replaces');
        await store.delete('tokens');
        const gone = await store.get('tokens');
        assert.ok(gone === undefined || gone === null, 'delete removes');
        await store.delete('tokens'); // idempotent
      });
    }
  });

  it('should isolate applications by prefix', async () => {
    const backing = fakeWebStorage();
    const a = webStorage(backing, { prefix: 'a:' });
    const b = webStorage(backing, { prefix: 'b:' });
    await a.set('tokens', { access: '1' });
    assert.strictEqual(await b.get('tokens'), undefined);
  });
});

// ---------------------------------------------------------------------------
// The server halves on their own

describe('bearerTransport and payloadTransport on their own', () => {
  it('should read in bearerTransport the header, then the subprotocol offer, then the parsed declared bag', () => {
    const transport = bearerTransport();
    assert.strictEqual(transport.ambient, false);
    assert.strictEqual(transport.read({ headers: { authorization: 'Bearer abc' } }), 'abc');
    assert.strictEqual(transport.read({ headers: { authorization: 'Basic abc' } }), null);
    // The ws subprotocol carrier: the client offers wrpc.bearer.<token> next
    // to the wire revision, keeping the credential out of the connect URL.
    assert.strictEqual(transport.read({ headers: { 'sec-websocket-protocol': 'wrpc.v1, wrpc.bearer.tok9' } }), 'tok9');
    // The declared bag arrives PARSED from the core (kebab keys, capped on the
    // configurable metaMaxBytes) — this module never re-derives it from the
    // URL, so it cannot drift from the core parser.
    assert.strictEqual(transport.read({ headers: {}, declared: { authorization: 'Bearer fromquery' } }), 'fromquery');
    assert.strictEqual(
      transport.read({ headers: { authorization: 'Bearer real' }, declared: { authorization: 'Bearer other' } }),
      'real',
    );
    const raw = encodeURIComponent(JSON.stringify({ Authorization: 'Bearer fromquery' }));
    assert.strictEqual(transport.read({ headers: {}, url: `/api?wrpc_h=${raw}` }), null);
    assert.strictEqual(transport.write('abc'), null);
  });

  it('should read in payloadTransport the declared meta field (header and ws query)', () => {
    const transport = payloadTransport();
    const meta = encodeURIComponent(JSON.stringify({ token: 'tok1', v: '1' }));
    assert.strictEqual(transport.read({ headers: { 'x-wrpc-meta': meta } }), 'tok1');
    assert.strictEqual(transport.read({ headers: {}, url: `/api?wrpc_meta=${meta}` }), 'tok1');
    assert.strictEqual(transport.read({ headers: {}, url: '/api?other=1' }), null);
    assert.strictEqual(payloadTransport({ field: 'sid' }).read({ headers: { 'x-wrpc-meta': meta } }), null);
  });
});

// ---------------------------------------------------------------------------
// bearerAuth end to end: sign in -> store -> reconnect presents the header
// -> the upgrade restores the session BEFORE the session-gated re-subscribe.

const bearerBoot = async (t) => {
  const state = { signIns: 0, refreshes: 0, subscribes: 0, expired: new Set() };
  const definition = defineRouter({
    auth: {
      signIn: procedure({
        access: 'public',
        handler: async (context) => {
          state.signIns++;
          context.client.startSession(undefined, { user: 'noa' });
          return { access: context.session.token };
        },
      }),
      refresh: procedure({
        access: 'public',
        handler: async (context, { access }) => {
          state.refreshes++;
          // A rotated pair: the old token dies, the live connection is
          // re-bound, the stored pair covers the next connection.
          state.expired.add(access);
          context.client.startSession(undefined, { user: 'noa' });
          return { access: context.session.token };
        },
      }),
    },
    secure: {
      whoami: procedure({ access: 'session', handler: async (context) => context.session.state.user }),
      feed: procedure.subscription({
        access: 'session',
        // oxlint-disable-next-line require-yield -- a feed that yields nothing on purpose: the test counts the subscribes
        handler: async function* (_context, _args, { signal }) {
          state.subscribes++;
          await timers.setTimeout(60_000, undefined, { signal }).catch(() => {});
        },
      }),
    },
  });
  const server = new Server({
    router: definition,
    host: '127.0.0.1',
    port: 0,
    protocol: 'http',
    logger: false,
    timeouts: { bind: 50 },
    introspection: 'session',
    sessions: { transport: bearerTransport() },
  });
  await server.listen();
  t.after(() => server.close());
  return { server, port: server.address().port, state };
};

describe('bearerAuth end to end', () => {
  it('should run the full cycle over a real server with a bearer token transport', async (t) => {
    const { server, port, state } = await bearerBoot(t);
    const store = memoryStore();
    const client = await WrpcClient.connect(
      `ws://127.0.0.1:${port}/api`,
      Object.assign(
        { heartbeat: false, logger: false, reconnectTimeout: 10 },
        bearerAuth({
          store,
          signIn: (c) => c.call('auth/signIn'),
          refresh: async (c, tokens) => c.call('auth/refresh', { access: tokens?.access }),
        }),
      ),
    );
    t.after(() => void client.close());

    // First connect: nothing stored -> signIn ran, the pair is in the store.
    assert.strictEqual(state.signIns, 1);
    const stored = await store.get('tokens');
    assert.ok(stored.access);

    // The session is live (bound by startSession over the socket): a gated
    // load and subscription work.
    await client.load('secure');
    assert.strictEqual(await client.api.secure.whoami(), 'noa');
    client.api.secure.feed.subscribe({}, {});
    await waitFor(() => state.subscribes === 1, 'the subscription never opened');

    // Reconnect: the stored token rides the upgrade (wrpc_h), the bearer
    // transport restores the session BEFORE the re-subscribe — signIn must
    // NOT run again, and the session-gated feed must resume.
    for (const connection of server.wsServer.connections) connection.terminate();
    await waitFor(() => state.subscribes === 2, 'the gated subscription did not survive the reconnect');
    assert.strictEqual(state.signIns, 1, 'the stored credential made a second signIn unnecessary');
  });

  it('should refresh a mid-session refusal once, rotate the pair and retry', async (t) => {
    const { server, port, state } = await bearerBoot(t);
    const store = memoryStore();
    const client = await WrpcClient.connect(
      `ws://127.0.0.1:${port}/api`,
      Object.assign(
        { heartbeat: false, logger: false, reconnect: false },
        bearerAuth({
          store,
          signIn: (c) => c.call('auth/signIn'),
          refresh: async (c, tokens) => c.call('auth/refresh', { access: tokens?.access }),
        }),
      ),
    );
    t.after(() => void client.close());
    await client.load('secure');
    const before = (await store.get('tokens')).access;

    // Expire the session server-side: the next gated call is refused with
    // wrpc's own 403, which bearerAuth's default `on` covers.
    for (const serverClient of server.clients) await serverClient.finalizeSession();

    // The refused call triggers ONE refresh (auth/refresh re-binds the live
    // connection via startSession) and is retried exactly once.
    assert.strictEqual(await client.api.secure.whoami(), 'noa');
    assert.strictEqual(state.refreshes, 1);
    const rotated = (await store.get('tokens')).access;
    assert.notStrictEqual(rotated, before, 'the stored pair was rotated');
    assert.strictEqual(state.signIns, 1, 'refresh healed the session without a second signIn');
  });

  it('should keep the pair on a THROWING refresh, and clear it once the client signs out', async () => {
    const store = memoryStore();
    store.set('tokens', { access: 'dead', refresh: 'revoked' });
    const options = bearerAuth({
      store,
      signIn: () => null,
      refresh: () => {
        throw new Error('server restarting');
      },
    });
    await assert.rejects(options.refresh.handler({}, new Error('401')), /server restarting/);
    // Whether the pair is dead is the client's to tell: a 503 of a server
    // restarting must not cost the user the pair.
    assert.deepStrictEqual(store.get('tokens'), { access: 'dead', refresh: 'revoked' });
    // Signed out — the credential was refused: the pair goes, or every later
    // reconnect's authenticate would short-circuit on a corpse.
    await options.onSignOut();
    assert.strictEqual(store.get('tokens'), undefined);
  });
});

// ---------------------------------------------------------------------------
// The carrier matrix: one payloadTransport server, every carrier x both
// meta spellings — the drift this matrix exists to catch is a token that
// restores on ws but silently 403s on http/sse under metaFormat 'prefixed'.

const { ClientSseTransport } = require('../src/sse/index.js');

const payloadBoot = async (t) => {
  const definition = defineRouter({
    auth: {
      signIn: procedure({
        access: 'public',
        handler: async (context) => {
          context.client.startSession(undefined, { user: 'zoe' });
          return { token: context.session.token };
        },
      }),
    },
    secure: {
      whoami: procedure({ access: 'session', handler: async (context) => context.session.state.user }),
    },
  });
  const server = new Server({
    router: definition,
    host: '127.0.0.1',
    port: 0,
    protocol: 'http',
    logger: false,
    timeouts: { bind: 50 },
    sessions: { transport: payloadTransport() },
  });
  await server.listen();
  t.after(() => server.close());
  const port = server.address().port;
  const first = await WrpcClient.connect(`ws://127.0.0.1:${port}/api`, {
    heartbeat: false,
    logger: false,
    reconnect: false,
  });
  const { token } = await first.call('auth/signIn', {});
  first.close();
  return { server, port, token };
};

describe('the carrier matrix', () => {
  it('should restore the payloadTransport token on every carrier and both meta spellings', async (t) => {
    const { port, token } = await payloadBoot(t);
    const cases = [
      // ws from Node: a real x-wrpc-meta header; then what a browser is left
      // with (the wrpc.m. subprotocol token), then the query opt-out.
      ['ws json', `ws://127.0.0.1:${port}/api`, {}],
      ['ws prefixed', `ws://127.0.0.1:${port}/api`, { metaFormat: 'prefixed' }],
      ['ws token json', `ws://127.0.0.1:${port}/api`, { carrier: 'protocol' }],
      ['ws token prefixed', `ws://127.0.0.1:${port}/api`, { carrier: 'protocol', metaFormat: 'prefixed' }],
      ['ws query json', `ws://127.0.0.1:${port}/api`, { carrier: 'query' }],
      ['ws query prefixed', `ws://127.0.0.1:${port}/api`, { carrier: 'query', metaFormat: 'prefixed' }],
      ['http json', `http://127.0.0.1:${port}/api`, { transport: ClientHttpTransport }],
      ['http prefixed', `http://127.0.0.1:${port}/api`, { transport: ClientHttpTransport, metaFormat: 'prefixed' }],
      ['sse json', `http://127.0.0.1:${port}/api`, { transport: ClientSseTransport }],
      ['sse prefixed', `http://127.0.0.1:${port}/api`, { transport: ClientSseTransport, metaFormat: 'prefixed' }],
    ];
    for (const [label, url, extra] of cases) {
      const client = await WrpcClient.connect(url, {
        heartbeat: false,
        logger: false,
        reconnect: false,
        meta: { token },
        ...extra,
      });
      await client.load('secure');
      assert.strictEqual(await client.api.secure.whoami(), 'zoe', `carrier: ${label}`);
      client.close();
    }
  });

  it('should restore the payloadTransport token from a hand-written x-wrpc-meta-<field> header too', async (t) => {
    const { port, token } = await payloadBoot(t);
    // The curl shape: no wrpc client at all, one per-key header. GET is a safe
    // method, but a non-ambient carrier restores on it by design.
    const res = await fetch(`http://127.0.0.1:${port}/api/secure/whoami`, {
      headers: { 'x-wrpc-meta-token': token },
    });
    const body = await res.json();
    assert.strictEqual(res.status, 200);
    assert.strictEqual(body.result, 'zoe');
  });

  it('should never let the bearerAuth token ride the ws connect URL, whichever carrier brought it', async (t) => {
    // 'auto' from Node is a real Authorization header; 'protocol' is a
    // browser's `wrpc.bearer.<token>` offer; 'query' still lifts the token out
    // of wrpc_h into that same offer.
    for (const carrier of ['auto', 'protocol', 'query']) {
      const { server, port } = await bearerBoot(t);
      const store = memoryStore();
      const options = { heartbeat: false, logger: false, reconnect: false, carrier };
      const client = await WrpcClient.connect(
        `ws://127.0.0.1:${port}/api`,
        Object.assign({}, options, bearerAuth({ store, signIn: (c) => c.call('auth/signIn') })),
      );
      t.after(() => void client.close());
      await client.load('secure');
      // The FIRST connect signs in, so assert on a second connection that
      // presents the stored token.
      const stored = await store.get('tokens');
      assert.ok(stored.access);
      const again = await WrpcClient.connect(
        `ws://127.0.0.1:${port}/api`,
        Object.assign({}, options, bearerAuth({ store, signIn: () => assert.fail(`${carrier}: a signIn ran`) })),
      );
      t.after(() => void again.close());
      await again.load('secure');
      // The stored token restored the session with NO signIn.
      assert.strictEqual(await again.api.secure.whoami(), 'noa', carrier);
      for (const peer of server.clients) {
        const url = String(peer.meta?.url ?? '');
        assert.ok(
          !url.includes('wrpc_h') && !url.includes(stored.access),
          `${carrier}: the token leaked into '${url}'`,
        );
        // Nor does it sit in the offer a handler may log.
        assert.ok(!String(peer.meta.headers['sec-websocket-protocol'] ?? '').includes('bearer'), carrier);
      }
    }
  });

  it('should offer nothing for bearerAuth over ws with `protocols: []`, so the token is not lifted into an offer', async (t) => {
    const { server, port } = await bearerBoot(t);
    const store = memoryStore();
    const options = { heartbeat: false, logger: false, reconnect: false, connectTimeout: 2000, protocols: [] };
    const first = await WrpcClient.connect(
      `ws://127.0.0.1:${port}/api`,
      Object.assign({}, options, bearerAuth({ store, signIn: (c) => c.call('auth/signIn') })),
    );
    t.after(() => void first.close());
    // A lone `wrpc.bearer.<token>` offer is one the server never echoes, and a
    // client fails a handshake whose offers all went unanswered: the second
    // connect, which PRESENTS the stored token, used to die right here.
    const again = await WrpcClient.connect(
      `ws://127.0.0.1:${port}/api`,
      Object.assign({}, options, bearerAuth({ store, signIn: () => assert.fail('the stored token must restore') })),
    );
    t.after(() => void again.close());
    await again.load('secure');
    assert.strictEqual(await again.api.secure.whoami(), 'noa');
    for (const peer of server.clients) assert.strictEqual(peer.meta.protocol, '', 'nothing was offered');
  });

  it('should take the raw payloadTransport fallbacks — prefixed header, oversize canonical, camelCase field', () => {
    const transport = payloadTransport();
    // The per-key spelling as a raw header (no parsed bag: the SSE key path).
    assert.strictEqual(transport.read({ headers: { 'x-wrpc-meta-token': 'tok2' } }), 'tok2');
    // An oversize canonical header is ignored, not parsed.
    const big = 'x'.repeat(3000);
    assert.strictEqual(transport.read({ headers: { 'x-wrpc-meta': big } }), null);
    // The parsed bag wins over everything.
    assert.strictEqual(transport.read({ headers: { 'x-wrpc-meta-token': 'raw' }, meta: { token: 'bag' } }), 'bag');
    // A camelCase field matches its kebab key in the parsed bag.
    const camel = payloadTransport({ field: 'authToken' });
    assert.strictEqual(camel.read({ headers: {}, meta: { 'auth-token': 'k1' } }), 'k1');
    assert.strictEqual(camel.read({ headers: { 'x-wrpc-meta-auth-token': 'k2' } }), 'k2');
  });

  it('should let the server allowlist what a ws handshake may declare (declaredHeaders), and meta.declared name what did', async (t) => {
    const router = defineRouter({
      who: {
        headers: procedure({
          access: 'public',
          handler: async (ctx) => ({
            authorization: ctx.meta.headers.authorization ?? null,
            tenant: ctx.meta.headers['x-tenant'] ?? null,
            declared: [...ctx.meta.declared],
          }),
        }),
      },
    });
    const server = new Server({
      router,
      logger: false,
      host: '127.0.0.1',
      port: 0,
      protocol: 'http',
      declaredHeaders: ['authorization'],
    });
    await server.listen();
    t.after(() => server.close());
    const { port } = server.address();
    const client = await WrpcClient.connect(`ws://127.0.0.1:${port}/api`, {
      heartbeat: false,
      logger: false,
      reconnect: false,
      carrier: 'query',
      // A Basic value, deliberately: a Bearer rides the `wrpc.bearer.` lift
      // for the bearer transport and is never a declared header.
      headers: { authorization: 'Basic Zm9vOmJhcg==', 'x-tenant': 'acme', cookie: 'sid=forged' },
    });
    t.after(() => client.close());
    await client.load('who');
    // Only the allowlisted name got through the declaration; the rest is
    // as if never declared — and the handler can see it was a declaration.
    assert.deepStrictEqual(await client.api.who.headers(), {
      authorization: 'Basic Zm9vOmJhcg==',
      tenant: null,
      declared: ['authorization'],
    });
    assert.throws(() => new Server({ router, logger: false, declaredHeaders: 'authorization' }), /declaredHeaders/);
  });
});
