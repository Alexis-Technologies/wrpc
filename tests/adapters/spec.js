'use strict';

// One behavioral specification, five boots.
//
// Every supported way of standing wrpc up — the batteries-included Server over
// either engine, the fastify plugin over either backend, express middleware on
// a listener it does not own — has to answer identically. So the behavior is
// written once, here, and tests/adapters/swap.test.js replays it against each
// entry of buildBoots(). The only sanctioned difference is who answers a path
// outside basePath (`entry.pathMiss`).
//
// Not a *.test.js — imported by the adapter tests.
//
// Cleanup discipline: every boot registers its close through `t.after` the
// moment it resolves, never as a trailing await, and the instance the cases
// share is closed by the suite's `after` hook. A standalone (uws) engine holds
// a native listen socket, and an assertion failing before an un-hooked close
// would wedge the whole run instead of failing it.

const { it, before, after } = require('node:test');
const assert = require('node:assert/strict');
const http = require('node:http');
const zlib = require('node:zlib');
const { randomUUID } = require('node:crypto');
const { Blob } = require('node:buffer');
const timers = require('node:timers/promises');

const { WrpcClient, defineRouter, procedure, createEventStream, tracked } = require('../../index.js');
const { waitFor } = require('../helpers/wait.js');
const { KIB, MIB, rawPeer } = require('../helpers/streams.js');

const JSON_HEADERS = { 'Content-Type': 'application/json' };

// Filled by the `chat.on.typing` event handler, drained by `chat/typed`.
const typedEvents = [];

// Open `chat/forever` subscriptions, so a spec can watch one being released.
const liveSubscriptions = new Set();

// What lets the sink of `test/stalledUpload` go on, once it has stalled, and
// the stream it is reading.
let releaseSink = null;
let stalledStream = null;

// The single router definition every boot shares.
const router = defineRouter({
  test: {
    hello: procedure({
      access: 'public',
      handler: async (_context, { name }) => `Hello, ${name}`,
    }),
    // REST mode hands args in as a plain object: the assertions on argument
    // shape (query strings, body merge) all go through here.
    echo: procedure({
      access: 'public',
      handler: async (_context, args) => args,
    }),
    fail: procedure({
      access: 'public',
      handler: async () => {
        const error = new Error('Boom');
        error.code = 418;
        throw error;
      },
    }),
    // What proves no host drops the request identity on its way in.
    peekMeta: procedure({
      access: 'public',
      handler: async (context) => ({
        url: context.meta.url,
        protocol: context.meta.protocol,
        hasHeaders: Object.keys(context.meta.headers).length > 0,
        appVersion: context.meta.headers['x-app-version'] ?? null,
        offer: context.meta.headers['sec-websocket-protocol'] ?? null,
        data: context.meta.data,
      }),
    }),
    whoami: procedure({
      access: 'session',
      handler: async (context) => ({ user: context.session.state.user }),
    }),
    notify: procedure({
      access: 'public',
      handler: async (context) => {
        context.client.sendEvent('test/ping', { ping: true });
        return { ok: true };
      },
    }),
    // A declaratively-mapped route: every boot must serve it as a real REST
    // endpoint — plain result body, status from http.status — whether the
    // host is the core trie (shell/express/uws) or fastify's own router
    // (the delegated route).
    mapped: procedure({
      access: 'public',
      http: { method: 'POST', path: '/things/:thingId', status: 201 },
      handler: async (_context, { params, query, body }) => ({ thingId: params.thingId, q: query, name: body?.name }),
    }),
    // A handler that tries to write a header value with a line break in it:
    // on node a refusal, on uws a split response — unless the seam refuses.
    split: procedure({
      access: 'public',
      http: { method: 'GET', path: '/split' },
      handler: async (context) => {
        context.http.setHeader('X-Note', `ok\r\nX-Injected: yes\r\n\r\n<script>`);
        return { split: true };
      },
    }),
    // And one that sets the same header twice under two spellings.
    spelled: procedure({
      access: 'public',
      http: { method: 'GET', path: '/spelled' },
      handler: async (context) => {
        context.http.setHeader('x-note', 'first');
        context.http.setHeader('X-Note', 'second');
        return { spelled: true };
      },
    }),
    readUpload: procedure({
      access: 'public',
      handler: async (context, { id }) => {
        const stream = context.client.getStream(id);
        const chunks = [];
        for await (const chunk of stream) chunks.push(Buffer.from(chunk));
        return { name: stream.name, size: stream.size, data: Buffer.concat(chunks).toString('utf8') };
      },
    }),
    // A sink slower than its sender: a turn of the loop a chunk.
    slowUpload: procedure({
      access: 'public',
      handler: async (context, { id }) => {
        let stored = 0;
        for await (const chunk of context.client.getStream(id)) {
          stored += chunk.length;
          await timers.setImmediate();
        }
        return { stored };
      },
    }),
    // A sink that stalls after its first chunk, until `test/releaseSink` —
    // called over another connection: this one may be paused.
    stalledUpload: procedure({
      access: 'public',
      handler: async (context, { id }) => {
        const stalled = new Promise((resolve) => {
          releaseSink = resolve;
        });
        stalledStream = context.client.getStream(id);
        let stored = 0;
        for await (const chunk of stalledStream) {
          stored += chunk.length;
          if (stored === chunk.length) await stalled;
        }
        return { stored };
      },
    }),
    // What the stalled sink's stream has been sent so far, and whether it failed.
    sinkState: procedure({
      access: 'public',
      handler: async () => ({
        stalled: releaseSink !== null,
        received: stalledStream === null ? 0 : stalledStream.bytesReceived,
        failed: stalledStream !== null && stalledStream.error !== null,
      }),
    }),
    releaseSink: procedure({
      access: 'public',
      handler: async () => {
        releaseSink();
        releaseSink = null;
        stalledStream = null;
        return true;
      },
    }),
    paced: procedure({ access: 'public', handler: async (context) => context.client.paced }),
    download: procedure({
      access: 'public',
      handler: async (context, { name }) => {
        const payload = Buffer.from('payload from the server');
        const stream = context.client.createStream(name, payload.length);
        queueMicrotask(() => {
          stream.write(payload);
          stream.end();
        });
        return { id: stream.id };
      },
    }),
  },
  // Rooms and inbound events are core behavior, so every boot has to answer
  // for them too. `typed` drains what the event handler recorded — an event
  // never answers on the wire, so a call is the only way to observe it.
  chat: {
    join: procedure({
      access: 'public',
      handler: async (context, { room }) => {
        context.client.join(room);
        return { rooms: [...context.client.rooms] };
      },
    }),
    leave: procedure({
      access: 'public',
      handler: async (context, { room }) => ({ left: context.client.leave(room) }),
    }),
    shout: procedure({
      access: 'public',
      handler: async (context, { room, text, self = true }) => {
        const target = self ? context.server.to(room) : context.server.to(room).except(context.client);
        return { sent: target.emit('chat/message', { text }) };
      },
    }),
    members: procedure({
      access: 'public',
      handler: async (context, { room }) => ({ count: context.server.rooms.count(room) }),
    }),
    typed: procedure({
      access: 'public',
      handler: async () => {
        const seen = typedEvents.splice(0, typedEvents.length);
        return { seen };
      },
    }),
    // A subscription: opened with {type:'subscribe'}, answered with a
    // stream of {type:'data'} and one {type:'end'}. Every boot must carry it.
    ticks: procedure.subscription({
      access: 'public',
      handler: async function* (_context, { to = 3, from = 0 } = {}) {
        for (let i = from + 1; i <= to; i++) yield tracked(String(i), { n: i });
      },
    }),
    forever: procedure.subscription({
      access: 'public',
      handler: async function* (_context, _args, { signal }) {
        const stream = createEventStream({ signal });
        liveSubscriptions.add(stream);
        const timer = setInterval(() => stream.push({ tick: true }), 5);
        try {
          yield* stream;
        } finally {
          clearInterval(timer);
          liveSubscriptions.delete(stream);
        }
      },
    }),
    on: {
      typing: procedure({
        access: 'public',
        handler: async (_context, data) => void typedEvents.push(data),
      }),
    },
  },
  auth: {
    login: procedure({
      access: 'public',
      handler: async (context, args) => {
        context.client.startSession(undefined, { user: args?.user ?? 'ada' });
        return { ok: true };
      },
    }),
    logout: procedure({
      access: 'session',
      handler: async (context) => context.client.finalizeSession(),
    }),
  },
});

const callPacket = (method, args = {}) => ({ type: 'call', id: randomUUID(), method, args });

// Events travel one way, so there is no reply to await: give the fan-out a
// round trip to land before asserting on it.
const settle = () => new Promise((resolve) => setTimeout(resolve, 25));

// A packet-mode POST: the wire form every transport shares.
const rpcPost = async (url, method, args = {}, headers = {}) => {
  const packet = callPacket(method, args);
  const res = await fetch(url, {
    method: 'POST',
    headers: { ...JSON_HEADERS, ...headers },
    body: JSON.stringify(packet),
  });
  const body = await res.json();
  return { res, body, id: packet.id };
};

// The same POST through node:http, bytes untouched — fetch would inflate a
// gzip body before an assertion could see it.
const rawPost = (url, body, headers = {}) =>
  new Promise((resolve, reject) => {
    const req = http.request(url, { method: 'POST', headers: { ...JSON_HEADERS, ...headers } }, (res) => {
      const chunks = [];
      res.on('data', (chunk) => chunks.push(chunk));
      res.on('end', () => resolve({ res, bytes: Buffer.concat(chunks) }));
    });
    req.on('error', reject);
    req.end(body);
  });

const rpcGet = async (url, headers = {}) => {
  const res = await fetch(url, { headers });
  const body = await res.json();
  return { res, body };
};

const setCookies = (res) => {
  if (typeof res.headers.getSetCookie === 'function') return res.headers.getSetCookie();
  const single = res.headers.get('set-cookie');
  return single ? [single] : [];
};

const readSessionToken = (res) => {
  for (const cookie of setCookies(res)) {
    const [pair] = cookie.split(';');
    const eq = pair.indexOf('=');
    if (pair.slice(0, eq).trim() === 'token') return pair.slice(eq + 1).trim();
  }
  return null;
};

// Logs in over HTTP and returns the Cookie header a browser would send back.
const login = async (base, user) => {
  const { res, body } = await rpcPost(base, 'auth/login', { user });
  assert.deepStrictEqual(body.result, { ok: true }, 'login answers');
  const token = readSessionToken(res);
  assert.ok(token, 'login sets the session cookie');
  return { token, cookie: `token=${token}` };
};

// Registers the specification's cases in the caller's `describe`, one per
// behavior, against the instance `entry.boot()` stands up.
const runAdapterSpec = (entry) => {
  // Handed to every case, never to the describe: a skipped describe lists
  // none of its cases (tests/CLAUDE.md).
  const caseOptions = { skip: entry.skip ?? false };
  // A case's own instance, closed when that case ends.
  const boot = async (t, options) => {
    const instance = await entry.boot({ router, ...options });
    // Registered immediately: a later assertion failure must not leak a listener.
    t.after(() => instance.close());
    return instance;
  };

  // The instance every case shares, closed when the suite ends.
  let main = null;
  let origin = '';
  let base = '';
  before(async () => {
    // Its cases are skipped one by one; the boot they share is skipped here.
    if (caseOptions.skip) return;
    main = await entry.boot({ router });
    origin = `http://127.0.0.1:${main.port}`;
    base = `${origin}/api`;
  });
  after(() => main?.close());

  it('should answer a call packet with its callback on the packet endpoint', caseOptions, async () => {
    const { res, body, id } = await rpcPost(base, 'test/hello', { name: 'Ada' });
    assert.strictEqual(res.status, 200);
    assert.strictEqual(body.type, 'callback');
    assert.strictEqual(body.id, id);
    assert.strictEqual(body.result, 'Hello, Ada');
  });

  it('should keep system/introspect public on the packet endpoint', caseOptions, async () => {
    const { res, body } = await rpcPost(base, 'system/introspect', {});
    assert.strictEqual(res.status, 200);
    assert.ok(body.result.test, 'introspection exposes the test unit');
    assert.strictEqual(body.result.test.hello.access, 'public');
    assert.strictEqual(body.result.test.whoami.access, 'session');
  });

  it(
    'should announce the revision over http, and let bytes travel as bytes once the client has seen it',
    caseOptions,
    async (t) => {
      // Every host answers `wrpc-version: 2`, exposed to script on another
      // origin; a client that read it sends a call holding bytes as a frame
      // (`application/octet-stream` — the body a host must hand over raw), and
      // asked with Accept, is answered with one.
      const probe = await rpcPost(base, 'test/hello', { name: 'Ada' });
      assert.strictEqual(probe.res.headers.get('wrpc-version'), '2');
      assert.strictEqual(probe.res.headers.get('access-control-expose-headers'), 'wrpc-version');
      const client = await WrpcClient.connect(base, { reconnect: false });
      t.after(() => void client.close());
      await client.load('test');
      assert.strictEqual(client.revision, 2);
      const echoed = await client.api.test.echo({ blob: Uint8Array.of(1, 2, 3) });
      assert.ok(echoed.blob instanceof Uint8Array, 'a frame went up, and a frame came back');
      assert.deepStrictEqual([...echoed.blob], [1, 2, 3]);
    },
  );

  it("should take a GET's args from the query as strings in REST mode", caseOptions, async () => {
    const { res, body } = await rpcGet(`${base}/test/echo?a=1&b=two`);
    assert.strictEqual(res.status, 200);
    assert.deepStrictEqual(body.result, { a: '1', b: 'two' });
  });

  it('should merge query params with the body in a REST mode POST, the body winning', caseOptions, async () => {
    const res = await fetch(`${base}/test/echo?a=1&b=query`, {
      method: 'POST',
      headers: JSON_HEADERS,
      body: JSON.stringify({ b: 'body', c: 3 }),
    });
    const body = await res.json();
    assert.strictEqual(res.status, 200);
    assert.deepStrictEqual(body.result, { a: '1', b: 'body', c: 3 });
  });

  it('should answer a plain result of a declarative REST route with its own status', caseOptions, async () => {
    const res = await fetch(`${base}/things/42?x=1`, {
      method: 'POST',
      headers: JSON_HEADERS,
      body: JSON.stringify({ name: 'Alpha' }),
    });
    assert.strictEqual(res.status, 201);
    assert.deepStrictEqual(await res.json(), { thingId: '42', q: { x: '1' }, name: 'Alpha' });
  });

  it('should refuse a header value that would split the response, never write it', caseOptions, async () => {
    const res = await fetch(`${base}/split`);
    assert.strictEqual(res.status, 500, 'the handler threw at the seam');
    assert.strictEqual(res.headers.get('x-injected'), null, 'nothing of the value reached the wire');
    assert.strictEqual(res.headers.get('x-note'), null);
    await res.text();
    // The same header under two spellings is one header, the last one.
    const spelled = await fetch(`${base}/spelled`);
    assert.strictEqual(spelled.status, 200);
    assert.deepStrictEqual(spelled.headers.getSetCookie?.() ?? [], []);
    assert.strictEqual(spelled.headers.get('x-note'), 'second');
    await spelled.text();
  });

  it('should answer an unknown method with a 404 error packet', caseOptions, async () => {
    const { res, body, id } = await rpcPost(base, 'test/nothing', {});
    assert.strictEqual(res.status, 404);
    assert.strictEqual(body.type, 'callback');
    assert.strictEqual(body.id, id);
    assert.strictEqual(body.error.code, 404);
  });

  it("should propagate a handler error's own code", caseOptions, async () => {
    const { res, body } = await rpcPost(base, 'test/fail', {});
    assert.strictEqual(res.status, 418);
    assert.strictEqual(body.error.code, 418);
    assert.strictEqual(body.error.message, 'Boom');
  });

  it('should answer 500 to what throws while a request is routed, never leave it hanging', caseOptions, async (t) => {
    // An injected query parser that throws stands for any input nothing
    // refused first: every host used to drop the rejection on the floor.
    const failing = await boot(t, {
      querystring: {
        parse() {
          throw new Error('parser bug');
        },
      },
    });
    const failingBase = `http://127.0.0.1:${failing.port}/api`;
    const res = await fetch(`${failingBase}/test/echo?a=1`, { signal: AbortSignal.timeout(5000) });
    assert.strictEqual(res.status, 500);
    const body = await res.json();
    assert.strictEqual(body.error.code, 500);
    assert.strictEqual(body.error.message, 'Internal Server Error', 'the error itself stays in the log');
    const { body: next } = await rpcPost(failingBase, 'test/hello', { name: 'again' });
    assert.strictEqual(next.result, 'Hello, again', 'and the server goes on');
  });

  it('should answer 403 to a session procedure without a session (access control)', caseOptions, async () => {
    const { res, body } = await rpcPost(base, 'test/whoami', {});
    assert.strictEqual(res.status, 403);
    assert.strictEqual(body.error.code, 403);
  });

  it(
    'should set a cookie on login over HTTP, restore the session by the cookie, and kill it on logout',
    caseOptions,
    async () => {
      const { cookie } = await login(base, 'grace');

      const restored = await rpcPost(base, 'test/whoami', {}, { cookie });
      assert.strictEqual(restored.res.status, 200);
      assert.deepStrictEqual(restored.body.result, { user: 'grace' });

      const out = await rpcPost(base, 'auth/logout', {}, { cookie });
      assert.strictEqual(out.res.status, 200);
      assert.strictEqual(out.body.result, true);

      const revoked = await rpcPost(base, 'test/whoami', {}, { cookie });
      assert.strictEqual(revoked.res.status, 403);
      assert.strictEqual(revoked.body.error.code, 403);
    },
  );

  it('should give a cross-site GET no ambient session (CSRF gate)', caseOptions, async () => {
    const { cookie } = await login(base, 'ada');
    const url = `${base}/test/whoami`;

    const cross = await rpcGet(url, { cookie, 'sec-fetch-site': 'cross-site', 'sec-fetch-mode': 'navigate' });
    assert.strictEqual(cross.res.status, 403, 'cross-site navigation must not dispatch a session procedure');
    assert.strictEqual(cross.body.error.code, 403);

    const same = await rpcGet(url, { cookie, 'sec-fetch-site': 'same-origin', 'sec-fetch-mode': 'cors' });
    assert.strictEqual(same.res.status, 200);
    assert.deepStrictEqual(same.body.result, { user: 'ada' });

    // Non-browser peers (curl, server-to-server) send no Fetch metadata at all.
    const bare = await rpcGet(url, { cookie });
    assert.strictEqual(bare.res.status, 200);
    assert.deepStrictEqual(bare.body.result, { user: 'ada' });
  });

  it('should answer gzip to a gzip-accepting request past the http.compression threshold', caseOptions, async (t) => {
    // Every host hands the encoded Buffer through unchanged — fastify
    // derives its own Content-Length from it, uws from end(), express
    // writes it as is.
    const encoded = await boot(t, { http: { compression: { encodings: ['br', 'gzip'] } } });
    const url = `http://127.0.0.1:${encoded.port}/api`;
    const packet = callPacket('test/echo', { pad: 'x'.repeat(4096) });
    const { res, bytes } = await rawPost(url, JSON.stringify(packet), { 'Accept-Encoding': 'gzip' });
    assert.strictEqual(res.statusCode, 200);
    assert.strictEqual(res.headers['content-encoding'], 'gzip');
    assert.strictEqual(Number(res.headers['content-length']), bytes.length, 'Content-Length is the encoded size');
    const body = JSON.parse(zlib.gunzipSync(bytes).toString());
    assert.strictEqual(body.id, packet.id);
    assert.strictEqual(body.result.pad.length, 4096);
    // The server's first choice for a peer that takes it — the same seam, another coding.
    const brotli = await rawPost(url, JSON.stringify(packet), { 'Accept-Encoding': 'gzip, br' });
    assert.strictEqual(brotli.res.headers['content-encoding'], 'br');
    assert.strictEqual(Number(brotli.res.headers['content-length']), brotli.bytes.length);
    assert.strictEqual(JSON.parse(zlib.brotliDecompressSync(brotli.bytes).toString()).result.pad.length, 4096);
    // Under the threshold, and on the un-configured boot, nothing changes.
    const small = await rawPost(url, JSON.stringify(callPacket('test/hello', { name: 'Ada' })), {
      'Accept-Encoding': 'gzip',
    });
    assert.strictEqual(small.res.headers['content-encoding'], undefined);
    const plain = await rawPost(base, JSON.stringify(packet), { 'Accept-Encoding': 'gzip' });
    assert.strictEqual(plain.res.headers['content-encoding'], undefined, 'off by default');
  });

  it('should answer 404 to a path outside basePath', caseOptions, async () => {
    const res = await fetch(`${origin}/nowhere`);
    const text = await res.text();
    assert.strictEqual(res.status, 404);
    // Only the boots where wrpc owns every request answer with a wrpc packet;
    // composed as middleware/plugin the host framework's own 404 wins.
    if (entry.pathMiss !== 'wrpc') return;
    const packet = JSON.parse(text);
    assert.strictEqual(packet.type, 'callback');
    assert.strictEqual(packet.error.code, 404);
  });

  it('should echo an allowed CORS origin with Vary, and not a disallowed one', caseOptions, async (t) => {
    const cors = { origins: ['https://allowed.example'], credentials: true };
    const server = await boot(t, { cors });
    const corsBase = `http://127.0.0.1:${server.port}/api`;

    const allowed = await rpcPost(corsBase, 'test/hello', { name: 'CORS' }, { origin: 'https://allowed.example' });
    assert.strictEqual(allowed.res.status, 200);
    assert.strictEqual(allowed.res.headers.get('access-control-allow-origin'), 'https://allowed.example');
    assert.strictEqual(allowed.res.headers.get('vary'), 'Origin, Accept');
    assert.strictEqual(allowed.res.headers.get('access-control-allow-credentials'), 'true');

    const denied = await rpcPost(corsBase, 'test/hello', { name: 'CORS' }, { origin: 'https://evil.example' });
    // Refused server-side, not just denied the grant: the page could not
    // read the answer either way, but the call itself must not run.
    assert.strictEqual(denied.res.status, 403);
    assert.strictEqual(denied.res.headers.get('access-control-allow-origin'), null);
    assert.strictEqual(denied.res.headers.get('vary'), 'Origin');

    const preflight = await fetch(corsBase, {
      method: 'OPTIONS',
      headers: { origin: 'https://allowed.example', 'access-control-request-method': 'POST' },
    });
    await preflight.text();
    assert.strictEqual(preflight.status, 200);
    assert.strictEqual(preflight.headers.get('access-control-allow-origin'), 'https://allowed.example');
    assert.strictEqual(preflight.headers.get('access-control-allow-methods'), 'POST, GET, OPTIONS');
  });

  it('should move both endpoints together with basePath', caseOptions, async (t) => {
    const server = await boot(t, { basePath: '/rpc' });
    const moved = `http://127.0.0.1:${server.port}/rpc`;

    const packet = await rpcPost(moved, 'test/hello', { name: 'Moved' });
    assert.strictEqual(packet.res.status, 200);
    assert.strictEqual(packet.body.result, 'Hello, Moved');

    const rest = await rpcGet(`${moved}/test/echo?a=1`);
    assert.strictEqual(rest.res.status, 200);
    assert.deepStrictEqual(rest.body.result, { a: '1' });

    const old = await fetch(`http://127.0.0.1:${server.port}/api`, {
      method: 'POST',
      headers: JSON_HEADERS,
      body: JSON.stringify(callPacket('test/hello', { name: 'Old' })),
    });
    await old.text();
    assert.strictEqual(old.status, 404, 'the default base path no longer answers');
  });

  it('should let no host drop the request url or headers from client.meta', caseOptions, async (t) => {
    // The packet endpoint: a per-request client still sees url + headers —
    // including a client-declared one carried as a REAL request header.
    const { res, body } = await rpcPost(base, 'test/peekMeta', {}, { 'x-app-version': '9.9' });
    assert.strictEqual(res.status, 200);
    assert.ok(body.result.url.includes('/api'), `http: meta.url survived (got '${body.result.url}')`);
    assert.strictEqual(body.result.hasHeaders, true, 'http: meta.headers observed');
    assert.strictEqual(body.result.appVersion, '9.9', 'http: a declared header rides as a real one');
    // The ws upgrade: url, headers, the negotiated subprotocol — and the
    // declared bags, on every carrier a client may pick. 'auto' from Node is
    // REAL headers; 'protocol' is what a browser is left with (subprotocol
    // carrier tokens); 'query' is the opt-out. Only the last touches the url,
    // and no host may lose any of them: uws rebuilds the request by hand.
    for (const carrier of ['auto', 'protocol', 'query']) {
      const client = await WrpcClient.connect(`ws://127.0.0.1:${main.port}/api`, {
        carrier,
        headers: { 'X-App-Version': '8.8', authorization: 'Bearer spec-token' },
        meta: { deviceId: 'd-1', build: 42 },
      });
      t.after(() => void client.close());
      const meta = await client.call('test/peekMeta');
      assert.ok(meta.url.includes('/api'), `ws ${carrier}: the upgrade url survived (got '${meta.url}')`);
      assert.strictEqual(meta.hasHeaders, true, `ws ${carrier}: the upgrade headers survived`);
      assert.strictEqual(meta.protocol, 'wrpc.v2', `ws ${carrier}: the revision was echoed next to the tokens`);
      assert.strictEqual(meta.appVersion, '8.8', `ws ${carrier}: the declared header arrived, kebab-cased`);
      assert.deepStrictEqual(meta.data, { 'device-id': 'd-1', build: 42 }, `ws ${carrier}: the meta bag arrived`);
      assert.strictEqual(meta.url.includes('wrpc_'), carrier === 'query', `ws ${carrier}: url was '${meta.url}'`);
      assert.ok(!meta.url.includes('spec-token'), `ws ${carrier}: the credential never rides the url`);
      assert.strictEqual(
        meta.offer,
        'wrpc.v2, wrpc.v1',
        `ws ${carrier}: carrier tokens left the header a handler sees`,
      );
    }
  });

  it('should carry load, call, event and streams over one WebSocket connection', caseOptions, async (t) => {
    const client = await WrpcClient.connect(`ws://127.0.0.1:${main.port}/api`);
    t.after(() => void client.close());

    // load() goes through system/introspect
    await client.load('test');
    assert.strictEqual(typeof client.api.test.hello, 'function');
    assert.strictEqual(await client.api.test.hello({ name: 'Socket' }), 'Hello, Socket');

    await assert.rejects(client.api.test.fail(), (error) => error.code === 418 && error.message === 'Boom');
    await assert.rejects(client.api.test.whoami(), (error) => error.code === 403);

    const ping = new Promise((resolve) => client.api.test.on('ping', resolve));
    assert.deepStrictEqual(await client.api.test.notify(), { ok: true });
    assert.deepStrictEqual(await ping, { ping: true });

    if (!entry.streams) return;

    const data = 'binary payload travelling up to the server';
    const blob = new Blob([data]);
    blob.name = 'upload-stream';
    const uploader = client.createBlobUploader(blob);
    const uploading = client.api.test.readUpload({ id: uploader.id });
    await uploader.upload();
    const uploaded = await uploading;
    assert.strictEqual(uploaded.name, 'upload-stream');
    assert.strictEqual(uploaded.size, blob.size);
    assert.strictEqual(uploaded.data, data);

    const { id } = await client.api.test.download({ name: 'download-stream' });
    const readable = client.getStream(id);
    const downloaded = await readable.toBlob();
    assert.strictEqual(await downloaded.text(), 'payload from the server');
  });

  // A handler whose sink stalls while the upload keeps coming. Whatever the
  // engine, the sender is held back — by a socket the engine pauses, or,
  // where it cannot (uWebSockets.js), by the limit the server says — and
  // every byte arrives once the sink goes on. What no boot may do is what
  // uws did: read 75 of 100 MiB and never answer — and then, from 2.1,
  // refuse with a 413 an upload whose sender had no way to slow down.
  it(
    'should hold an upload back while its sink stalls, and store every byte once it goes on',
    caseOptions,
    async (t) => {
      if (!entry.streams) return;
      const small = await boot(t, { maxStreamBuffer: MIB });
      const url = `ws://127.0.0.1:${small.port}/api`;
      // A quarter of a megabyte in the socket at most: what goes up before the
      // handler has come for the stream stays under the megabyte nobody reads.
      const ws = { highWaterMark: 256 * KIB };
      const [client, other] = await Promise.all([WrpcClient.connect(url, { ws }), WrpcClient.connect(url)]);
      t.after(() => {
        client.close();
        other.close();
      });
      const escalated = [];
      client.on('error', (error) => escalated.push(error));
      await Promise.all([client.load('test'), other.load('test')]);
      const size = 4 * MIB;
      const upload = client.createStream('stalled', size);
      const answer = client.api.test.stalledUpload({ id: upload.id }).then(
        (value) => ({ value }),
        (error) => ({ code: error.code }),
      );
      // Not awaited before the sink goes on: a writer is held back, so
      // writeAll() resolves only once the sink has let the upload through.
      const writing = upload.writeAll(new Uint8Array(size)).then((whole) => {
        if (whole) upload.end();
        return whole;
      });
      await waitFor(async () => (await other.api.test.sinkState()).stalled, 'the upload never reached its sink');
      await timers.setTimeout(50);
      const state = await other.api.test.sinkState();
      assert.strictEqual(state.failed, false, 'an upload that could be held back was refused');
      assert.ok(state.received < size, 'the whole upload was sent into a sink that had stalled');
      await other.api.test.releaseSink();
      assert.deepStrictEqual(await answer, { value: { stored: size } });
      assert.strictEqual(await writing, true);
      assert.deepStrictEqual(escalated, []);
    },
  );

  // A sender that does not ask to be told a limit — a 2.0.1 client, a
  // 3.0.0 one — is held back where the engine can pause its socket, and
  // where it cannot it still ends at `maxStreamBuffer`: the handler and the
  // sender both told, never a hole.
  it('should give a sender that asks for no limit every byte or a 413, never a hole', caseOptions, async (t) => {
    if (!entry.streams) return;
    const small = await boot(t, { maxStreamBuffer: MIB });
    const url = `ws://127.0.0.1:${small.port}/api`;
    const other = await WrpcClient.connect(url);
    t.after(() => other.close());
    await other.load('test');
    const paced = await other.api.test.paced();
    const peer = await rawPeer(t, url, { ping: 'test/paced' });
    const size = 4 * MIB;
    peer.announce('up', size, 'stalled');
    peer.call('c', 'test/stalledUpload', { id: 'up' });
    for (let i = 0; i < 64; i++) peer.chunk('up', new Uint8Array(64 * KIB));
    peer.end('up');
    // The sink goes on once the whole upload is at the server — or as much
    // of it as a paused socket lets through, or the stream has failed.
    await waitFor(async () => {
      const state = await other.api.test.sinkState();
      return state.stalled && (paced || state.failed || state.received === size);
    }, 'the upload never reached a stalled sink');
    await other.api.test.releaseSink();
    await waitFor(() => peer.answer('c'), 'the handler was never answered');
    if (paced) {
      assert.deepStrictEqual(peer.answer('c').result, { stored: size }, 'a paced upload lost bytes');
    } else {
      assert.strictEqual(
        peer.answer('c').error.code,
        413,
        'an upload nothing could pace was neither whole nor refused',
      );
      await waitFor(() => peer.answer('up'), 'the sender was not told');
      assert.strictEqual(peer.answer('up').error.code, 413);
      // Once: every chunk that had been waiting for room used to throw an
      // error of its own, and each was answered — 87 of them for one upload.
      await peer.settle();
      assert.strictEqual(peer.answers.filter((packet) => packet.id === 'up').length, 1);
    }
  });

  // ... and UNDER the cap such a sender is taken whole, whatever the engine.
  // Where nothing pauses the socket a chunk past the stream's mark waited
  // for room all the same — a wait that held nobody back — and the
  // thousandth waiting chunk failed the stream: over uWebSockets.js an
  // upload of 8 MiB from a 3.0.0 client, into a sink a turn a chunk behind
  // it, was answered 413 under a cap of 64 MiB.
  it('should store whole what a sender that asks for no limit sends ahead of a slow sink', caseOptions, async (t) => {
    if (!entry.streams) return;
    const peer = await rawPeer(t, `ws://127.0.0.1:${main.port}/api`, { ping: 'test/paced' });
    const size = 8 * MIB;
    peer.announce('slow', size, 'slow');
    peer.call('c', 'test/slowUpload', { id: 'slow' });
    // The handler reads before a byte is sent.
    await peer.settle();
    for (let i = 0; i < 128; i++) peer.chunk('slow', new Uint8Array(64 * KIB));
    peer.end('slow');
    await waitFor(() => peer.answer('c'), 'the handler was never answered');
    assert.deepStrictEqual(peer.answer('c').result, { stored: size });
    assert.strictEqual(peer.answer('slow'), undefined, 'the sender was told something of an upload that was stored');
  });

  it(
    'should tell an open socket the host is going away (1001) on close, not an abnormal close',
    caseOptions,
    async (t) => {
      const instance = await entry.boot({ router });
      let closed = false;
      const close = async () => {
        if (closed) return;
        closed = true;
        await instance.close();
      };
      t.after(close);
      const socket = new WebSocket(`ws://127.0.0.1:${instance.port}/api`);
      await new Promise((resolve, reject) => {
        socket.addEventListener('open', resolve);
        socket.addEventListener('error', reject);
      });
      const ended = new Promise((resolve) => socket.addEventListener('close', (event) => resolve(event.code)));
      await close();
      // Whatever the host: a peer can tell a deploy from a crash.
      assert.strictEqual(await ended, 1001);
    },
  );

  it('should carry rooms and inbound events over two connections', caseOptions, async (t) => {
    const url = `ws://127.0.0.1:${main.port}/api`;
    const [ada, grace] = await Promise.all([WrpcClient.connect(url), WrpcClient.connect(url)]);
    t.after(() => {
      ada.close();
      grace.close();
    });
    await Promise.all([ada.load('chat'), grace.load('chat')]);

    const received = { ada: [], grace: [] };
    ada.api.chat.on('message', (data) => void received.ada.push(data));
    grace.api.chat.on('message', (data) => void received.grace.push(data));

    assert.deepStrictEqual(await ada.api.chat.join({ room: 'lobby' }), { rooms: ['lobby'] });
    await grace.api.chat.join({ room: 'lobby' });
    assert.deepStrictEqual(await ada.api.chat.members({ room: 'lobby' }), { count: 2 });

    // A room broadcast reaches every member, the sender included...
    assert.deepStrictEqual(await ada.api.chat.shout({ room: 'lobby', text: 'hello' }), { sent: 2 });
    // Waited for, not slept on: 25 ms was not always enough on a loaded CI
    // runner for the second member's frame.
    await waitFor(() => received.ada.length === 1 && received.grace.length === 1, 'the broadcast reached both members');
    assert.deepStrictEqual(received.ada, [{ text: 'hello' }]);
    assert.deepStrictEqual(received.grace, [{ text: 'hello' }]);

    // ...unless it is excluded.
    assert.deepStrictEqual(await ada.api.chat.shout({ room: 'lobby', text: 'psst', self: false }), { sent: 1 });
    await waitFor(() => received.grace.length === 2, 'the broadcast reached grace');
    // What must NOT arrive has no event to wait for: watched for a moment.
    await settle();
    assert.strictEqual(received.ada.length, 1, 'except() drops the sender');
    assert.deepStrictEqual(received.grace.at(-1), { text: 'psst' });

    // A client -> server event is fire-and-forget: nothing comes back on the
    // wire, and the handler's effect is observed through a call.
    ada.sendEvent('chat/typing', { who: 'ada' });
    // `typed` drains what the handler saw, so the poll keeps what it read.
    let seen = [];
    await waitFor(async () => (seen = (await ada.api.chat.typed()).seen).length > 0, 'the handler saw the event');
    assert.deepStrictEqual(seen, [{ who: 'ada' }]);

    assert.deepStrictEqual(await grace.api.chat.leave({ room: 'lobby' }), { left: true });
    assert.deepStrictEqual(await ada.api.chat.members({ room: 'lobby' }), { count: 1 });

    // A dropped connection releases its rooms without anyone calling leave.
    grace.close();
    await waitFor(
      async () => (await ada.api.chat.members({ room: 'lobby' })).count === 1,
      'a disconnect must not change a room it had already left',
    );
    ada.close();
    await waitFor(() => main.rpc.rooms.has('lobby') === false, 'the last member disconnecting must drop the room');
  });

  it('should carry subscriptions, resume and cancellation over one connection', caseOptions, async (t) => {
    const client = await WrpcClient.connect(`ws://127.0.0.1:${main.port}/api`);
    t.after(() => void client.close());
    await client.load('chat');

    // subscribe -> data* -> end
    const seen = [];
    const ended = new Promise((resolve) => {
      client.api.chat.ticks.subscribe({ to: 3 }, { onData: (data) => seen.push(data), onEnd: resolve });
    });
    await ended;
    assert.deepStrictEqual(seen, [{ n: 1 }, { n: 2 }, { n: 3 }]);

    // The same feed resumed from an eventId yields only what came after.
    const resumed = [];
    let handle = null;
    const done = new Promise((resolve) => {
      handle = client.api.chat.ticks.subscribe(
        { to: 3, from: 2 },
        { lastEventId: '2', onData: (data) => resumed.push(data), onEnd: resolve },
      );
    });
    await done;
    assert.deepStrictEqual(resumed, [{ n: 3 }]);
    assert.strictEqual(handle.lastEventId, '3');

    // for await, and breaking out of it, reaches the server
    const openBefore = liveSubscriptions.size;
    for await (const value of client.api.chat.forever.iterate()) {
      assert.deepStrictEqual(value, { tick: true });
      break;
    }
    await waitFor(() => liveSubscriptions.size === openBefore, 'breaking the loop never released the generator');

    // A dropped connection releases whatever is still running.
    const handle2 = client.api.chat.forever.subscribe();
    await waitFor(() => liveSubscriptions.size === openBefore + 1, 'the subscription never opened');
    assert.strictEqual(handle2.closed, false);
    client.close();
    await waitFor(() => liveSubscriptions.size === openBefore, 'a disconnect left a generator running');
  });
};

module.exports = { runAdapterSpec, router };
