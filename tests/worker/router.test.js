'use strict';

// The procedures of a worker beside the server's (createRouterHost, the
// `router` of WrpcClientProxy): one client of a page's for both, against a
// real server — and without one.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { WrpcClient } = require('../../index.js');
const { WrpcClientProxy } = require('../../src/worker/index.js');
const { createRouterHost, defineRouter, procedure, tracked } = require('../../src/worker/router.js');
const { createAuthGate } = require('../../src/auth/gate.js');
const { bootServer, connectClient } = require('../helpers/server.js');
const { workerScope, openPage } = require('../helpers/worker.js');
const { waitFor } = require('../helpers/wait.js');
const { recorder } = require('../helpers/recorder.js');

const MIB = 1024 * 1024;
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const RECONNECT = { minDelay: 20, maxDelay: 20, jitter: false };

const define = (where, seen) => {
  const open = (handler, options = {}) => procedure({ access: 'public', handler, ...options });
  return {
    where: open(async (_context, args) => ({ where, args })),
    hang: open((context) => {
      seen.push(`${where} started`);
      return new Promise((resolve) => {
        context.signal.addEventListener('abort', () => {
          seen.push(`${where} aborted`);
          resolve();
        });
      });
    }),
    ticks: open(async function* (_context, _args, { signal }) {
      try {
        for (let i = 0; !signal.aborted; i++) {
          yield tracked(`${i}`, i);
          await sleep(5);
        }
      } finally {
        seen.push(`${where} feed over`);
      }
    }),
    upload: open(async (context, { id }) => {
      let size = 0;
      for await (const chunk of context.client.streams.get(id)) size += chunk.length;
      return { where, size };
    }),
    download: open(async (context, { size }) => {
      const stream = context.client.createStream('file', size);
      stream
        .writeAll(new Uint8Array(size))
        .then(() => stream.end())
        .catch(() => {});
      return { id: stream.id };
    }),
    bytes: open(async (_context, { data }) => ({ where, data })),
    meta: open(async ({ meta }) => ({
      headers: { ...meta.headers },
      declared: [...meta.declared],
      data: { ...meta.data },
    })),
    ask: open(async (context) => context.client.ask('any/name', {}, { timeout: 1000 })),
    on: {
      ping: open(async (_context, data) => void seen.push(`${where} heard ${data}`)),
    },
  };
};

const boot = async (t, { host: hostOptions = {}, client: clientOptions = {}, local = null, page = {} } = {}) => {
  const seen = [];
  const remote = define('server', seen);
  const router = defineRouter({ remote, both: { ...remote, far: remote.where } });
  const { server, url, port } = await bootServer(t, { router });
  const worker = workerScope(t);
  const client = await connectClient(t, url, { reconnect: RECONNECT, ...clientOptions });
  client.on('error', () => {});
  const own = define('worker', seen);
  const units = local ?? { db: own, both: { where: own.where, near: own.where } };
  const host = createRouterHost(defineRouter(units), { logger: false, ...hostOptions });
  const proxy = new WrpcClientProxy({ client, router: host });
  t.after(() => proxy.close());
  const open = (options) => openPage(t, worker, { ...page, ...options });
  return { seen, server, router, url, port, worker, client, host, proxy, open };
};

describe('a router beside a worker’s proxy', () => {
  it('should run what it has, and send the rest on, for one client of the page', async (t) => {
    const { client, server, open } = await boot(t);
    const { client: page } = await open();
    await page.load('db', 'remote', 'both');
    assert.deepStrictEqual(await page.api.db.where(1), { where: 'worker', args: 1 });
    assert.deepStrictEqual(await page.api.remote.where(2), { where: 'server', args: 2 });
    // One procedure of a unit is the worker's, and another of it the server's.
    assert.strictEqual((await page.api.both.where()).where, 'worker');
    assert.strictEqual((await page.api.both.near()).where, 'worker');
    assert.strictEqual((await page.api.both.far()).where, 'server');
    // The worker's own calls are the server's: it stands beside its router.
    assert.strictEqual((await client.call('both/where')).where, 'server');
    await assert.rejects(page.call('db/none'), { code: 404 });
    assert.strictEqual(server.rpc.clients.size, 1);
  });

  it('should take a batch apart, and answer each of its calls', async (t) => {
    const { open } = await boot(t);
    const { client: page } = await open({ batch: true });
    const calls = [page.call('db/where'), page.call('remote/where'), page.call('db/none'), page.call('both/far')];
    const answers = await Promise.allSettled(calls);
    assert.deepStrictEqual(
      answers.map(({ value, reason }) => value?.where ?? reason.code),
      ['worker', 'server', 404, 'server'],
    );
    await Promise.all([page.load('db'), page.load('remote')]);
    assert.strictEqual((await page.api.db.where()).where, 'worker');
  });

  it('should bring a page’s events to the end that listens, and the worker’s to every page', async (t) => {
    const { seen, host, open } = await boot(t);
    const a = await open();
    const b = await open();
    a.client.sendEvent('db/ping', 1);
    a.client.sendEvent('remote/ping', 2);
    await waitFor(() => seen.length === 2, 'an event was lost');
    assert.deepStrictEqual(seen.sort(), ['server heard 2', 'worker heard 1']);
    const heard = [];
    for (const page of [a, b]) {
      await page.client.load('db');
      page.client.api.db.on('changed', (data) => heard.push(data));
    }
    assert.strictEqual(host.clients.size, 2);
    assert.strictEqual(host.broadcast('db/changed', { id: 7 }), 2);
    await waitFor(() => heard.length === 2, 'a page did not hear it');
  });

  it('should open and close a feed of its own, and ask a page', async (t) => {
    const { seen, open } = await boot(t);
    const { client: page } = await open();
    await page.load('db', 'remote');
    const values = { db: [], remote: [] };
    const feeds = ['db', 'remote'].map((unit) =>
      page.api[unit].ticks.subscribe({}, { onData: (value) => values[unit].push(value) }),
    );
    await waitFor(() => values.db.length > 2 && values.remote.length > 2, 'a feed never ran');
    assert.strictEqual(feeds[0].lastEventId, `${values.db.at(-1)}`);
    feeds[0].unsubscribe();
    await waitFor(() => seen.includes('worker feed over'), 'the feed ran on');
    assert.ok(!seen.includes('server feed over'));
    page.respond('any/name', async () => 'marcus');
    assert.strictEqual(await page.api.db.ask(), 'marcus');
    assert.strictEqual(await page.api.remote.ask(), 'marcus');
    page.unrespond('any/name');
    await assert.rejects(page.api.db.ask(), { code: 501 });
  });

  it('should answer as a server does: a refusal, a timeout, a cancel, a check, a failure', async (t) => {
    const local = {
      db: {
        slow: procedure({ access: 'public', timeout: 20, handler: () => new Promise(() => {}) }),
        broken: procedure({
          access: 'public',
          handler: async () => {
            throw new Error('the secret path');
          },
        }),
        full: procedure({
          access: 'public',
          handler: async () => {
            throw Object.assign(new Error('Disk is full'), { code: 409, details: { free: 0 } });
          },
        }),
        checked: procedure({
          access: 'public',
          input: (args) => {
            if (typeof args?.name !== 'string') throw Object.assign(new Error('name is a string'), { code: 400 });
          },
          handler: async (_context, { name }) => name,
        }),
        closed: procedure({ handler: async () => 'never' }),
        hang: define('worker', []).hang,
      },
    };
    const phases = [];
    const hooks = {
      onRequest: (context) => void phases.push(['onRequest', context.method]),
      onResponse: (context) => void phases.push(['onResponse', context.method]),
    };
    const { open } = await boot(t, { local, host: { hooks } });
    const { client: page } = await open();
    await assert.rejects(page.call('db/slow'), { code: 408 });
    await assert.rejects(page.call('db/broken'), { code: 500, message: 'Internal Server Error' });
    await assert.rejects(page.call('db/full'), { code: 409, message: 'Disk is full', details: { free: 0 } });
    await assert.rejects(page.call('db/checked', { name: 1 }), { code: 400 });
    assert.strictEqual(await page.call('db/checked', { name: 'x' }), 'x');
    await assert.rejects(page.call('db/closed'), { code: 403 });
    const abort = new AbortController();
    const call = page.call('db/hang', {}, { signal: abort.signal });
    setTimeout(() => abort.abort(), 10);
    await assert.rejects(call, { code: 499 });
    assert.deepStrictEqual(phases.slice(0, 2), [
      ['onRequest', 'db/slow'],
      ['onResponse', 'db/slow'],
    ]);
  });

  describe('who a page is', () => {
    const local = () => ({
      db: {
        session: procedure({ handler: async (context) => context.session }),
        open: procedure({
          access: 'public',
          handler: async ({ session, meta }) => ({ session, data: meta.data, headers: meta.headers }),
        }),
      },
    });

    it('should be nobody without a word of it, whatever the page says of itself', async (t) => {
      const { open } = await boot(t, { local: local() });
      const { client: page } = await open({ meta: { user: 'admin' }, headers: { 'X-Tab': '1' } });
      await assert.rejects(page.call('db/session'), { code: 403 });
      assert.deepStrictEqual(await page.call('db/open'), {
        session: null,
        data: { user: 'admin' },
        headers: { 'x-tab': '1' },
      });
    });

    it('should be the page itself under trust: port, each its own', async (t) => {
      const { host, open } = await boot(t, { local: local(), host: { trust: 'port' } });
      const a = await (await open()).client.call('db/session');
      const b = await (await open()).client.call('db/session');
      assert.notStrictEqual(a.token, b.token);
      assert.deepStrictEqual(a.data, { page: a.token });
      assert.ok(host.getClient(a.token));
      assert.throws(() => (host.getClient(a.token).session.data.page = 'x'), TypeError);
    });

    it('should be who the gate says, by the credential in the page’s packets', async (t) => {
      const auth = createAuthGate(
        {
          authenticate: async (_context, { credential }) => (credential === 'good' ? { id: 'marcus' } : null),
        },
        { level: 'host' },
      );
      const units = {
        db: { auth: true, me: procedure({ handler: async (context) => context.principal.id }) },
      };
      const { open } = await boot(t, { local: units, host: { auth } });
      const good = await open({ credential: () => 'good' });
      const bad = await open({ credential: () => 'stolen' });
      const none = await open();
      assert.strictEqual(await good.client.call('db/me'), 'marcus');
      await assert.rejects(bad.client.call('db/me'), { code: 401 });
      await assert.rejects(none.client.call('db/me'), { code: 401 });
      assert.throws(() => createRouterHost(defineRouter(units)), { code: 'ALX_ERR_CONFIG', message: /declares auth/ });
    });
  });

  describe('without a server', () => {
    const offline = async (t, options = {}) => {
      const booted = await boot(t, { client: { reconnect: { minDelay: 60_000, jitter: false } }, ...options });
      await booted.server.close();
      await waitFor(() => !booted.client.active, 'the client never noticed');
      return booted;
    };

    it('should answer, and refuse what is the server’s', async (t) => {
      const { open } = await offline(t);
      const { client: page } = await open();
      await page.load('db');
      assert.strictEqual((await page.api.db.where()).where, 'worker');
      const values = [];
      page.api.db.ticks.subscribe({}, { onData: (value) => values.push(value) });
      await waitFor(() => values.length > 2, 'the feed never ran');
      await assert.rejects(page.call('remote/where'), { code: 503, message: 'Not connected to server' });
      await assert.rejects(page.load('remote'), { code: 503 });
      await assert.rejects(page.load('db', 'remote'), { code: 503 });
    });

    it('should keep its calls and feeds when the server goes away', async (t) => {
      const { seen, server, client, open } = await boot(t);
      const { client: page, errors } = await open();
      await page.load('db', 'remote');
      const values = [];
      const ended = [];
      page.api.db.ticks.subscribe({}, { onData: (value) => values.push(value), onError: (e) => ended.push(e) });
      page.api.remote.ticks.subscribe({}, { onError: (error) => ended.push(error.code) });
      const far = page.api.remote.hang();
      const near = page.api.db.hang();
      near.catch(() => {});
      await waitFor(() => seen.length === 2 && values.length > 0, 'nothing started');
      await server.close();
      await assert.rejects(far, { code: 503 });
      await waitFor(() => !client.active, 'the client never noticed');
      const before = values.length;
      await waitFor(() => values.length > before + 2, 'the worker’s feed stopped too');
      assert.deepStrictEqual(ended, [503]);
      assert.ok(!seen.includes('worker aborted'));
      assert.deepStrictEqual(errors, []);
    });

    it('should start before there is one', async (t) => {
      const { server, url } = await bootServer(t, { router: defineRouter({ remote: define('server', []) }) });
      await server.close();
      const worker = workerScope(t);
      const client = WrpcClient.start(url, { heartbeat: false });
      client.on('error', () => {});
      t.after(() => client.close());
      const router = createRouterHost(defineRouter({ db: define('worker', []) }));
      const proxy = new WrpcClientProxy({ client, router });
      t.after(() => proxy.close());
      const { client: page } = await openPage(t, worker);
      await page.load('db');
      assert.strictEqual((await page.api.db.where()).where, 'worker');
    });

    it('should not wait for a server that does not answer: a load() has its own patience', async (t) => {
      const worker = workerScope(t);
      class DeafTransport extends require('../../index.js').ClientWsTransport {
        open() {
          return new Promise(() => {});
        }
      }
      const client = WrpcClient.start('ws://nowhere', { transport: DeafTransport, heartbeat: false });
      t.after(() => client.close());
      const router = createRouterHost(defineRouter({ db: define('worker', []) }));
      const proxy = new WrpcClientProxy({ client, router });
      t.after(() => proxy.close());
      const { client: page } = await openPage(t, worker);
      const started = Date.now();
      await page.load('db');
      assert.ok(Date.now() - started < 3000);
      const upload = page.createStream('up', 3 * MIB);
      const stored = page.api.db.upload({ id: upload.id });
      await upload.writeAll(new Uint8Array(3 * MIB));
      upload.end();
      assert.deepStrictEqual(await stored, { where: 'worker', size: 3 * MIB });
    });

    it('should run under a proxy that dials for itself as well', async (t) => {
      const { server, url } = await bootServer(t, { router: defineRouter({ remote: define('server', []) }) });
      const worker = workerScope(t);
      const router = createRouterHost(defineRouter({ db: define('worker', []) }));
      const proxy = new WrpcClientProxy({ url, router, logger: false, reconnect: false });
      t.after(() => proxy.close());
      const { client: page } = await openPage(t, worker);
      assert.strictEqual((await page.call('db/where')).where, 'worker');
      assert.strictEqual(server.rpc.clients.size, 0, 'nothing of it was the server’s');
      await page.load('db', 'remote');
      assert.strictEqual((await page.api.remote.where()).where, 'server');
      // Closed for good: it does not dial again with a page's next packet, and
      // the page is told by its port.
      proxy.close();
      await waitFor(() => server.rpc.clients.size === 0, 'the connection was left open');
      await assert.rejects(page.call('remote/where'), { code: 503 });
      await waitFor(() => !page.active, 'the page was not told that its port is gone');
      await sleep(30);
      assert.strictEqual(server.rpc.clients.size, 0, 'a closed proxy dialled by itself');
      await proxy.open();
      await page.open();
      assert.strictEqual((await page.call('db/where')).where, 'worker');
      assert.strictEqual((await page.call('remote/where')).where, 'server');
    });
  });

  describe('what load() tells a page', () => {
    const local = {
      both: {
        where: procedure({ access: 'public', meta: { from: 'worker' }, handler: async () => 'worker' }),
        on: { near: procedure({ access: 'public', handler: async () => {} }) },
        emits: { changed: {} },
      },
    };

    it('should be both in one, the worker’s procedures over the server’s', async (t) => {
      const { open } = await boot(t, { local });
      const { client: page } = await open();
      const { both } = await page.call('system/introspect', ['both']);
      assert.deepStrictEqual(Object.keys(both.on).sort(), ['near', 'ping']);
      assert.ok(both.emits.changed);
      assert.deepStrictEqual(both.where.meta, { from: 'worker' });
      assert.ok(both.far);
      const all = await page.call('system/introspect', []);
      assert.deepStrictEqual(Object.keys(all).sort(), []);
      const every = await page.call('system/introspect', {});
      assert.ok(every.remote && every.both.near === undefined && every.both.where.meta);
    });

    it('should be the worker’s alone where the server refuses to say, and nothing where the worker does', async (t) => {
      const log = recorder();
      const { url } = await bootServer(t, {
        router: defineRouter({ remote: define('server', []) }),
        introspection: 'session',
      });
      const worker = workerScope(t);
      const client = await connectClient(t, url);
      const units = { db: define('worker', []) };
      const proxy = new WrpcClientProxy({ client, router: createRouterHost(defineRouter(units)), logger: log.writer });
      t.after(() => proxy.close());
      const { client: page } = await openPage(t, worker);
      await page.load('db');
      assert.deepStrictEqual(log.find('proxy.introspect.partial').units, ['db']);
      await assert.rejects(page.load('db', 'remote'), { code: 403 });
      proxy.close();
      for (const introspection of [false, 'session', { access: false }]) {
        const router = createRouterHost(defineRouter(units), { introspection });
        // Each in a worker of its own: a proxy that was closed goes on refusing
        // the pages of its worker.
        const scope = workerScope(t);
        const silent = new WrpcClientProxy({ client, router });
        const { client: other } = await openPage(t, scope);
        await assert.rejects(other.load('db'), { code: 403 }, `${JSON.stringify(introspection)}`);
        assert.strictEqual((await other.call('db/where')).where, 'worker');
        silent.close();
      }
    });
  });

  describe('binary streams', () => {
    const SIZE = 3 * MIB;

    const upload = async (page, unit, { before = false } = {}) => {
      const stream = page.createStream('up', SIZE);
      const write = async () => {
        await stream.writeAll(new Uint8Array(SIZE));
        stream.end();
      };
      if (before) await write();
      const stored = page.call(`${unit}/upload`, { id: stream.id });
      if (!before) await write();
      return stored;
    };

    for (const before of [false, true]) {
      const when = before ? 'after all of it was written' : 'while it is written';
      it(`should bring an upload to the end whose call names it — ${when}`, async (t) => {
        const { open } = await boot(t);
        const { client: page, errors } = await open();
        const stored = await Promise.all([upload(page, 'db', { before }), upload(page, 'remote', { before })]);
        assert.deepStrictEqual(stored, [
          { where: 'worker', size: SIZE },
          { where: 'server', size: SIZE },
        ]);
        assert.deepStrictEqual(errors, []);
      });
    }

    it('should send a page a download of its own, bytes and all, and stop when the page lets go', async (t) => {
      const { host, open } = await boot(t);
      const a = await open();
      const b = await open();
      const read = async (unit) => {
        const { id } = await a.client.call(`${unit}/download`, { size: SIZE });
        let size = 0;
        for await (const chunk of a.client.getStream(id)) size += chunk.length;
        return size;
      };
      assert.deepStrictEqual(await Promise.all([read('db'), read('remote')]), [SIZE, SIZE]);
      assert.strictEqual(b.bytes, 0);
      const { id } = await a.client.call('db/download', { size: 64 * MIB });
      const readable = a.client.getStream(id);
      await readable[Symbol.asyncIterator]().next();
      readable.terminate();
      await a.client.call('db/where');
      assert.ok(a.bytes < 32 * MIB, 'it was sent to the end');
      assert.strictEqual(host.clients.size, 2);
      const data = Buffer.from([1, 2, 3]);
      for (const unit of ['db', 'remote']) {
        const answer = await a.client.call(`${unit}/bytes`, { data });
        assert.deepStrictEqual([...answer.data], [1, 2, 3], unit);
      }
    });

    it('should keep to itself what is said of a stream of its own', async (t) => {
      const local = {
        db: {
          refuse: procedure({
            access: 'public',
            handler: async (context, { id }) => {
              await context.client.streams.get(id).terminate('Not here', 413);
            },
          }),
          where: define('worker', []).where,
        },
      };
      const { client, open } = await boot(t, { local });
      const sent = [];
      for (const name of ['send', 'write']) {
        const method = client[name];
        t.mock.method(client, name, (data) => {
          sent.push(data);
          return method.call(client, data);
        });
      }
      const { client: page, errors } = await open();
      const stream = page.createStream('up', SIZE);
      await stream.write(new Uint8Array(1000));
      await page.call('db/refuse', { id: stream.id });
      await waitFor(() => stream.closed, 'the writer was not told');
      assert.strictEqual(stream.error.code, 413);
      const abort = new AbortController();
      const call = page.call('db/where', {}, { signal: abort.signal });
      await call;
      abort.abort();
      await page.call('db/where');
      assert.deepStrictEqual(sent, [], 'the server heard of it');
      assert.deepStrictEqual(errors, []);
    });

    it('should tell the writer of an upload nobody named when the proxy is closed', async (t) => {
      const { proxy, open } = await boot(t);
      const { client: page } = await open();
      const stream = page.createStream('up', SIZE);
      await page.call('db/where');
      proxy.close();
      await waitFor(() => stream.closed, 'its writer waits for good');
      assert.strictEqual(stream.error.code, 499);
    });

    it('should hold what waits within the bounds of the host', async (t) => {
      const { proxy, open } = await boot(t, { host: { maxStreams: 2, maxStreamBuffer: MIB, streamIdleTimeout: 40 } });
      const { client: page } = await open();
      const streams = [1, 2, 3].map((i) => page.createStream(`s${i}`, 4 * MIB));
      await waitFor(() => streams[2].closed, 'the third one was held as well');
      assert.strictEqual(streams[2].error.code, 429);
      assert.strictEqual(proxy.held.streams, 2);
      // Written before any call names it: past what the host lets a page's streams hold.
      await streams[0].writeAll(new Uint8Array(4 * MIB)).catch(() => {});
      await waitFor(() => streams[0].closed, 'held whole, as under the default');
      assert.strictEqual(streams[0].error.code, 413);
      await waitFor(() => streams[1].closed, 'held for half a minute all the same');
      assert.strictEqual(streams[1].error.code, 408);
    });

    it('should tell the writer of an upload that is one too many', async (t) => {
      const { open } = await boot(t);
      const { client: page } = await open({ maxOutboundStreams: 1000 });
      const streams = [];
      for (let i = 0; i < 257; i++) streams.push(page.createStream(`s${i}`, 10));
      await waitFor(() => streams.at(-1).closed, 'the last one was held as well');
      assert.strictEqual(streams.at(-1).error.code, 429);
      assert.strictEqual(streams[0].closed, false);
    });
  });

  it('should end what a page had running with the page, here and at the server', async (t) => {
    const { seen, server, host, open } = await boot(t);
    const a = await open();
    const b = await open();
    for (const page of [a.client, b.client]) {
      await page.load('db', 'remote');
      for (const unit of ['db', 'remote']) {
        page.api[unit].hang().catch(() => {});
        page.api[unit].ticks.subscribe({}, {});
      }
    }
    await waitFor(() => seen.length === 4, 'the calls never started');
    a.client.close();
    await waitFor(() => seen.length === 8, 'something ran on');
    assert.deepStrictEqual(seen.slice(4).sort(), [
      'server aborted',
      'server feed over',
      'worker aborted',
      'worker feed over',
    ]);
    assert.strictEqual(host.clients.size, 1);
    assert.strictEqual([...server.rpc.clients][0].subscriptions.size, 1);
  });

  it('should tell a page what ended with the host’s client, and take the page back', async (t) => {
    const { host, proxy, open } = await boot(t);
    const { client: page } = await open();
    await page.load('db');
    const ended = [];
    page.api.db.ticks.subscribe({}, { onError: (error) => ended.push(error.code) });
    const call = page.api.db.hang();
    await waitFor(() => [...host.clients][0]?.calls.size === 1, 'never started');
    host.close();
    await assert.rejects(call, { code: 503 });
    await waitFor(() => ended.length === 1, 'the feed was left open');
    assert.deepStrictEqual(ended, [503]);
    assert.strictEqual(host.clients.size, 0);
    assert.strictEqual((await page.api.db.where()).where, 'worker');
    assert.strictEqual(host.clients.size, 1);
    proxy.close();
    assert.strictEqual(host.clients.size, 0);
    await assert.rejects(page.call('db/where'), { code: 503 });
    assert.strictEqual(host.clients.size, 0, 'a closed proxy took the page back');
  });

  it('should take of what a page declares of itself what a handler may read as a header', async (t) => {
    const { worker, open } = await boot(t);
    const declared = { Authorization: 'Bearer of-a-page', 'X-Forwarded-For': '10.0.0.1', xUser: 'me' };
    const { client: page } = await open({ headers: declared, meta: { tab: 7 } });
    // The page's own word, and said to be: nothing under a port vouches for it.
    assert.deepStrictEqual(await page.call('db/meta'), {
      headers: { authorization: 'Bearer of-a-page', 'x-forwarded-for': '10.0.0.1', 'x-user': 'me' },
      declared: ['authorization', 'x-forwarded-for', 'x-user'],
      data: { tab: 7 },
    });
    // A port carries whatever structured clone does: of a page that is not
    // wRPC's client, only strings under names are kept, and a megabyte is none.
    const ask = async (connect) => {
      const { port1, port2 } = new MessageChannel();
      t.after(() => port1.close());
      const answers = [];
      port1.on('message', (text) => answers.push(JSON.parse(text)));
      worker.postMessage({ type: 'wrpc:connect', ...connect }, [port2]);
      port1.postMessage(JSON.stringify({ type: 'ping', v: 2 }));
      port1.postMessage(JSON.stringify({ type: 'call', id: 'c1', method: 'db/meta' }));
      await waitFor(() => answers.some(({ id }) => id === 'c1'), 'never answered');
      return answers.find(({ id }) => id === 'c1').result;
    };
    const odd = { 'x-forwarded-for': ['a', { deep: [1] }], count: 42, ['__proto__']: 'x', ok: 'yes', nothing: null };
    assert.deepStrictEqual(await ask({ headers: odd }), { headers: { ok: 'yes' }, declared: ['ok'], data: {} });
    const large = await ask({ headers: { ok: 'yes', big: 'x'.repeat(MIB) } });
    assert.deepStrictEqual(large, { headers: {}, declared: [], data: {} });
    assert.deepStrictEqual(await ask({ headers: 'none', meta: [1] }), { headers: {}, declared: [], data: {} });
  });

  it('should say what a handler threw in the worker, unless it is told not to', async (t) => {
    const boom = { boom: procedure({ access: 'public', handler: async () => void null.put }) };
    const said = t.mock.method(console, 'error', () => {});
    for (const [options, lines] of [
      [{}, 1],
      [{ logger: false }, 0],
    ]) {
      const worker = workerScope(t);
      const proxy = new WrpcClientProxy({
        url: 'ws://127.0.0.1:1',
        router: createRouterHost(defineRouter({ db: boom }), options),
      });
      const { client: page } = await openPage(t, worker);
      // A page is told nothing of it, as by a server: the line is all there is.
      await assert.rejects(page.call('db/boom'), { code: 500, message: 'Internal Server Error' });
      assert.strictEqual(said.mock.callCount(), lines, JSON.stringify(options));
      said.mock.resetCalls();
      proxy.close();
    }
  });

  it('should refuse a router that is no host, and options nobody reads', async (t) => {
    workerScope(t);
    const router = defineRouter({ db: define('worker', []) });
    for (const wrong of [router, null, {}, { db: {} }]) {
      assert.throws(() => new WrpcClientProxy({ url: 'ws://x', router: wrong }), {
        code: 'ALX_ERR_CONFIG',
        message: /options\.router takes createRouterHost\(router\) \('@alexify\/wrpc\/worker\/router'\)/,
      });
    }
    assert.throws(() => createRouterHost({}), { code: 'ALX_ERR_CONFIG', message: /^createRouterHost: / });
    for (const options of [{ trust: 'link' }, { codec: {} }, { instanceId: 'a' }, { router }, { maxCalls: -1 }]) {
      assert.throws(() => createRouterHost(router, options), {
        code: 'ALX_ERR_CONFIG',
        message: /^createRouterHost: /,
      });
    }
  });
});
