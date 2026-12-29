'use strict';

// What ONE page may have on a worker's connection (`pages` of
// WrpcClientProxy), and a page that said nothing for too long: the
// connection is one for the worker and every page, and so are the server's
// limits.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { defineRouter, procedure } = require('../../index.js');
const { WrpcClientProxy } = require('../../src/worker/index.js');
const local = require('../../src/worker/router.js');
const { bootServer, connectClient } = require('../helpers/server.js');
const { workerScope, openPage } = require('../helpers/worker.js');
const { waitFor } = require('../helpers/wait.js');
const { recorder } = require('../helpers/recorder.js');

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const units = (make, seen) => {
  const open = (handler) => make({ access: 'public', handler });
  return {
    echo: open(async (_context, args) => args),
    hang: open((context, { name }) => {
      seen.started.push(name);
      return new Promise((resolve) => {
        context.signal.addEventListener('abort', () => {
          seen.cancelled.push(name);
          resolve();
        });
      });
    }),
    ticks: open(async function* (_context, _args, { signal }) {
      try {
        for (let i = 0; !signal.aborted; i++) {
          yield i;
          await sleep(5);
        }
      } finally {
        seen.ended.push('feed');
      }
    }),
    upload: open(async (context, { id }) => {
      let size = 0;
      for await (const chunk of context.client.streams.get(id)) size += chunk.length;
      return size;
    }),
    // A stream its reader takes its time with: written a little at a time.
    download: open(async (context) => {
      const stream = context.client.createStream('slow', 1 << 20);
      seen.streams.push(stream);
      stream.writeAll(new Uint8Array(16)).catch(() => {});
      return { id: stream.id };
    }),
  };
};

// A worker with a proxy on a client of its own, or (`dials`) one that dials.
const boot = async (t, { pages, dials = false, router = undefined } = {}) => {
  const seen = { started: [], cancelled: [], ended: [], streams: [] };
  const { server, url } = await bootServer(t, { router: defineRouter({ chat: units(procedure, seen) }) });
  const worker = workerScope(t);
  const log = recorder();
  const client = dials ? null : await connectClient(t, url);
  client?.on('error', () => {});
  const options = dials ? { url, reconnect: false, heartbeat: false } : { client };
  const proxy = new WrpcClientProxy({ ...options, pages, router, logger: log.writer });
  t.after(() => proxy.close());
  const page = (pageOptions) => openPage(t, worker, pageOptions);
  return { seen, server, url, worker, log, client, proxy, page };
};

const codeOf = (promise) =>
  promise.then(
    () => 'answered',
    (error) => error.code,
  );

describe('the share of one page in a worker’s connection', () => {
  it('should refuse a `pages` that is no limit', async (t) => {
    const { url } = await bootServer(t, { router: defineRouter({ chat: units(procedure, { started: [] }) }) });
    workerScope(t);
    const wrong = [1, null, [], { maxCals: 1 }, { maxCalls: -1 }, { maxSubscriptions: 1.5 }, { idleTimeout: '1s' }];
    for (const pages of wrong) {
      assert.throws(() => new WrpcClientProxy({ url, pages }), { code: 'ALX_ERR_CONFIG', message: /options\.pages/ });
    }
    // Beside a client too: it is the proxy's own.
    const client = await connectClient(t, url);
    const limits = { maxCalls: 1, maxSubscriptions: Infinity, maxStreams: 0, idleTimeout: 0 };
    new WrpcClientProxy({ client, pages: limits }).close();
    new WrpcClientProxy({ url, pages: { maxCalls: undefined } }).close();
  });

  it('should hold a page to its calls, and leave the rest of the connection free', async (t) => {
    const { seen, log, client, page } = await boot(t, { pages: { maxCalls: 2 } });
    const a = await page();
    const b = await page();
    const stop = new AbortController();
    const first = a.client.call('chat/hang', { name: 'a1' }, { signal: stop.signal });
    const second = a.client.call('chat/hang', { name: 'a2' });
    first.catch(() => {});
    second.catch(() => {});
    await waitFor(() => seen.started.length === 2, 'never started');
    // As a server refuses one too many — and it never reached the server.
    await assert.rejects(a.client.call('chat/hang', { name: 'a3' }), { code: 429, message: 'Too many calls' });
    assert.deepStrictEqual(seen.started, ['a1', 'a2']);
    assert.deepStrictEqual([log.find('proxy.refused').code, log.find('proxy.refused').level], [429, 'warn']);
    // The other page and the worker's own code have theirs.
    assert.strictEqual(await b.client.call('chat/echo', 'b'), 'b');
    assert.strictEqual(await client.call('chat/echo', 'worker'), 'worker');
    // A call that is over gives its place back.
    stop.abort();
    await assert.rejects(first);
    await waitFor(() => seen.cancelled.length === 1, 'never cancelled');
    assert.strictEqual(await a.client.call('chat/echo', 'again'), 'again');
  });

  it('should hold a page to its feeds and its uploads', async (t) => {
    const { server, page } = await boot(t, { pages: { maxSubscriptions: 1, maxStreams: 1 } });
    const a = await page();
    await a.client.load('chat');
    const values = [];
    const ended = [];
    const feed = a.client.api.chat.ticks.subscribe({}, { onData: (value) => values.push(value) });
    await waitFor(() => values.length > 0, 'the first feed never opened');
    a.client.api.chat.ticks.subscribe({}, { onError: (error) => ended.push([error.code, error.message]) });
    await waitFor(() => ended.length === 1, 'a feed too many was let through');
    assert.deepStrictEqual(ended, [[429, 'Too many subscriptions']]);
    assert.strictEqual([...server.rpc.clients][0].subscriptions.size, 1);
    feed.unsubscribe();
    // One upload is the page's, the second is one too many.
    const one = a.client.createStream('one', 4);
    const two = a.client.createStream('two', 4);
    await waitFor(() => two.closed, 'a stream too many was let through');
    assert.deepStrictEqual([two.error.code, two.error.message], [429, 'Too many open streams']);
    const stored = a.client.call('chat/upload', { id: one.id });
    await one.writeAll(new Uint8Array(4));
    one.end();
    assert.strictEqual(await stored, 4);
  });

  it('should count a call from the moment it is asked, not the one it goes up', async (t) => {
    // Three calls in one turn, while the worker dials: all three used to go
    // up together the moment it connected.
    const { seen, page } = await boot(t, { pages: { maxCalls: 2 }, dials: true });
    const a = await page();
    const calls = ['a1', 'a2', 'a3'].map((name) => codeOf(a.client.call('chat/hang', { name }, { timeout: 300 })));
    await waitFor(() => seen.started.length === 2, 'never started');
    assert.deepStrictEqual((await Promise.all(calls)).sort(), [408, 408, 429]);
    assert.strictEqual(seen.started.length, 2);
    // A batch is its calls: refused whole where one of them is one too many,
    // and none of it counted.
    const batched = await page({ batch: true });
    const four = [1, 2, 3].map((value) => codeOf(batched.client.call('chat/echo', value)));
    assert.deepStrictEqual(await Promise.all(four), [429, 429, 429]);
    const two = [1, 2].map((value) => batched.client.call('chat/echo', value));
    assert.deepStrictEqual(await Promise.all(two), [1, 2]);
  });
});

describe('a page that said nothing for too long', () => {
  it('should be told what it had, be stopped at the server, and be taken back with its next word', async (t) => {
    // Ten of the lively page's pings to one silence: a runner that is busy
    // must not make a page that speaks look like one that does not.
    const { seen, server, log, proxy, page } = await boot(t, { pages: { idleTimeout: 200 } });
    const quiet = await page();
    // Its heartbeat is a page's word like any other.
    const lively = await page({ heartbeat: { interval: 20, timeout: 1000 } });
    await quiet.client.load('chat');
    const ended = [];
    quiet.client.api.chat.ticks.subscribe({}, { onError: (error) => ended.push(error.code) });
    const hanging = quiet.client.call('chat/hang', { name: 'quiet' });
    const alive = codeOf(lively.client.call('chat/hang', { name: 'lively' }, { timeout: 900 }));
    hanging.catch(() => {});
    // And its streams: one it reads, one it writes.
    const { id } = await quiet.client.call('chat/download');
    const reading = (async () => {
      for await (const chunk of quiet.client.getStream(id)) void chunk;
    })();
    const writing = quiet.client.createStream('up', 1 << 20);
    await waitFor(() => seen.started.length === 2, 'never started');
    await assert.rejects(hanging, { code: 503, message: 'The worker let go of a page that said nothing' });
    await waitFor(() => ended.length === 1, 'its feed was left open');
    assert.deepStrictEqual(ended, [503]);
    await assert.rejects(reading, { code: 499 });
    await waitFor(() => writing.closed, 'the writer of its upload was not told');
    assert.strictEqual(writing.error.code, 503);
    await waitFor(() => seen.streams[0].error?.code === 499, 'the server goes on writing to a page that was let go of');
    await waitFor(() => seen.cancelled.includes('quiet') && seen.ended.length === 1, 'it ran on at the server');
    // (A page that is there answers what it is told of its streams, and is a
    // page again with that word: only one that is gone stays away.)
    assert.strictEqual(log.find('proxy.page.idle').ms, 200);
    // The page that spoke was left alone: its call ends by its own clock, and
    // is taken back at the server by the page itself.
    assert.strictEqual(seen.cancelled.includes('lively'), false);
    assert.strictEqual(await alive, 408);
    await waitFor(() => seen.cancelled.includes('lively'), 'its own cancel never reached the server');
    // Only frozen: what it asks next is answered, and it is a page again.
    assert.strictEqual(await quiet.client.call('chat/echo', 'awake'), 'awake');
    assert.strictEqual(proxy.pages, 2);
    assert.strictEqual(server.rpc.clients.size, 1);
  });

  it('should close its half of a router, and make another when it is back', async (t) => {
    const mine = { started: [], cancelled: [], ended: [], streams: [] };
    const host = local.createRouterHost(local.defineRouter({ db: units(local.procedure, mine) }), { logger: false });
    const { proxy, page } = await boot(t, { pages: { idleTimeout: 60 }, router: host });
    const a = await page();
    await a.client.load('db');
    const ended = [];
    a.client.api.db.ticks.subscribe({}, { onError: (error) => ended.push(error.code) });
    await waitFor(() => host.clients.size === 1 && [...host.clients][0].subscriptions.size === 1, 'never opened');
    await waitFor(() => host.clients.size === 0, 'the page’s client was kept in the worker');
    await waitFor(() => mine.ended.length === 1 && ended.length === 1, 'its feed ran on in the worker');
    assert.deepStrictEqual(ended, [503]);
    assert.strictEqual(await a.client.call('db/echo', 'back'), 'back');
    assert.strictEqual(host.clients.size, 1);
    // What close() ends is every port, of the pages that are away as well.
    await waitFor(() => proxy.pages === 0, 'never let go of again');
    proxy.close();
    await waitFor(() => !a.client.active, 'the port of a page that was away was left open');
  });

  it('should leave a page alone that is not asked about', async (t) => {
    const { seen, proxy, page } = await boot(t);
    const a = await page();
    const hanging = codeOf(a.client.call('chat/hang', { name: 'a' }, { timeout: 250 }));
    await sleep(150);
    assert.deepStrictEqual([proxy.pages, seen.cancelled], [1, []]);
    assert.strictEqual(await hanging, 408);
  });
});
