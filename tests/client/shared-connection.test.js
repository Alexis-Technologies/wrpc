'use strict';

// One connection for a worker's own code and for the pages behind it:
// WrpcClientProxy standing on a WrpcClient it was handed (`client`), against
// a real server. Whose an answer, an event, a feed and — the hard one — a
// binary stream is, and what each of the two may do to the other.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { defineRouter, procedure, WrpcClient, ClientWsTransport, ClientHttpTransport } = require('../../index.js');
const { defineHooks } = require('../../src/client/hooks.js');
const { protoarrayCodec } = require('../../src/protoarray/index.js');
const { Schema } = require('@alexify/metaschema');
const protoarray = require('@alexify/protoarray');
const binary = require('@alexify/protoarray/binary');
const { WrpcClientProxy } = require('../../src/worker/index.js');
const { bootServer, connectClient } = require('../helpers/server.js');
const { workerScope, openPage } = require('../helpers/worker.js');
const { waitFor } = require('../helpers/wait.js');
const { recorder } = require('../helpers/recorder.js');

const MIB = 1024 * 1024;
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const RETRY = { attempts: 1000, minDelay: 10, maxDelay: 20 };
const RECONNECT = { minDelay: 30, maxDelay: 30, jitter: false };

const createRouter = (seen) => {
  const open = (handler) => procedure({ access: 'public', handler });
  return defineRouter({
    files: {
      // Opens a stream and answers with its id: before the bytes are out, or
      // (`late`) once all of them are.
      download: open(async (context, { size, late = false, bytes = false }) => {
        const stream = context.client.createStream('file', size);
        const pump = stream.writeAll(Buffer.alloc(size, 7)).then(() => stream.end());
        pump.catch(() => {});
        if (late) await pump;
        seen.streams.push(stream);
        return bytes ? { id: stream.id, tag: Buffer.from('tag') } : { id: stream.id };
      }),
      upload: open(async (context, { id }) => {
        let size = 0;
        for await (const chunk of context.client.streams.get(id)) size += chunk.length;
        return size;
      }),
      // A stream nobody is told of.
      orphan: open(async (context) => {
        seen.streams.push(context.client.createStream('nobody', 10));
      }),
      announce: open(async (context, { size }) => {
        const stream = context.client.createStream('file', size);
        context.client.sendEvent('files/ready', { id: stream.id });
        await stream.writeAll(Buffer.alloc(size, 7));
        stream.end();
      }),
    },
    chat: {
      echo: open(async (context, args) => args),
      whoami: open(async (context) => context.client.data?.user ?? null),
      signIn: open(async (context, { user }) => {
        context.client.data ??= {};
        context.client.data.user = user;
      }),
      say: open(async (context, args) => context.server.broadcast('chat/said', args)),
      hang: open((context, { name }) => {
        seen.started.push(name);
        return new Promise((resolve) => {
          context.signal.addEventListener('abort', () => {
            seen.cancelled.push(name);
            resolve();
          });
        });
      }),
      ticks: open(async function* () {
        for (let i = 0; ; i++) {
          yield i;
          await sleep(5);
        }
      }),
      ask: open(async (context) => context.client.ask('chat/name', {}, { timeout: 1000 })),
    },
  });
};

const boot = async (t, { client: options = {}, server: serverOptions = {}, proxy: proxyOptions = {} } = {}) => {
  const seen = { streams: [], started: [], cancelled: [] };
  const router = createRouter(seen);
  const { server, url, port } = await bootServer(t, { router, ...serverOptions });
  const worker = workerScope(t);
  const client = await connectClient(t, url, { reconnect: RECONNECT, ...options });
  client.on('error', () => {});
  const proxy = new WrpcClientProxy({ client, ...proxyOptions });
  t.after(() => proxy.close());
  await client.load('files', 'chat');
  const page = async (pageOptions) => {
    const opened = await openPage(t, worker, pageOptions);
    await opened.client.load('files', 'chat');
    return opened;
  };
  return { seen, router, server, url, port, worker, client, proxy, page };
};

const read = async (client, args) => {
  const { id } = await client.api.files.download(args);
  let size = 0;
  for await (const chunk of client.getStream(id)) size += chunk.length;
  return size;
};

const connections = (server) => [...server.rpc.clients];

describe('a proxy on a client it was handed', () => {
  it('should be one client to the server, whoever calls', async (t) => {
    const { server, client, page } = await boot(t);
    const a = await page();
    const b = await page();
    const answers = await Promise.all([
      client.api.chat.echo('worker'),
      a.client.api.chat.echo('a'),
      b.client.api.chat.echo('b'),
    ]);
    assert.deepStrictEqual(answers, ['worker', 'a', 'b']);
    assert.strictEqual(server.rpc.clients.size, 1);
    await client.api.chat.signIn({ user: 'marcus' });
    assert.strictEqual(await a.client.api.chat.whoami(), 'marcus', 'one session for all of them');
  });

  it('should say an event to the pages and to the worker', async (t) => {
    const { client, page } = await boot(t);
    const a = await page();
    const b = await page();
    const heard = [];
    for (const [name, each] of Object.entries({ worker: client, a: a.client, b: b.client })) {
      each.api.chat.on('said', (data) => heard.push(`${name}:${data.text}`));
    }
    await a.client.api.chat.say({ text: 'hi' });
    await waitFor(() => heard.length === 3, 'somebody did not hear it');
    assert.deepStrictEqual(heard.sort(), ['a:hi', 'b:hi', 'worker:hi']);
  });

  it('should not call unhandled what a page heard, and leave the worker what it listens for', async (t) => {
    const { server, client, page } = await boot(t);
    const a = await page();
    const unhandled = [];
    client.on('unhandled-event', ({ name }) => unhandled.push(name));
    let heard = 0;
    a.client.api.chat.on('said', () => heard++);
    await a.client.api.chat.say({ text: 'for the page' });
    await waitFor(() => heard === 1, 'the page never heard it');
    await sleep(20);
    assert.deepStrictEqual(unhandled, [], 'the worker called it unhandled');
    // What the client's own code listens for is no unit's event.
    const left = [];
    client.on('rooms-left', (rooms) => left.push(rooms));
    for (const each of server.rpc.clients) each.sendEvent('system/rooms-left', { rooms: ['r'] });
    await waitFor(() => left.length === 1, 'the worker was not told of the rooms it left');
    // With no page there is nobody else to hear it.
    a.client.close();
    await waitFor(() => server.rpc.clients.size === 1 && unhandled.length === 0, 'never settled');
    await sleep(20);
    await client.api.chat.say({ text: 'for nobody' });
    await waitFor(() => unhandled.length === 1, 'an event nobody heard was not said to be unhandled');
  });

  it('should count its pages and what it holds, and say once what it gave up', async (t) => {
    const log = recorder();
    const { server, client, proxy, page } = await boot(t, {
      client: { maxStreams: 2 },
      proxy: { logger: log.writer },
    });
    assert.deepStrictEqual([proxy.pages, proxy.held], [0, { streams: 0, bytes: 0 }]);
    const a = await page();
    const b = await page();
    assert.strictEqual(proxy.pages, 2);
    a.client.close();
    await waitFor(() => proxy.pages === 1, 'a page that left is still counted');
    // Two streams nobody is told of are held; the third is one too many.
    for (let i = 0; i < 3; i++) await client.call('files/orphan');
    await waitFor(() => log.all('proxy.stream.capacity').length === 1, 'the third was held as well');
    assert.strictEqual(proxy.held.streams, 2);
    assert.strictEqual(log.find('proxy.stream.capacity').level, 'warn');
    assert.deepStrictEqual([log.find('proxy.stream.capacity').code, log.find('proxy.stream.capacity').max], [429, 2]);
    // The first of a kind is a warning, the rest of ten seconds a debug line.
    await client.call('files/orphan');
    await waitFor(() => log.all('proxy.stream.capacity').length === 2, 'the fourth was held as well');
    assert.strictEqual(log.all('proxy.stream.capacity')[1].level, 'debug');
    // A page's call that cannot be sent on is a line of the worker's too.
    await server.close();
    await waitFor(() => !client.active, 'the client never noticed');
    await assert.rejects(b.client.call('chat/echo', 1), { code: 503 });
    await assert.rejects(b.client.call('chat/echo', 2), { code: 503 });
    assert.deepStrictEqual(
      log.all('proxy.refused').map(({ level, code }) => [level, code]),
      [
        ['warn', 503],
        ['debug', 503],
      ],
    );
  });

  it('should ask the worker before its pages, and the pages where it has no answer', async (t) => {
    const { client, page } = await boot(t);
    const a = await page();
    a.client.respond('chat/name', async () => 'page');
    assert.strictEqual(await client.api.chat.ask(), 'page');
    client.respond('chat/name', async () => 'worker');
    assert.strictEqual(await client.api.chat.ask(), 'worker');
  });

  it('should give the server the answer of the page that has one, not the first 501', async (t) => {
    const { seen, client, page } = await boot(t);
    const pages = [await page(), await page(), await page()];
    await assert.rejects(client.api.chat.ask(), { code: 501 });
    pages[1].client.respond('chat/name', async () => sleep(20).then(() => 'b'));
    assert.strictEqual(await client.api.chat.ask(), 'b');
    // An answer that is an error is an answer.
    pages[1].client.unrespond('chat/name');
    pages[2].client.respond('chat/name', async () => {
      throw Object.assign(new Error('not now'), { code: 409 });
    });
    await assert.rejects(client.api.chat.ask(), { code: 409 });
    // The one page that could still answer leaves instead.
    pages[2].client.unrespond('chat/name');
    pages[2].client.respond('chat/name', () => new Promise(() => {}));
    const asked = client.api.chat.ask();
    await sleep(20);
    pages[2].client.close();
    await assert.rejects(asked, { code: 501 });
    assert.deepStrictEqual(seen.cancelled, []);
  });

  it('should answer an ask itself while there is no page', async (t) => {
    const { client } = await boot(t);
    await assert.rejects(client.api.chat.ask(), { code: 501 });
  });

  describe('a stream of the server’s', () => {
    const SIZE = 4 * MIB;

    for (const late of [false, true]) {
      const when = late ? 'after the whole stream' : 'before its bytes';
      it(`should be the worker’s that asked, with nothing of it to a page — answered ${when}`, async (t) => {
        const { client, page } = await boot(t);
        const a = await page();
        const b = await page();
        assert.strictEqual(await read(client, { size: SIZE, late }), SIZE);
        await a.client.api.chat.echo(1);
        await b.client.api.chat.echo(1);
        assert.deepStrictEqual([a.bytes, b.bytes], [0, 0]);
        assert.ok(!a.texts.some((text) => text.includes('"stream"')), 'not even its announcement');
      });

      it(`should be the page’s that asked, and no other’s — answered ${when}`, async (t) => {
        const { client, page } = await boot(t);
        const a = await page();
        const b = await page();
        assert.strictEqual(await read(a.client, { size: SIZE, late }), SIZE);
        await b.client.api.chat.echo(1);
        assert.ok(a.bytes >= SIZE);
        assert.strictEqual(b.bytes, 0);
        assert.throws(() => client.getStream('none'), /is not initialized/);
      });
    }

    it('should go apart when several are read at once', async (t) => {
      const { client, page } = await boot(t);
      const a = await page();
      const b = await page();
      const sizes = await Promise.all([
        read(client, { size: 3 * MIB }),
        read(a.client, { size: 2 * MIB, late: true }),
        read(b.client, { size: MIB }),
        read(b.client, { size: 0 }),
      ]);
      assert.deepStrictEqual(sizes, [3 * MIB, 2 * MIB, MIB, 0]);
    });

    it('should be found by an id in an answer that holds bytes', async (t) => {
      const { client, page } = await boot(t);
      const a = await page();
      assert.strictEqual(await read(a.client, { size: MIB, bytes: true }), MIB);
      assert.strictEqual(await read(client, { size: MIB, bytes: true }), MIB);
    });

    it('should go with an event to the worker that listens for it, and to the pages where it does not', async (t) => {
      const { client, page } = await boot(t);
      const a = await page();
      const heard = [];
      const listen = (name, each) => {
        each.api.files.on('ready', async ({ id }) => {
          let size = 0;
          for await (const chunk of each.getStream(id)) size += chunk.length;
          heard.push([name, size]);
        });
      };
      listen('page', a.client);
      await a.client.api.files.announce({ size: MIB });
      await waitFor(() => heard.length === 1, 'the page read nothing');
      a.client.api.files.off('ready');
      listen('worker', client);
      await a.client.api.files.announce({ size: MIB });
      await waitFor(() => heard.length === 2, 'the worker read nothing');
      assert.deepStrictEqual(heard, [
        ['page', MIB],
        ['worker', MIB],
      ]);
    });

    it('should be stopped at the server when the page that reads it leaves, and be nobody’s error', async (t) => {
      const { seen, client, page } = await boot(t);
      const errors = [];
      client.on('error', (error) => errors.push(error));
      const a = await page();
      const { id } = await a.client.api.files.download({ size: 64 * MIB });
      const reader = a.client.getStream(id)[Symbol.asyncIterator]();
      await reader.next();
      a.client.close();
      await waitFor(() => seen.streams[0].closed, 'the server went on sending');
      await client.api.chat.echo(1);
      assert.deepStrictEqual(errors, []);
    });

    it('should be handed to nobody when its call was taken back before it was answered', async (t) => {
      const { client, page } = await boot(t);
      const a = await page();
      const abort = new AbortController();
      const call = client.api.files.download({ size: MIB, late: true }, { signal: abort.signal });
      abort.abort();
      await assert.rejects(call, { code: 499 });
      assert.strictEqual(await read(client, { size: MIB }), MIB);
      assert.strictEqual(a.bytes, 0);
    });

    it('should be refused past what a worker holds open, and leave the rest alone', async (t) => {
      const { seen, client, page } = await boot(t, { server: { maxOutboundStreams: 1000 } });
      const a = await page();
      const calls = [];
      for (let i = 0; i < 300; i++) calls.push(a.client.api.files.download({ size: 10_000_000 }));
      await Promise.all(calls);
      await waitFor(() => seen.streams.filter((stream) => stream.closed).length >= 44, 'none of them was refused');
      assert.strictEqual(await client.api.chat.echo('fine'), 'fine');
    });
  });

  it('should carry an upload of either, each held to its own limit', async (t) => {
    const { client, page } = await boot(t);
    const a = await page();
    const upload = async (each, size) => {
      const stream = each.createStream('up', size);
      const received = each.api.files.upload({ id: stream.id });
      await stream.writeAll(new Uint8Array(size));
      stream.end();
      return received;
    };
    const sizes = await Promise.all([upload(client, 5 * MIB), upload(a.client, 3 * MIB)]);
    assert.deepStrictEqual(sizes, [5 * MIB, 3 * MIB]);
  });

  it('should hand the server’s limit on an upload to the page that sends it, and to nobody else', async (t) => {
    const { server, client, page } = await boot(t);
    const a = await page();
    const b = await page();
    const errors = [];
    client.on('error', (error) => errors.push(error));
    const stream = a.client.createStream('up', 8 * MIB);
    const stored = a.client.call('files/upload', { id: stream.id });
    const peer = connections(server)[0];
    await waitFor(() => peer.streams.has(stream.id), 'the announcement never went up');
    // What a server says where its carrier cannot pause: how far the upload may go.
    peer.send({ type: 'stream', id: stream.id, status: 'limit', limit: MIB });
    const limit = (texts) => texts.filter((text) => text.includes('"status":"limit"'));
    await waitFor(() => limit(a.texts).length === 1, 'the page that uploads never heard its limit');
    assert.deepStrictEqual(JSON.parse(limit(a.texts)[0]), {
      type: 'stream',
      id: stream.id,
      status: 'limit',
      limit: MIB,
    });
    assert.deepStrictEqual(limit(b.texts), []);
    // A limit on a stream nobody uploads is the client's own to read, and nobody's error.
    peer.send({ type: 'stream', id: 'of-nobody', status: 'limit', limit: 1 });
    await client.call('chat/echo', 'after it');
    assert.deepStrictEqual([limit(b.texts), errors], [[], []]);
    // The page that uploads left: the server stops waiting for its bytes.
    a.client.close();
    await assert.rejects(stored);
    await waitFor(() => peer.streams.size === 0, 'the server waits for bytes of a page that left');
    assert.strictEqual(await client.call('chat/echo', 'still here'), 'still here');
  });

  it('should refuse a page an id that is the worker’s, or another page’s', async (t) => {
    let next = 0;
    const generateId = () => `id-${next++}`;
    const { client, worker, seen, page } = await boot(t, { client: { generateId } });
    const a = await page({ generateId: () => 'same' });
    const b = await page({ generateId: () => 'same' });
    void a.client.api.chat.hang({ name: 'a' }).catch(() => {});
    await waitFor(() => seen.started.length === 1, 'the call never started');
    await assert.rejects(b.client.api.chat.echo(1), { code: 400, message: /already in flight/ });
    const handle = b.client.api.chat.ticks.subscribe({}, { onError: (error) => b.errors.push(error) });
    await waitFor(() => handle.closed, 'the feed was opened under a call’s id');
    assert.strictEqual(b.errors.at(-1).code, 400);
    // The worker's own id is the next one its generator makes.
    const taken = `id-${next}`;
    void client.api.chat.hang({ name: 'worker' }).catch(() => {});
    await waitFor(() => seen.started.length === 2, 'the call never started');
    const c = await openPage(t, worker, { generateId: () => taken });
    await assert.rejects(c.client.call('chat/echo', 1), { code: 400, message: /already in flight/ });
  });

  it('should bring both back after the connection was lost, each feed once', async (t) => {
    const { router, server, port, client, page } = await boot(t, { client: { retry: RETRY } });
    const a = await page({ retry: RETRY });
    const values = { worker: [], a: [] };
    client.api.chat.ticks.subscribe({}, { onData: (value) => values.worker.push(value) });
    a.client.api.chat.ticks.subscribe({}, { onData: (value) => values.a.push(value) });
    await waitFor(() => values.worker.length > 2 && values.a.length > 2, 'the feeds never ran');
    await server.close();
    await waitFor(() => !client.active, 'the client never noticed');
    await assert.rejects(a.client.call('chat/echo', 1, { retry: false }), { code: 503 });
    const { server: again } = await bootServer(t, { router, port });
    await waitFor(() => client.active, 'the client never came back');
    values.worker.length = 0;
    values.a.length = 0;
    await waitFor(() => values.worker.length > 5 && values.a.length > 5, 'a feed did not come back');
    assert.strictEqual(new Set(values.worker).size, values.worker.length);
    assert.strictEqual(new Set(values.a).size, values.a.length);
    assert.deepStrictEqual(
      connections(again).map((each) => each.subscriptions.size),
      [2],
    );
  });

  it('should keep a page’s call behind the client’s authenticate, on a reconnect as well', async (t) => {
    const authenticate = async (client) => {
      await sleep(40);
      await client.call('chat/signIn', { user: 'marcus' });
    };
    const { server, client, page } = await boot(t, { client: { authenticate } });
    const a = await page({ retry: { ...RETRY, on: [503] } });
    assert.strictEqual(await a.client.api.chat.whoami(), 'marcus');
    let reopened = 0;
    client.on('open', () => reopened++);
    for (const each of connections(server)) each.close();
    await waitFor(() => client.active && reopened === 0, 'never opened again');
    // The socket is open and the hook at work: what a page sends now waits.
    assert.strictEqual(await a.client.api.chat.whoami(), 'marcus');
    assert.strictEqual(reopened, 1);
  });

  it('should take back what a page that left had running, and nothing else', async (t) => {
    const { server, seen, client, page } = await boot(t);
    const a = await page();
    const b = await page();
    for (const [name, each] of Object.entries({ worker: client, a: a.client, b: b.client })) {
      each.api.chat.hang({ name }).catch(() => {});
      each.api.chat.ticks.subscribe({}, { onData: () => {} });
    }
    await waitFor(() => seen.started.length === 3, 'the calls never started');
    a.client.close();
    await waitFor(() => seen.cancelled.length === 1, 'nothing was taken back');
    await waitFor(() => connections(server)[0].subscriptions.size === 2, 'its feed is still open');
    assert.deepStrictEqual(seen.cancelled, ['a']);
  });

  it('should let go of the client at close(), and leave it open', async (t) => {
    const { server, seen, client, proxy, page } = await boot(t);
    const a = await page();
    const call = a.client.api.chat.hang({ name: 'a' });
    await waitFor(() => seen.started.length === 1, 'the call never started');
    proxy.close();
    await assert.rejects(call, { code: 503 });
    await waitFor(() => seen.cancelled.length === 1, 'the call ran on at the server');
    assert.strictEqual(client.active, true);
    assert.strictEqual(await client.api.chat.echo('still here'), 'still here');
    assert.strictEqual(await read(client, { size: MIB }), MIB);
    // The page's port was closed with the proxy: it knows, and dials again.
    await assert.rejects(a.client.call('chat/echo', 1), { code: 503 });
    await waitFor(() => !a.client.active, 'the page was not told that its port is gone');
    assert.strictEqual(server.rpc.clients.size, 1);
    await proxy.open();
    await a.client.open();
    assert.strictEqual(await a.client.call('chat/echo', 'back'), 'back');
  });

  it('should refuse the worker’s own id that a page holds, as it refuses a page’s', async (t) => {
    const generateId = () => 'same-id';
    const { client, page } = await boot(t, { client: { generateId, callTimeout: 500 } });
    const a = await page({ generateId });
    const values = [];
    const errors = [];
    const options = { onData: (value) => values.push(value), onError: (error) => errors.push(error) };
    const feed = a.client.api.chat.ticks.subscribe({}, options);
    await waitFor(() => values.length > 0, 'the feed never opened');
    // Sent, the server refused it — and told the page, whose feed's values the
    // worker was handed for an answer.
    const taken = { code: 400, message: /same-id is already in flight/ };
    await assert.rejects(client.call('chat/echo', 'for the worker'), taken);
    assert.throws(() => client.api.chat.ticks.subscribe({}, {}), taken);
    assert.throws(() => client.createStream('up', 1), taken);
    const before = values.length;
    await waitFor(() => values.length > before, 'the page’s feed ended with it');
    assert.deepStrictEqual(errors, []);
    feed.unsubscribe();
    await waitFor(async () => (await client.call('chat/echo', 'free').catch(() => null)) === 'free', 'never free');
  });

  describe('what it holds of the client’s streams', () => {
    it('should hold no more bytes than the client lets its streams hold', async (t) => {
      // The whole stream is written before the answer names it: held whole
      // under the default of a stream's two ends, given up past a megabyte for
      // a client that holds no more of its own.
      for (const [maxStreamBuffer, given] of [
        [undefined, []],
        [MIB, [413]],
      ]) {
        const log = recorder();
        const { client, proxy } = await boot(t, { client: { maxStreamBuffer }, proxy: { logger: log.writer } });
        const { id } = await client.call('files/download', { size: 8 * MIB, late: true });
        const codes = log.all('proxy.stream.unclaimed').map(({ code }) => code);
        assert.deepStrictEqual(codes, given);
        if (given.length === 0) {
          let size = 0;
          for await (const chunk of client.getStream(id)) size += chunk.length;
          assert.strictEqual(size, 8 * MIB);
        }
        proxy.close();
      }
    });

    it('should hold no more streams than the client takes, and none for longer than it waits', async (t) => {
      const { seen, client } = await boot(t, { client: { maxStreams: 2, streamIdleTimeout: 40 } });
      for (let i = 0; i < 3; i++) await client.call('files/orphan');
      const codes = () => seen.streams.map((stream) => stream.error?.code);
      await waitFor(() => codes()[2] === 429, 'the third was held as well');
      await waitFor(() => codes()[0] === 408 && codes()[1] === 408, 'held for half a minute all the same');
    });
  });

  it('should be the one proxy of its worker until it is closed', async (t) => {
    const { url, client, proxy } = await boot(t);
    const another = /another proxy is open in this worker/;
    assert.throws(() => new WrpcClientProxy({ url }), { code: 'ALX_ERR_CONFIG', message: another });
    const other = await connectClient(t, url);
    assert.throws(() => new WrpcClientProxy({ client: other }), { code: 'ALX_ERR_CONFIG', message: another });
    // Refused before it took the client: that one is free for a proxy of its own.
    proxy.close();
    const next = new WrpcClientProxy({ client: other, logger: false });
    t.after(() => next.close());
    assert.throws(() => proxy.open(), { code: 'ALX_ERR_CONFIG', message: another });
    next.close();
    next.close();
    await proxy.open();
    assert.throws(() => next.open(), { code: 'ALX_ERR_CONFIG', message: another });
    assert.strictEqual(client.active, true);
  });

  it('should leave the pages to the proxy made after it', async (t) => {
    const { seen, worker, client, proxy } = await boot(t);
    const before = await openPage(t, worker);
    proxy.close();
    const next = new WrpcClientProxy({ client, logger: false });
    t.after(() => next.close());
    const a = await openPage(t, worker);
    // One answer, and no word of the proxy that was closed in front of it.
    assert.strictEqual(await a.client.call('chat/echo', 'hi'), 'hi');
    await sleep(20);
    assert.deepStrictEqual(a.texts.filter((text) => text.includes('callback')).length, 1);
    assert.deepStrictEqual(a.errors, []);
    // The page of the first one dials again, and is the second one's.
    await waitFor(() => !before.client.active, 'its port was left open');
    await before.client.open();
    assert.strictEqual(await before.client.call('chat/echo', 'again'), 'again');
    assert.deepStrictEqual(seen.started, []);
  });

  it('should refuse the pages once the client’s owner closed it', async (t) => {
    const { client, page } = await boot(t);
    const a = await page();
    client.close();
    await waitFor(() => !client.active, 'never closed');
    await assert.rejects(a.client.api.chat.echo(1), { code: 503 });
    await client.open();
    assert.strictEqual(await a.client.api.chat.echo('again'), 'again');
  });

  it('should not cut the client’s own pause between two attempts short', async (t) => {
    const { server, client, page } = await boot(t, { client: { reconnect: { minDelay: 60_000, jitter: false } } });
    const a = await page();
    const attempts = t.mock.method(client, 'open');
    await server.close();
    await waitFor(() => !client.active, 'the client never noticed');
    await assert.rejects(a.client.api.chat.echo(1), { code: 503, message: 'Not connected to server' });
    assert.strictEqual(attempts.mock.callCount(), 0);
  });

  describe('the codec of the client', () => {
    const json = { encode: (packet) => `~${JSON.stringify(packet)}`, decode: (text) => JSON.parse(text.slice(1)) };
    const codecs = {
      'a static one': () => [json, json],
      'a negotiated one, as text': () => [protoarrayCodec({ forms: ['text'] }), protoarrayCodec({ forms: ['text'] })],
      'a negotiated one, binary': () => [
        protoarrayCodec({ forms: ['binary'] }),
        protoarrayCodec({ forms: ['binary'] }),
      ],
    };
    for (const [name, make] of Object.entries(codecs)) {
      it(`should be written for a page, which speaks JSON — ${name}`, async (t) => {
        const [codec, own] = make();
        const { client, page } = await boot(t, { client: { codec: own }, server: { codec } });
        const a = await page({ batch: true });
        assert.notStrictEqual(client.codec, null);
        assert.deepStrictEqual(await Promise.all([a.client.api.chat.echo(1), a.client.api.chat.echo({ b: 2 })]), [
          1,
          { b: 2 },
        ]);
        assert.strictEqual(await read(a.client, { size: MIB }), MIB);
        assert.strictEqual(await read(client, { size: MIB, late: true }), MIB);
        const heard = [];
        a.client.api.chat.on('said', (data) => heard.push(data));
        const values = [];
        a.client.api.chat.ticks.subscribe({}, { onData: (value) => values.push(value) });
        await client.api.chat.say({ text: 'hi' });
        await waitFor(() => heard.length === 1 && values.length > 2, 'the page did not hear it');
        assert.deepStrictEqual(heard, [{ text: 'hi' }]);
        assert.ok(!a.texts.some((text) => text.startsWith('~') || text.startsWith('[')));
      });
    }

    // The payloads a connection types are typed for the calls of a page as
    // well, which holds none of the schemas.
    it('should type no payload beside a proxy, and take no proxy once it does', async (t) => {
      const Person = new Schema('Person', { name: 'string' });
      const router = defineRouter(
        { users: { get: procedure({ access: 'public', output: Person, handler: async () => ({ name: 'Ada' }) }) } },
        { codec: { payloads: true } },
      );
      const codec = protoarrayCodec({ protoarray, binary });
      const { url } = await bootServer(t, { router, codec });
      const contract = { 'r:users/get': protoarray.Schema.from(Person) };
      const worker = workerScope(t);
      const late = await connectClient(t, url, { codec: protoarrayCodec({ protoarray, binary, contract }) });
      assert.throws(() => new WrpcClientProxy({ client: late }), {
        code: 'ALX_ERR_CONFIG',
        message: /before it opens/,
      });
      late.close();
      const early = new WrpcClient(url, new ClientWsTransport(url), {
        codec: protoarrayCodec({ protoarray, binary, contract }),
        heartbeat: false,
        reconnect: false,
      });
      t.after(() => early.close());
      const proxy = new WrpcClientProxy({ client: early });
      t.after(() => proxy.close());
      await early.open();
      const a = await openPage(t, worker);
      assert.deepStrictEqual(await a.client.call('users/get'), { name: 'Ada' });
      assert.deepStrictEqual(await early.call('users/get'), { name: 'Ada' });
      assert.strictEqual(early.codec.payloads.size, 0);
    });
  });

  it('should take apart the batch a request/response connection answers, each for its own page', async (t) => {
    const seen = { streams: [], started: [], cancelled: [] };
    const { origin } = await bootServer(t, { router: createRouter(seen) });
    const worker = workerScope(t);
    const client = await connectClient(t, `${origin}/api`, { transport: ClientHttpTransport, batch: true });
    const proxy = new WrpcClientProxy({ client });
    t.after(() => proxy.close());
    const a = await openPage(t, worker, { batch: true });
    const own = [client.call('chat/echo', 'w1'), client.call('chat/echo', 'w2')];
    const pages = [a.client.call('chat/echo', 'a1'), a.client.call('chat/echo', { bytes: Buffer.from('a2') })];
    assert.deepStrictEqual(await Promise.all(own), ['w1', 'w2']);
    const answers = await Promise.all(pages);
    assert.strictEqual(answers[0], 'a1');
  });

  it('should hand a page a whole answer when the client reads payloads apart, for its hooks', async (t) => {
    const parsed = [];
    const hooks = defineHooks({ preParsing: (context, payload) => void parsed.push(payload) });
    for (const codec of [undefined, protoarrayCodec()]) {
      await t.test(codec ? 'under a codec' : 'as JSON', async (t2) => {
        const { client, page } = await boot(t2, { client: { hooks, codec }, server: { codec } });
        const a = await page();
        assert.deepStrictEqual(await a.client.api.chat.echo({ deep: [1] }), { deep: [1] });
        assert.deepStrictEqual(await client.api.chat.echo({ own: 1 }), { own: 1 });
      });
    }
    assert.ok(parsed.length > 0);
  });

  it('should refuse the options that are the client’s, and a client that is none', async (t) => {
    const { client, proxy } = await boot(t);
    const refused = {
      url: 'ws://x',
      callTimeout: 1,
      reconnect: false,
      heartbeat: false,
      encryption: {},
      ws: {},
      authenticate: () => {},
      headers: {},
    };
    for (const [key, value] of Object.entries(refused)) {
      assert.throws(() => new WrpcClientProxy({ client, [key]: value }), {
        code: 'ALX_ERR_CONFIG',
        message: new RegExp(`options\\.${key} belongs to the client`),
      });
    }
    for (const other of [null, {}, 'ws://x', Promise.resolve(client)]) {
      assert.throws(() => new WrpcClientProxy({ client: other }), { code: 'ALX_ERR_CONFIG', message: /takes a/ });
    }
    assert.throws(() => new WrpcClientProxy({ client }), { code: 'ALX_ERR_CONFIG', message: /another/ });
    proxy.close();
    new WrpcClientProxy({ client, logger: false, url: undefined }).close();
  });

  describe('before there is a connection', () => {
    const offline = async (t) => {
      const seen = { streams: [], started: [], cancelled: [] };
      const router = createRouter(seen);
      const { server, url, port } = await bootServer(t, { router });
      await server.close();
      return { router, url, port, worker: workerScope(t) };
    };

    it('should take a client of start(), and serve the pages once there is a server', async (t) => {
      const { router, url, port, worker } = await offline(t);
      const client = WrpcClient.start(url, { heartbeat: false, reconnect: RECONNECT });
      client.on('error', () => {});
      t.after(() => client.close());
      const proxy = new WrpcClientProxy({ client });
      t.after(() => proxy.close());
      const a = await openPage(t, worker, { retry: RETRY });
      await assert.rejects(a.client.call('chat/echo', 1, { retry: false }), { code: 503 });
      const patient = a.client.call('chat/echo', 'waited');
      const { server } = await bootServer(t, { router, port });
      assert.strictEqual(await patient, 'waited');
      assert.strictEqual(server.rpc.clients.size, 1);
    });

    it('should hold the first call of a page while the first connection is being made', async (t) => {
      const { url } = await bootServer(t, { router: createRouter({ streams: [], started: [], cancelled: [] }) });
      const worker = workerScope(t);
      const authenticate = () => sleep(50);
      const client = WrpcClient.start(url, { heartbeat: false, reconnect: RECONNECT, authenticate });
      t.after(() => client.close());
      const proxy = new WrpcClientProxy({ client });
      t.after(() => proxy.close());
      const a = await openPage(t, worker);
      assert.strictEqual(await a.client.call('chat/echo', 'first'), 'first');
    });

    it('should send nothing of a page that left meanwhile, and take back what one took back', async (t) => {
      const seen = { streams: [], started: [], cancelled: [] };
      const { url } = await bootServer(t, { router: createRouter(seen) });
      const worker = workerScope(t);
      const client = WrpcClient.start(url, { heartbeat: false, authenticate: () => sleep(60) });
      t.after(() => client.close());
      const proxy = new WrpcClientProxy({ client });
      t.after(() => proxy.close());
      const a = await openPage(t, worker);
      const b = await openPage(t, worker);
      a.client.call('chat/hang', { name: 'a' }).catch(() => {});
      const abort = new AbortController();
      b.client.call('chat/hang', { name: 'b' }, { signal: abort.signal }).catch(() => {});
      await sleep(10);
      a.client.close();
      abort.abort();
      assert.strictEqual(await b.client.call('chat/echo', 'last'), 'last');
      assert.ok(!seen.started.includes('a'), 'a call of a page that is gone');
      assert.deepStrictEqual(seen.cancelled, seen.started);
    });

    it('should ask a function for its client when a page needs it, again after it failed, and once for all', async (t) => {
      const { router, url, port, worker } = await offline(t);
      const made = [];
      const dial = t.mock.fn(async () => {
        const client = await connectClient(t, url);
        made.push(client);
        return client;
      });
      const proxy = new WrpcClientProxy({ client: dial });
      t.after(() => proxy.close());
      assert.strictEqual(dial.mock.callCount(), 0);
      const a = await openPage(t, worker);
      await assert.rejects(a.client.call('chat/echo', 1), { code: 503 });
      await assert.rejects(proxy.open());
      assert.strictEqual(dial.mock.callCount(), 2);
      const { server } = await bootServer(t, { router, port });
      const calls = [a.client.call('chat/echo', 1), a.client.call('chat/echo', 2)];
      assert.deepStrictEqual(await Promise.all(calls), [1, 2]);
      assert.strictEqual(dial.mock.callCount(), 3);
      assert.strictEqual(server.rpc.clients.size, 1);
      // Closed by its owner: the next packet asks for another.
      made[0].close();
      await waitFor(() => !made[0].active, 'never closed');
      assert.strictEqual(await a.client.call('chat/echo', 3), 3);
      assert.strictEqual(dial.mock.callCount(), 4);
      proxy.close();
      assert.strictEqual(made[1].active, true);
      await assert.rejects(a.client.call('chat/echo', 4), { code: 503 });
      assert.strictEqual(dial.mock.callCount(), 4);
    });

    it('should refuse a function that answers no client, and let go of one that comes after close()', async (t) => {
      const { url } = await bootServer(t, { router: createRouter({ streams: [], started: [], cancelled: [] }) });
      workerScope(t);
      const wrong = new WrpcClientProxy({ client: async () => ({ call() {} }) });
      await assert.rejects(wrong.open(), { code: 'ALX_ERR_CONFIG' });
      wrong.close();
      const client = await connectClient(t, url);
      const slow = new WrpcClientProxy({ client: () => sleep(20).then(() => client) });
      const opening = slow.open();
      slow.close();
      await assert.rejects(opening, { code: 'ALX_ERR_CLOSED' });
      new WrpcClientProxy({ client }).close();
    });

    it('should give up a function that does not answer, and ask it again', async (t) => {
      const { url } = await bootServer(t, { router: createRouter({ streams: [], started: [], cancelled: [] }) });
      const worker = workerScope(t);
      const client = await connectClient(t, url);
      let asked = 0;
      const proxy = new WrpcClientProxy({
        client: () => (++asked === 1 ? new Promise(() => {}) : client),
        logger: false,
      });
      t.after(() => proxy.close());
      t.mock.timers.enable({ apis: ['setTimeout'] });
      const opening = proxy.open();
      // The function runs a microtask later: its deadline is armed by then.
      await Promise.resolve();
      t.mock.timers.tick(30_000);
      await assert.rejects(opening, { code: 'ALX_ERR_CLOSED', message: /not there in time/ });
      t.mock.timers.reset();
      const a = await openPage(t, worker);
      assert.strictEqual(await a.client.call('chat/echo', 'now'), 'now');
      assert.strictEqual(asked, 2);
    });

    it('should keep what a function of the application’s threw in the worker’s log', async (t) => {
      const worker = workerScope(t);
      const log = recorder();
      const failure = new TypeError("Cannot read properties of undefined (reading 'token')");
      const proxy = new WrpcClientProxy({
        client: async () => {
          throw failure;
        },
        logger: log.writer,
      });
      t.after(() => proxy.close());
      const a = await openPage(t, worker);
      await assert.rejects(a.client.call('chat/echo', 1), { code: 503, message: 'Proxy could not forward the call' });
      assert.strictEqual(log.find('proxy.refused').err, failure);
      // What wRPC says of itself stays a page's to read.
      proxy.close();
      const none = new WrpcClientProxy({ client: async () => ({ call() {} }), logger: false });
      t.after(() => none.close());
      const b = await openPage(t, worker);
      await assert.rejects(b.client.call('chat/echo', 1), { code: 503, message: /options\.client takes a WrpcClient/ });
    });
  });
});

describe('a proxy that dials for itself', () => {
  it('should not keep a connection that came of a dial it was closed during', async (t) => {
    const { server, url } = await bootServer(t, { router: createRouter({ streams: [], started: [], cancelled: [] }) });
    const worker = workerScope(t);
    const proxy = new WrpcClientProxy({ url, logger: false, reconnect: false, heartbeat: false });
    t.after(() => proxy.close());
    const opening = proxy.open();
    proxy.close();
    await assert.rejects(opening, { code: 'ALX_ERR_CLOSED' });
    await sleep(30);
    assert.strictEqual(server.rpc.clients.size, 0, 'the connection it dialled was left open');
    // And back with open().
    await proxy.open();
    const b = await openPage(t, worker);
    assert.strictEqual(await b.client.call('chat/echo', 'back'), 'back');
  });

  it('should take no client that stands behind a proxy of another worker', async (t) => {
    const { url } = await bootServer(t, { router: createRouter({ streams: [], started: [], cancelled: [] }) });
    const client = await connectClient(t, url);
    workerScope(t);
    const first = new WrpcClientProxy({ client, logger: false });
    t.after(() => first.close());
    // Another worker scope: one process is two workers only in a test.
    workerScope(t);
    assert.throws(() => new WrpcClientProxy({ client }), { code: 'ALX_ERR_CONFIG', message: /stands behind another/ });
    first.close();
    new WrpcClientProxy({ client, logger: false }).close();
  });

  it('should give the server the answer of the page that has one, not the first 501', async (t) => {
    const { url } = await bootServer(t, { router: createRouter({ streams: [], started: [], cancelled: [] }) });
    const worker = workerScope(t);
    const proxy = new WrpcClientProxy({ url, logger: false });
    t.after(() => proxy.close());
    const a = await openPage(t, worker);
    const b = await openPage(t, worker);
    await assert.rejects(a.client.call('chat/ask'), { code: 501 });
    b.client.respond('chat/name', async () => sleep(10).then(() => 'b'));
    assert.strictEqual(await a.client.call('chat/ask'), 'b');
  });
});
