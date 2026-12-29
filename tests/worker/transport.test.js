'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');

const { createWorkers, serveWorker, ClientWorkerTransport } = require('../../src/worker/index.js');
const { RpcServer, connect, defineRouter, procedure } = require('../../index.js');
const { protoarrayCodec } = require('../../src/protoarray/index.js');
const { routerOf } = require('./fixtures/service.js');
const { runTransportContract } = require('../client/transport-contract.js');
const { waitFor } = require('../helpers/wait.js');

const service = path.join(__dirname, 'fixtures', 'service.js');

const boot = async (t, groups = { cpu: { file: service, size: 1 } }) => {
  const workers = createWorkers(groups, { logger: false });
  t.after(() => workers.close());
  await workers.start();
  return workers;
};

const dial = async (t, workers, options = {}, url = 'worker://cpu') => {
  const client = await connect(url, {
    transport: ClientWorkerTransport,
    workers,
    reconnect: false,
    logger: false,
    ...options,
  });
  t.after(() => client.close());
  return client;
};

describe('ClientWorkerTransport', () => {
  runTransportContract('worker', ClientWorkerTransport);

  it('should refuse what it cannot connect with', async (t) => {
    const workers = await boot(t);
    const refused = (options, message, url) =>
      assert.rejects(dial(t, workers, options, url), { name: 'ConfigError', message });
    await refused({ workers: undefined }, /options\.workers must come from createWorkers/);
    await refused({ mode: 'both' }, /mode must be/);
    await refused({ session: 7 }, /options\.session must be an object/);
    await refused({ session: { id: 'x' }, mode: 'stateless' }, /says who it is in headers/);
    await refused({}, /no worker group 'gpu'/, 'worker://gpu');
    await refused({}, /worker:\/\/<group>/, 'cpu');
    assert.strictEqual(workers.pool('cpu').stats.sessions, 0);
  });
});

describe('a session with a thread', () => {
  it('should carry calls, errors, bytes and a batch', async (t) => {
    const workers = await boot(t);
    const client = await dial(t, workers, { batch: true });
    assert.strictEqual(client.revision, 2);
    const { api } = client;
    await client.load('work', 'info');
    const { threadId } = await api.info.where();
    assert.ok(threadId > 0);
    const bytes = new Uint8Array([1, 2, 3]);
    const [text, frame] = await Promise.all([api.work.echo({ a: 1 }), api.work.echo({ bytes })]);
    assert.deepStrictEqual(text, { a: 1 });
    assert.deepStrictEqual([...frame.bytes], [1, 2, 3]);
    await assert.rejects(api.work.fail(), {
      name: 'WrpcError',
      code: 403,
      message: 'not yours',
      details: { why: 'x' },
    });
    assert.strictEqual(workers.pool('cpu').stats.sessions, 1);
    client.close();
    assert.strictEqual(workers.pool('cpu').stats.sessions, 0);
  });

  it('should carry subscriptions and events both ways', async (t) => {
    const client = await dial(t, await boot(t));
    await client.load('feed', 'info');
    const values = [];
    await new Promise((resolve, reject) => {
      const onData = ({ n }) => values.push(n);
      client.api.feed.count.subscribe({ to: 40 }, { onData, onEnd: resolve, onError: reject });
    });
    assert.deepStrictEqual(
      values,
      Array.from({ length: 40 }, (_, i) => i + 1),
    );
    const heard = [];
    client.api.feed.on('heard', (data) => heard.push(data));
    client.sendEvent('feed/said', { text: 'hi' });
    await waitFor(() => heard.length === 1, 'the event to come back');
    assert.deepStrictEqual(heard, [{ text: 'hi' }]);
  });

  it('should carry streams both ways, past what a port may hold', async (t) => {
    const client = await dial(t, await boot(t));
    await client.load('file');
    const size = 6 * 1024 * 1024;
    const up = client.createStream('up', size);
    const sent = up.writeAll(new Uint8Array(size)).then(() => up.end());
    assert.deepStrictEqual(await client.api.file.up({ id: up.id }), { size });
    await sent;
    const { id } = await client.api.file.down({ size });
    let got = 0;
    for await (const chunk of client.getStream(id)) got += chunk.length;
    assert.strictEqual(got, size);
  });

  it('should take a call back, and find another thread when its own dies', async (t) => {
    const workers = await boot(t);
    const client = await dial(t, workers, { reconnect: { minDelay: 1, maxDelay: 5 } });
    await client.load('work', 'info');
    const controller = new AbortController();
    const call = client.api.work.wait({ ms: 60_000 }, { signal: controller.signal });
    await client.api.work.echo({});
    controller.abort();
    await assert.rejects(call);
    await waitFor(async () => (await client.api.info.seen()).cancelled === 1, 'the handler to be told');
    const before = (await client.api.info.where()).threadId;
    const back = new Promise((resolve) => client.once('reconnect', resolve));
    const started = Date.now();
    await assert.rejects(client.api.work.die(), (error) => error.code === 503 || error.name === 'ClosedError');
    assert.ok(Date.now() - started < 1000, 'not its call timeout');
    await back;
    assert.notStrictEqual((await client.api.info.where()).threadId, before);
  });

  it('should have a thread replaced that a cancelled call never reached', async (t) => {
    const workers = await boot(t, { cpu: { file: service, size: 1, stallTimeout: 60 } });
    const client = await dial(t, workers, { callTimeout: 50, reconnect: { minDelay: 1, maxDelay: 5 } });
    await client.load('work');
    await assert.rejects(client.api.work.spin({ ms: 60_000 }), { code: 408 });
    await waitFor(() => workers.pool('cpu').stats.restarts === 1 && client.active, 'another thread');
    assert.deepStrictEqual(await client.api.work.echo({ a: 1 }), { a: 1 });
  });

  it('should be nobody until it says who it is, or is vouched for', async (t) => {
    const workers = await boot(t);
    const stranger = await dial(t, workers, { headers: { 'x-service': 'billing' }, meta: { region: 'eu' } });
    await assert.rejects(stranger.call('info/who', {}), { code: 403 });
    const { headers, data } = await stranger.call('info/meta', {});
    assert.strictEqual(headers['x-service'], 'billing');
    assert.deepStrictEqual(data, { region: 'eu' });
    const known = await dial(t, workers, { session: { id: 'main' }, meta: { region: 'eu' } });
    assert.deepStrictEqual(await known.call('info/who', {}), { id: 'main' });
    assert.deepStrictEqual((await known.call('info/meta', {})).data, { region: 'eu' });
  });

  it('should be somebody else for every connection, though vouched for alike', async (t) => {
    let count = 0;
    const router = defineRouter({
      own: {
        who: procedure({ handler: async ({ client, session }) => [session.token === client.id, session.token] }),
        leave: procedure({ handler: async ({ client }) => client.finalizeSession() }),
        feed: procedure({
          kind: 'subscription',
          handler: async function* (_context, _args, { signal }) {
            yield 1;
            await new Promise((resolve) => signal.addEventListener('abort', resolve, { once: true }));
          },
        }),
      },
    });
    const options = { router, logger: false, auth: {}, instanceId: 'web-1', generateId: () => `ulid${count++}` };
    const workers = await boot(t, { cpu: serveWorker(options) });
    const [ada, bob] = [
      await dial(t, workers, { session: { id: 'ada' } }),
      await dial(t, workers, { session: { id: 'bob' } }),
    ];
    const tokens = [await ada.call('own/who', {}), await bob.call('own/who', {})];
    for (const [isClient, token] of tokens) {
      assert.ok(isClient);
      assert.match(token, /^web-1\.ulid\d+$/, 'made by the generator of the application');
    }
    assert.notStrictEqual(tokens[0][1], tokens[1][1]);
    await bob.load('own');
    const seen = [];
    bob.api.own.feed.subscribe(
      {},
      { onData: (n) => seen.push(n), onEnd: () => seen.push('end'), onError: (e) => seen.push(e) },
    );
    await waitFor(() => seen.length === 1, 'the feed');
    // Signed out by a gate that ends whoever holds the token.
    assert.strictEqual(await ada.call('own/leave', {}), true);
    await new Promise((resolve) => setTimeout(resolve, 50));
    assert.deepStrictEqual(seen, [1]);
    await assert.rejects(ada.call('own/who', {}), { code: 401 });
  });

  it('should agree on a codec, and speak JSON where the thread has none', async (t) => {
    const codec = protoarrayCodec();
    const rpc = new RpcServer({ router: routerOf(null), logger: false, codec });
    t.after(() => rpc.close());
    const workers = await boot(t, { cpu: serveWorker({ rpc }), plain: { file: service, size: 1 } });
    const client = await dial(t, workers, { codec: protoarrayCodec() });
    assert.deepStrictEqual(await client.call('work/echo', { a: [1, 'x'] }), { a: [1, 'x'] });
    assert.strictEqual(rpc.clients.values().next().value.codec.negotiated, true);
    const plain = await dial(t, workers, { codec: protoarrayCodec() }, 'worker://plain');
    assert.deepStrictEqual(await plain.call('work/echo', { a: 1 }), { a: 1 });
    const old = await dial(t, workers, { attachments: false });
    assert.strictEqual(old.revision, 1);
    assert.deepStrictEqual(await old.call('work/echo', { a: 1 }), { a: 1 });
  });
});

describe('requests to a group', () => {
  it('should go to the least busy thread, each by itself', async (t) => {
    const workers = await boot(t, { cpu: { file: service, size: 3 } });
    const client = await dial(t, workers, { mode: 'stateless' });
    const waiting = [1, 2, 3].map(() => client.call('work/wait', { ms: 50 }));
    await waitFor(() => workers.pool('cpu').stats.calls === 3, 'the calls');
    assert.deepStrictEqual(
      workers.pool('cpu').threads.map(({ calls }) => calls),
      [1, 1, 1],
    );
    await Promise.all(waiting);
    assert.strictEqual(workers.pool('cpu').stats.calls, 0);
    const { bytes } = await client.call('work/echo', { bytes: new Uint8Array([9]) });
    assert.deepStrictEqual([...bytes], [9]);
    await assert.rejects(client.call('work/fail', {}), { code: 403, details: { why: 'x' } });
    await client.load('feed');
    const refused = new Promise((resolve) => client.api.feed.count.subscribe({ to: 1 }, { onError: resolve }));
    assert.strictEqual((await refused).code, 400);
  });

  it('should answer 503 at once for a thread that died, a full queue and a closed group', async (t) => {
    const workers = await boot(t, { cpu: { file: service, size: 1, concurrency: 1, queue: { size: 0 } } });
    const client = await dial(t, workers, { mode: 'stateless' });
    const started = Date.now();
    await assert.rejects(client.call('work/die', {}), { code: 503 });
    assert.ok(Date.now() - started < 1000);
    await waitFor(() => workers.pool('cpu').stats.ready === 1, 'another thread');
    const held = client.call('work/wait', { ms: 50 });
    await assert.rejects(client.call('work/echo', {}), { code: 503 });
    assert.strictEqual(await held, 50);
    await workers.close();
    await assert.rejects(client.call('work/echo', {}), { code: 503 });
  });

  it('should give up on one that takes too long, and on all as it closes', async (t) => {
    const workers = await boot(t);
    const client = await dial(t, workers, { mode: 'stateless', requestTimeout: 40 });
    await assert.rejects(client.call('work/wait', { ms: 60_000 }), { code: 503 });
    await waitFor(async () => (await client.call('info/seen', {})).cancelled === 1, 'the handler to be told');
    const last = client.call('work/wait', { ms: 60_000 });
    client.close();
    await assert.rejects(last);
    await waitFor(() => workers.pool('cpu').stats.calls === 0, 'the ticket');
  });
});

describe('from thread to thread', () => {
  it('should reach another group, and the thread that made them all', async (t) => {
    const workers = await boot(t, {
      web: { file: service, size: 2 },
      cpu: { file: service, size: 1 },
      main: serveWorker({ router: routerOf({ group: 'main' }), logger: false }),
    });
    const client = await dial(t, workers, { mode: 'stateless' }, 'worker://web');
    const other = await client.call('relay/where', { group: 'cpu' });
    assert.strictEqual(other.group, 'cpu');
    assert.strictEqual(other.threadId, workers.pool('cpu').threads[0].threadId);
    // Twice from each thread: the second time over the link it has.
    for (let i = 0; i < 4; i++) {
      assert.strictEqual((await client.call('relay/where', { group: 'cpu', mode: 'stateless' })).group, 'cpu');
    }
    assert.deepStrictEqual(await client.call('relay/where', { group: 'main' }), { threadId: 0, group: 'main' });
    await waitFor(() => workers.pool('cpu').stats.sessions === 0, 'the sessions to be let go of');
    await assert.rejects(client.call('relay/where', { group: 'gpu' }), { code: 500 });
  });

  it('should let go of what a thread held once that thread is gone', async (t) => {
    const workers = await boot(t, { web: { file: service, size: 1 }, cpu: { file: service, size: 1 } });
    const pool = workers.pool('cpu');
    let died = false;
    const client = await dial(t, workers, {}, 'worker://web');
    client.on('close', () => (died = true));
    void client.call('relay/where', { group: 'cpu' }).catch(() => {});
    await client.call('work/die', {}).catch(() => {});
    await waitFor(() => died && workers.pool('web').stats.ready === 1, 'its thread to be replaced');
    await waitFor(() => pool.stats.sessions === 0 && pool.stats.queued === 0, 'nothing to be held');
  });
});
