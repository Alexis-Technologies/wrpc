'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const { pathToFileURL } = require('node:url');

const { Piscina } = require('piscina');

const { createWorkers } = require('../../src/worker/index.js');
const { createPiscinaPool } = require('../../src/worker/piscina/index.js');
const { connect, defineRouter, procedure, RpcServer } = require('../../index.js');
const { router } = require('./fixtures/jobs.js');
const { bootServer, connectClient } = require('../helpers/server.js');
const { waitFor } = require('../helpers/wait.js');

const fixture = (name) => path.join(__dirname, 'fixtures', name);
const file = fixture('jobs.js');

const pooled = (t, options = {}) => {
  const piscina = new Piscina({ minThreads: 1, maxThreads: 1, ...options });
  piscina.on('error', () => {});
  t.after(() => piscina.destroy());
  return piscina;
};

const start = async (t, groups) => {
  const workers = createWorkers(groups, { logger: false });
  t.after(() => workers.close());
  await workers.start();
  return workers;
};

describe('createPiscinaPool', () => {
  it('should refuse what it cannot make a group of', async (t) => {
    const piscina = pooled(t);
    const refused = (options, message) =>
      assert.throws(() => createPiscinaPool(options), { name: 'ConfigError', message });
    refused({}, /must be a Piscina instance/);
    refused({ piscina: Piscina }, /must be a Piscina instance/);
    refused({ piscina, link: 1 }, /unknown option 'link'/);
    refused({ piscina, links: -1 }, /links must be a non-negative integer/);
    refused({ piscina, links: 2 }, /2 links need more than the 1 threads there are/);
    refused({ piscina, file: './jobs.js' }, /absolute path or a file: URL/);
    const starting = (options, message, name = 'ConfigError') =>
      assert.rejects(start(t, { cpu: createPiscinaPool({ piscina, ...options }) }), { name, message });
    await starting({ file: fixture('broken.js') }, /its file did not load: this file does not load/, 'WorkerError');
    await starting({ file: fixture('nothing.js') }, /must export what serveWorker\(\) answers/, 'WorkerError');
  });

  it('should find out as it starts what it has no threads for', async (t) => {
    const missing = async (options, message, given = router) => {
      const piscina = pooled(t, { maxThreads: 1 });
      const workers = createWorkers({ cpu: createPiscinaPool({ piscina, ...options }) }, { logger: false });
      t.after(() => workers.close());
      const rpc = new RpcServer({ router: given, workers, logger: false });
      t.after(() => rpc.close());
      await assert.rejects(workers.start(), { name: 'ConfigError', message });
    };
    await missing({ file }, /'feed\/count' is a subscription, and needs links: 1 or more/);
    await missing({ file, links: 1 }, /its links leave no thread for a call/);
    await missing({}, /it was given no file/);
    const other = defineRouter({ a: { b: procedure({ worker: true, handler: async () => 1 }) } });
    await missing({ file: pathToFileURL(file) }, /it holds no procedure 'a\/b'/, other);
    const workers = await start(t, { cpu: createPiscinaPool({ piscina: pooled(t), file }) });
    await assert.rejects(connect('worker://cpu', { transport: 'worker', workers, reconnect: false }), {
      name: 'ConfigError',
      message: /has no links: a session needs/,
    });
  });

  it("should share its instance with the application's own tasks", async (t) => {
    const piscina = pooled(t, { filename: fixture('tasks.js'), minThreads: 2, maxThreads: 2 });
    const workers = await start(t, { cpu: createPiscinaPool({ piscina, file }) });
    const pool = workers.pool('cpu');
    const mine = Array.from({ length: 10 }, (_, n) => piscina.run({ n, ms: 5 }));
    const theirs = Array.from({ length: 10 }, (_, n) => pool.run('job/echo', { n }));
    assert.deepStrictEqual(
      (await Promise.all(mine)).map(({ double }) => double),
      [0, 2, 4, 6, 8, 10, 12, 14, 16, 18],
    );
    assert.deepStrictEqual(
      (await Promise.all(theirs)).map(({ n }) => n),
      [0, 1, 2, 3, 4, 5, 6, 7, 8, 9],
    );
    assert.ok(piscina.completed >= 20, 'Piscina counts both');
    // Closing the group is not closing the instance, which has nothing left to wait for.
    await workers.close();
    assert.strictEqual((await piscina.run({ n: 4 })).double, 8);
    const started = Date.now();
    await piscina.close();
    assert.ok(Date.now() - started < 1000);
  });

  it('should say 503 for a queue that is full, and run a file with no router', async (t) => {
    const piscina = pooled(t, { maxQueue: 1 });
    const workers = await start(t, { cpu: createPiscinaPool({ piscina }) });
    const pool = workers.pool('cpu');
    const target = { file: fixture('handler.js'), name: 'triple' };
    const outcomes = await Promise.allSettled(Array.from({ length: 6 }, (_, n) => pool.run(target, { n })));
    const refused = outcomes.filter(({ status }) => status === 'rejected');
    assert.ok(refused.length >= 3, `${refused.length} refused`);
    for (const { reason } of refused) assert.deepStrictEqual(reason.details, { reason: 'worker-queue-full' });
    assert.strictEqual(outcomes[0].value.n, 0);
    assert.strictEqual(pool.stats.calls, 0);
    assert.strictEqual(pool.stats.size, 1);
    await assert.rejects(pool.run('job/echo', {}), { code: 500 });
  });

  it('should hold the threads of its links, and take another for one that died', async (t) => {
    const piscina = pooled(t, { minThreads: 2, maxThreads: 2 });
    const workers = await start(t, { cpu: createPiscinaPool({ piscina, file, links: 1 }) });
    const told = [];
    workers.on('spawn', ({ group, slot, worker }) => told.push(['spawn', group, slot, worker]));
    workers.on('lost', ({ group, slot, failures }) => told.push(['lost', group, slot, failures]));
    const { url } = await bootServer(t, { router, workers });
    const pool = workers.pool('cpu');
    const client = await connectClient(t, url, { logger: false });
    await client.load('feed', 'job');
    const [{ threadId }] = pool.threads;
    assert.ok(threadId > 0);
    assert.notStrictEqual(await client.api.job.where({}), threadId, 'a call is not given to a link');
    const failed = await new Promise((resolve) => client.api.feed.dies.subscribe({}, { onError: resolve }));
    assert.strictEqual(failed.code, 503);
    await waitFor(() => pool.stats.restarts === 1 && pool.threads[0]?.state === 'ready', 'another link');
    assert.notStrictEqual(pool.threads[0].threadId, threadId);
    // As those of a group of wRPC's own, but for the Worker, which is Piscina's.
    assert.deepStrictEqual(told, [
      ['lost', 'cpu', 0, 1],
      ['spawn', 'cpu', 0, null],
    ]);
    await workers.restart('cpu');
    assert.strictEqual(pool.healthy, true);
  });

  it('should be reached from another group, and tell what a task cannot do', async (t) => {
    const reach = defineRouter({
      job: {
        where: procedure({ access: 'public', worker: { group: 'cpu' }, handler: async () => 0 }),
        wait: procedure({ access: 'public', worker: { group: 'cpu' }, handler: async () => 0 }),
      },
      room: { watch: procedure({ access: 'public', worker: { group: 'cpu' }, handler: async () => 0 }) },
    });
    const piscina = pooled(t);
    const front = path.join(__dirname, 'fixtures', 'front.js');
    const workers = await start(t, {
      cpu: createPiscinaPool({ piscina, file }),
      front: { file: front, size: 1 },
    });
    const { url } = await bootServer(t, { router: reach, workers });
    const client = await connectClient(t, url, { logger: false });
    await assert.rejects(client.call('room/watch', {}), { code: 500 });
    const direct = await client.call('job/where', {});
    const far = await connect('worker://front', { transport: 'worker', workers, reconnect: false, logger: false });
    t.after(() => far.close());
    // From a thread to a task of Piscina's, twice: a port for each.
    assert.strictEqual(await far.call('job/where', {}), direct);
    assert.strictEqual(await far.call('job/where', {}), direct);
    await assert.rejects(far.call('job/fail', { how: 'coded' }), { code: 409 });
    await waitFor(() => workers.pool('cpu').stats.calls === 0, 'the tickets of the other thread');
  });
});
