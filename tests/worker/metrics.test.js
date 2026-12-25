'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');

const { Piscina } = require('piscina');

const { createWorkers } = require('../../src/worker/index.js');
const { createPiscinaPool } = require('../../src/worker/piscina/index.js');
const { createMetrics, point } = require('../helpers/metrics.js');
const { waitFor } = require('../helpers/wait.js');

const file = path.join(__dirname, 'fixtures', 'jobs.js');

describe('the metrics of the groups', () => {
  const boot = async (t, groups, telemetry) => {
    const workers = createWorkers(groups, { logger: false, telemetry });
    t.after(() => workers.close());
    await workers.start();
    return workers;
  };
  const of = (metrics, name, labels = {}) =>
    point(metrics, name, (given) => Object.keys(labels).every((key) => given[`wrpc.worker.${key}`] === labels[key]))
      ?.value;

  it('should count threads, work, who waits and who is refused', async (t) => {
    const { meter, collect } = createMetrics();
    const options = { file, size: 1, concurrency: 1, queue: { size: 1 } };
    const workers = await boot(t, { cpu: options }, { meter });
    const pool = workers.pool('cpu');
    const [held, feed] = [await pool.claim(), await pool.claim({ use: 'feed' })];
    const waiting = pool.claim();
    await assert.rejects(pool.claim(), { code: 503 });
    let metrics = await collect();
    const group = 'cpu';
    assert.strictEqual(of(metrics, 'wrpc.worker.threads', { group }), 1);
    assert.strictEqual(of(metrics, 'wrpc.worker.active', { group, use: 'call' }), 1);
    assert.strictEqual(of(metrics, 'wrpc.worker.active', { group, use: 'feed' }), 1);
    assert.strictEqual(of(metrics, 'wrpc.worker.queue.depth', { group }), 1);
    assert.strictEqual(of(metrics, 'wrpc.worker.refused', { group, reason: 'worker-queue-full' }), 1);
    held.release();
    (await waiting).release();
    feed.release();
    const controller = new AbortController();
    const [again, taken] = [await pool.claim(), pool.claim({ signal: controller.signal })];
    controller.abort();
    await assert.rejects(taken, { name: 'AbortError' });
    again.release();
    await assert.rejects(pool.run('job/die'), { code: 503 });
    await waitFor(() => pool.stats.ready === 1 && pool.stats.restarts === 1, 'another thread');
    metrics = await collect();
    assert.strictEqual(of(metrics, 'wrpc.worker.queue.depth', { group }), 0);
    assert.strictEqual(of(metrics, 'wrpc.worker.queue.wait', { group }).count, 1);
    assert.strictEqual(of(metrics, 'wrpc.worker.active', { group, use: 'call' }), 0);
    assert.strictEqual(of(metrics, 'wrpc.worker.active', { group, use: 'feed' }), 0);
    assert.strictEqual(of(metrics, 'wrpc.worker.deaths', { group, reason: 'exit' }), 1);
    assert.strictEqual(of(metrics, 'wrpc.worker.threads', { group }), 1);
    await workers.restart();
    await workers.close();
    assert.strictEqual(of(await collect(), 'wrpc.worker.threads', { group }), 0);
  });

  it('should say what the threads died of', async (t) => {
    const { meter, collect } = createMetrics();
    const plain = path.join(__dirname, 'fixtures', 'plain.js');
    const workers = createWorkers(
      { cpu: { file: plain, size: 1, stallTimeout: 60 } },
      { logger: false, telemetry: { meter } },
    );
    t.after(() => workers.close());
    let latest = null;
    const lost = [];
    workers.on('spawn', ({ worker }) => (latest = worker));
    workers.on('lost', ({ error }) => lost.push(error?.message ?? null));
    await workers.start();
    const pool = workers.pool('cpu');
    const again = (restarts) =>
      waitFor(() => pool.stats.restarts === restarts && pool.stats.ready === 1, 'another thread');
    latest.postMessage({ do: 'throw' });
    await again(1);
    const ticket = await pool.claim();
    latest.postMessage({ do: 'spin', ms: 60_000 });
    ticket.overdue();
    await again(2);
    const metrics = await collect();
    const deaths = (reason) => of(metrics, 'wrpc.worker.deaths', { group: 'cpu', reason });
    assert.deepStrictEqual([deaths('error'), deaths('stalled'), deaths('exit')], [1, 1, undefined]);
    assert.deepStrictEqual(lost, ['thrown in the thread', 'The thread did not answer in 60 ms']);
  });

  it('should count the work of a group over Piscina', async (t) => {
    const { meter, collect } = createMetrics();
    const piscina = new Piscina({ minThreads: 1, maxThreads: 1, maxQueue: 1 });
    t.after(() => piscina.destroy());
    const api = { metrics: { getMeter: () => meter } };
    const workers = await boot(t, { reports: createPiscinaPool({ piscina, file }) }, { api });
    const pool = workers.pool('reports');
    const running = Promise.allSettled(Array.from({ length: 5 }, () => pool.run('job/wait', { ms: 20 })));
    await Promise.resolve();
    assert.ok(of(await collect(), 'wrpc.worker.active', { group: 'reports', use: 'call' }) > 0);
    const refused = (await running).filter(({ status }) => status === 'rejected').length;
    assert.ok(refused > 0);
    const metrics = await collect();
    assert.strictEqual(of(metrics, 'wrpc.worker.active', { group: 'reports', use: 'call' }), 0);
    assert.strictEqual(of(metrics, 'wrpc.worker.refused', { group: 'reports', reason: 'worker-queue-full' }), refused);
  });

  it('should do without a meter, a gauge or an api that works', async (t) => {
    const { meter } = createMetrics();
    const throwing = () => {
      throw new Error('not today');
    };
    const angry = {
      createCounter: () => ({ add: throwing }),
      createUpDownCounter: () => ({ add: throwing }),
      createHistogram: () => ({ record: throwing }),
    };
    const plain = {
      createCounter: (...args) => meter.createCounter(...args),
      createHistogram: () => ({ record() {} }),
    };
    const broken = { metrics: { getMeter: throwing } };
    for (const telemetry of [undefined, null, {}, { meter: plain }, { meter: angry }, { api: broken }]) {
      const workers = await boot(t, { cpu: { file, size: 1 } }, telemetry);
      assert.deepStrictEqual(await workers.pool('cpu').run('job/echo', { n: 1 }), { n: 1 });
      await workers.close();
    }
  });
});
