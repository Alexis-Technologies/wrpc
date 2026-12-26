'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const { pathToFileURL } = require('node:url');
const { Worker, MessageChannel } = require('node:worker_threads');

const { createWorkers, serveWorker, isWorkerPool, WorkerError } = require('../../src/worker/index.js');
const { defineRouter } = require('../../index.js');
const { waitFor } = require('../helpers/wait.js');
const { recorder } = require('../helpers/recorder.js');
const { createClock } = require('./support.js');

const fixture = (name) => path.join(__dirname, 'fixtures', name);
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// A group named `cpu`, started, with the Worker of every thread it had.
const boot = async (t, options = {}, given = {}) => {
  const workers = [];
  const threads = createWorkers(
    { cpu: { file: fixture('plain.js'), size: 2, ...options } },
    { logger: false, ...given },
  );
  t.after(() => threads.close());
  threads.on('spawn', ({ slot, worker }) => workers.push({ slot, worker }));
  await threads.start();
  return { threads, pool: threads.pool('cpu'), workers };
};

const until = async (pool, predicate, message) => waitFor(() => predicate(pool.stats, pool.threads), message);

describe('createWorkers', () => {
  it('should start every thread, say what it does, and end them all', async (t) => {
    const { threads, pool, workers } = await boot(t, { workerData: { mine: true } });
    assert.strictEqual(threads.healthy, true);
    assert.deepStrictEqual(threads.groups, ['cpu']);
    assert.deepStrictEqual(pool.stats, {
      size: 2,
      ready: 2,
      calls: 0,
      feeds: 0,
      sessions: 0,
      queued: 0,
      restarts: 0,
    });
    assert.deepStrictEqual(
      pool.threads.map(({ slot, state }) => [slot, state]),
      [
        [0, 'ready'],
        [1, 'ready'],
      ],
    );
    // parentPort and workerData are the application's.
    const [{ worker }] = workers;
    const answer = new Promise((resolve) => worker.once('message', resolve));
    worker.postMessage({ do: 'echo', value: 7 });
    assert.deepStrictEqual(await answer, { echo: 7, threadId: worker.threadId, workerData: { mine: true } });
    const stopped = new Promise((resolve) => worker.once('message', resolve));
    const exits = workers.map((entry) => new Promise((resolve) => entry.worker.once('exit', resolve)));
    await threads.close();
    assert.ok((await stopped).stopped > 0, 'onStop ran in the thread');
    await Promise.all(exits);
    assert.strictEqual(threads.healthy, false);
    await assert.rejects(pool.claim(), { code: 503, details: { reason: 'worker-closed' } });
  });

  it('should take an ES module, a file: URL, a Worker and a MessagePort of the application', async (t) => {
    const router = defineRouter({});
    const threads = createWorkers(
      {
        esm: { file: pathToFileURL(fixture('module.mjs')), size: 1 },
        own: { spawn: () => new Worker(fixture('plain.js')), size: 1 },
        port: {
          spawn: () => {
            const { port1, port2 } = new MessageChannel();
            serveWorker({ router, logger: false }).attach(port2);
            return port1;
          },
          size: 1,
        },
      },
      { logger: false },
    );
    t.after(() => threads.close());
    await threads.start();
    assert.strictEqual(threads.healthy, true);
    assert.strictEqual(threads.pool('port').threads[0].threadId, 0);
  });

  it('should refuse a group it cannot make sense of, by name', () => {
    const file = fixture('plain.js');
    const refused = (groups, message, options) =>
      assert.throws(() => createWorkers(groups, options), { name: 'ConfigError', message });
    refused({}, /at least one group/);
    refused(null, /must be an object/);
    refused({ 'a.b': { file } }, /no name for a group/);
    refused({ cpu: {} }, /give it a file or a spawn function/);
    refused({ cpu: { file, spawn: () => {} } }, /give it a file or a spawn function/);
    refused({ cpu: { file: './relative.js' } }, /absolute path or a file: URL/);
    refused({ cpu: { file, sise: 2 } }, /unknown option 'sise'/);
    refused({ cpu: { file, size: 0 } }, /size must be a positive integer/);
    refused({ cpu: { file, queue: { max: 1 } } }, /unknown option 'max'/);
    refused({ cpu: { file, queue: { timeout: -1 } } }, /queue\.timeout must be a number of milliseconds/);
    refused({ cpu: { file: new URL('https://example.com/cpu.js') } }, /absolute path or a file: URL/);
    refused({ cpu: { file, restart: { min: 0 } } }, /restart\.min/);
    refused({ cpu: { file } }, /unknown option 'loger'/, { loger: false });
    assert.throws(() => createWorkers({ cpu: { file } }).pool('gpu'), /no worker group 'gpu': there are cpu/);
    assert.strictEqual(isWorkerPool({ claim() {}, start() {}, close() {} }), true);
    assert.strictEqual(isWorkerPool({ claim() {} }), false);
    assert.strictEqual(isWorkerPool(null), false);
  });

  it('should fail the whole start with the reason of the thread that did not come up', async () => {
    const failing = async (options, message, cause) => {
      const threads = createWorkers(
        { good: { file: fixture('plain.js'), size: 1 }, bad: { size: 2, ...options } },
        { logger: false },
      );
      await assert.rejects(threads.start(), (error) => {
        assert.ok(error instanceof WorkerError);
        assert.strictEqual(error.code, 'ALX_ERR_WORKER_START');
        assert.match(error.message, message);
        assert.strictEqual(error.cause.name, cause);
        return true;
      });
      assert.strictEqual(threads.healthy, false);
      assert.deepStrictEqual(threads.pool('good').threads, []);
    };
    await failing({ file: fixture('broken.js') }, /thread \d did not start: this file does not load/, 'RangeError');
    await failing({ file: fixture('nothing.js') }, /must export what serveWorker\(\) answers/, 'ConfigError');
    await failing({ file: fixture('missing.js') }, /Cannot find module/, 'Error');
    await failing({ spawn: () => 7 }, /spawn must answer a Worker or a MessagePort/, 'ConfigError');
    await failing(
      { spawn: () => new MessageChannel().port1, readyTimeout: 30 },
      /did not answer 'load'/,
      'ClosedError',
    );
  });

  it('should be started once, and closed while it starts', async (t) => {
    const { threads } = await boot(t);
    await assert.rejects(threads.start(), { name: 'ConfigError' });
    const early = createWorkers({ cpu: { file: fixture('plain.js'), size: 1 } }, { logger: false });
    const starting = early.start();
    await early.close();
    await assert.rejects(starting);
  });
});

describe('giving work to a group', () => {
  it('should give a call to the least busy thread, up to its concurrency, and queue the rest', async (t) => {
    const { pool } = await boot(t, { concurrency: 2, queue: { size: 1 } });
    const tickets = [];
    for (let i = 0; i < 4; i++) tickets.push(await pool.claim());
    assert.deepStrictEqual(
      pool.threads.map(({ calls }) => calls),
      [2, 2],
    );
    const waiting = pool.claim();
    assert.strictEqual(pool.stats.queued, 1);
    await assert.rejects(pool.claim(), { code: 503, details: { reason: 'worker-queue-full' } });
    tickets[0].release();
    tickets[0].release();
    const fifth = await waiting;
    assert.strictEqual(pool.stats.calls, 4);
    fifth.release();
    for (const ticket of tickets) ticket.release();
    assert.strictEqual(pool.stats.calls, 0);
  });

  it('should leave the queue with the signal of whoever waits, and start nothing for one aborted already', async (t) => {
    const { pool } = await boot(t, { size: 1, concurrency: 1 });
    const held = await pool.claim();
    const controller = new AbortController();
    const waiting = pool.claim({ signal: controller.signal });
    controller.abort(new Error('changed my mind'));
    await assert.rejects(waiting, /changed my mind/);
    assert.strictEqual(pool.stats.queued, 0);
    await assert.rejects(pool.claim({ signal: controller.signal }), /changed my mind/);
    held.release();
    assert.strictEqual(pool.stats.calls, 0);
  });

  it('should keep nobody waiting past the timeout of its queue, its threads up or never started', async (t) => {
    const { pool } = await boot(t, { size: 1, concurrency: 1, maxFeeds: 1, queue: { timeout: 60 } });
    const held = await pool.claim();
    const late = { code: 503, details: { reason: 'worker-queue-timeout' } };
    const started = Date.now();
    await Promise.all([
      assert.rejects(pool.claim(), late),
      assert.rejects(pool.claim({ exclusive: true }), late),
      assert.rejects(pool.run('math/add', { a: 1, b: 2 }), late),
    ]);
    assert.ok(Date.now() - started >= 55);
    assert.strictEqual(pool.stats.queued, 0);
    held.release();
    // The thread kept for the exclusive one is anybody's again.
    assert.strictEqual(await pool.run('math/add', { a: 1, b: 2 }), 3);
    const idle = createWorkers({ cpu: { file: fixture('plain.js'), queue: { timeout: 20 } } }, { logger: false });
    t.after(() => idle.close());
    await assert.rejects(idle.pool('cpu').claim({ use: 'session' }), late);
    const patient = createWorkers({ cpu: { file: fixture('plain.js'), queue: { timeout: 0 } } }, { logger: false });
    const waiting = assert.rejects(patient.pool('cpu').claim(), { details: { reason: 'worker-closed' } });
    await sleep(50);
    assert.strictEqual(patient.pool('cpu').stats.queued, 1);
    await patient.close();
    await waiting;
  });

  it('should give an exclusive call a thread to itself, and no shared call after it', async (t) => {
    const { pool } = await boot(t);
    const alone = await pool.claim({ exclusive: true });
    const shared = await Promise.all([pool.claim(), pool.claim(), pool.claim()]);
    assert.deepStrictEqual(pool.threads.map(({ calls }) => calls).toSorted(), [1, 3]);
    let second = null;
    const waiting = pool.claim({ exclusive: true }).then((ticket) => (second = ticket));
    await sleep(10);
    assert.strictEqual(second, null, 'the other thread is shared');
    alone.release();
    await waiting;
    for (const ticket of [second, ...shared]) ticket.release();
  });

  it('should let an exclusive call through a steady stream of shared ones, in a group of one too', async (t) => {
    const { pool } = await boot(t, { size: 1 });
    const running = { isDone: false };
    let served = 0;
    const stream = async () => {
      while (!running.isDone) {
        const ticket = await pool.claim();
        served++;
        await sleep(2);
        ticket.release();
      }
    };
    const streams = [stream(), stream(), stream()];
    await sleep(10);
    const alone = await pool.claim({ exclusive: true });
    const before = served;
    await sleep(20);
    assert.strictEqual(served, before, 'nobody runs beside it');
    const next = pool.claim({ exclusive: true });
    alone.release();
    (await next).release();
    await waitFor(() => served > before, 'the shared calls to go on between two exclusive ones');
    running.isDone = true;
    await Promise.all(streams);
    assert.strictEqual(pool.stats.calls, 0);
  });

  it('should give the thread back that was reserved for an exclusive call taken back', async (t) => {
    const { pool } = await boot(t, { size: 1 });
    const shared = await pool.claim();
    const controller = new AbortController();
    const alone = pool.claim({ exclusive: true, signal: controller.signal });
    const behind = pool.claim();
    await sleep(5);
    assert.strictEqual(pool.stats.queued, 2);
    controller.abort(new Error('no more'));
    await assert.rejects(alone, /no more/);
    (await behind).release();
    shared.release();
  });

  it('should count feeds apart, and refuse one too many', async (t) => {
    const { pool } = await boot(t, { size: 1, concurrency: 1, maxFeeds: 2 });
    const feeds = [await pool.claim({ use: 'feed' }), await pool.claim({ use: 'feed' })];
    await assert.rejects(pool.claim({ use: 'feed' }), { code: 503, details: { reason: 'worker-feeds-full' } });
    const session = await pool.claim({ use: 'session' });
    const call = await pool.claim({ exclusive: true });
    const [{ eventLoop, ...thread }] = pool.threads;
    assert.ok(eventLoop.active > 0);
    assert.deepStrictEqual(thread, {
      slot: 0,
      threadId: thread.threadId,
      state: 'ready',
      calls: 1,
      feeds: 2,
      sessions: 1,
      address: null,
    });
    for (const ticket of [...feeds, session, call]) ticket.release();
    assert.throws(() => pool.claim({ use: 'lunch' }), { name: 'ConfigError' });
  });
});

describe('a thread that dies', () => {
  it('should be replaced at once, whatever its exit code, and take its work with it', async (t) => {
    const { threads, pool, workers } = await boot(t, { size: 1 });
    const lost = [];
    threads.on('lost', (event) => lost.push(event));
    for (const [action, code] of [
      ['exit', 0],
      ['throw', 1],
    ]) {
      const ticket = await pool.claim();
      const { link } = ticket;
      let closed = null;
      link.onOpen = null;
      const channel = link.open('call', null);
      channel.onClose = (error) => (closed = error);
      const { worker } = workers.at(-1);
      const id = worker.threadId;
      const started = Date.now();
      worker.postMessage({ do: action, code });
      await waitFor(() => closed !== null, 'the work to fail');
      await until(pool, (stats) => stats.ready === 1 && pool.threads[0].threadId !== id, 'a thread in its place');
      assert.ok(Date.now() - started < 1000);
      ticket.release();
      assert.strictEqual(pool.stats.calls, 0, 'a ticket of the dead thread takes nothing from the living');
      // A restart forgets the death before it: both are first ones, replaced with no pause.
      if (action === 'exit') await threads.restart('cpu');
    }
    assert.deepStrictEqual(
      lost.map(({ slot, failures }) => [slot, failures]),
      [
        [0, 1],
        [0, 1],
      ],
    );
    assert.strictEqual(lost[1].error.message, 'thrown in the thread');
    assert.strictEqual(pool.stats.restarts, 2);
  });

  it('should tell how busy each is, and nothing of one that is no Worker', async (t) => {
    const { pool, workers } = await boot(t, { size: 2 });
    const [idle, busy] = pool.threads;
    const { worker } = workers.find(({ slot }) => slot === busy.slot);
    worker.postMessage({ do: 'spin', ms: 200 });
    const answered = new Promise((resolve) => worker.once('message', resolve));
    worker.postMessage({ do: 'echo' });
    await answered;
    const shareOf = ({ slot, eventLoop }) =>
      performance.eventLoopUtilization(pool.threads[slot].eventLoop, eventLoop).utilization;
    assert.ok(shareOf(busy) > 0.7, `${shareOf(busy)}`);
    assert.ok(shareOf(idle) < 0.5, `${shareOf(idle)}`);
    const here = createWorkers({ here: serveWorker({ router: defineRouter({}), logger: false }) }, { logger: false });
    t.after(() => here.close());
    await here.start();
    assert.strictEqual(here.pool('here').threads[0].eventLoop, null);
  });

  it('should wait longer for every death that follows another, and refuse the calls meanwhile', async (t) => {
    const log = recorder();
    const flag = new SharedArrayBuffer(4);
    const { threads, pool, workers } = await boot(
      t,
      {
        file: fixture('doomed.js'),
        size: 1,
        workerData: { flag, good: 1, code: 0 },
        restart: { min: 40, max: 80 },
      },
      { logger: log.writer },
    );
    const events = [];
    threads.on('lost', ({ failures }) => events.push({ failures, at: Date.now() }));
    void workers[0].worker.terminate();
    await waitFor(() => events.length >= 4, 'four deaths');
    assert.deepStrictEqual(
      events.slice(0, 4).map(({ failures }) => failures),
      [1, 2, 3, 4],
    );
    assert.ok(events[2].at - events[1].at >= 40, 'the second waits');
    assert.ok(events[3].at - events[2].at >= 80, 'the third waits twice as long');
    assert.strictEqual(threads.healthy, false);
    assert.deepStrictEqual(
      log
        .all('worker.lost')
        .map(({ level, group, delay }) => [level, group, delay])
        .slice(0, 3),
      [
        ['warn', 'cpu', 0],
        ['error', 'cpu', 40],
        ['error', 'cpu', 80],
      ],
    );
    await assert.rejects(pool.claim(), { code: 503, details: { reason: 'worker-unavailable' } });
    Atomics.store(new Int32Array(flag), 0, 0);
    await waitFor(() => pool.stats.ready === 1, 'the thread to come up again');
    (await pool.claim()).release();
  });

  it('should forget the deaths of a thread that has worked for long since', async (t) => {
    const clock = createClock(t);
    const { pool, workers } = await boot(t, { size: 1, restart: { min: 10, max: 60_000 } });
    const failures = [];
    pool.on('lost', (event) => failures.push(event.failures));
    for (const worked of [0, 0, 60_000]) {
      clock.skip(worked);
      const { worker } = workers.at(-1);
      worker.postMessage({ do: 'exit', code: 1 });
      await until(
        pool,
        (stats, threads) => stats.ready === 1 && threads[0].threadId !== worker.threadId && failures.length > 0,
        'another thread',
      );
      await waitFor(() => workers.at(-1).worker !== worker, 'its Worker');
    }
    assert.deepStrictEqual(failures, [1, 2, 1]);
  });

  it('should replace one that does not answer once its work is overdue, and leave one that does', async (t) => {
    const { pool, workers } = await boot(t, { size: 2, stallTimeout: 100 });
    const [slow, stuck] = [await pool.claim(), await pool.claim()];
    const before = pool.threads.map(({ threadId }) => threadId);
    slow.overdue();
    await sleep(150);
    assert.deepStrictEqual(
      pool.threads.map(({ threadId }) => threadId),
      before,
    );
    // Which thread the second ticket holds: the one with a call besides the first's.
    let closed = null;
    const channel = stuck.link.open('call', null);
    channel.onClose = (error) => (closed = error);
    await waitFor(() => closed !== null, 'the refusal of an unserved channel');
    for (const { worker } of workers) worker.postMessage({ do: 'spin', ms: 60_000 });
    await sleep(20);
    stuck.overdue();
    stuck.overdue();
    await waitFor(() => pool.stats.restarts === 1 && pool.stats.ready === 2, 'the replacement');
    const after = pool.threads.map(({ threadId }) => threadId);
    assert.strictEqual(before.filter((id) => after.includes(id)).length, 1, 'only the one that was asked about');
    slow.release();
    stuck.release();
  });
});

describe('restarting a group', () => {
  it('should put a new thread in each place before it lets the old one go', async (t) => {
    const { threads, pool } = await boot(t);
    const before = pool.threads.map(({ threadId }) => threadId);
    const held = await pool.claim();
    let least = Infinity;
    const watching = setInterval(() => (least = Math.min(least, pool.stats.ready)), 1);
    t.after(() => clearInterval(watching));
    setTimeout(() => held.release(), 50);
    await threads.restart(undefined, { drain: 1000 });
    assert.ok(least >= 2, `never fewer threads than before: ${least}`);
    const after = pool.threads.map(({ threadId }) => threadId);
    assert.deepStrictEqual(
      before.filter((id) => after.includes(id)),
      [],
    );
    assert.strictEqual(pool.stats.restarts, 0);
    assert.strictEqual(pool.stats.calls, 0);
  });

  it('should refuse a group that is not up', async () => {
    const threads = createWorkers({ cpu: { file: fixture('plain.js') } }, { logger: false });
    await assert.rejects(threads.restart('cpu'), { name: 'ConfigError' });
    await threads.close();
  });

  it('should wait for the calls of a thread as long as its drain says when it closes', async (t) => {
    const { threads, pool } = await boot(t, { size: 1 });
    const ticket = await pool.claim();
    const started = Date.now();
    setTimeout(() => ticket.release(), 80);
    await threads.close({ drain: 5000 });
    const took = Date.now() - started;
    assert.ok(took >= 75 && took < 3000, `${took} ms`);
  });
});
