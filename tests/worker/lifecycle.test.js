'use strict';

// What becomes of a thread when two things happen to its group at once. A
// thread nobody ends holds the process: a deploy then waits for its SIGKILL.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const { execFile } = require('node:child_process');
const { promisify } = require('node:util');

const { createWorkers, serveWorker, WorkerError } = require('../../src/worker/index.js');
const { defineRouter, procedure } = require('../../index.js');
const { waitFor } = require('../helpers/wait.js');
const { createClock } = require('./support.js');

const execute = promisify(execFile);
const fixture = (name) => path.join(__dirname, 'fixtures', name);
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// A group named `cpu`, not started, and those of its threads that are alive.
const describeGroup = (t, options = {}) => {
  const alive = new Set();
  const threads = createWorkers(
    { cpu: { file: fixture('paced.js'), size: 1, restart: { min: 10, max: 200 }, ...options } },
    { logger: false },
  );
  const spawned = [];
  threads.on('spawn', ({ worker }) => {
    spawned.push(worker);
    alive.add(worker);
    worker.once('exit', () => alive.delete(worker));
  });
  t.after(async () => {
    await threads.close();
    // One the group forgot would wedge the runner: the assertion has said so.
    await Promise.all(Array.from(alive, (worker) => worker.terminate()));
  });
  return { threads, pool: threads.pool('cpu'), alive, spawned };
};

const boot = async (t, options) => {
  const group = describeGroup(t, options);
  await group.threads.start();
  return group;
};

// Whether the thread that was spawned as the `index`th is the one in the slot.
const isPlaced = ({ pool, spawned }, index) =>
  spawned.length > index && pool.threads[0]?.threadId === spawned[index].threadId && pool.stats.ready === 1;

const leave = (worker) => worker.postMessage({ do: 'exit' });

// Nothing is left to happen: as many threads as the group has places, and none after it.
const assertOwned = async ({ threads, pool, alive }) => {
  await waitFor(() => pool.stats.ready === pool.size && alive.size === pool.size, 'one thread for each place');
  await threads.close();
  assert.strictEqual(alive.size, 0, 'threads alive once close() has answered');
};

describe('the threads a group answers for', () => {
  it('should be one for each place after two restarts at once', async (t) => {
    const group = await boot(t);
    const [first] = group.spawned;
    await Promise.all([group.threads.restart('cpu'), group.threads.restart('cpu')]);
    assert.strictEqual(group.spawned.length, 3, 'the second restart replaced what the first had put there');
    assert.ok(!group.alive.has(first));
    await assertOwned(group);
  });

  it('should be one for each place where one died as a restart loaded the next', async (t) => {
    const group = await boot(t);
    const restarted = group.threads.restart('cpu');
    leave(group.spawned[0]);
    await restarted;
    await assertOwned(group);
  });

  it('should have a new one that dies replaced while the old one still finishes', async (t) => {
    const group = await boot(t);
    const held = await group.pool.claim();
    const restarted = group.threads.restart('cpu', { drain: 60_000 });
    await waitFor(() => isPlaced(group, 1), 'the next one');
    leave(group.spawned[1]);
    await waitFor(() => group.spawned.length === 3 && group.pool.stats.ready === 1, 'the one after it');
    assert.ok(group.alive.has(group.spawned[0]), 'the first is still at its call');
    held.release();
    await restarted;
    await assertOwned(group);
  });

  it('should all be over once close() answers, one on its way up included', async (t) => {
    const group = await boot(t, { workerData: { listen: [150] } });
    leave(group.spawned[0]);
    await waitFor(() => group.spawned.length === 2, 'the replacement');
    await sleep(120);
    await group.threads.close();
    assert.strictEqual(group.alive.size, 0);
  });

  it('should all be over once close() answers, one a restart lets go of included', async (t) => {
    const group = await boot(t);
    const cut = assert.rejects(group.pool.run('job/wait', { ms: 60_000 }), { code: 503 });
    await waitFor(() => group.pool.stats.calls === 1, 'the call');
    const restarted = group.threads.restart('cpu', { drain: 30_000 });
    await waitFor(() => isPlaced(group, 1), 'the next one');
    const started = Date.now();
    await group.threads.close({ drain: 50 });
    assert.ok(Date.now() - started < 5000, 'its own drain, not the one of the restart');
    assert.strictEqual(group.alive.size, 0);
    await cut;
    await restarted;
  });

  it('should be ended where one lost its link and lives on', async (t) => {
    const group = await boot(t);
    const ticket = await group.pool.claim();
    // As a message that cannot be read makes of it.
    ticket.link.fail(new Error('lost'));
    await waitFor(() => group.spawned.length === 2 && group.pool.stats.ready === 1, 'another in its place');
    await waitFor(() => !group.alive.has(group.spawned[0]), 'the end of the first');
    await assertOwned(group);
  });

  it('should all be over once a start has failed, those that had loaded included', async (t) => {
    const flag = new SharedArrayBuffer(4);
    const group = describeGroup(t, { file: fixture('doomed.js'), size: 3, workerData: { flag, good: 1 } });
    await assert.rejects(group.threads.start(), WorkerError);
    assert.strictEqual(group.alive.size, 0);
  });

  it('should fail the start when one dies before the last of them is up', async (t) => {
    const group = describeGroup(t, { size: 2, workerData: { listen: [0, 300], die: [20] } });
    await assert.rejects(group.threads.start(), { name: 'WorkerError', message: /thread 0 died as the group started/ });
    assert.strictEqual(group.threads.healthy, false);
    assert.strictEqual(group.alive.size, 0);
  });
});

describe('the ports between the threads', () => {
  const router = defineRouter({ job: { fine: procedure({ access: 'public', handler: async () => 'fine' }) } });
  // A group that has what it is asked done by `fine`, the group of this very thread.
  const asking = (host) => {
    const handler = async () => host.workers.pool('fine').run('job/fine');
    return { router: defineRouter({ job: { ask: procedure({ access: 'public', handler }) } }), logger: false };
  };

  const bootAsking = async (t) => {
    const groups = { fine: serveWorker({ router, logger: false }), asks: serveWorker(asking) };
    const threads = createWorkers(groups, { logger: false });
    t.after(() => threads.close());
    await threads.start();
    assert.strictEqual(await threads.pool('asks').run('job/ask'), 'fine');
    return threads;
  };

  it('should be forgotten with the thread that asked', async (t) => {
    const threads = await bootAsking(t);
    for (let i = 0; i < 3; i++) {
      await threads.restart('asks');
      assert.strictEqual(await threads.pool('asks').run('job/ask'), 'fine');
    }
    const ticket = await threads.pool('fine').claim();
    const known = [1, 2, 3, 4].filter((serial) => {
      const { port } = ticket.share(`asks-0#${serial}`);
      port?.close();
      return port === null;
    });
    assert.deepStrictEqual(known, [4], 'the one that is there');
    ticket.release();
  });

  it('should be given anew to a thread that lost one', async (t) => {
    let link = null;
    const groups = {
      fine: serveWorker({ router, logger: false }),
      asks: serveWorker((host) => {
        const handler = async () => {
          const ticket = await host.workers.pool('fine').claim();
          ({ link } = ticket);
          ticket.release();
        };
        return { router: defineRouter({ job: { ask: procedure({ access: 'public', handler }) } }), logger: false };
      }),
    };
    const threads = createWorkers(groups, { logger: false });
    t.after(() => threads.close());
    await threads.start();
    await threads.pool('asks').run('job/ask');
    const first = link;
    // As a message that cannot be read makes of it: both threads live on.
    first.fail(new Error('lost'));
    await threads.pool('asks').run('job/ask');
    assert.notStrictEqual(link, first);
    assert.strictEqual(link.closed, false);
  });

  it('should hold no process once the groups are closed', async () => {
    const source = `
      const { createWorkers, serveWorker } = require(${JSON.stringify(require.resolve('../../src/worker/index.js'))});
      const { defineRouter, procedure } = require(${JSON.stringify(require.resolve('../../index.js'))});
      const open = (handler) => procedure({ access: 'public', handler });
      const threads = createWorkers({
        fine: serveWorker({ router: defineRouter({ job: { fine: open(async () => 'fine') } }), logger: false }),
        asks: serveWorker((host) => {
          const ask = open(async () => host.workers.pool('fine').run('job/fine'));
          return { router: defineRouter({ job: { ask } }), logger: false };
        }),
      }, { logger: false });
      threads.start()
        .then(() => threads.pool('asks').run('job/ask'))
        .then((said) => threads.close().then(() => console.log(said)));
    `;
    const { stdout } = await execute(process.execPath, ['-e', source], { timeout: 10_000 });
    assert.strictEqual(stdout.trim(), 'fine');
  });
});

describe('the health of a group', () => {
  it('should come back once the thread that kept dying has worked for long', async (t) => {
    const clock = createClock(t);
    const { threads, pool, spawned } = await boot(t, { restart: { min: 10, max: 60_000 } });
    for (const deaths of [1, 2]) {
      leave(spawned.at(-1));
      await waitFor(() => spawned.length === deaths + 1 && pool.stats.ready === 1, 'another thread');
    }
    assert.strictEqual(threads.healthy, false, 'it died twice in a row');
    clock.skip(60_000);
    assert.strictEqual(threads.healthy, true, 'and has stayed up since');
  });
});
