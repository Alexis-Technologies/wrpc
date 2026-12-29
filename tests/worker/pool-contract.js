'use strict';

// What every group of threads owes whoever gives it work, whoever runs its
// threads: wRPC (pool.js), Piscina (piscina/index.js), or — this very thread —
// nobody. One suite, run by pool-contract.test.js. Not a *.test.js.
//
// `harness.open(t, options)` starts a group named `cpu` whose threads load
// fixtures/jobs.js — `{ size, stallTimeout, links }` — and answers the
// workers; `prepare(workers)`, its third argument, is called before the start.
// `harness.threads: false`: a group in this thread, where nothing
// can be killed.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { isWorkerPool, ClientWorkerTransport } = require('../../src/worker/index.js');
const { connect, defineRouter, procedure, RpcServer } = require('../../index.js');
const { router } = require('./fixtures/jobs.js');
const { bootServer, connectClient } = require('../helpers/server.js');
const { waitFor } = require('../helpers/wait.js');

const HANDLER = require.resolve('./fixtures/handler.js');

const spin = (ms) => {
  const until = performance.now() + ms;
  while (performance.now() < until);
};

const runWorkerPoolContract = (title, harness) => {
  const threaded = { skip: harness.threads === false ? 'nothing to kill in this thread' : false };

  const serve = async (t, options = {}, hosted = {}) => {
    const workers = await harness.open(t, options);
    const { url } = await bootServer(t, { router, workers, ...hosted });
    const client = await connectClient(t, url, { logger: false });
    await client.load('job', 'session', 'room', 'feed', 'file');
    return { workers, pool: workers.pool('cpu'), client, api: client.api };
  };
  const seen = (pool) => pool.run('job/seen');

  describe(title, () => {
    it('should have the shape of a pool, and let go of what it gave', async (t) => {
      const pool = (await harness.open(t, {})).pool('cpu');
      assert.strictEqual(isWorkerPool(pool), true);
      assert.strictEqual(pool.healthy, true);
      const ticket = await pool.claim();
      assert.strictEqual(pool.stats.calls, 1);
      ticket.release();
      ticket.release();
      assert.strictEqual(pool.stats.calls, 0);
    });

    it('should run handlers for clients and targets for code', async (t) => {
      const { api, pool } = await serve(t);
      assert.deepStrictEqual(await api.job.echo({ a: 1 }), { a: 1 });
      assert.deepStrictEqual(await api.job.file({ n: 2 }), { n: 6, method: 'job/file' });
      await assert.rejects(api.job.fail({ how: 'coded' }), { code: 409, details: { left: 0 } });
      assert.deepStrictEqual(await pool.run('job/types', { at: new Date(5) }), { at: new Date(5), kind: 'Date' });
      await assert.rejects(pool.run('job/checked', { n: 'x' }), { code: 400 });
      await assert.rejects(pool.run('job/echo', { fn() {} }), { code: 500 });
      await waitFor(() => pool.stats.calls === 0, 'every ticket');
    });

    // Who no function of the application's named is the state of the session
    // itself: a proxy, which structured clone refuses.
    it('should run a handler for whoever the gate admitted, under every policy', async (t) => {
      const allow = () => true;
      for (const auth of [true, { preAuthorize: allow }, { authorize: allow }]) {
        const { api } = await serve(t, {}, { auth });
        await assert.rejects(api.session.who({}), { code: 401, details: { reason: 'missing' } });
        await api.session.start({});
        assert.deepStrictEqual(await api.session.who({}), { principal: { id: 'ada', visits: 0 }, isOwn: true });
      }
    });

    it('should have what a handler said in front of its answer', async (t) => {
      const { api } = await serve(t);
      const heard = [];
      api.room.on('tick', (n) => heard.push(n));
      for (let i = 1; i <= 20; i++) {
        assert.strictEqual(await api.room.emit({ count: 5 }), 'after');
        assert.strictEqual(heard.length, i * 5);
      }
    });

    it('should tell a handler its call is over, and leave its thread alone', async (t) => {
      const { api, pool } = await serve(t, { stallTimeout: 50 });
      const before = await api.job.where({});
      const controller = new AbortController();
      const waiting = api.job.wait({ ms: 60_000 }, { signal: controller.signal });
      await waitFor(() => pool.stats.calls === 1, 'the call');
      await new Promise((resolve) => setTimeout(resolve, 100));
      controller.abort();
      await assert.rejects(waiting);
      await waitFor(async () => (await seen(pool)).cancelled.length > 0, 'the handler to be told');
      await new Promise((resolve) => setTimeout(resolve, 100));
      assert.strictEqual(await api.job.where({}), before);
    });

    it('should finish the streams a handler left open past its answer', async (t) => {
      const { api, client } = await serve(t);
      const size = 3 * 1024 * 1024;
      const up = client.createStream('photo', size);
      const sent = up.writeAll(new Uint8Array(size)).then(() => up.end());
      assert.strictEqual((await api.file.up({ id: up.id })).size, size);
      await sent;
      const { id } = await api.file.down({ size });
      let got = 0;
      for await (const chunk of client.getStream(id)) got += chunk.length;
      assert.strictEqual(got, size);
    });

    it('should run feeds and sessions beside its calls', async (t) => {
      const { api, pool, workers } = await serve(t, { size: 2, links: 1 });
      const values = [];
      const error = await new Promise((resolve) => {
        const onData = ({ n }) => values.push(n);
        api.feed.count.subscribe({ to: 40 }, { onData, onEnd: () => resolve(null), onError: resolve });
      });
      assert.strictEqual(error, null);
      assert.strictEqual(values.length, 40);
      for (const mode of ['session', 'stateless']) {
        const client = await connect('worker://cpu', {
          transport: ClientWorkerTransport,
          workers,
          mode,
          reconnect: false,
        });
        assert.deepStrictEqual(await client.call('job/echo', { mode }), { mode });
        client.close();
      }
      await waitFor(() => pool.stats.feeds + pool.stats.sessions + pool.stats.calls === 0, 'all of it to end');
    });

    it('should answer 503 for the work of a thread that died, and go on', threaded, async (t) => {
      const { api } = await serve(t);
      const started = Date.now();
      await assert.rejects(api.job.die({}), { code: 503, details: { reason: 'worker-lost' } });
      assert.ok(Date.now() - started < 1000);
      assert.deepStrictEqual(await api.job.echo({ a: 1 }), { a: 1 });
    });

    it('should replace a thread that hears nothing', threaded, async (t) => {
      const { api, pool } = await serve(t, { stallTimeout: 80 });
      const before = await api.job.where({});
      await assert.rejects(api.job.stuck({}), { code: 408 });
      await waitFor(() => pool.stats.calls === 0, 'the thread to be ended');
      assert.notStrictEqual(await api.job.where({}), before);
      // The same without a thread to itself.
      const stuck = pool.run('job/hog', { ms: 600_000 }, { timeout: 50 });
      await assert.rejects(stuck, { code: 408 });
      await waitFor(() => pool.stats.calls === 0, 'that thread to be ended');
      // The second death in a row: a group of one may be down for a moment.
      const isUp = () =>
        api.job.echo({ a: 1 }).then(
          ({ a }) => a === 1,
          () => false,
        );
      await waitFor(isUp, 'the group to go on');
    });

    it('should watch over a call that was given up on before anybody read that it began', threaded, async (t) => {
      const { pool } = await serve(t, { stallTimeout: 80 });
      await pool.run('job/where');
      const stuck = pool.run('job/hog', { ms: 600_000 }, { timeout: 50 });
      // This loop is held up past the deadline: its timers run first, and what
      // the thread said meanwhile is read after them.
      await new Promise(setImmediate);
      spin(250);
      await assert.rejects(stuck, { code: 408 });
      // Its thread is ended, or — where it was slower than that — never began it.
      await waitFor(() => pool.stats.calls === 0, 'the end of the call');
      const isFree = () =>
        pool.run('job/echo', { a: 1 }).then(
          ({ a }) => a === 1,
          () => false,
        );
      await waitFor(isFree, 'the group to go on');
    });

    it('should never start a call that was taken back in the queue', threaded, async (t) => {
      const { pool } = await serve(t);
      await pool.run('job/where');
      const holding = pool.run('job/spin', { ms: 250 }, { exclusive: true });
      // Running for sure: Piscina lets a call that shares pass one that waits.
      await new Promise((resolve) => setTimeout(resolve, 50));
      const controller = new AbortController();
      const queued = [true, false].map((exclusive) =>
        pool.run('job/mark', { exclusive }, { exclusive, signal: controller.signal }),
      );
      setTimeout(() => controller.abort(new Error('no more')), 50);
      for (const call of queued) await assert.rejects(call, /no more/);
      await holding;
      await waitFor(() => pool.stats.calls === 0, 'the queue to empty');
      assert.deepStrictEqual((await seen(pool)).marks, []);
    });

    it('should let its calls finish as it closes, for as long as it is given', async (t) => {
      const workers = await harness.open(t, {});
      const pool = workers.pool('cpu');
      const waiting = pool.run('job/wait', { ms: 100 });
      await waitFor(() => pool.stats.calls === 1, 'the call');
      const closing = workers.close({ drain: 5000 });
      await assert.rejects(pool.claim(), { code: 503, details: { reason: 'worker-closed' } });
      assert.ok((await waiting) >= 0);
      await closing;
      assert.strictEqual(pool.healthy, false);
    });

    it('should let the streams its calls left open go on as it closes, for as long as it is given', async (t) => {
      const { api, client, workers } = await serve(t);
      const size = 6 * 1024 * 1024;
      const { id } = await api.file.down({ size });
      let got = 0;
      let closing = null;
      for await (const chunk of client.getStream(id)) {
        got += chunk.length;
        closing ??= workers.close({ drain: 10_000 });
        await new Promise((resolve) => setTimeout(resolve, 1));
      }
      assert.strictEqual(got, size);
      await closing;
    });

    it('should never start a call that was given up on in the turn it was made', async (t) => {
      const { pool } = await serve(t);
      const controller = new AbortController();
      const made = pool.run('job/mark', { exclusive: 'given up on' }, { signal: controller.signal });
      controller.abort(new Error('never mind'));
      await assert.rejects(made, /never mind/);
      await waitFor(() => pool.stats.calls === 0, 'the ticket to come back');
      assert.deepStrictEqual((await seen(pool)).marks, []);
    });

    it('should find out as it starts whether the files of its handlers are there', async (t) => {
      const handler = (name) => procedure({ worker: { file: HANDLER, name } });
      const workers = await harness
        .open(t, {}, (threads) => {
          const own = defineRouter({ a: { there: handler('triple'), missing: handler('nobody') } });
          const rpc = new RpcServer({ router: own, workers: threads, logger: false });
          t.after(() => rpc.close());
        })
        .catch((error) => error);
      assert.strictEqual(workers.name, 'ConfigError');
      assert.match(workers.message, /'cpu' cannot run what is meant for it: the file of 'a\/missing' does not load/);
    });
  });
};

module.exports = { runWorkerPoolContract };
