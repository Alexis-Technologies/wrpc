'use strict';

// Hooks of a client that never settle: what whoever called was promised — a
// deadline, a signal, the values of a feed — holds all the same. The server's
// half is tests/rpc/hostile-hooks-contract.js.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const timers = require('node:timers/promises');

const { WrpcClient, defineRouter, procedure, tracked } = require('../../index.js');
const { defineHooks } = require('../../src/client/hooks.js');
const { bootServer, connectClient, waitFor } = require('../helpers/server.js');
const { recorder } = require('../helpers/recorder.js');

const PUBLIC = Object.freeze({ access: 'public' });
const never = () => new Promise(() => {});
const endpoint = (path, handler) => procedure({ ...PUBLIC, http: { method: 'POST', path }, handler });

const router = () =>
  defineRouter({
    u: {
      quick: endpoint('/quick', async () => 1),
      hang: endpoint('/hang', never),
      ticks: procedure({
        ...PUBLIC,
        handler: async function* (_context, _args, { lastEventId, signal }) {
          let n = lastEventId ? Number(lastEventId) : 0;
          while (!signal.aborted) {
            n++;
            yield tracked(String(n), n);
            await timers.setTimeout(5);
          }
        },
      }),
    },
  });

// How a call ended and after how long, or null where it did not in `ms`.
const settledIn = async (promise, ms) => {
  const started = Date.now();
  const outcome = promise.then(
    (value) => ({ value }),
    (error) => ({ code: error.code }),
  );
  const first = await Promise.race([outcome, timers.setTimeout(ms, null)]);
  return first === null ? null : { ...first, took: Date.now() - started };
};

for (const [name, address] of [
  ['a WebSocket', ({ url }) => url],
  ['plain requests', ({ origin }) => `${origin}/api`],
]) {
  describe(`a client whose hooks never settle, over ${name}`, () => {
    const boot = async (t, hooks, options = {}) => {
      const served = router();
      const client = await connectClient(t, address(await bootServer(t, { router: served })), {
        callTimeout: 60,
        hooks: defineHooks(),
        ...options,
      });
      // What load() would answer, which is a call of 60 ms as any other: a busy machine took longer.
      client.use(served.introspect());
      for (const phase of Object.keys(hooks)) client.addHook(phase, hooks[phase]);
      return client;
    };

    it('should reject a call past observers, once they had observerTimeout', async (t) => {
      const log = recorder();
      const errors = [];
      const hooks = { onTimeout: never, onError: async (_context, error) => void errors.push(error.code) };
      const client = await boot(t, hooks, { observerTimeout: 50, logger: log.writer });
      const { code, took } = await settledIn(client.api.u.hang({}), 2000);
      assert.equal(code, 408);
      assert.ok(took >= 105, `rejected after ${took} ms`);
      assert.deepEqual(errors, [408], 'the observer behind the stuck one is started all the same');
      const { level, phase, timeout } = log.find('hook.stalled');
      assert.deepEqual([level, phase, timeout], ['warn', 'onTimeout', 50]);
    });

    it('should wait for none of them under observerTimeout 0, and for all under Infinity', async (t) => {
      const hooks = { onError: never };
      const hasty = await boot(t, hooks, { observerTimeout: 0 });
      const { code, took } = await settledIn(hasty.api.u.hang({}), 2000);
      assert.equal(code, 408);
      assert.ok(took < 500, `rejected after ${took} ms`);
      const patient = await boot(t, hooks, { observerTimeout: Infinity });
      assert.equal(await settledIn(patient.api.u.hang({}), 300), null);
    });

    it('should hold the preParsing hooks of an answer to the deadline of its call', async (t) => {
      const timeouts = [];
      const hooks = { preParsing: never, onTimeout: async (_context, error) => void timeouts.push(error.code) };
      const client = await boot(t, hooks);
      assert.equal((await settledIn(client.api.u.quick({}), 2000)).code, 408);
      assert.deepEqual(timeouts, [408]);
    });

    it("should take a call back at once on its caller's signal, whatever a hook is doing", async (t) => {
      for (const phase of ['onRequest', 'preParsing']) {
        const aborted = [];
        const hooks = { [phase]: never, onRequestAbort: async (_context, head) => void aborted.push(head.error.code) };
        const client = await boot(t, hooks, { callTimeout: 5000 });
        const controller = new AbortController();
        const outcome = settledIn(client.api.u.quick({}, { signal: controller.signal }), 2000);
        await timers.setTimeout(40);
        controller.abort();
        const { code, took } = await outcome;
        assert.equal(code, 499, phase);
        assert.ok(took < 1000, `${phase}: rejected after ${took} ms`);
        await waitFor(() => aborted.length === 1);
        assert.deepEqual(aborted, [499], phase);
      }
    });
  });
}

describe('a feed behind a hook that never settles', () => {
  it('should end with a 408, on the connection after as well, and not go quiet', async (t) => {
    const { url, server } = await bootServer(t, { router: router() });
    const reconnect = { minDelay: 1, maxDelay: 2 };
    const client = await WrpcClient.connect(url, {
      hooks: defineHooks(),
      callTimeout: 150,
      heartbeat: false,
      logger: false,
      reconnect,
    });
    t.after(() => void client.close());
    await client.load('u');
    let stuck = true;
    const release = [];
    client.addHook('preParsing', (_context, _raw, extra) => {
      if (extra.part !== 'data' || !stuck) return undefined;
      stuck = false;
      return new Promise((resolve) => release.push(resolve));
    });
    const values = [];
    let error = null;
    client.api.u.ticks.subscribe({}, { onData: (value) => values.push(value), onError: (thrown) => (error = thrown) });
    await waitFor(() => release.length === 1);
    const reconnected = new Promise((resolve) => client.once('reconnect', resolve));
    for (const connected of server.rpc.clients) connected.close();
    await reconnected;
    await waitFor(() => error !== null, 'the feed went quiet');
    assert.deepEqual([error.code, values], [408, []]);
    // The server is told, and the client works on.
    await waitFor(() => [...server.rpc.clients].every((connected) => connected.subscriptions.size === 0));
    assert.equal(await client.api.u.quick({}), 1);
  });
});

describe('observerTimeout', () => {
  it('should be a number of milliseconds or Infinity, on either end', async (t) => {
    for (const observerTimeout of [-1, 1.5, '1000', null, NaN]) {
      await assert.rejects(
        connectClient(t, 'ws://127.0.0.1:1', { hooks: defineHooks(), observerTimeout, logger: false }),
        {
          code: 'ALX_ERR_CONFIG',
          message: /observerTimeout/,
        },
      );
      await assert.rejects(bootServer(t, { router: router(), observerTimeout }), {
        code: 'ALX_ERR_CONFIG',
        message: /observerTimeout/,
      });
    }
  });

  it('should wait for good past the longest delay a timer takes, not for a millisecond', async (t) => {
    const { url } = await bootServer(t, { router: router() });
    const client = await connectClient(t, url, {
      callTimeout: 20,
      observerTimeout: 2 ** 31,
      hooks: defineHooks({ onError: never }),
    });
    assert.equal(await settledIn(client.call('u/hang', {}), 200), null);
  });
});
