'use strict';

// A call or a subscription holds a slot (maxCalls, maxSubscriptions) from the
// moment it is registered. Whatever goes wrong between that and the code
// that answers it has to give the slot back and answer.

const timers = require('node:timers/promises');
const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { defineRouter, procedure } = require('../../index.js');
const { bearerTransport } = require('../../src/auth/index.js');
const { bootServer, connectClient, waitFor } = require('../helpers/server.js');
const { RemoteStore } = require('../helpers/store.js');

const deep = (depth) => '['.repeat(depth) + ']'.repeat(depth);
// 20,000 levels: JSON.parse reads them, JSON.stringify overflows the stack.
const DEEP_META = `{"x":${deep(20_000)}}`;

const router = defineRouter({
  u: {
    echo: procedure({ access: 'public', handler: async (context) => ({ meta: context.meta?.call ?? null }) }),
    feed: procedure({
      access: 'public',
      subscription: true,
      async *handler() {
        yield 1;
      },
    }),
  },
});

const rawSocket = async (t, url) => {
  const socket = new WebSocket(url);
  t.after(() => socket.close());
  const received = [];
  socket.addEventListener('message', (event) => received.push(JSON.parse(String(event.data))));
  await new Promise((resolve, reject) => {
    socket.addEventListener('open', resolve);
    socket.addEventListener('error', reject);
  });
  return { socket, received };
};

describe('slots (maxCalls, maxSubscriptions)', () => {
  it('should answer over HTTP a call whose meta is nested too deep to measure, the label dropped', async (t) => {
    const { origin, server } = await bootServer(t, { router });
    const response = await fetch(origin + server.rpc.basePath, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: `{"type":"call","id":"h1","method":"u/echo","args":{},"meta":${DEEP_META}}`,
      // It used to hang: the measure threw after the call took its slot and
      // before anything that answers it.
      signal: AbortSignal.timeout(3000),
    });
    assert.strictEqual(response.status, 200);
    const packet = await response.json();
    assert.strictEqual(packet.id, 'h1');
    assert.strictEqual(packet.error, undefined, 'the call runs, as it does for a bag over the size limit');
  });

  it('should not use up maxCalls on a socket with calls carrying such a meta', async (t) => {
    const { url, server } = await bootServer(t, { router, maxCalls: 3 });
    const { socket, received } = await rawSocket(t, url);
    for (let i = 0; i < 6; i++) {
      socket.send(`{"type":"call","id":"d${i}","method":"u/echo","args":{},"meta":${DEEP_META}}`);
    }
    await waitFor(() => received.length === 6, 'every call is answered');
    assert.ok(
      received.every((packet) => packet.type === 'callback' && packet.error === undefined),
      'none was refused',
    );
    const [client] = server.rpc.clients;
    assert.strictEqual(client.calls.size, 0, 'no slot is left taken');
    socket.send('{"type":"call","id":"after","method":"u/echo","args":{}}');
    await waitFor(() => received.some((packet) => packet.id === 'after'));
    assert.strictEqual(received.find((packet) => packet.id === 'after').error, undefined);
  });

  it('should not use up maxSubscriptions with subscriptions carrying such a meta', async (t) => {
    const { url, server } = await bootServer(t, { router, maxSubscriptions: 2 });
    const { socket, received } = await rawSocket(t, url);
    for (let i = 0; i < 5; i++) {
      socket.send(`{"type":"subscribe","id":"s${i}","method":"u/feed","args":{},"meta":${DEEP_META}}`);
    }
    await waitFor(() => received.filter((packet) => packet.type === 'end').length === 5, 'every subscription ends');
    assert.ok(
      received.filter((packet) => packet.type === 'end').every((packet) => packet.error?.code !== 429),
      'none was refused for capacity',
    );
    const [client] = server.rpc.clients;
    assert.strictEqual(client.subscriptions.size, 0);
  });

  it('should end the subscription and free its slot when a connection gate rejects', async (t) => {
    const { url, server } = await bootServer(t, { router });
    const { socket, received } = await rawSocket(t, url);
    const [client] = server.rpc.clients;
    // What a session restore that failed leaves behind.
    Object.defineProperty(client, 'isReady', { value: false, configurable: true });
    const failure = Promise.reject(Object.assign(new Error('store down'), { code: 503 }));
    failure.catch(() => {});
    Object.defineProperty(client, 'ready', { value: failure, configurable: true });
    socket.send('{"type":"subscribe","id":"s1","method":"u/feed","args":{}}');
    await waitFor(() => received.some((packet) => packet.type === 'end' && packet.id === 's1'));
    assert.strictEqual(received.find((packet) => packet.id === 's1').error.code, 503);
    assert.strictEqual(client.subscriptions.size, 0, 'the slot is given back');
  });

  it('should treat a caller timeout no timer can hold as no deadline at all', async (t) => {
    const { url } = await bootServer(t, { router });
    const { socket, received } = await rawSocket(t, url);
    const warnings = [];
    const onWarning = (warning) => warnings.push(warning.name);
    process.on('warning', onWarning);
    t.after(() => process.off('warning', onWarning));
    // 1e400 is Infinity once parsed; it used to arm a one-millisecond timer
    // (with a TimeoutOverflowWarning) and answer 408.
    socket.send('{"type":"call","id":"inf","method":"u/echo","args":{},"timeout":1e400}');
    socket.send('{"type":"call","id":"big","method":"u/echo","args":{},"timeout":4294967296}');
    socket.send('{"type":"call","id":"neg","method":"u/echo","args":{},"timeout":-5}');
    await waitFor(() => received.length === 3);
    assert.ok(
      received.every((packet) => packet.error === undefined),
      'every call ran to its answer',
    );
    await new Promise((resolve) => setImmediate(resolve));
    assert.deepStrictEqual(warnings, []);
  });
});

describe('procedure timeout', () => {
  it('should refuse at definition a timeout that is not a delay a timer can hold', () => {
    for (const timeout of [Infinity, NaN, -1, 2 ** 31, '300']) {
      assert.throws(() => procedure({ timeout, handler: async () => 1 }), /timeout must be a number of milliseconds/);
    }
    assert.doesNotThrow(() => procedure({ timeout: 0, handler: async () => 1 }));
    assert.doesNotThrow(() => procedure({ timeout: 2 ** 31 - 1, handler: async () => 1 }));
  });
});

describe('the slot of a queue', () => {
  const boot = async (t, options, auth = {}) => {
    const store = new RemoteStore();
    store.rows.set('t', { id: 'u1' });
    const router = defineRouter({ q: { work: procedure({ handler: async () => 'ran', ...options }) } });
    const { url } = await bootServer(t, { router, sessions: { store, transport: bearerTransport() }, auth });
    const headers = { authorization: 'Bearer t' };
    return () => connectClient(t, url, { headers });
  };
  const outcomeOf = (promise) =>
    promise.then(
      (value) => value,
      ({ code }) => code,
    );

  // What may hang in front of a handler that has a slot, by where the queue
  // stands. `hang()` never settles while the outage lasts.
  const stages = {
    'an authorize': (hang) => [{ queue: { before: 'authorize' } }, { authorize: hang }],
    'an authorize behind preValidation': (hang) => [{ queue: { before: 'preValidation' } }, { authorize: hang }],
    'a validator': (hang) => [{ queue: { before: 'preValidation' }, input: hang }, {}],
    'a preValidation hook': (hang) => [{ queue: { before: 'preValidation' }, preValidation: hang }, {}],
    'a preHandler hook': (hang) => [{ queue: {}, preHandler: hang }, {}],
  };
  for (const [what, make] of Object.entries(stages)) {
    for (const end of ['its deadline', 'a cancel', 'a disconnect']) {
      it(`should come back from ${what} that hangs, with ${end}`, async (t) => {
        let isDown = true;
        const hanging = Promise.withResolvers();
        const hang = () => {
          if (!isDown) return true;
          hanging.resolve();
          return new Promise(() => {});
        };
        const [{ queue, ...options }, auth] = make(hang);
        const timeout = end === 'its deadline' ? 60 : 0;
        const connect = await boot(
          t,
          { queue: { concurrency: 1, size: 5, timeout: 1000, ...queue }, timeout, ...options },
          auth,
        );
        const first = await connect();
        const controller = new AbortController();
        const outcome = outcomeOf(first.call('q/work', {}, { signal: controller.signal }));
        await hanging.promise;
        if (end === 'a cancel') controller.abort();
        if (end === 'a disconnect') first.close();
        if (end === 'its deadline') assert.equal(await outcome, 408);
        isDown = false;
        const second = await connect();
        assert.equal(await outcomeOf(second.call('q/work', {})), 'ran');
      });
    }
  }

  it('should stay with a handler to its end, whatever the caller was told', async (t) => {
    const work = Promise.withResolvers();
    let running = 0;
    const handler = async () => {
      running++;
      await work.promise;
      running--;
      return 'ran';
    };
    const connect = await boot(t, { handler, timeout: 60, queue: { concurrency: 1, size: 5 } });
    const client = await connect();
    assert.equal(await outcomeOf(client.call('q/work', {})), 408);
    assert.equal(await outcomeOf(client.call('q/work', {})), 408);
    assert.equal(running, 1, 'the second never started beside the first');
    work.resolve();
    assert.equal(await outcomeOf(client.call('q/work', {})), 'ran');
  });

  it('should never be given back twice: no more handlers at once than concurrency', async (t) => {
    let running = 0;
    let most = 0;
    let ran = 0;
    const jitter = (ms) => timers.setTimeout(Math.random() * ms);
    // Once the storm is over: three calls that wait for one another.
    let arrived = -1;
    const together = Promise.withResolvers();
    const handler = async () => {
      if (arrived >= 0) {
        if (++arrived === 3) together.resolve();
        await together.promise;
        return 'together';
      }
      most = Math.max(most, ++running);
      await jitter(6);
      running--;
      ran++;
      return 'ran';
    };
    const authorize = async () => {
      if (arrived >= 0) return true;
      await jitter(12);
      return Math.random() > 0.2;
    };
    const queue = { concurrency: 3, size: 1000, before: 'authorize' };
    const connect = await boot(t, { handler, timeout: 10, queue }, { authorize });
    const client = await connect();
    const outcomes = [];
    for (let round = 0; round < 40; round++) {
      const calls = Array.from({ length: 10 }, () => {
        const controller = new AbortController();
        if (Math.random() < 0.3) setTimeout(() => controller.abort(), Math.random() * 10);
        return outcomeOf(client.call('q/work', {}, { signal: controller.signal }));
      });
      outcomes.push(...(await Promise.all(calls)));
    }
    assert.ok(most <= 3, `${most} at once`);
    assert.ok(ran > 0 && outcomes.includes(408) && outcomes.includes(403), 'every way out was taken');
    await waitFor(() => running === 0);
    await timers.setTimeout(20);
    arrived = 0;
    const last = await Promise.all([1, 2, 3].map(() => outcomeOf(client.call('q/work', {}))));
    assert.deepEqual(last, ['together', 'together', 'together'], 'all three slots are back');
  });
});
