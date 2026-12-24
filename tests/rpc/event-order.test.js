'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const timers = require('node:timers/promises');

const { defineRouter, procedure, RpcServer } = require('../../index.js');
const { EventOrder, normalizeEventOrder } = require('../../src/event-order.js');
const { bootServer, connectClient, waitFor } = require('../helpers/server.js');
const { recorder } = require('../helpers/recorder.js');

// `delay` of an event is how long its hook takes; `order` is how the handlers ran.
const world = (options = {}) => {
  const order = [];
  const event = (name) =>
    procedure({
      access: 'public',
      handler: async (_context, { n, hold }) => {
        order.push(`${name}${n}`);
        if (hold) await timers.setTimeout(hold);
      },
    });
  const hooks = { onRequest: async (_context, _head, extra) => timers.setTimeout(extra.args.delay ?? 0) };
  const router = defineRouter({ u: { on: { a: event('a'), b: event('b') } } }, { hooks });
  return { order, options: { router, ...options } };
};
const DELAYS = [30, 0, 10, 0, 0];

describe('the order of inbound events behind hooks', () => {
  const run = async (t, eventOrder, names) => {
    const { order, options } = world(eventOrder === undefined ? {} : { eventOrder });
    const { url } = await bootServer(t, options);
    const client = await connectClient(t, url);
    names.forEach((name, i) => client.sendEvent(`u/${name}`, { n: i + 1, delay: DELAYS[i] }));
    await waitFor(() => order.length === names.length);
    return order;
  };

  it('should be the order they came in, unless eventOrder says otherwise', async (t) => {
    const names = ['a', 'b', 'a', 'b', 'b'];
    const came = ['a1', 'b2', 'a3', 'b4', 'b5'];
    assert.deepEqual(await run(t, undefined, names), came);
    assert.deepEqual(await run(t, 'all', names), came);
    const perName = await run(t, 'event', names);
    assert.deepEqual(
      perName.filter((entry) => entry.startsWith('a')),
      ['a1', 'a3'],
    );
    assert.deepEqual(
      perName.filter((entry) => entry.startsWith('b')),
      ['b2', 'b4', 'b5'],
    );
    assert.equal(perName[0], 'b2', 'another name does not wait');
    assert.equal((await run(t, 'none', names)).at(-1), 'a1');
    const own = await run(t, { in: (name) => (name === 'u/b' ? null : 'k') }, names);
    assert.deepEqual(own.slice(-2), ['a1', 'a3']);
  });

  it('should let the handlers of ordered events run side by side', async (t) => {
    const { order, options } = world();
    const { url } = await bootServer(t, options);
    const client = await connectClient(t, url);
    const started = Date.now();
    for (let n = 1; n <= 5; n++) client.sendEvent('u/a', { n, hold: 200 });
    await waitFor(() => order.length === 5);
    assert.ok(Date.now() - started < 200, 'an event waited for the handler before it, not for its start');
  });

  it('should drop what does not fit, count it, and keep the pair of phases whole', async (t) => {
    for (const [drop, kept] of [
      ['new', ['a1', 'a2', 'a3']],
      ['old', ['a1', 'a5', 'a6']],
    ]) {
      const log = recorder();
      const { order, options } = world({ eventOrder: { limit: 2, drop }, logger: log.writer });
      const phases = { requests: 0, responses: 0 };
      options.hooks = {
        onRequest: async () => void phases.requests++,
        onResponse: async () => void phases.responses++,
      };
      const { url } = await bootServer(t, options);
      const client = await connectClient(t, url);
      for (let n = 1; n <= 6; n++) client.sendEvent('u/a', { n, delay: n === 1 ? 40 : 0 });
      await waitFor(() => order.length === 3);
      await timers.setTimeout(20);
      assert.deepEqual(order, kept);
      assert.deepEqual(phases, { requests: 3, responses: 3 });
      assert.deepEqual(
        log.all('events.dropped').map(({ level, name, dropped, limit }) => [level, name, dropped, limit]),
        [
          ['warn', 'u/a', 1, 2],
          ['debug', 'u/a', 2, 2],
          ['debug', 'u/a', 3, 2],
        ],
      );
    }
  });

  it('should hold what waits to a number of bytes, whichever form the events came in', async (t) => {
    const text = 'x'.repeat(1000);
    for (const [drop, kept] of [
      ['new', ['a1', 'a2', 'a3']],
      ['old', ['a1', 'a5', 'a6']],
    ]) {
      const log = recorder();
      // Two of the events fit, and not a third.
      const { order, options } = world({ eventOrder: { bytes: 2500, drop }, logger: log.writer });
      const { url } = await bootServer(t, options);
      const client = await connectClient(t, url);
      for (let n = 1; n <= 6; n++) client.sendEvent('u/a', { n, text, delay: n === 1 ? 40 : 0 });
      await waitFor(() => order.length === 3);
      await timers.setTimeout(20);
      assert.deepEqual(order, kept, drop);
      const { dropped, bytes } = log.find('events.dropped');
      assert.deepEqual([dropped, bytes], [1, 2500]);
    }
    // One larger than the whole of it waits alone; a batch counts by its share.
    const { order, options } = world({ eventOrder: { bytes: 500 } });
    const { url } = await bootServer(t, options);
    const client = await connectClient(t, url);
    client.sendEvent('u/a', { n: 1, delay: 40 });
    client.sendEvent('u/a', { n: 2, text });
    client.sendEvent('u/a', { n: 3 });
    await waitFor(() => order.length === 2);
    await timers.setTimeout(20);
    assert.deepEqual(order, ['a1', 'a2']);
  });

  it('should bound the names a peer invents, and leave no queue behind', async (t) => {
    const { order, options } = world({ eventOrder: { in: 'event', limit: 10 } });
    const { server, url } = await bootServer(t, options);
    const client = await connectClient(t, url);
    for (let i = 0; i < 1000; i++) client.sendEvent(`u/${i}`, { delay: 5 });
    client.sendEvent('u/a', { n: 1 });
    await waitFor(() => order.length === 1);
    const [{ eventQueue }] = server.rpc.clients;
    await waitFor(() => eventQueue.size === 0);
  });

  it('should fall back to the shared queue for a key function that fails, and say so', async (t) => {
    const log = recorder();
    const eventOrder = (name) => {
      if (name === 'u/b') throw new Error('no key');
      return 7;
    };
    const { order, options } = world({ eventOrder, logger: log.writer });
    const { url } = await bootServer(t, options);
    const client = await connectClient(t, url);
    client.sendEvent('u/a', { n: 1, delay: 20 });
    client.sendEvent('u/b', { n: 2 });
    await waitFor(() => order.length === 2);
    assert.deepEqual(order, ['a1', 'b2']);
    assert.equal(log.find('events.order').level, 'warn');
  });

  it('should not queue events that pass no hooks', async (t) => {
    const router = defineRouter({ u: { on: { a: procedure({ access: 'public', handler: async () => {} }) } } });
    const { server, url } = await bootServer(t, { router });
    const client = await connectClient(t, url);
    client.sendEvent('u/a', {});
    await client.call('system/introspect');
    assert.equal([...server.rpc.clients][0].eventQueue, null);
  });

  it('should refuse a mode it does not know, and an outbound half on a server', () => {
    const router = defineRouter({});
    const make = (eventOrder) => () => new RpcServer({ router, eventOrder, logger: false });
    assert.throws(make('ordered'), /eventOrder must be/);
    assert.throws(make({ in: 1 }), /eventOrder\.in must be/);
    assert.throws(make({ out: 'all' }), /outbound events have no hooks/);
    assert.throws(make({ limit: 0 }), /limit must be a positive integer/);
    assert.throws(make({ drop: 'last' }), /drop must be/);
    for (const bytes of [0, -1, 1.5, '16mb', NaN]) assert.throws(make({ bytes }), /bytes must be a positive integer/);
    assert.throws(make({ size: 1 }), /unknown key eventOrder\.size/);
    assert.throws(make([]), /eventOrder must be/);
    const defaults = { limit: 1024, bytes: 16 * 1024 * 1024, drop: 'new' };
    assert.deepEqual(normalizeEventOrder('event', 'x'), { in: 'event', out: 'event', ...defaults });
  });
});

describe('EventOrder', () => {
  it('should drain a long queue of tasks that end at once without the stack', () => {
    const queue = new EventOrder('all');
    let start = null;
    queue.push('x', (started) => (start = started));
    let ran = 0;
    for (let i = 0; i < 50_000; i++) {
      queue.push('x', (started) => {
        ran++;
        started();
        started();
      });
    }
    assert.equal(queue.size, 50_000);
    start();
    assert.deepEqual([ran, queue.size], [50_000, 0]);
  });

  it('should count the bytes of what waits, and of nothing that has gone', () => {
    const dropped = [];
    const queue = new EventOrder('all', { bytes: 100, drop: 'old', dropped: (name) => dropped.push(name) });
    let start = null;
    const hold = (started) => (start = started);
    queue.push('first', hold, 1000);
    queue.push('a', hold, 60);
    queue.push('b', hold, 40);
    assert.deepEqual([queue.size, dropped], [2, []]);
    // Makes room for itself, one event after another.
    queue.push('c', hold, 90);
    assert.deepEqual([queue.size, dropped], [1, ['a', 'b']]);
    start();
    queue.push('d', hold, 100);
    assert.deepEqual([queue.size, dropped], [1, ['a', 'b']], 'what runs is not counted');
    queue.clear();
    queue.push('e', hold, 100);
    assert.deepEqual([queue.size, dropped], [1, ['a', 'b']], 'nor what was cleared');
  });

  it('should forget what waits once it is cleared', () => {
    const queue = new EventOrder('event');
    let start = null;
    queue.push('x', (started) => (start = started));
    let ran = 0;
    queue.push('x', () => ran++);
    queue.clear();
    start();
    assert.deepEqual([ran, queue.size], [0, 0]);
  });
});
