'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const timers = require('node:timers/promises');

const { RpcServer } = require('../../src/rpc/core.js');
const { defineRouter, procedure } = require('../../index.js');
const { MemoryBroker, attachConsumers } = require('../../src/broker/index.js');
const { bearerTransport } = require('../../src/auth/index.js');
const { bootServer, connectClient } = require('../helpers/server.js');
const { RemoteStore } = require('../helpers/store.js');
const { quiet, waitFor } = require('./support.js');

const coded = (message, code) => Object.assign(new Error(message), { code });
const fastRetry = { attempts: 3, backoff: { base: 5, max: 20, jitter: false } };

// A dead-letter queue drained into an array, for assertions.
const drain = async (t, broker, queue) => {
  const dead = [];
  const consumer = await broker.queue.consume(queue, (delivery) => {
    dead.push(delivery);
    return delivery.ack();
  });
  t.after(() => consumer.stop());
  return dead;
};

const boot = (t, units, options = {}) => {
  const broker = new MemoryBroker({ logger: quiet });
  const rpc = new RpcServer({ router: defineRouter(units, options.router), logger: quiet, sse: false, ...options.rpc });
  t.after(async () => {
    await rpc.close();
    broker.close();
  });
  return { broker, rpc };
};

// A token binding over a session store the test can fail and count.
const tokenWorld = (t, { tokenTtl, failGets = 0, retry = false } = {}) => {
  const { MemorySessionStore } = require('../../index.js');
  const inner = new MemorySessionStore();
  const store = {
    gets: 0,
    failing: failGets,
    async get(token) {
      store.gets++;
      if (store.failing > 0) {
        store.failing--;
        throw new Error('store down');
      }
      return inner.get(token);
    },
    set: (token, data) => inner.set(token, data),
    delete: (token) => inner.delete(token),
  };
  const seen = [];
  const rpc = new RpcServer({
    router: defineRouter({
      acct: {
        consumes: {
          work: procedure({
            consume: { identity: { trust: 'token' }, retry, deadLetter: 'work.dead' },
            handler: async (ctx) => void seen.push(ctx.session.state.user),
          }),
        },
      },
    }),
    logger: quiet,
    sse: false,
    sessions: { transport: bearerTransport(), store },
  });
  const broker = new MemoryBroker({ logger: quiet });
  t.after(async () => {
    await rpc.close();
    broker.close();
  });
  return { rpc, broker, store, seen, options: tokenTtl === undefined ? {} : { tokenTtl } };
};

describe('attachConsumers', () => {
  it('should run a declared consumer through the full call pipeline and ack', async (t) => {
    const seen = { phases: [], calls: [] };
    const { broker, rpc } = boot(t, {
      'billing.v1': {
        hooks: {
          onRequest: (_ctx, packet) => void seen.phases.push(`onRequest:${packet.method}`),
          preHandler: () => void seen.phases.push('preHandler'),
        },
        consumes: {
          'orders.created': procedure({
            access: 'public',
            input: (args) => {
              if (typeof args.orderId !== 'string') throw new Error('orderId must be a string');
            },
            consume: { prefetch: 4, meta: ['X-Tenant'], retry: fastRetry },
            handler: async (ctx, args) => {
              seen.calls.push({ args, meta: { ...ctx.callMeta }, kind: ctx.client.transportKind });
              return { charged: true };
            },
          }),
        },
      },
    });
    const consumers = await attachConsumers(rpc, broker);
    assert.deepStrictEqual(consumers.bindings, [
      {
        key: 'billing.v1/orders.created',
        queue: 'orders.created',
        group: 'orders.created',
        method: 'billing.v1/consumes.orders.created',
        healthy: true,
      },
    ]);
    assert.strictEqual(consumers.healthy, true);
    await broker.queue.produce('orders.created', JSON.stringify({ orderId: 'o-1' }), {
      headers: { 'x-tenant': 't1', 'x-ignored': 'nope' },
    });
    await waitFor(() => seen.calls.length === 1);
    const [call] = seen.calls;
    assert.deepStrictEqual(call.args, { orderId: 'o-1' });
    assert.strictEqual(call.kind, 'broker');
    assert.strictEqual(call.meta.queue, 'orders.created');
    assert.strictEqual(call.meta.attempt, 1);
    assert.strictEqual(typeof call.meta.messageId, 'string');
    assert.strictEqual(call.meta['x-tenant'], 't1');
    assert.strictEqual(call.meta['x-ignored'], undefined);
    assert.deepStrictEqual(seen.phases, ['onRequest:billing.v1/consumes.orders.created', 'preHandler']);
    await timers.setTimeout(30);
    assert.strictEqual(seen.calls.length, 1, 'an acked message came back');
    // The consumer client is not a connected peer.
    assert.strictEqual([...rpc.clients].filter((client) => client.persistent).length, 0);
    await consumers.stop();
    await consumers.stop();
    assert.strictEqual(consumers.healthy, false);
  });

  it('should take a sparse meta list, as it did before 2.3: a hole names no header', async (t) => {
    const metas = [];
    const meta = [];
    meta.length = 2;
    meta[1] = 'X-Tenant';
    const { broker, rpc } = boot(t, {
      billing: {
        consumes: {
          'orders.created': procedure({
            access: 'public',
            consume: { meta, retry: fastRetry },
            handler: async (ctx) => void metas.push({ ...ctx.callMeta }),
          }),
        },
      },
    });
    const consumers = await attachConsumers(rpc, broker);
    t.after(() => consumers.stop());
    await broker.queue.produce('orders.created', '{}', { headers: { 'x-tenant': 't1' } });
    await waitFor(() => metas.length === 1);
    assert.strictEqual(metas[0]['x-tenant'], 't1');
  });

  it('should keep a consumer procedure unreachable by a call packet', async (t) => {
    const router = defineRouter({
      billing: {
        charge: procedure({ access: 'public', handler: async () => 'callable' }),
        consumes: { 'orders.created': procedure({ access: 'public', handler: async () => 'internal' }) },
      },
    });
    const { url } = await bootServer(t, { router });
    const client = await connectClient(t, url);
    assert.strictEqual(await client.call('billing/charge', {}), 'callable');
    await assert.rejects(client.call('billing/consumes.orders.created', {}), (error) => error.code === 404);
    await assert.rejects(client.call('billing/orders.created', {}), (error) => error.code === 404);
    const introspected = await client.call('system/introspect', {});
    assert.deepStrictEqual(Object.keys(introspected.billing), ['charge']);
  });

  it("should report through the server's writer when the binding has no logger of its own", async (t) => {
    const { recorder } = require('../helpers/recorder.js');
    const log = recorder();
    const { broker, rpc } = boot(
      t,
      {
        jobs: {
          consumes: {
            refused: procedure({
              access: 'public',
              handler: async () => {
                throw coded('bad order', 422);
              },
            }),
          },
        },
      },
      { rpc: { logger: log.writer } },
    );
    const dead = await drain(t, broker, 'refused.dlq');
    const consumers = await attachConsumers(rpc, broker, {});
    t.after(() => consumers.stop());
    await broker.queue.produce('refused', '{}');
    await waitFor(() => dead.length === 1);
    // A structured server log sees the dead letter as its own line, with the
    // binding's bindings — not on the raw console, without event or queue.
    await waitFor(() => log.find('broker.dead') !== undefined);
    const line = log.find('broker.dead');
    assert.strictEqual(line.level, 'warn');
    assert.strictEqual(line.component, 'broker');
    assert.strictEqual(line.queue, 'refused');
    assert.strictEqual(typeof line.id, 'string');
  });

  it('should retry failures with backoff, then dead-letter them with a reason', async (t) => {
    let calls = 0;
    const deadLetters = [];
    const { broker, rpc } = boot(t, {
      jobs: {
        consumes: {
          flaky: procedure({
            access: 'public',
            consume: { retry: fastRetry },
            handler: async () => {
              calls++;
              if (calls === 1) throw coded('database blip', 503);
              return 'ok';
            },
          }),
          broken: procedure({
            access: 'public',
            consume: { retry: fastRetry },
            handler: async () => {
              throw new Error('always');
            },
          }),
          refused: procedure({
            access: 'public',
            handler: async () => {
              throw coded('bad order', 422);
            },
          }),
        },
      },
    });
    const brokenDead = await drain(t, broker, 'broken.dlq');
    const refusedDead = await drain(t, broker, 'refused.dlq');
    const consumers = await attachConsumers(rpc, broker, {}, { onDeadLetter: (info) => deadLetters.push(info) });
    t.after(() => consumers.stop());
    await broker.queue.produce('flaky', '{}');
    await broker.queue.produce('broken', '{}');
    await broker.queue.produce('refused', '{}');
    await waitFor(() => calls === 2 && brokenDead.length === 1 && refusedDead.length === 1);
    // 500 is retried up to the attempt limit, then dead-lettered.
    assert.strictEqual(brokenDead[0].headers['x-wrpc-attempt'], '3');
    assert.match(brokenDead[0].headers['x-wrpc-dead-reason'], /^500/);
    // 422 is not retryable: dead on the first attempt.
    assert.strictEqual(refusedDead[0].headers['x-wrpc-attempt'], '1');
    assert.strictEqual(refusedDead[0].headers['x-wrpc-dead-reason'], '422 bad order');
    assert.deepStrictEqual(deadLetters.map((info) => [info.queue, info.code, info.method]).sort(), [
      ['broken', 500, 'jobs/consumes.broken'],
      ['refused', 422, 'jobs/consumes.refused'],
    ]);
  });

  it('should retry a dependency that fell over, whatever number its library gives the failure', async (t) => {
    // Taken for statuses, none of them in `retryOn`, these were dead letters
    // on the first attempt; an Error without a number was retried.
    const blips = {
      deadline: new DOMException('The operation was aborted due to timeout', 'TimeoutError'),
      grpc: coded('14 UNAVAILABLE', 14),
      mongo: coded('not primary', 10107),
    };
    const calls = { deadline: 0, grpc: 0, mongo: 0 };
    const work = (name) =>
      procedure({
        access: 'public',
        consume: { retry: fastRetry, deadLetter: 'blips.dead' },
        handler: async () => {
          if (++calls[name] === 1) throw blips[name];
        },
      });
    const consumes = { deadline: work('deadline'), grpc: work('grpc'), mongo: work('mongo') };
    const { broker, rpc } = boot(t, { jobs: { consumes } });
    const dead = await drain(t, broker, 'blips.dead');
    const consumers = await attachConsumers(rpc, broker);
    t.after(() => consumers.stop());
    for (const name of Object.keys(blips)) await broker.queue.produce(name, '{}');
    await waitFor(() => Object.values(calls).every((count) => count === 2));
    await timers.setTimeout(30);
    assert.deepStrictEqual(dead, []);
  });

  it('should dead-letter an undecodable body and a failing validator on arrival', async (t) => {
    let ran = 0;
    const { broker, rpc } = boot(t, {
      jobs: {
        consumes: {
          typed: procedure({
            access: 'public',
            input: () => {
              throw new Error('nope');
            },
            consume: { deadLetter: 'typed.dead' },
            handler: async () => void ran++,
          }),
        },
      },
    });
    const dead = await drain(t, broker, 'typed.dead');
    const consumers = await attachConsumers(rpc, broker);
    t.after(() => consumers.stop());
    await broker.queue.produce('typed', '{not json');
    await broker.queue.produce('typed', '{}');
    await waitFor(() => dead.length === 2);
    assert.strictEqual(ran, 0);
    assert.deepStrictEqual(dead.map((delivery) => delivery.headers['x-wrpc-dead-reason'].slice(0, 3)).sort(), [
      '400',
      '400',
    ]);
  });

  it('should drop instead of dead-lettering on deadLetter: false', async (t) => {
    const { broker, rpc } = boot(t, {
      jobs: {
        consumes: {
          noisy: procedure({
            access: 'public',
            consume: { deadLetter: false, retry: false },
            handler: async () => {
              throw new Error('x');
            },
          }),
        },
      },
    });
    const seen = [];
    const consumers = await attachConsumers(rpc, broker, {}, { onDeadLetter: (info) => seen.push(info.code) });
    t.after(() => consumers.stop());
    await broker.queue.produce('noisy', '{}');
    await waitFor(() => seen.length === 1);
  });

  it('should let the binding table override a declared consumer and bind ordinary procedures', async (t) => {
    const got = [];
    const { broker, rpc } = boot(t, {
      'audit.v1': {
        record: procedure({ access: 'public', handler: async (_ctx, args) => void got.push(['record', args]) }),
        consumes: {
          'orders.created': procedure({
            access: 'public',
            consume: { prefetch: 2 },
            handler: async (_ctx, args) => void got.push(['declared', args]),
          }),
          skipped: procedure({ access: 'public', handler: async () => void got.push(['skipped']) }),
        },
      },
    });
    const consumers = await attachConsumers(
      rpc,
      broker.queue,
      {
        'audit.v1/orders.created': { queue: 'prod.orders.created' },
        'audit.events': { target: 'audit.v1/record', args: (body, headers) => ({ body, from: headers.from }) },
      },
      { auto: false },
    );
    t.after(() => consumers.stop());
    assert.deepStrictEqual(
      consumers.bindings.map((binding) => [binding.queue, binding.method]),
      [
        ['prod.orders.created', 'audit.v1/consumes.orders.created'],
        ['audit.events', 'audit.v1/record'],
      ],
    );
    await broker.queue.produce('prod.orders.created', '{"id":1}');
    await broker.queue.produce('audit.events', 'raw text', { headers: { from: 'svc-a' } });
    await broker.queue.produce('skipped', '{}');
    await waitFor(() => got.length === 2);
    await timers.setTimeout(20);
    assert.deepStrictEqual(got.sort(), [
      ['declared', { id: 1 }],
      ['record', { body: 'raw text', from: 'svc-a' }],
    ]);
  });

  it('should hand preParsing the body of the message, and its parser what the hook made of it', async (t) => {
    const seen = [];
    const got = [];
    const hooks = {
      onRequest: async (_context, head, extra) => {
        seen.push(['onRequest', 'args' in head, extra.format, head.meta.queue]);
      },
      preParsing: async (_context, raw, extra) => {
        seen.push(['preParsing', raw, extra.format, extra.part]);
        return raw.replace('sealed:', '');
      },
    };
    const target = 'audit.v1/record';
    const { broker, rpc } = boot(t, {
      'audit.v1': {
        record: procedure({ access: 'public', ...hooks, handler: async (_ctx, args) => void got.push(args) }),
      },
    });
    const consumers = await attachConsumers(rpc, broker, {
      plain: { target },
      own: { target, args: (body, headers) => ({ line: body, from: headers.from }) },
    });
    t.after(() => consumers.stop());
    await broker.queue.produce('plain', 'sealed:{"id":1}');
    await waitFor(() => got.length === 1);
    await broker.queue.produce('own', 'sealed:a line', { headers: { from: 'svc-a' } });
    await waitFor(() => got.length === 2);
    assert.deepEqual(got, [{ id: 1 }, { line: 'a line', from: 'svc-a' }]);
    assert.deepEqual(seen, [
      ['onRequest', false, 'json', 'plain'],
      ['preParsing', 'sealed:{"id":1}', 'json', 'body'],
      ['onRequest', false, 'codec', 'own'],
      ['preParsing', 'sealed:a line', 'codec', 'body'],
    ]);
  });

  it('should dead-letter a body its parser refuses at once, in the words of the parser', async (t) => {
    const told = [];
    let ran = 0;
    const { broker, rpc } = boot(t, {
      app: { call: procedure({ access: 'public', handler: async () => void ran++ }) },
    });
    const args = () => {
      throw new Error('not one of ours');
    };
    // 400 among what is retried: a body does not get better on a retry.
    const retry = { ...fastRetry, retryOn: [400, 500] };
    const table = { json: { target: 'app/call', retry }, own: { target: 'app/call', retry, args } };
    const options = { onDeadLetter: ({ code, error }) => void told.push([code, error.name, error.message]) };
    const consumers = await attachConsumers(rpc, broker, table, options);
    t.after(() => consumers.stop());
    const dead = await drain(t, broker, 'own.dlq');
    await broker.queue.produce('json', '{"id":');
    await waitFor(() => told.length === 1);
    await broker.queue.produce('own', '{}');
    await waitFor(() => dead.length === 1);
    assert.deepEqual(
      told.map(([code, name]) => [code, name]),
      [
        [400, 'SyntaxError'],
        [400, 'Error'],
      ],
    );
    assert.equal(dead[0].headers['x-wrpc-dead-reason'], '400 not one of ours');
    assert.equal(ran, 0);
  });

  it('should fail the attach on a malformed table before anything runs', async (t) => {
    const { broker, rpc } = boot(t, {
      app: {
        call: procedure({ access: 'public', handler: async () => {} }),
        secret: procedure({ handler: async () => {} }),
        feed: procedure.subscription({ access: 'public', handler: async function* () {} }),
        consumes: { job: procedure({ access: 'public', handler: async () => {} }) },
      },
    });
    const cases = [
      [{ 'app/job': { target: 'app/call' } }, /cannot be retargeted/],
      [{ nowhere: {} }, /neither a declared consumer/],
      [{ q: { target: 'app/missing' } }, /is not a procedure/],
      [{ q: { target: 'app/feed' } }, /is a subscription/],
      [{ q: { target: 'app/secret' } }, /needs identity.trust/],
      [{ q: { target: 'app/call', prefetch: 10_000 } }, /exceeds the server's maxCalls/],
      [{ q: { target: 'app/call', prefetch: 0 } }, /prefetch must be a positive integer/],
      [{ q: { target: 'app/call', queue: '' } }, /queue must be a non-empty string/],
      [{ q: { target: 'app/call', group: '' } }, /group must be a non-empty string/],
      [{ q: { target: 'app/call', deadLetter: 7 } }, /deadLetter must be a queue name or false/],
      [{ q: { target: 'app/call', identity: { trust: 'root' } } }, /identity.trust must be/],
      [{ q: { target: 'app/call', meta: 'x-tenant' } }, /meta must be an array/],
      [{ q: { target: 'app/call', args: 'json' } }, /args must be a function/],
      [{ q: { target: 'app/call', retry: { attempts: -1 } } }, /attempts/],
      [{ q: 'nope' }, /the binding must be an object/],
    ];
    for (const [table, message] of cases) {
      await assert.rejects(attachConsumers(rpc, broker, table), message, JSON.stringify(table));
    }
    await assert.rejects(attachConsumers(rpc, broker, []), /binding table must be an object/);
    await assert.rejects(attachConsumers(rpc, broker, {}, { onDeadLetter: 1 }), /onDeadLetter must be a function/);
    await assert.rejects(attachConsumers({}, broker), /a Server or an RpcServer is required/);
    await assert.rejects(attachConsumers(rpc, { name: 'logs-only', close() {}, log: broker.log }), /no 'queue'/);
  });

  it('should run as a service pseudo-session, or as the session a bearer token restores', async (t) => {
    const seen = [];
    const rpc = new RpcServer({
      router: defineRouter({
        acct: {
          consumes: {
            'as-service': procedure({
              consume: { identity: { trust: 'service' } },
              handler: async (ctx) => void seen.push(['service', { ...ctx.session.state }]),
            }),
            'as-custom': procedure({
              consume: { identity: { trust: 'service', session: { token: 'svc', state: { role: 'billing' } } } },
              handler: async (ctx) => void seen.push(['custom', { ...ctx.session.state }]),
            }),
            'as-user': procedure({
              consume: { identity: { trust: 'token' }, retry: false, deadLetter: 'as-user.dead' },
              handler: async (ctx) => void seen.push(['user', { ...ctx.session.state }]),
            }),
          },
        },
      }),
      logger: quiet,
      sse: false,
      sessions: { transport: bearerTransport() },
    });
    const broker = new MemoryBroker({ logger: quiet });
    t.after(async () => {
      await rpc.close();
      broker.close();
    });
    const dead = await drain(t, broker, 'as-user.dead');
    const ada = rpc.sessions.create(undefined, { user: 'ada' });
    const bob = rpc.sessions.create(undefined, { user: 'bob' });
    await timers.setTimeout(5);
    const consumers = await attachConsumers(rpc, broker, {}, { tokenClients: 1 });
    await broker.queue.produce('as-service', '{}');
    await broker.queue.produce('as-custom', '{}');
    await broker.queue.produce('as-user', '{}', { headers: { authorization: `Bearer ${ada.token}` } });
    await waitFor(() => seen.length === 3);
    // A second token evicts the first client (tokenClients: 1); the first is re-attached on demand.
    await broker.queue.produce('as-user', '{}', { headers: { authorization: `Bearer ${bob.token}` } });
    await waitFor(() => seen.length === 4);
    await broker.queue.produce('as-user', '{}', { headers: { authorization: `Bearer ${ada.token}` } });
    await broker.queue.produce('as-user', '{}', { headers: { authorization: `Bearer ${ada.token}` } });
    await waitFor(() => seen.length === 6);
    // No token: no session — the session procedure refuses, 403 is not retryable.
    await broker.queue.produce('as-user', '{}');
    await waitFor(() => dead.length === 1);
    assert.match(dead[0].headers['x-wrpc-dead-reason'], /^403/);
    assert.deepStrictEqual(seen.map(([kind, state]) => `${kind} ${JSON.stringify(state)}`).sort(), [
      'custom {"role":"billing"}',
      'service {"consumer":"as-service"}',
      'user {"user":"ada"}',
      'user {"user":"ada"}',
      'user {"user":"ada"}',
      'user {"user":"bob"}',
    ]);
    await consumers.stop();
  });

  it('should pause intake on drain, finish what it holds, and stop the bindings on close', async (t) => {
    let release;
    const gate = new Promise((resolve) => {
      release = resolve;
    });
    const done = [];
    const { broker, rpc } = boot(t, {
      jobs: {
        consumes: {
          slow: procedure({
            access: 'public',
            consume: { prefetch: 1 },
            handler: async (_ctx, { n }) => {
              if (n === 1) await gate;
              done.push(n);
            },
          }),
        },
      },
    });
    const consumers = await attachConsumers(rpc, broker);
    await broker.queue.produce('slow', '{"n":1}');
    await timers.setTimeout(10);
    const draining = rpc.drain(2000);
    await broker.queue.produce('slow', '{"n":2}');
    await timers.setTimeout(20);
    release();
    await draining;
    await timers.setTimeout(20);
    // The held message finished and was acked; the new one waited.
    assert.deepStrictEqual(done, [1]);
    assert.strictEqual(consumers.healthy, true);
    await rpc.close();
    assert.strictEqual(consumers.healthy, false);
    // The waiting message is still on the queue for another instance.
    const later = [];
    await broker.queue.consume('slow', (delivery) => {
      later.push(delivery.body);
      return delivery.ack();
    });
    await waitFor(() => later.length === 1);
    assert.deepStrictEqual(later, ['{"n":2}']);
  });

  it('should pause() and resume() by hand, and release in-flight work when the consumer client closes', async (t) => {
    const seen = [];
    let hold;
    const { broker, rpc } = boot(t, {
      jobs: {
        consumes: {
          manual: procedure({
            access: 'public',
            handler: async (_ctx, { n }) => {
              seen.push(n);
              if (n === 2) await new Promise((resolve) => (hold = resolve));
            },
          }),
        },
      },
    });
    const consumers = await attachConsumers(rpc, broker);
    await consumers.pause();
    await broker.queue.produce('manual', '{"n":1}');
    await timers.setTimeout(20);
    assert.deepStrictEqual(seen, []);
    await consumers.resume();
    await waitFor(() => seen.length === 1);
    await broker.queue.produce('manual', '{"n":2}');
    await waitFor(() => seen.length === 2);
    // The server closing under an in-flight call: the delivery is released.
    await rpc.close();
    hold();
    const redelivered = [];
    await broker.queue.consume('manual', (delivery) => {
      redelivered.push([delivery.body, delivery.redelivered]);
      return delivery.ack();
    });
    await waitFor(() => redelivered.length === 1);
    assert.deepStrictEqual(redelivered, [['{"n":2}', true]]);
  });

  it('should stop whatever already started on a start failure', async (t) => {
    const { broker, rpc } = boot(t, {
      jobs: { consumes: { a: procedure({ access: 'public', handler: async () => {} }) } },
    });
    let stops = 0;
    const flaky = {
      produce: broker.queue.produce,
      consume: async (queue, handler, options) => {
        if (queue === 'b') throw coded('broker says no', 503);
        const consumer = await broker.queue.consume(queue, handler, options);
        const stop = () => {
          stops++;
          return consumer.stop();
        };
        return { ...consumer, stop, healthy: true };
      },
    };
    await assert.rejects(attachConsumers(rpc, flaky, { b: { target: 'jobs/consumes.a' } }), /is not a procedure/);
    const router = rpc.router;
    assert.ok(router.getConsumer('jobs', undefined, 'a'));
    const rpc2 = new RpcServer({
      router: defineRouter({
        jobs: {
          b: procedure({ access: 'public', handler: async () => {} }),
          consumes: { a: procedure({ access: 'public', handler: async () => {} }) },
        },
      }),
      logger: quiet,
      sse: false,
    });
    t.after(() => rpc2.close());
    await assert.rejects(attachConsumers(rpc2, flaky, { b: { target: 'jobs/b' } }), /broker says no/);
    assert.strictEqual(stops, 1);
  });

  it('should refuse a binding that does not seal under encryption.required, and dead-letter a plaintext delivery', async (t) => {
    const { generateKey } = require('../../src/encryption/index.js');
    const { createBrokerSealing } = require('../../src/broker/sealing.js');
    const keys = generateKey();
    const handled = [];
    const { broker, rpc } = boot(
      t,
      {
        jobs: {
          consumes: {
            sealed: procedure({ access: 'public', handler: async (_ctx, args) => void handled.push(args) }),
          },
        },
      },
      { rpc: { encryption: { keys, required: true } } },
    );
    // Fail-fast: a binding without a sealer would attach clients the server
    // refuses every delivery on — it used to, and every delivery settled nowhere.
    await assert.rejects(attachConsumers(rpc, broker, {}), /requires encryption/);
    const dead = await drain(t, broker, 'sealed.dlq');
    const deadLetters = [];
    const consumers = await attachConsumers(
      rpc,
      broker,
      {},
      {
        encryption: { keys, acceptPlaintext: true },
        onDeadLetter: (info) => deadLetters.push(info),
      },
    );
    t.after(() => consumers.stop());
    // A sealed delivery is served; a plaintext one — which acceptPlaintext
    // lets through the opener — is not what a `required` server serves.
    const sealing = createBrokerSealing({ keys }, 'test', { layer: 'broker-log', replay: false, text: true });
    const frame = sealing.seal('sealed', {}, JSON.stringify({ n: 1 }), {});
    await broker.queue.produce('sealed', frame.body, { headers: frame.headers });
    await broker.queue.produce('sealed', JSON.stringify({ n: 2 }));
    await waitFor(() => handled.length === 1 && dead.length === 1);
    assert.deepStrictEqual(handled, [{ n: 1 }]);
    assert.match(dead[0].headers['x-wrpc-dead-reason'], /^400 Plaintext/);
    assert.deepStrictEqual(
      deadLetters.map((info) => [info.queue, info.code]),
      [['sealed', 400]],
    );
  });

  it('should log a settlement the broker refuses, never throw it', async (t) => {
    const errors = [];
    const { broker, rpc } = boot(t, {
      jobs: { consumes: { x: procedure({ access: 'public', handler: async () => {} }) } },
    });
    const refusing = {
      produce: broker.queue.produce,
      consume: (queue, handler, options) =>
        broker.queue.consume(
          queue,
          (delivery) =>
            handler({
              ...delivery,
              ack: async () => {
                throw coded('channel closed', 503);
              },
            }),
          options,
        ),
    };
    const consumers = await attachConsumers(
      rpc,
      refusing,
      {},
      {
        logger: {
          ...quiet,
          error: (entry) => errors.push(entry),
          child() {
            return this;
          },
        },
      },
    );
    t.after(() => consumers.stop());
    await broker.queue.produce('x', '{}');
    await waitFor(() => errors.some((entry) => entry.event === 'broker.settle'));
  });

  it('should validate tokenClients', async (t) => {
    const { broker, rpc } = boot(t, {
      jobs: { consumes: { x: procedure({ access: 'public', handler: async () => {} }) } },
    });
    for (const tokenClients of [0, -1, 1.5, '16', null]) {
      await assert.rejects(
        attachConsumers(rpc, broker, {}, { tokenClients }),
        /tokenClients must be a positive integer/,
      );
    }
  });

  it('should let an evicted token client finish its in-flight delivery, then close', async (t) => {
    const seen = [];
    let hold;
    const rpc = new RpcServer({
      router: defineRouter({
        acct: {
          consumes: {
            work: procedure({
              consume: { identity: { trust: 'token' }, retry: false, deadLetter: 'work.dead' },
              handler: async (ctx) => {
                seen.push(ctx.session.state.user);
                if (ctx.session.state.user === 'ada') await new Promise((resolve) => (hold = resolve));
              },
            }),
          },
        },
      }),
      logger: quiet,
      sse: false,
      sessions: { transport: bearerTransport() },
    });
    const broker = new MemoryBroker({ logger: quiet });
    t.after(async () => {
      await rpc.close();
      broker.close();
    });
    const dead = await drain(t, broker, 'work.dead');
    const ada = rpc.sessions.create(undefined, { user: 'ada' });
    const bob = rpc.sessions.create(undefined, { user: 'bob' });
    await timers.setTimeout(5);
    const consumers = await attachConsumers(rpc, broker, {}, { tokenClients: 1 });
    t.after(() => consumers.stop());
    await broker.queue.produce('work', '{}', { headers: { authorization: `Bearer ${ada.token}` } });
    await waitFor(() => seen.length === 1);
    // Bob's token evicts Ada's client while her delivery is still in flight.
    // It used to be closed on the spot, which released her delivery: the
    // broker redelivered it, and the handler ran twice.
    await broker.queue.produce('work', '{}', { headers: { authorization: `Bearer ${bob.token}` } });
    await waitFor(() => seen.length === 2);
    assert.strictEqual(rpc.clients.size, 2, 'the evicted client is still attached while its call runs');
    hold();
    await waitFor(() => rpc.clients.size === 1, { message: 'the evicted client closes after its last call' });
    await timers.setTimeout(20);
    assert.deepStrictEqual(seen, ['ada', 'bob'], 'the delivery was acked once, never redelivered');
    assert.deepStrictEqual(dead, []);
  });

  it('should validate tokenTtl', async (t) => {
    const { broker, rpc } = boot(t, {
      jobs: { consumes: { x: procedure({ access: 'public', handler: async () => {} }) } },
    });
    for (const tokenTtl of [-1, 1.5, '60s', null]) {
      await assert.rejects(attachConsumers(rpc, broker, {}, { tokenTtl }), /tokenTtl must be a non-negative integer/);
    }
  });

  it('should not cache a token whose session did not restore as anonymous', async (t) => {
    const { rpc, broker, store, seen } = tokenWorld(t, { failGets: 1 });
    const dead = await drain(t, broker, 'work.dead');
    const ada = rpc.sessions.create(undefined, { user: 'ada' });
    await timers.setTimeout(5);
    const consumers = await attachConsumers(rpc, broker);
    t.after(() => consumers.stop());
    const headers = { authorization: `Bearer ${ada.token}` };
    // The store is down for the first restore: that delivery is refused 503
    // (dead here only because retry: false — the test below retries it). It
    // used to leave an anonymous client cached under Ada's token, refusing
    // every later delivery of hers as well.
    await broker.queue.produce('work', '{}', { headers });
    await waitFor(() => dead.length === 1);
    assert.match(dead[0].headers['x-wrpc-dead-reason'], /^503/);
    await broker.queue.produce('work', '{}', { headers });
    await waitFor(() => seen.length === 1);
    assert.deepStrictEqual(seen, ['ada']);
    assert.strictEqual(store.gets, 2, 'the second delivery went to the store again');
  });

  it('should retry a session store that could not be asked, not dead-letter it as a 403', async (t) => {
    const { rpc, broker, seen } = tokenWorld(t, { failGets: 1, retry: { attempts: 3 } });
    const dead = await drain(t, broker, 'work.dead');
    const ada = rpc.sessions.create(undefined, { user: 'ada' });
    await timers.setTimeout(5);
    const consumers = await attachConsumers(rpc, broker);
    t.after(() => consumers.stop());
    // A store blip used to read as "no session": 403, outside retryOn, and
    // the delivery went straight to the dead-letter queue.
    await broker.queue.produce('work', '{}', { headers: { authorization: `Bearer ${ada.token}` } });
    await waitFor(() => seen.length === 1);
    assert.deepStrictEqual(seen, ['ada']);
    assert.deepStrictEqual(dead, []);
  });

  it('should present a token to the store again past tokenTtl, so a logout takes effect', async (t) => {
    const { rpc, broker, store, seen, options } = tokenWorld(t, { tokenTtl: 20 });
    const dead = await drain(t, broker, 'work.dead');
    const ada = rpc.sessions.create(undefined, { user: 'ada' });
    await timers.setTimeout(5);
    const consumers = await attachConsumers(rpc, broker, {}, options);
    t.after(() => consumers.stop());
    const headers = { authorization: `Bearer ${ada.token}` };
    await broker.queue.produce('work', '{}', { headers });
    await broker.queue.produce('work', '{}', { headers });
    await waitFor(() => seen.length === 2);
    assert.strictEqual(store.gets, 1, 'within the ttl the cached client serves');
    await rpc.sessions.destroy(ada.token);
    await timers.setTimeout(25);
    // The session is gone: past the ttl the delivery restores nothing and the
    // session procedure refuses it. A cached client would have run it as Ada.
    await broker.queue.produce('work', '{}', { headers });
    await waitFor(() => dead.length === 1);
    assert.deepStrictEqual(seen, ['ada', 'ada']);
    assert.strictEqual(store.gets, 2);
  });

  it('should drop the cached client at once on forget(token)', async (t) => {
    const { rpc, broker, store, seen, options } = tokenWorld(t, { tokenTtl: 0 });
    const ada = rpc.sessions.create(undefined, { user: 'ada' });
    await timers.setTimeout(5);
    const consumers = await attachConsumers(rpc, broker, {}, options);
    t.after(() => consumers.stop());
    const value = `Bearer ${ada.token}`;
    await broker.queue.produce('work', '{}', { headers: { authorization: value } });
    await waitFor(() => seen.length === 1);
    assert.strictEqual(consumers.forget('nope'), false);
    assert.strictEqual(consumers.forget(value), true);
    await waitFor(() => rpc.clients.size === 0, { message: 'the forgotten client closed' });
    await broker.queue.produce('work', '{}', { headers: { authorization: value } });
    await waitFor(() => seen.length === 2);
    assert.strictEqual(store.gets, 2, 'the next delivery restored the session afresh');
    assert.throws(() => consumers.forget(42), /must be a string/);
  });

  it('should stop calling the binding healthy while its handlers never settle, and give the slots back on a timeout', async (t) => {
    let started = 0;
    const never = () => {
      started++;
      return new Promise(() => {});
    };
    const { broker, rpc } = boot(t, {
      jobs: {
        consumes: {
          stuck: procedure({
            access: 'public',
            consume: { prefetch: 2, stallAfter: 60, retry: fastRetry },
            handler: never,
          }),
          bounded: procedure({
            access: 'public',
            consume: { prefetch: 2, timeout: 40, retry: { attempts: 1 }, deadLetter: false },
            handler: never,
          }),
        },
      },
    });
    const handles = await attachConsumers(rpc, broker, {}, { logger: quiet });
    t.after(() => handles.stop());
    const [stuck, bounded] = ['stuck', 'bounded'];
    for (let i = 0; i < 5; i++) await broker.queue.produce(stuck, '{}');
    await waitFor(() => started === 2, 'the two slots are taken');
    assert.strictEqual(handles.healthy, true, 'busy is not stalled');
    // Both slots held by handlers that never answer: nothing more is taken,
    // and the binding used to say `healthy: true` for as long as it lasted.
    await timers.setTimeout(120);
    assert.strictEqual(started, 2);
    assert.strictEqual(handles.healthy, false, 'every slot taken for longer than stallAfter');
    // With a timeout a delivery is a 408 at its deadline, and its slot comes back.
    started = 0;
    for (let i = 0; i < 5; i++) await broker.queue.produce(bounded, '{}');
    await waitFor(() => started === 5, 'all five were taken, two at a time');
    const bad = boot(t, {
      jobs: { consumes: { x: procedure({ access: 'public', consume: { timeout: -1 }, handler: never }) } },
    });
    await assert.rejects(
      async () => attachConsumers(bad.rpc, bad.broker, {}, { logger: quiet }),
      /timeout must be a number/,
    );
  });
});

describe('attachConsumers: per-call auth', () => {
  const world = (t, serverAuth, { retry = false } = {}) => {
    const seen = [];
    const rpc = new RpcServer({
      router: defineRouter({
        acct: {
          consumes: {
            work: procedure({
              auth: { authz: { action: 'work' } },
              consume: { identity: { trust: 'token' }, retry, deadLetter: 'work.dead' },
              handler: async (ctx) => void seen.push(ctx.principal?.user ?? ctx.session.state.user),
            }),
          },
        },
      }),
      logger: quiet,
      sse: false,
      sessions: { transport: bearerTransport() },
      auth: serverAuth,
    });
    const broker = new MemoryBroker({ logger: quiet });
    t.after(async () => {
      await rpc.close();
      broker.close();
    });
    return { rpc, broker, seen };
  };

  it("should leave a binding without auth on the 3.1 check, whatever the server's auth", async (t) => {
    const { rpc, broker, seen } = world(t, { preAuthorize: async () => false });
    const dead = await drain(t, broker, 'work.dead');
    const ada = rpc.sessions.create(undefined, { user: 'ada' });
    await timers.setTimeout(5);
    await attachConsumers(rpc, broker);
    await broker.queue.produce('work', '{}', { headers: { authorization: `Bearer ${ada.token}` } });
    await waitFor(() => seen.length === 1);
    await broker.queue.produce('work', '{}');
    await waitFor(() => dead.length === 1);
    assert.match(dead[0].headers['x-wrpc-dead-reason'], /^403/);
    assert.deepStrictEqual(seen, ['ada']);
  });

  it('should hear a recheck: the next delivery is admitted as the row says now', async (t) => {
    const store = new RemoteStore();
    store.rows.set('ada', { id: 'ada', role: 'admin' });
    const seen = [];
    const rpc = new RpcServer({
      router: defineRouter({
        acct: {
          consumes: {
            work: procedure({
              consume: { identity: { trust: 'token' }, retry: false },
              handler: async (ctx) => void seen.push(ctx.principal.role),
            }),
          },
        },
      }),
      logger: quiet,
      sse: false,
      sessions: { store, transport: bearerTransport() },
      auth: { revalidate: 60_000 },
    });
    const broker = new MemoryBroker({ logger: quiet });
    t.after(async () => {
      await rpc.close();
      broker.close();
    });
    await attachConsumers(rpc, broker, {}, { auth: true });
    const headers = { authorization: 'Bearer ada' };
    await broker.queue.produce('work', '{}', { headers });
    await waitFor(() => seen.length === 1);
    store.rows.set('ada', { id: 'ada', role: 'guest' });
    assert.deepStrictEqual(await rpc.recheck({ subject: 'ada' }), { checked: 1 });
    await broker.queue.produce('work', '{}', { headers });
    await waitFor(() => seen.length === 2);
    assert.deepStrictEqual(seen, ['admin', 'guest']);
  });

  it('should retry a delivery whose right could not be asked, and not call it forbidden', async (t) => {
    let asked = 0;
    const authorize = async () => {
      if (++asked === 1) throw new Error('a database that restarts');
      return true;
    };
    const { rpc, broker, seen } = world(t, { authorize }, { retry: fastRetry });
    const dead = await drain(t, broker, 'work.dead');
    const ada = rpc.sessions.create(undefined, { user: 'ada' });
    await timers.setTimeout(5);
    await attachConsumers(rpc, broker, {}, { auth: true });
    await broker.queue.produce('work', '{}', { headers: { authorization: `Bearer ${ada.token}` } });
    await waitFor(() => seen.length === 1);
    assert.deepStrictEqual([asked, dead], [2, []]);
  });

  it('should check every delivery of a binding with auth: 401 and 403 are dead-lettered with their reason', async (t) => {
    const preAuthorize = async (ctx, principal, authz) => principal.user === 'ada' && authz.action === 'work';
    const { rpc, broker, seen } = world(t, { preAuthorize });
    const dead = await drain(t, broker, 'work.dead');
    const ada = rpc.sessions.create(undefined, { user: 'ada' });
    const bob = rpc.sessions.create(undefined, { user: 'bob' });
    await timers.setTimeout(5);
    await attachConsumers(rpc, broker, {}, { auth: true });
    await broker.queue.produce('work', '{}', { headers: { authorization: `Bearer ${ada.token}` } });
    await waitFor(() => seen.length === 1);
    await broker.queue.produce('work', '{}', { headers: { authorization: `Bearer ${bob.token}` } });
    await broker.queue.produce('work', '{}');
    await waitFor(() => dead.length === 2);
    const reasons = dead.map((delivery) => delivery.headers['x-wrpc-dead-reason']).sort();
    assert.match(reasons[0], /^401/);
    assert.match(reasons[1], /^403/);
    assert.deepStrictEqual(seen, ['ada']);
  });

  it('should refuse a binding level that sets a field of another level', async (t) => {
    const { rpc, broker } = world(t, undefined);
    await assert.rejects(
      attachConsumers(rpc, broker, {}, { auth: { authz: {} } }),
      /auth\.authz is not an option of the host level/,
    );
  });
});
