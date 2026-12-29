'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const timers = require('node:timers/promises');

const { RpcServer } = require('../../src/rpc/core.js');
const { defineRouter, procedure, WrpcClient, tracked, createEventLog, createEventStream } = require('../../index.js');
const { MemoryBroker, attachBrokerRpc, ClientBrokerTransport } = require('../../src/broker/index.js');
const { bearerTransport } = require('../../src/auth/index.js');
const { runTransportContract } = require('../client/transport-contract.js');
const { quiet, waitFor } = require('./support.js');
const { recorder } = require('../helpers/recorder.js');
const { createMetrics, point } = require('../helpers/metrics.js');
const { keepAlive } = require('../helpers/wait.js');

// Its tests await unref'd close and idle timers over a fake: see keepAlive.
keepAlive();

const onceEvent = (emitter, name) => new Promise((resolve) => emitter.once(name, resolve));

// One shared feed across every instance, as a broker-backed app would have.
const createApp = () => {
  const log = createEventLog({ size: 100, epoch: 'shared' });
  const streams = new Set();
  const push = (value) => {
    const item = tracked(log.push(value), value);
    for (const stream of streams) stream.push(item);
  };
  const router = defineRouter({
    calc: {
      add: procedure({ access: 'public', handler: async (_ctx, { a, b }) => a + b }),
      who: procedure({
        access: 'public',
        handler: async (ctx) => ({
          instance: ctx.server.instanceId,
          session: ctx.session?.state ? { ...ctx.session.state } : null,
          kind: ctx.client.transportKind,
          tenant: ctx.meta.headers['x-tenant'] ?? null,
        }),
      }),
      notify: procedure({
        access: 'public',
        handler: async (ctx, { text }) => void ctx.client.sendEvent('calc/note', { text }),
      }),
      slow: procedure({
        access: 'public',
        handler: async (ctx) => {
          await timers.setTimeout(200, undefined, { signal: ctx.signal }).catch(() => {});
          return 'late';
        },
      }),
      feed: procedure.subscription({
        access: 'public',
        handler: async function* (_ctx, _args, { lastEventId, signal }) {
          for (const item of log.since(lastEventId) ?? []) yield item;
          const stream = createEventStream({ signal });
          streams.add(stream);
          try {
            yield* stream;
          } finally {
            streams.delete(stream);
          }
        },
      }),
      readUpload: procedure({
        access: 'public',
        handler: async (ctx, { id }) => {
          let total = 0;
          for await (const chunk of ctx.client.getStream(id)) total += chunk.length;
          return total;
        },
      }),
      download: procedure({
        access: 'public',
        handler: async (ctx, { size }) => {
          const stream = ctx.client.createStream('blob', size);
          queueMicrotask(() => {
            stream.write(new Uint8Array(size).fill(3));
            stream.end();
          });
          return { id: stream.id };
        },
      }),
      mine: procedure({ handler: async (ctx) => ({ ...ctx.session.state }) }),
    },
  });
  return { router, push, streams };
};

const instance = async (t, broker, app, options = {}) => {
  const rpc = new RpcServer({ router: app.router, logger: quiet, sse: false, ...options.rpc });
  const handle = await attachBrokerRpc(rpc, broker, { service: 'calc', logger: quiet, ...options.attach });
  t.after(async () => {
    await handle.stop();
    await rpc.close();
  });
  return { rpc, handle };
};

const connect = async (t, broker, options = {}) => {
  const client = await WrpcClient.connect('broker://calc', {
    transport: ClientBrokerTransport,
    broker,
    heartbeat: false,
    reconnect: false,
    callTimeout: 2000,
    connectTimeout: 1000,
    ...options,
  });
  t.after(() => client.close());
  await client.load('calc');
  return client;
};

// Every warn and debug line the binding writes, for the capacity asserts.
const recording = () => {
  const entries = [];
  const logger = {
    log() {},
    info() {},
    error() {},
    debug: (entry) => entries.push({ level: 'debug', ...entry }),
    warn: (entry) => entries.push({ level: 'warn', ...entry }),
    child: () => logger,
  };
  return { logger, entries };
};

describe('ClientBrokerTransport', () => {
  runTransportContract('broker', ClientBrokerTransport);

  it('should be called broker where a transport is named', () => {
    assert.strictEqual(ClientBrokerTransport.kind, 'broker');
  });
});

describe('broker rpc', () => {
  describe('stateless', () => {
    it('should answer any call from any instance, restore a session from headers, and keep no affinity', async (t) => {
      const broker = new MemoryBroker({ logger: quiet });
      t.after(() => broker.close());
      const app = createApp();
      const sessions = { transport: bearerTransport() };
      const a = await instance(t, broker, app, { rpc: { sessions } });
      const b = await instance(t, broker, app, { rpc: { sessions } });
      assert.strictEqual(a.handle.address, 'wrpc.calc');
      const token = a.rpc.sessions.create(undefined, { user: 'ada' }).token;
      b.rpc.sessions.store.set(token, { user: 'ada' });
      await timers.setTimeout(5);
      const client = await connect(t, broker, {
        headers: { authorization: `Bearer ${token}`, 'x-tenant': 't1', 'wrpc-kind': 'forged' },
      });
      assert.strictEqual(await client.api.calc.add({ a: 2, b: 3 }), 5);
      const answers = [];
      for (let i = 0; i < 8; i++) answers.push(await client.api.calc.who({}));
      assert.deepStrictEqual(
        new Set(answers.map((answer) => answer.instance)),
        new Set([a.rpc.instanceId, b.rpc.instanceId]),
      );
      assert.deepStrictEqual(answers[0].session, { user: 'ada' });
      assert.strictEqual(answers[0].tenant, 't1');
      assert.strictEqual(answers[0].kind, 'http');
      assert.deepStrictEqual(await client.api.calc.mine({}), { user: 'ada' });
      // Request/response: a subscription is refused like on plain HTTP.
      const errors = [];
      client.api.calc.feed.subscribe({}, { onError: (error) => errors.push(error) });
      await waitFor(() => errors.length === 1);
      assert.strictEqual(errors[0].code, 400);
      assert.strictEqual(a.handle.sessions + b.handle.sessions, 0);
    });

    it('should fail the call with 503 at once when nobody serves the address', async (t) => {
      const broker = new MemoryBroker({ logger: quiet });
      t.after(() => broker.close());
      const app = createApp();
      const { handle } = await instance(t, broker, app);
      const client = await connect(t, broker);
      await handle.stop();
      const started = Date.now();
      await assert.rejects(client.api.calc.add({ a: 1, b: 1 }), (error) => error.code === 503);
      assert.ok(Date.now() - started < 500);
    });
  });

  describe('session', () => {
    it('should carry calls, server events, subscriptions and streams over one instance', async (t) => {
      const broker = new MemoryBroker({ logger: quiet });
      t.after(() => broker.close());
      const app = createApp();
      const a = await instance(t, broker, app);
      const client = await connect(t, broker, { mode: 'session', headers: { 'x-tenant': 't9' } });
      assert.strictEqual(a.handle.sessions, 1);
      assert.strictEqual(await client.api.calc.add({ a: 20, b: 22 }), 42);
      const who = await client.api.calc.who({});
      assert.deepStrictEqual([who.instance, who.kind, who.tenant], [a.rpc.instanceId, 'broker', 't9']);
      // A server-initiated event.
      const notes = [];
      client.api.calc.on('note', (data) => notes.push(data));
      await client.api.calc.notify({ text: 'hi' });
      await waitFor(() => notes.length === 1);
      assert.deepStrictEqual(notes, [{ text: 'hi' }]);
      // A subscription.
      const values = [];
      client.api.calc.feed.subscribe({}, { onData: (value) => values.push(value) });
      await waitFor(() => app.streams.size === 1);
      app.push('one');
      app.push('two');
      await waitFor(() => values.length === 2);
      // Binary streams both ways.
      const size = 256 * 1024;
      const upload = client.createStream('blob', size);
      const total = client.api.calc.readUpload({ id: upload.id });
      for (let offset = 0; offset < size; offset += 32 * 1024) upload.write(new Uint8Array(32 * 1024).fill(1));
      upload.end();
      assert.strictEqual(await total, size);
      const { id } = await client.api.calc.download({ size: 64 * 1024 });
      let received = 0;
      for await (const chunk of client.getStream(id)) received += chunk.length;
      assert.strictEqual(received, 64 * 1024);
      // Cancellation reaches the server.
      const controller = new AbortController();
      const slow =
        client.api.calc.slow.withOptions?.({ signal: controller.signal })?.({}) ??
        client.call('calc/slow', {}, { signal: controller.signal });
      controller.abort();
      await assert.rejects(slow);
    });

    it('should reconnect to another instance when it loses its own, and resume the subscription', async (t) => {
      const broker = new MemoryBroker({ logger: quiet });
      t.after(() => broker.close());
      const app = createApp();
      const first = await instance(t, broker, app);
      const client = await connect(t, broker, {
        mode: 'session',
        reconnect: { minDelay: 5, maxDelay: 20, jitter: false },
      });
      const values = [];
      const handle = client.api.calc.feed.subscribe({}, { onData: (value) => values.push(value) });
      await waitFor(() => app.streams.size === 1);
      app.push('before');
      await waitFor(() => values.length === 1);
      const second = await instance(t, broker, app);
      const reconnected = onceEvent(client, 'reconnect');
      // The first instance goes away: its sessions are told goodbye.
      await first.handle.stop();
      await first.rpc.close();
      app.push('while away');
      await reconnected;
      await waitFor(() => second.handle.sessions === 1);
      app.push('after');
      await waitFor(() => values.length === 3);
      assert.deepStrictEqual(values, ['before', 'while away', 'after']);
      assert.match(handle.lastEventId, /^shared\./);
    });

    it('should end the session on a frame gap on either side', async (t) => {
      const broker = new MemoryBroker({ logger: quiet });
      t.after(() => broker.close());
      const app = createApp();
      let dropServerFrame = false;
      let dropClientFrame = false;
      // A lossy broker: drops the next data frame in one direction.
      const lossy = {
        name: 'lossy',
        close() {},
        direct: {
          inbox: () => broker.direct.inbox(),
          listen: (...args) => broker.direct.listen(...args),
          send: (address, body, options) => {
            const kind = options?.headers?.['wrpc-kind'];
            const fromServer = options?.replyTo === undefined;
            if (kind === 'packet' && fromServer && dropServerFrame) {
              dropServerFrame = false;
              return Promise.resolve();
            }
            if (kind === 'packet' && !fromServer && dropClientFrame) {
              dropClientFrame = false;
              return Promise.resolve();
            }
            return broker.direct.send(address, body, options);
          },
        },
      };
      const log = recorder();
      const metrics = createMetrics();
      const a = await instance(t, lossy, app, {
        rpc: { logger: log.writer, telemetry: { meter: metrics.meter } },
        attach: { logger: log.writer },
      });
      const client = await connect(t, lossy, { mode: 'session' });
      // Server -> client: the dropped answer is noticed at the next frame.
      dropServerFrame = true;
      const lost = client.api.calc.add({ a: 1, b: 1 }).catch((error) => error);
      const closed = onceEvent(client, 'close');
      await client.call('calc/add', { a: 2, b: 2 }).catch(() => {});
      await closed;
      assert.strictEqual((await lost).code, 503);
      await waitFor(() => a.handle.sessions === 0);

      // Client -> server: the server notices, ends the session and says bye.
      const again = await connect(t, lossy, { mode: 'session' });
      await waitFor(() => a.handle.sessions === 1);
      dropClientFrame = true;
      const byeClose = onceEvent(again, 'close');
      void again.call('calc/add', { a: 1, b: 1 }).catch(() => {});
      void again.call('calc/add', { a: 1, b: 1 }).catch(() => {});
      await byeClose;
      await waitFor(() => a.handle.sessions === 0);
      // The broker lost a frame both times, and both are a WARN on the server.
      // The first it could not see for itself — the frame was lost on ITS way
      // out — and knows only because the client's goodbye said why; the second
      // it saw in the sequence, and names the numbers.
      const ends = log.all('broker.rpc.session.end');
      assert.deepStrictEqual(
        ends.map((e) => [e.level, e.reason.split(':')[0]]),
        [
          ['warn', 'the client saw a gap'],
          ['warn', 'sequence gap'],
        ],
      );
      // And on a graph, by a closed set of reasons — never the numbers.
      const collected = await metrics.collect();
      const reason = (value) =>
        point(collected, 'wrpc.broker.rpc.session.ends', (attributes) => attributes['wrpc.broker.reason'] === value)
          ?.value;
      assert.deepStrictEqual([reason('peer_gap'), reason('gap'), reason('bye')], [1, 1, undefined]);
      // A client that simply leaves is a routine end.
      const leaving = await connect(t, lossy, { mode: 'session' });
      await waitFor(() => a.handle.sessions === 1);
      leaving.close();
      await waitFor(() => a.handle.sessions === 0);
      assert.deepStrictEqual(log.all('broker.rpc.session.end').map((e) => [e.level, e.reason])[2], ['debug', 'bye']);
    });

    it('should end a silent client after idleTimeout, and answer a frame for a lost session with a bye', async (t) => {
      const broker = new MemoryBroker({ logger: quiet });
      t.after(() => broker.close());
      const app = createApp();
      const log = recorder();
      const a = await instance(t, broker, app, {
        rpc: { logger: log.writer },
        attach: { idleTimeout: 150, logger: log.writer },
      });
      const client = await connect(t, broker, { mode: 'session' });
      assert.strictEqual(a.handle.sessions, 1);
      const closed = onceEvent(client, 'close');
      await closed;
      assert.strictEqual(a.handle.sessions, 0);
      // A client that went quiet: info, with the reason and a fingerprint.
      const idled = log.find('broker.rpc.session.end');
      assert.deepStrictEqual([idled.level, idled.reason], ['info', 'idle']);
      assert.match(idled.session, /^[0-9a-f]{12}$/);

      // A frame for a session the instance does not hold is answered with a bye.
      const inbox = broker.direct.inbox();
      const replies = [];
      await broker.direct.listen(inbox, (message) => replies.push(message));
      const frame = { headers: { 'wrpc-kind': 'packet', 'wrpc-seq': '1' }, correlationId: 'ghost', replyTo: inbox };
      await broker.direct.send(a.handle.inbox, '{"type":"ping"}', frame);
      // ...but a bye for an unknown session, or one without replyTo, is not.
      await broker.direct.send(a.handle.inbox, '', {
        headers: { 'wrpc-kind': 'bye' },
        correlationId: 'ghost',
        replyTo: inbox,
      });
      await broker.direct.send(a.handle.inbox, '{}', { headers: { 'wrpc-kind': 'packet' }, correlationId: 'ghost' });
      await broker.direct.send(a.handle.inbox, '{}', { headers: { 'wrpc-kind': 'packet' } });
      // Malformed service messages are ignored: no replyTo, no correlation, an unknown kind.
      await broker.direct.send(a.handle.address, '{}', { headers: { 'wrpc-kind': 'request' } });
      await broker.direct.send(a.handle.address, '', { headers: { 'wrpc-kind': 'hello' }, replyTo: inbox });
      await broker.direct.send(a.handle.address, '', { headers: { 'wrpc-kind': 'mystery' }, replyTo: inbox });
      await waitFor(() => replies.length === 1);
      await timers.setTimeout(20);
      assert.strictEqual(replies.length, 1);
      assert.deepStrictEqual(
        [replies[0].headers['wrpc-kind'], replies[0].headers['wrpc-reason'], replies[0].correlationId],
        ['bye', 'unknown session', 'ghost'],
      );
      // The unknown session is a debug line — any participant can send those in
      // a loop — carrying a fingerprint, never the id.
      const unknown = log.all('broker.rpc.session.unknown');
      assert.strictEqual(unknown.length, 1);
      assert.strictEqual(unknown[0].level, 'debug');
      assert.match(unknown[0].session, /^[0-9a-f]{12}$/);
      assert.ok(!JSON.stringify(unknown).includes('ghost'));
    });

    it('should replace the session on a repeated hello, and say goodbye when the server stops', async (t) => {
      const broker = new MemoryBroker({ logger: quiet });
      t.after(() => broker.close());
      const app = createApp();
      const a = await instance(t, broker, app);
      const inbox = broker.direct.inbox();
      const replies = [];
      await broker.direct.listen(inbox, (message) => replies.push(message));
      const hello = { headers: { 'wrpc-kind': 'hello' }, correlationId: 'same', replyTo: inbox };
      await broker.direct.send(a.handle.address, '', hello);
      await broker.direct.send(a.handle.address, '', hello);
      await waitFor(() => replies.length === 2);
      assert.strictEqual(a.handle.sessions, 1);
      const client = await connect(t, broker, { mode: 'session' });
      const closed = onceEvent(client, 'close');
      await a.handle.stop();
      await closed;
      assert.strictEqual(a.handle.sessions, 0);
    });

    it('should stop taking new sessions while draining, and say goodbye on close to the ones it holds', async (t) => {
      const broker = new MemoryBroker({ logger: quiet });
      t.after(() => broker.close());
      const app = createApp();
      const a = await instance(t, broker, app);
      const held = await connect(t, broker, { mode: 'session' });
      const draining = a.rpc.drain(50);
      const b = await instance(t, broker, app);
      const fresh = await connect(t, broker, { mode: 'session' });
      assert.strictEqual(b.handle.sessions, 1);
      assert.strictEqual(a.handle.sessions, 1);
      // The held session still answers (calls get 503 while draining, but it is alive).
      await assert.rejects(held.api.calc.add({ a: 1, b: 1 }), (error) => error.code === 503);
      await draining;
      const closed = onceEvent(held, 'close');
      await a.rpc.close();
      await closed;
      assert.strictEqual(a.handle.healthy, false);
      assert.strictEqual(await fresh.api.calc.add({ a: 1, b: 2 }), 3);
    });

    it('should refuse a handshake with nobody listening (503) or with an instance that has sessions disabled', async (t) => {
      const broker = new MemoryBroker({ logger: quiet });
      t.after(() => broker.close());
      const app = createApp();
      // Nobody listening at all.
      await assert.rejects(
        WrpcClient.connect('broker://calc', {
          transport: ClientBrokerTransport,
          broker,
          mode: 'session',
          reconnect: false,
          heartbeat: false,
        }),
        (error) => error.code === 503,
      );
      // An instance that serves stateless calls only.
      await instance(t, broker, app, { attach: { sessions: false } });
      await assert.rejects(
        WrpcClient.connect('broker://calc', {
          transport: ClientBrokerTransport,
          broker,
          mode: 'session',
          reconnect: false,
          heartbeat: false,
          connectTimeout: 500,
        }),
        /Session ended: sessions disabled/,
      );
      const stateless = await connect(t, broker);
      assert.strictEqual(await stateless.api.calc.add({ a: 1, b: 1 }), 2);
    });

    // A broker session is a carrier of binary streams like the others, and what
    // a receiver says of a stream crosses it like any packet. It has no socket
    // to pause either: a reader that falls behind is held to `maxStreamBuffer`.
    it('should stop a stream on the sender when its reader lets go, and fail one too far ahead of its reader', async (t) => {
      const broker = new MemoryBroker({ logger: quiet });
      t.after(() => broker.close());
      let release;
      const stalled = new Promise((resolve) => {
        release = resolve;
      });
      const router = defineRouter({
        calc: {
          refuse: procedure({
            access: 'public',
            handler: async (ctx, { id }) => {
              await ctx.client.getStream(id).terminate('Quota exceeded', 413);
              return ctx.client.paced;
            },
          }),
          held: procedure({ access: 'public', handler: async (ctx) => ctx.client.streams.size }),
          stall: procedure({
            access: 'public',
            handler: async (ctx, { id }) => {
              let stored = 0;
              for await (const chunk of ctx.client.getStream(id)) {
                stored += chunk.length;
                if (stored === chunk.length) await stalled;
              }
              return stored;
            },
          }),
        },
      });
      await instance(t, broker, { router }, { rpc: { maxStreamBuffer: 1024 * 1024 } });
      const client = await connect(t, broker, { mode: 'session' });
      client.on('error', () => {});
      const refused = client.createStream('blob', 8 * 1024 * 1024);
      refused.write(new Uint8Array(64 * 1024));
      // Nothing under a broker session can hold its peer back.
      assert.strictEqual(await client.api.calc.refuse({ id: refused.id }), false);
      await waitFor(() => refused.closed, 'the sender of a refused upload was never told');
      assert.deepStrictEqual([refused.error.code, refused.error.message], [413, 'Quota exceeded']);
      await waitFor(async () => (await client.api.calc.held({})) === 0, 'the server kept a stream both ends gave up');
      const upload = client.createStream('big', 4 * 1024 * 1024);
      const answer = client.api.calc.stall({ id: upload.id }).then(
        (value) => ({ value }),
        (error) => ({ code: error.code }),
      );
      await upload.writeAll(new Uint8Array(4 * 1024 * 1024));
      upload.end();
      // A round trip: every frame of the upload has been dispatched by now.
      await client.api.calc.held({});
      release();
      assert.deepStrictEqual(
        await answer,
        { code: 413 },
        'four megabytes ran past a one-megabyte cap, or went missing',
      );
    });
  });

  describe('binding', () => {
    it('should take healthy from the listeners’ own word, where an adapter gives one', async (t) => {
      const memory = new MemoryBroker({ logger: quiet });
      t.after(() => memory.close());
      // A direct capability whose listeners report their health, as the Redis,
      // NATS and AMQP adapters do (`stop.healthy`); the memory broker reports
      // none, and none reads as healthy.
      const state = new Map();
      const direct = {
        inbox: () => memory.direct.inbox(),
        send: (...args) => memory.direct.send(...args),
        listen: async (address, onMessage, options) => {
          const stop = await memory.direct.listen(address, onMessage, options);
          const kind = options?.group ? 'service' : 'inbox';
          state.set(kind, true);
          return Object.defineProperty(stop, 'healthy', { get: () => state.get(kind), enumerable: true });
        },
      };
      const app = createApp();
      const plain = await instance(t, memory, app);
      assert.strictEqual(plain.handle.healthy, true, 'an adapter that cannot tell is healthy');
      const { handle } = await instance(t, { name: 'reporting', direct, close: async () => {} }, app);
      assert.strictEqual(handle.healthy, true);
      state.set('service', false);
      assert.strictEqual(handle.healthy, false, 'the service address is deaf: no request reaches this instance');
      state.set('service', true);
      state.set('inbox', false);
      assert.strictEqual(handle.healthy, false, 'the inbox is deaf: no session frame does');
      state.set('inbox', true);
      assert.strictEqual(handle.healthy, true, 'and back, as the listener recovers');
      await handle.stop();
      assert.strictEqual(handle.healthy, false);
    });
  });

  it('should validate its options', async (t) => {
    const broker = new MemoryBroker({ logger: quiet });
    t.after(() => broker.close());
    const rpc = new RpcServer({ router: createApp().router, logger: quiet, sse: false });
    t.after(() => rpc.close());
    await assert.rejects(attachBrokerRpc(rpc, broker, {}), /service must be a non-empty string/);
    await assert.rejects(attachBrokerRpc(rpc, broker, { address: '' }), /address must be a non-empty string/);
    await assert.rejects(attachBrokerRpc(rpc, broker, { service: 's', idleTimeout: 0 }), /idleTimeout/);
    await assert.rejects(attachBrokerRpc(rpc, broker, { service: 's', highWaterMark: 0 }), /highWaterMark/);
    await assert.rejects(
      attachBrokerRpc(rpc, { name: 'k', close() {}, queue: broker.queue }, { service: 's' }),
      /no 'direct'/,
    );
    await assert.rejects(attachBrokerRpc({}, broker, { service: 's' }), /Server or an RpcServer/);
    const custom = await attachBrokerRpc(rpc, broker.direct, { address: 'custom.address' });
    assert.strictEqual(custom.address, 'custom.address');
    await custom.stop();
    await custom.stop();
    await assert.rejects(
      WrpcClient.connect('broker://calc', {
        transport: ClientBrokerTransport,
        broker,
        mode: 'duplex',
        reconnect: false,
      }),
      /mode must be 'stateless' or 'session'/,
    );
    await assert.rejects(
      WrpcClient.connect('not-a-broker-url', { transport: ClientBrokerTransport, broker, reconnect: false }),
      /service must be a non-empty string/,
    );
  });

  it('should apply backpressure on a slow broker, both halves', async (t) => {
    const broker = new MemoryBroker({ logger: quiet });
    t.after(() => broker.close());
    let release = null;
    let gate = Promise.resolve();
    const slow = {
      name: 'slow',
      close() {},
      direct: {
        inbox: () => broker.direct.inbox(),
        listen: (...args) => broker.direct.listen(...args),
        send: async (...args) => {
          await gate;
          return broker.direct.send(...args);
        },
      },
    };
    const app = createApp();
    const a = await instance(t, slow, app, { attach: { highWaterMark: 2 } });
    const client = await connect(t, slow, { mode: 'session' });
    // Server half, driven directly against a gated broker.
    gate = new Promise((resolve) => (release = resolve));
    const { BrokerSessionTransport } = require('../../src/broker/rpc/server.js');
    const session = new BrokerSessionTransport({
      direct: slow.direct,
      peer: '_nowhere',
      session: 's',
      highWaterMark: 2,
      onFailure: () => {},
    });
    assert.strictEqual(session.write('a'), true);
    assert.strictEqual(session.write('b'), false);
    const drained = onceEvent(session, 'drain');
    release();
    await drained;
    session.close();
    assert.strictEqual(session.write('c'), false);
    assert.strictEqual(session.closed, true);
    assert.ok(a.handle.healthy);

    // Client half: the same gate, the transport's write reports the pressure.
    const clientTransport = new ClientBrokerTransport('broker://calc');
    await clientTransport.open({ broker: slow, mode: 'session' });
    t.after(() => clientTransport.close());
    gate = new Promise((resolve) => (release = resolve));
    const frames = [clientTransport.write('{"type":"ping"}')];
    for (let i = 0; i < 1024; i++) frames.push(clientTransport.write('{"type":"ping"}'));
    assert.strictEqual(frames[0], true);
    assert.strictEqual(frames.at(-1), false);
    const clientDrained = onceEvent(clientTransport, 'drain');
    release();
    await clientDrained;
    assert.ok(client.active);
  });

  it('should cap the sessions one instance holds with maxSessions, and report the refusals once per sweep', async (t) => {
    const broker = new MemoryBroker({ logger: quiet });
    t.after(() => broker.close());
    const app = createApp();
    const { logger, entries } = recording();
    const a = await instance(t, broker, app, { attach: { maxSessions: 1, idleTimeout: 150, logger } });
    const held = await connect(t, broker, { mode: 'session' });
    assert.strictEqual(await held.api.calc.add({ a: 1, b: 1 }), 2);
    for (let i = 0; i < 3; i++) {
      await assert.rejects(
        WrpcClient.connect('broker://calc', {
          transport: ClientBrokerTransport,
          broker,
          mode: 'session',
          reconnect: false,
          heartbeat: false,
          connectTimeout: 500,
        }),
        /Session ended: too many sessions/,
      );
    }
    assert.strictEqual(a.handle.sessions, 1, 'the held session is untouched');
    await waitFor(() => entries.some((entry) => entry.event === 'broker.rpc.capacity'));
    const capacity = entries.filter((entry) => entry.event === 'broker.rpc.capacity');
    assert.deepStrictEqual(
      capacity.map((entry) => [entry.level, entry.refused, entry.sessions, entry.max]),
      [['warn', 3, 1, 1]],
      'one line for the three refusals',
    );
    // Stateless requests are not sessions: the cap does not touch them.
    const stateless = await connect(t, broker);
    assert.strictEqual(await stateless.api.calc.add({ a: 2, b: 2 }), 4);
    // 0 lifts the cap; a bad value is refused.
    const rpc = new RpcServer({ router: app.router, logger: quiet, sse: false });
    t.after(() => rpc.close());
    await assert.rejects(attachBrokerRpc(rpc, broker, { service: 'x', maxSessions: -1 }), /maxSessions/);
    await assert.rejects(attachBrokerRpc(rpc, broker, { service: 'x', maxSessions: 1.5 }), /maxSessions/);
    const unlimited = await attachBrokerRpc(rpc, broker, { service: 'x', maxSessions: 0, logger: quiet });
    await unlimited.stop();
  });

  it('should not let a hello naming a live session, or coming from another inbox, take it over', async (t) => {
    const broker = new MemoryBroker({ logger: quiet });
    t.after(() => broker.close());
    const app = createApp();
    const { logger, entries } = recording();
    const a = await instance(t, broker, app, { attach: { logger } });
    const mine = broker.direct.inbox();
    const replies = [];
    await broker.direct.listen(mine, (message) => replies.push(message));
    const theirs = broker.direct.inbox();
    const stolen = [];
    await broker.direct.listen(theirs, (message) => stolen.push(message));
    const hello = { headers: { 'wrpc-kind': 'hello' }, correlationId: 'live', replyTo: mine };
    await broker.direct.send(a.handle.address, '', hello);
    await waitFor(() => replies.length === 1);
    const instanceInbox = replies[0].headers['wrpc-inbox'];
    // The session gets going: one frame, answered.
    const call = JSON.stringify({ type: 'call', id: 'c1', method: 'calc/add', args: { a: 2, b: 3 } });
    await broker.direct.send(instanceInbox, call, {
      headers: { 'wrpc-kind': 'packet', 'wrpc-seq': '1' },
      correlationId: 'live',
      replyTo: mine,
    });
    await waitFor(() => replies.length === 2);
    assert.match(String(replies[1].body), /"result":5/);
    // A stray hello from the session's own client, and one from a sender who
    // guessed the id: neither is answered, and the session stays as it was —
    // the next frame in sequence is still served.
    await broker.direct.send(a.handle.address, '', hello);
    await broker.direct.send(a.handle.address, '', { ...hello, replyTo: theirs });
    await timers.setTimeout(30);
    assert.strictEqual(replies.length, 2, 'no second welcome');
    assert.deepStrictEqual(stolen, [], 'the guesser hears nothing');
    assert.strictEqual(a.handle.sessions, 1);
    await broker.direct.send(instanceInbox, call.replace('c1', 'c2'), {
      headers: { 'wrpc-kind': 'packet', 'wrpc-seq': '2' },
      correlationId: 'live',
      replyTo: mine,
    });
    await waitFor(() => replies.length === 3);
    assert.match(String(replies[2].body), /"result":5/);
    assert.deepStrictEqual(
      entries.filter((entry) => entry.event === 'broker.rpc.hello.duplicate').map((entry) => [entry.level, entry.live]),
      [
        ['debug', true],
        ['debug', true],
      ],
    );
    // A session that never got going (no frame yet), from another inbox: ignored too.
    await broker.direct.send(a.handle.address, '', { ...hello, correlationId: 'fresh' });
    await waitFor(() => replies.length === 4);
    await broker.direct.send(a.handle.address, '', { ...hello, correlationId: 'fresh', replyTo: theirs });
    await timers.setTimeout(30);
    assert.deepStrictEqual(stolen, []);
    assert.strictEqual(a.handle.sessions, 2);
  });

  it('should treat a session id as a credential — logs and the transport source carry a fingerprint of it', async (t) => {
    const broker = new MemoryBroker({ logger: quiet });
    t.after(() => broker.close());
    const entries = [];
    const logger = {
      level: 'debug',
      info: (e) => entries.push(e),
      warn: (e) => entries.push(e),
      error: (e) => entries.push(e),
      debug: (e) => entries.push(e),
      child: () => logger,
    };
    await instance(t, broker, createApp(), { rpc: { logger }, attach: { logger } });
    const client = await connect(t, broker, { mode: 'session' });
    assert.strictEqual(await client.api.calc.add({ a: 1, b: 2 }), 3);
    // The transport's source — every log line and span of that client — is
    // the fingerprint, never the id.
    const { BrokerSessionTransport } = require('../../src/broker/rpc/server.js');
    const { fingerprint } = require('../../src/broker/ids.js');
    const transport = new BrokerSessionTransport({
      direct: broker.direct,
      peer: 'inbox',
      session: 'session-secret',
      highWaterMark: 1 << 20,
      onFailure() {},
    });
    assert.strictEqual(transport.source, `broker:${fingerprint('session-secret')}`);
    assert.match(fingerprint('session-secret'), /^[0-9a-f]{12}$/);
    assert.ok(!transport.source.includes('session-secret'));
    await client.close();
    await waitFor(() => entries.some((e) => e.event === 'broker.rpc.session.end'));
    for (const entry of entries) {
      if (entry.session !== undefined) {
        assert.match(entry.session, /^[0-9a-f]{12}$/, `${entry.event} carries a fingerprint`);
      }
    }
  });

  it('should negotiate the revision — a frame only to a side that said it reads them', async (t) => {
    const app = {
      router: defineRouter({
        b: {
          echo: procedure({
            access: 'public',
            handler: async (_ctx, { blob }) => ({ kind: blob.constructor.name, blob: Uint8Array.of(7, 8) }),
          }),
        },
      }),
    };
    // Two ends whose `attachments` disagreed sent each other frames the other
    // refused unread: every such call was a 408. `wrpc-version` on the hello
    // and the welcome settles a session. A stateless request is revision 1
    // both ways — its body is read as text, its answer is JSON — and used to
    // send a frame anyway, a 408 even between two ends that both read them.
    for (const [label, mode, rpc, client, expected] of [
      ['session, both read frames', 'session', {}, {}, { revision: 2, kind: 'Uint8Array', framed: true }],
      ['session, the service reads none', 'session', { attachments: false }, {}, { revision: 1, kind: 'Object' }],
      ['session, the client reads none', 'session', {}, { attachments: false }, { revision: 1, kind: 'Object' }],
      ['stateless, both read frames', 'stateless', {}, {}, { revision: 1, kind: 'Object' }],
      ['stateless, the service reads none', 'stateless', { attachments: false }, {}, { revision: 1, kind: 'Object' }],
    ]) {
      const broker = new MemoryBroker();
      await instance(t, broker, app, { rpc });
      const peer = await WrpcClient.connect('broker://calc', {
        transport: ClientBrokerTransport,
        broker,
        mode,
        heartbeat: false,
        reconnect: false,
        callTimeout: 2000,
        connectTimeout: 1000,
        ...client,
      });
      t.after(() => peer.close());
      await peer.load('b');
      const answer = await peer.api.b.echo({ blob: Uint8Array.of(1, 2) });
      assert.strictEqual(peer.revision, expected.revision, label);
      assert.strictEqual(answer.kind, expected.kind, `${label}: what the service was sent`);
      if (expected.framed) assert.ok(answer.blob instanceof Uint8Array, label);
      else assert.deepStrictEqual(answer.blob, { 0: 7, 1: 8 }, label);
    }
  });
});
