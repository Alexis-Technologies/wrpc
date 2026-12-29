'use strict';

// The inside of a thread — what serveWorker() is given, what a handler finds
// — looked at from this one: a group of one that needs no thread.

const { after, before, describe, it } = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const { pathToFileURL } = require('node:url');
const { MessageChannel } = require('node:worker_threads');

const otelApi = require('@opentelemetry/api');
const { BasicTracerProvider, InMemorySpanExporter, SimpleSpanProcessor } = require('@opentelemetry/sdk-trace-base');
const { AsyncLocalStorageContextManager } = require('@opentelemetry/context-async-hooks');
const { W3CTraceContextPropagator } = require('@opentelemetry/core');

const { createWorkers, serveWorker, ClientWorkerTransport } = require('../../src/worker/index.js');
const { RemoteWorkers } = require('../../src/worker/remote.js');
const { Link, Moved } = require('../../src/worker/link.js');
const JOB = require('../../src/worker/job.js');
const { connect, defineRouter, procedure, RpcServer } = require('../../index.js');
const { bootServer, connectClient } = require('../helpers/server.js');
const { waitFor } = require('../helpers/wait.js');
const { recorder } = require('../helpers/recorder.js');
const { quiet } = require('../broker/support.js');

const EXPORTS = path.join(__dirname, 'fixtures', 'exports.js');
const noop = () => {};
const work = (handler, options = {}) => procedure({ access: 'public', worker: true, handler, ...options });

const start = async (t, given, options = {}) => {
  const workers = createWorkers({ here: serveWorker(given) }, { logger: false, ...options });
  t.after(() => workers.close());
  await workers.start();
  return workers;
};

// A server whose handlers marked `worker` run in a group of this thread.
const boot = async (t, router, { client: options, ...given } = {}) => {
  const workers = await start(t, { router, logger: false, ...given.host });
  const { url, server } = await bootServer(t, { router, workers, ...given.server });
  const client = await connectClient(t, url, { logger: false, ...options });
  return { workers, client, server, url };
};

describe('what a thread is told to serve', () => {
  const router = defineRouter({ a: { b: procedure({ access: 'public', handler: async () => 1 }) } });

  it('should refuse what it can do nothing with, and say so as it starts', async (t) => {
    for (const given of [null, undefined, 7, {}, { rpc: {} }]) {
      assert.throws(() => serveWorker(given), { name: 'ConfigError', message: /give it \{ router \}/ });
    }
    const failing = (given, message) => assert.rejects(start(t, given), { name: 'WorkerError', message });
    await failing(() => null, /options, or something with listen\(\) and close\(\), are required/);
    await failing({ router, onStop: 7 }, /onStop must be a function/);
    await failing({ router, bakend: 1, logger: false }, /unknown option 'bakend'/);
    await failing(async () => {
      throw new RangeError('no database');
    }, /no database/);
  });

  it('should close what is its own, and leave a core it was handed', async (t) => {
    const rpc = new RpcServer({ router, logger: false });
    t.after(() => rpc.close());
    const stopped = [];
    const workers = await start(t, { rpc, onStop: () => void stopped.push('given') });
    assert.strictEqual(await workers.pool('here').run('a/b'), 1);
    await workers.close();
    assert.deepStrictEqual(stopped, ['given']);
    assert.strictEqual(rpc.draining, false);
    const own = await start(t, () => ({ router, logger: false, onStop: () => void stopped.push('own') }));
    await own.close({ drain: 10 });
    assert.deepStrictEqual(stopped, ['given', 'own']);
  });

  it('should tell a client that a server without a core cannot answer it', async (t) => {
    const calls = [];
    const bare = { listen: () => void calls.push('listen'), close: ({ drain }) => void calls.push(drain) };
    const workers = await start(t, () => bare);
    const connecting = connect('worker://here', { transport: ClientWorkerTransport, workers, reconnect: false });
    await assert.rejects(connecting, { message: /the worker group 'here' has no router/i });
    await assert.rejects(workers.pool('here').run('a/b'), { message: /./ });
    await workers.close({ drain: 5 });
    assert.deepStrictEqual(calls, ['listen', 5]);
  });

  it('should serve nothing it does not know', async (t) => {
    const { port1, port2 } = new MessageChannel();
    serveWorker({ router, logger: false }).attach(port2);
    const link = new Link(port1, { isOwner: true, logger: false });
    t.after(() => link.close());
    const init = { group: 'x', slot: 0, groups: ['x'], fallback: 'x', instanceId: 'x', store: {} };
    await link.request('load', init);
    assert.deepStrictEqual(await link.request('check', [{ target: 'a/b', isFeed: false }]), []);
    const closed = new Promise((resolve) => {
      link.open('lunch', null).onClose = resolve;
    });
    assert.match((await closed).message, /Nobody serves 'lunch'/);
  });
});

describe('what a thread writes', () => {
  const logged = defineRouter({
    a: {
      say: procedure({ access: 'public', handler: async (context) => context.log.info({ event: 'mine' }) }),
      hold: procedure({
        access: 'public',
        handler: async () => {
          await new Promise((resolve) => setTimeout(resolve, 1));
          const until = Date.now() + 300;
          while (Date.now() < until);
        },
      }),
      rest: procedure({
        access: 'public',
        handler: () => new Promise((resolve) => setTimeout(resolve, 350)),
      }),
      watch: procedure({
        access: 'public',
        worker: { group: 'here' },
        handler: async (context) => {
          context.watch(() => {
            throw new Error('not taken well');
          });
        },
      }),
    },
  });

  it('should go to the logger of its server, whichever way that was given', async (t) => {
    const ways = [
      (logger) => ({ router: logged, logger }),
      (logger) => ({ rpc: new RpcServer({ router: logged, logger, workers: { runner: () => null } }) }),
      (logger) => () => {
        const rpc = new RpcServer({ router: logged, logger, workers: { runner: () => null } });
        return { rpc, listen: () => {}, close: () => rpc.close() };
      },
    ];
    for (const way of ways) {
      const log = recorder();
      const workers = await start(t, way(log.writer));
      await workers.pool('here').run('a/say');
      assert.strictEqual(log.all('mine').length, 1);
      await workers.pool('here').run('a/hold');
      await waitFor(() => log.find('worker.blocked') !== undefined, 'the line of the thread');
      assert.deepStrictEqual(log.find('worker.blocked').targets, ['a/hold']);
      await workers.close();
    }
  });

  it('should name whoever held it once, whatever else ran beside', async (t) => {
    const log = recorder();
    const workers = await start(t, { router: logged, logger: log.writer });
    const run = (target) => workers.pool('here').run(target);
    const blocked = () => log.all('worker.blocked').map(({ level, targets }) => [level, targets.toSorted().join()]);
    await run('a/hold');
    await Promise.all([run('a/hold'), run('a/rest')]);
    await Promise.all([run('a/rest'), run('a/hold')]);
    const lines = blocked();
    assert.deepStrictEqual(lines[0], ['warn', 'a/hold']);
    assert.deepStrictEqual(
      lines.filter(([level]) => level === 'warn'),
      [
        ['warn', 'a/hold'],
        ['warn', 'a/hold,a/rest'],
      ],
    );
    assert.ok(lines.length > 2);
  });

  it('should have a listener of the application that threw', async (t) => {
    const log = recorder();
    const { port1, port2 } = new MessageChannel();
    serveWorker({ router: logged, logger: log.writer }).attach(port2);
    const link = new Link(port1, { isOwner: true, logger: false });
    t.after(() => link.close());
    await link.request('load', {
      group: 'here',
      slot: 0,
      groups: ['here'],
      fallback: 'here',
      instanceId: 'x',
      store: {},
    });
    const call = { target: 'a/watch', file: null, name: 'default', isFeed: false, isExclusive: false, isBare: true };
    const channel = link.open('job', { ...call, options: null, args: {}, trace: null, context: null });
    channel.onMessage = (type, value) => {
      if (type === JOB.SAY && value[0] === 'watch') channel.send(JOB.WATCHED, [value[1][0], { id: 1 }]);
    };
    await waitFor(() => log.find('link.listener') !== undefined, 'the line');
    assert.strictEqual(log.find('link.listener').err.message, 'not taken well');
  });
});

describe('the handlers of a file', () => {
  it('should be found by name, the default one without, wherever they run', async (t) => {
    const workers = await start(t, { router: defineRouter({}), logger: false });
    const pool = workers.pool('here');
    const url = pathToFileURL(EXPORTS).href;
    assert.deepStrictEqual(await pool.run({ file: EXPORTS }, { n: 1 }), { by: 'default', args: { n: 1 } });
    assert.deepStrictEqual(await pool.run({ file: url }, 2), { by: 'default', args: 2 });
    assert.strictEqual((await pool.run({ file: url, name: 'moved' }, { size: 9 })).bytes.length, 9);
    for (const name of ['number', 'nobody']) {
      await assert.rejects(pool.run({ file: EXPORTS, name }), { message: `${EXPORTS} exports no function '${name}'` });
    }
    // One that is not there is looked for again the next time.
    for (let i = 0; i < 2; i++) {
      await assert.rejects(pool.run({ file: `${EXPORTS}.nowhere` }), { code: 'ERR_MODULE_NOT_FOUND' });
    }
  });

  it('should run where the call is in a thread of their own group', async (t) => {
    const router = defineRouter({
      own: {
        plain: procedure({ access: 'public', worker: { file: EXPORTS } }),
        moved: procedure({ access: 'public', worker: { file: EXPORTS, name: 'moved' } }),
        count: procedure({ access: 'public', kind: 'subscription', worker: { file: EXPORTS, name: 'count' } }),
      },
    });
    const workers = await start(t, { router, logger: false });
    const client = await connect('worker://here', {
      transport: ClientWorkerTransport,
      workers,
      reconnect: false,
      logger: false,
    });
    t.after(() => client.close());
    assert.deepStrictEqual(await client.call('own/plain', { n: 1 }), { by: 'default', args: { n: 1 } });
    assert.strictEqual((await client.call('own/moved', { size: 3 })).bytes.length, 3);
    await client.load('own');
    const values = [];
    await new Promise((resolve, reject) => {
      client.api.own.count.subscribe({ to: 3 }, { onData: (n) => values.push(n), onEnd: resolve, onError: reject });
    });
    assert.deepStrictEqual(values, [1, 2, 3]);
  });
});

describe('the context of a handler that is not where its client is', () => {
  it('should name what stayed there', async (t) => {
    const router = defineRouter({
      far: {
        reach: work(async (context, { what }) => {
          const { client, server } = context;
          const reaching = {
            on: () => client.on('close', () => {}),
            once: () => client.once('close', () => {}),
            send: () => client.send({}),
            clients: () => server.clients,
            getClient: () => server.getClient(client.id),
          };
          try {
            reaching[what]();
            return null;
          } catch (error) {
            return error.message;
          }
        }),
        watch: work(async (context) => context.watch('soon')),
        join: work(async (context) => [await context.join('lobby'), context.client.in('lobby')]),
        near: work(async ({ client, server }) => {
          const others = await server.except(client).local().emit('far/said', {});
          return { others, session: client.session, binary: client.binary };
        }),
        emits: { said: {} },
        logged: work(async (context) => {
          context.log.info({ event: 'mine' });
          return context.role;
        }),
      },
    });
    const { client } = await boot(t, router);
    for (const what of ['on', 'once', 'send', 'clients', 'getClient']) {
      const name = ['clients', 'getClient'].includes(what) ? 'server' : 'client';
      assert.match(await client.call('far/reach', { what }), new RegExp(`context\\.${name}\\.${what}`));
    }
    await assert.rejects(client.call('far/watch'), { code: 500 });
    assert.deepStrictEqual(await client.call('far/join'), [true, true]);
    assert.deepStrictEqual(await client.call('far/near'), { others: 0, session: null, binary: true });
    assert.strictEqual(await client.call('far/logged'), 'handler');
  });

  it('should move its client between sessions, and hang up', async (t) => {
    const router = defineRouter({
      auth: {
        begin: work(async ({ client }, { token }) => {
          await client.initializeSession(token, { id: 'ada' });
          return { token: client.session.token, id: client.session.state.id };
        }),
        restore: work(async ({ client }, { token }) => {
          const isRestored = await client.restoreSession(token);
          return { isRestored, id: client.session?.state.id ?? null };
        }),
        bye: work(async ({ client }) => void client.close()),
      },
    });
    const { client, url } = await boot(t, router);
    assert.deepStrictEqual(await client.call('auth/begin', { token: 't1' }), { token: 't1', id: 'ada' });
    const second = await connectClient(t, url, { logger: false });
    await waitFor(async () => {
      const { isRestored, id } = await second.call('auth/restore', { token: 't1' });
      return isRestored && id === 'ada';
    }, 'the session of the first');
    assert.deepStrictEqual(await second.call('auth/restore', { token: 'nobody' }), { isRestored: false, id: 'ada' });
    const gone = new Promise((resolve) => second.on('close', resolve));
    await second.call('auth/bye').catch(() => {});
    await gone;
  });
});

describe('the trace of a call', () => {
  const setGlobals = () => {
    otelApi.context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
    otelApi.propagation.setGlobalPropagator(new W3CTraceContextPropagator());
  };
  const unsetGlobals = () => {
    otelApi.context.disable();
    otelApi.propagation.disable();
  };
  before(setGlobals);
  after(unsetGlobals);

  const createTracing = () => {
    const exporter = new InMemorySpanExporter();
    const provider = new BasicTracerProvider({ spanProcessors: [new SimpleSpanProcessor(exporter)] });
    const { context, propagation } = otelApi;
    const telemetry = { tracer: provider.getTracer('@alexify/wrpc'), context, propagation };
    return { telemetry, spans: () => exporter.getFinishedSpans() };
  };

  it('should go on in the thread: a span of the handler, a child of its call', async (t) => {
    const router = defineRouter({
      job: {
        fine: work(async () => 1),
        fails: work(async () => {
          throw Object.assign(new Error('taken'), { code: 409, expose: true });
        }),
      },
    });
    const [there, here] = [createTracing(), createTracing()];
    const { client } = await boot(t, router, {
      host: { telemetry: there.telemetry },
      server: { telemetry: here.telemetry },
    });
    assert.strictEqual(await client.call('job/fine'), 1);
    await assert.rejects(client.call('job/fails'), { code: 409 });
    await waitFor(() => there.spans().length === 2 && here.spans().length === 2, 'the spans');
    for (const target of ['job/fine', 'job/fails']) {
      const call = here.spans().find(({ name }) => name === target);
      const handler = there.spans().find(({ name }) => name === target);
      assert.strictEqual(handler.spanContext().traceId, call.spanContext().traceId);
      assert.strictEqual(handler.parentSpanContext?.spanId ?? handler.parentSpanId, call.spanContext().spanId);
      assert.strictEqual(handler.attributes['wrpc.worker.group'], 'here');
      assert.strictEqual(handler.status.code, target === 'job/fails' ? 2 : 0);
    }
  });

  it('should go on in the thread for a feed, and for what code runs there, from another thread too', async (t) => {
    const router = defineRouter({
      job: {
        fine: work(async () => 1),
        count: work(
          async function* () {
            yield 1;
          },
          { kind: 'subscription' },
        ),
      },
    });
    const [there, between, here] = [createTracing(), createTracing(), createTracing()];
    const workers = createWorkers(
      {
        here: serveWorker({ router, logger: false, telemetry: there.telemetry }),
        relay: serveWorker((host) => {
          const run = async () => host.workers.pool('here').run('job/fine');
          const own = defineRouter({ relay: { fine: procedure({ access: 'public', handler: run }) } });
          return { router: own, logger: false, telemetry: between.telemetry };
        }),
      },
      { logger: false, telemetry: here.telemetry },
    );
    t.after(() => workers.close());
    const named = defineRouter({
      job: { count: procedure({ access: 'public', worker: { group: 'here' }, kind: 'subscription', handler: noop }) },
    });
    const { url } = await bootServer(t, { router: named, workers, telemetry: here.telemetry });
    await workers.start();
    const client = await connectClient(t, url, { logger: false });
    await client.load('job');
    await new Promise((resolve, reject) => {
      client.api.job.count.subscribe({}, { onEnd: resolve, onError: reject });
    });
    // The client's own asking what there is to call has a span as well.
    const own = () => here.spans().find(({ name }) => name === 'job/count subscribe');
    await waitFor(() => there.spans().length === 1 && own() !== undefined, 'the spans of the feed');
    const [feed] = there.spans();
    assert.strictEqual(feed.name, 'job/count subscribe');
    assert.strictEqual(feed.parentSpanContext.spanId, own().spanContext().spanId);
    await here.telemetry.tracer.startActiveSpan('nightly', async (span) => {
      await workers.pool('relay').run('relay/fine');
      span.end();
    });
    await waitFor(() => there.spans().length === 2 && between.spans().length === 1, 'the spans of the job');
    const [relayed] = between.spans();
    assert.strictEqual(relayed.parentSpanContext.spanId, here.spans().at(-1).spanContext().spanId);
    assert.strictEqual(there.spans()[1].parentSpanContext.spanId, relayed.spanContext().spanId);
    // Nothing is active: it is part of no trace, and starts none.
    await workers.pool('here').run('job/fine');
    await new Promise((resolve) => setTimeout(resolve, 30));
    assert.strictEqual(there.spans().length, 2);
  });
});

describe('the groups as a thread sees them', () => {
  // The owner's end, by hand: what it answers a claim, and what it was told.
  const remote = (t, claim, init = {}) => {
    const { port1, port2 } = new MessageChannel();
    const told = [];
    const owner = new Link(port1, { isOwner: true, logger: false });
    const say = (word) => (id) => void told.push([word, id]);
    owner.serve = {
      __proto__: null,
      claim,
      release: say('release'),
      unclaim: say('unclaim'),
      overdue: say('overdue'),
      parted: say('parted'),
    };
    const link = new Link(port2, { logger: false });
    t.after(() => link.close());
    const workers = new RemoteWorkers(
      link,
      { group: 'web', groups: ['web', 'cpu'], fallback: null, ...init },
      { log: quiet },
    );
    return { workers, told, link };
  };
  const way = (t, key) => {
    const { port1, port2 } = new MessageChannel();
    const far = new Link(port2, { logger: false });
    t.after(() => far.close());
    return { far, answer: { key, port: port1 } };
  };

  it('should let go of a ticket that came once nobody wanted it', async (t) => {
    let grant = null;
    const { workers, told } = remote(t, () => new Promise((resolve) => (grant = resolve)));
    const controller = new AbortController();
    const claiming = workers.pool('cpu').claim({ signal: controller.signal });
    await waitFor(() => grant !== null, 'the claim');
    controller.abort(new Error('changed my mind'));
    await assert.rejects(claiming, { message: 'changed my mind' });
    const { answer } = way(t, 'cpu-0#1');
    grant(new Moved(answer, [answer.port]));
    await waitFor(() => told.length === 2, 'both words');
    assert.deepStrictEqual(told, [
      ['unclaim', 1],
      ['release', 1],
    ]);
    await assert.rejects(workers.pool('cpu').claim({ signal: controller.signal }), { message: 'changed my mind' });
  });

  it('should say 503 for a thread it knows is dead before their owner does', async (t) => {
    const { far, answer } = way(t, 'cpu-0#1');
    let isKnown = false;
    const { workers, told } = remote(t, () => {
      if (isKnown) return { key: answer.key, port: null };
      isKnown = true;
      return new Moved(answer, [answer.port]);
    });
    const ticket = await workers.pool('cpu').claim();
    ticket.overdue();
    ticket.release();
    ticket.release();
    ticket.overdue();
    far.close();
    await waitFor(() => ticket.link.closed, 'the end of the link');
    await assert.rejects(workers.pool('cpu').claim(), { code: 503, details: { reason: 'worker-lost' } });
    await waitFor(() => told.length === 4, 'the words');
    assert.deepStrictEqual(told, [
      ['overdue', 1],
      ['release', 1],
      ['parted', 'cpu-0#1'],
      ['release', 2],
    ]);
  });

  it('should neither start nor end a group, nor know one that is not there', async (t) => {
    const { workers } = remote(t, () => null);
    const pool = workers.pool('cpu');
    assert.strictEqual(workers.pool('cpu'), pool);
    await pool.start();
    await pool.close();
    assert.deepStrictEqual(workers.groups, ['web', 'cpu']);
    assert.throws(() => workers.pool('gpu'), { name: 'ConfigError', message: /there are web, cpu/ });
    assert.strictEqual(workers.defaultGroup('a/b'), 'web');
    const { workers: listening } = remote(t, () => null, { listen: { port: 1 } });
    assert.throws(() => listening.defaultGroup('a/b'), { name: 'ConfigError', message: /that does not listen/ });
  });
});
