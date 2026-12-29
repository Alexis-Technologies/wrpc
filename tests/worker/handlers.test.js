'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');

const { createWorkers, serveWorker, transfer, ClientWorkerTransport } = require('../../src/worker/index.js');
const { PeerHost } = require('../../src/webrtc/host.js');
const { RpcServer, Server, connect, defineRouter, procedure, WrpcError } = require('../../index.js');
const { router, hooks } = require('./fixtures/jobs.js');
const { bootServer, connectClient } = require('../helpers/server.js');
const { waitFor } = require('../helpers/wait.js');
const { suiteScope } = require('../helpers/scope.js');
const { recorder } = require('../helpers/recorder.js');
const { RemoteStore } = require('../helpers/store.js');

const { describe, it } = test;
const jobs = path.join(__dirname, 'fixtures', 'jobs.js');
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const boot = async (t, group = {}, options = {}) => {
  const workers = createWorkers({ cpu: { file: jobs, size: 1, ...group } }, { logger: false });
  t.after(() => workers.close());
  const { server, url, origin } = await bootServer(t, { router, workers, ...options });
  await workers.start();
  const client = await connectClient(t, url, { logger: false });
  await client.load('job', 'session', 'room', 'feed', 'file');
  return { workers, pool: workers.pool('cpu'), server, url, origin, client, api: client.api };
};

const follow = (feed, args, options = {}) => {
  const values = [];
  let settle = null;
  const ended = new Promise((resolve) => (settle = resolve));
  const handle = feed.subscribe(args, {
    onData: (value) => values.push(value),
    onEnd: () => settle(null),
    onError: settle,
    ...options,
  });
  return { values, ended, handle };
};

describe('a handler in a group of threads', () => {
  const scope = suiteScope();
  let booted = null;
  test.after(() => scope.close());
  test.before(async () => {
    booted = await boot(scope);
  });

  it('should run there, and the rest of the procedures here', async () => {
    const { api, pool } = booted;
    assert.strictEqual(await api.job.here({}), 0);
    assert.strictEqual(await api.job.where({}), pool.threads[0].threadId);
    assert.deepStrictEqual(await api.job.echo({ a: [1, { b: null }] }), { a: [1, { b: null }] });
    assert.deepStrictEqual(await api.job.file({ n: 7 }), { n: 21, method: 'job/file' });
    assert.strictEqual(pool.stats.calls, 0);
  });

  it('should be handed the context of its call, as copies', async (t) => {
    const { url, server } = booted;
    const hook = async (context) => {
      context.state.flag = 'set by a hook';
      context.principal = { id: 'ada' };
      context.client.data.tenant = 't1';
      // What cannot be cloned in the application's own bag is left out of it.
      context.client.data.timer = () => {};
    };
    hooks.push(hook);
    t.after(() => hooks.splice(hooks.indexOf(hook), 1));
    const client = await connectClient(t, url, { headers: { 'x-tenant': 't1' }, logger: false });
    const { id, source, ...rest } = await client.call('job/whole', {}, { meta: { trace: 'abc' } });
    assert.ok(server.getClient(id), 'the id of the client there is');
    assert.strictEqual(source, '127.0.0.1');
    assert.deepStrictEqual(rest, {
      method: 'job/whole',
      role: 'handler',
      callMeta: { trace: 'abc' },
      principal: { id: 'ada' },
      state: { flag: 'set by a hook' },
      header: 't1',
      bare: true,
      data: { tenant: 't1' },
      instance: server.rpc.instanceId,
      request: null,
      signal: true,
      uuid: 'string',
    });
  });

  it('should fail as a handler here does: its status, its details, an internal error masked', async () => {
    const { api } = booted;
    await assert.rejects(api.job.fail({ how: 'coded' }), { code: 409, message: 'No', details: { left: 0 } });
    await assert.rejects(api.job.fail({ how: 'returned' }), { code: 409, message: 'No' });
    await assert.rejects(api.job.fail({ how: 'thrown' }), { code: 500, message: 'Internal Server Error' });
    await assert.rejects(api.job.fail({ how: 'result' }), { code: 500 });
  });

  it('should refuse by name what cannot be sent to it', async (t) => {
    const log = recorder();
    const { url } = await bootServer(t, { router, workers: booted.workers, logger: log.writer });
    const client = await connectClient(t, url, { logger: false });
    const hook = async (context) => void (context.state.db = { query() {} });
    hooks.push(hook);
    t.after(() => hooks.splice(hooks.indexOf(hook), 1));
    await assert.rejects(client.call('job/where', {}), { code: 500 });
    const { err } = log.find('rpc.error');
    assert.match(err.message, /job\/where cannot be sent to a worker thread: context\.state cannot be cloned/);
    assert.strictEqual(booted.pool.stats.calls, 0);
  });

  it('should hear a cancel and a deadline, and keep its thread', async () => {
    const { api, pool } = booted;
    const before = pool.threads[0].threadId;
    const controller = new AbortController();
    const waiting = api.job.wait({ ms: 60_000 }, { signal: controller.signal });
    await waitFor(() => pool.stats.calls === 1, 'the call to run');
    controller.abort();
    await assert.rejects(waiting);
    await assert.rejects(api.job.timed({}), { code: 408 });
    await waitFor(async () => (await api.job.seen({})).cancelled.length === 2, 'both handlers to be told');
    assert.deepStrictEqual((await api.job.seen({})).cancelled, ['ALX_ERR_ABORTED', 408]);
    assert.strictEqual(pool.threads[0].threadId, before);
    await waitFor(() => pool.stats.calls === 0, 'the tickets');
  });

  it('should keep the values a clone keeps, move what it is told to, and check what it is told to', async () => {
    const { api, pool } = booted;
    const { bytes } = await api.job.moved({ size: 1_000_000 });
    assert.strictEqual(bytes.length, 1_000_000);
    assert.deepStrictEqual(await api.job.checked({ n: 1, more: true }), { n: 1 });
    await assert.rejects(api.job.checked({ n: 'x' }), { code: 400, message: /n must be a number/ });
    // From code, past the JSON of a client: a Date is one there.
    assert.deepStrictEqual(await pool.run('job/types', { at: new Date(5) }), { at: new Date(5), kind: 'Date' });
  });

  it('should start, read, write and end the session of its client', async (t) => {
    const { url, server } = booted;
    const client = await connectClient(t, url, { logger: false });
    await assert.rejects(client.call('session/visit', {}), { code: 403 });
    assert.deepStrictEqual(await client.call('session/start', {}), { isNew: true, state: { id: 'ada', visits: 0 } });
    assert.strictEqual(await client.call('session/visit', {}), 1);
    assert.strictEqual(await client.call('session/visit', {}), 2);
    const [held] = [...server.clients].filter(({ session }) => session?.token === 'token-1');
    assert.deepStrictEqual({ ...held.session.state }, { id: 'ada', visits: 2 });
    assert.deepStrictEqual(await client.call('session/end', {}), [true, null]);
    assert.strictEqual(held.session, null);
    await assert.rejects(client.call('session/visit', {}), { code: 403 });
  });

  it('should send events, ask, join and leave rooms, and speak to them', async (t) => {
    const { url, server } = booted;
    const heard = { a: [], b: [] };
    const peer = async (name) => {
      const client = await connectClient(t, url, { logger: false });
      await client.load('room');
      client.api.room.on('said', ({ text }) => heard[name].push(text));
      client.respond('room/name', ({ who }) => `${name} to ${who}`);
      return client;
    };
    const [a, b] = [await peer('a'), await peer('b')];
    assert.deepStrictEqual(await a.api.room.join({ room: 'r' }), { isNew: true, rooms: ['r'], in: true });
    assert.deepStrictEqual(await a.api.room.join({ room: 'r' }), { isNew: false, rooms: ['r'], in: true });
    await b.api.room.join({ room: 'r' });
    assert.strictEqual(server.rooms.count('r'), 2);
    const { others, all, one } = await a.api.room.say({ room: 'r', text: 'hi' });
    assert.strictEqual(others, 1);
    assert.ok(all >= 2);
    assert.strictEqual(one, true);
    await waitFor(() => heard.b.length === 2 && heard.a.length === 2, 'the events');
    assert.deepStrictEqual(heard, { a: ['hi!', 'hi?'], b: ['hi', 'hi!'] });
    const asked = await a.api.room.ask({ room: 'r' });
    assert.strictEqual(asked.one, 'a to you');
    assert.deepStrictEqual(asked.all.toSorted(), ['a to all', 'b to all']);
    assert.deepStrictEqual(await a.api.room.leave({ room: 'r' }), { isLeft: true, rooms: [] });
    assert.strictEqual(server.rooms.count('r'), 1);
  });

  it('should have what it said in front of its answer, and hear an event', async () => {
    const { api, client } = booted;
    const heard = [];
    const onTick = (n) => heard.push(n);
    api.room.on('tick', onTick);
    assert.strictEqual(await api.room.emit({ count: 100 }), 'after');
    assert.strictEqual(heard.length, 100, 'every event came before the answer');
    client.sendEvent('room/note', 'from an event');
    await waitFor(() => heard.length === 101, 'the event');
    assert.strictEqual(heard[100], 'from an event');
    api.room.off('tick', onTick);
  });

  it('should be told of the end of what it watches past its answer', async (t) => {
    const { url, pool } = booted;
    const client = await connectClient(t, url, { logger: false });
    assert.strictEqual(await client.call('room/brief', {}), false);
    assert.strictEqual(await client.call('room/watch', {}), 'watching');
    assert.strictEqual(pool.stats.calls, 0, 'a watch holds no place');
    client.close();
    await waitFor(async () => (await booted.api.job.seen({})).ended.includes('ClosedError'), 'the watch to end');
  });

  it('should answer an endpoint: its headers, its status', async () => {
    const { origin } = booted;
    const res = await fetch(`${origin}/api/made/7`, { method: 'POST', body: '{}' });
    assert.strictEqual(res.status, 201);
    assert.strictEqual(res.headers.get('x-made-by'), 'a thread');
    assert.deepStrictEqual(await res.json(), { id: '7', method: 'POST' });
  });
});

describe('a feed of a group of threads', () => {
  it('should carry its values and their ids, resume, end and fail', async (t) => {
    const { api, pool } = await boot(t);
    const { threadId } = pool.threads[0];
    const whole = follow(api.feed.count, { to: 50 });
    assert.strictEqual(await whole.ended, null);
    assert.deepStrictEqual(whole.values.at(-1), { n: 50, threadId });
    assert.strictEqual(whole.values.length, 50);
    const rest = follow(api.feed.count, { to: 50 }, { lastEventId: '48' });
    await rest.ended;
    assert.deepStrictEqual(
      rest.values.map(({ n }) => n),
      [49, 50],
    );
    const failed = follow(api.feed.fails, {});
    assert.strictEqual((await failed.ended).code, 429);
    assert.deepStrictEqual(failed.values, [1]);
    assert.strictEqual((await follow(api.feed.none, {}).ended).code, 500);
    assert.strictEqual(pool.stats.feeds, 0);
  });

  it('should be held to what its reader takes, and end with it', async (t) => {
    const { api, client, pool, workers } = await boot(t);
    // Read as slowly as a feed can be: not at all, past the first value.
    const generator = workers.runner(router.getProcedure('feed', '*', 'forever'), 'feed/forever');
    const { signal } = new AbortController();
    const [held] = [...(await (async () => new Set(booted(client, t)))())];
    const source = generator({ ...held, signal }, {}, {});
    assert.deepStrictEqual(await source.next(), { done: false, value: 0 });
    await sleep(100);
    const { sent } = await api.job.seen({});
    assert.ok(sent < 64, `${sent} values made for a reader that took one`);
    assert.strictEqual(pool.stats.feeds, 1);
    await source.return();
    await waitFor(() => pool.stats.feeds === 0, 'the feed to end');
    assert.ok((await api.job.seen({})).ended.includes('forever'), 'its finally ran');
  });

  it('should end when it is unsubscribed, and fail when its thread dies', async (t) => {
    const { api, pool } = await boot(t);
    const { values, handle } = follow(api.feed.forever, {});
    await waitFor(() => values.length > 100, 'values');
    handle.unsubscribe();
    await waitFor(() => pool.stats.feeds === 0, 'the feed to end');
    const dying = follow(api.feed.dies, {});
    const started = Date.now();
    assert.strictEqual((await dying.ended).code, 503);
    assert.ok(Date.now() - started < 1000);
  });
});

// A session writes its state to the store through a proxy, which structured
// clone refuses: whatever holds one crosses as the plain object it stands for.
describe('the state of a session between threads', () => {
  const scope = suiteScope();
  const ada = { id: 'ada', visits: 0 };
  let workers = null;
  test.after(() => scope.close());
  test.before(async () => {
    workers = createWorkers({ cpu: { file: jobs, size: 1 } }, { logger: false });
    scope.after(() => workers.close());
    await workers.start();
  });

  // A server of its own over the one group, and a client that signed in.
  const signedIn = async (t, options = {}) => {
    const log = recorder();
    const { server, url, origin } = await bootServer(t, { router, workers, logger: log.writer, ...options });
    const client = await connectClient(t, url, { logger: false });
    await client.load('job', 'session', 'room', 'feed');
    await client.api.session.start({});
    const [held] = Array.from(server.clients).filter(({ session }) => session !== null);
    return { server, url, origin, log, client, held, api: client.api };
  };
  const hooked = (t, hook) => {
    hooks.push(hook);
    t.after(() => hooks.splice(hooks.indexOf(hook), 1));
  };

  it('should reach the client in a result, an event, a value of a feed and the details of an error', async (t) => {
    const { api } = await signedIn(t);
    const heard = [];
    api.room.on('tick', (data) => heard.push(data));
    assert.deepStrictEqual(await api.session.give({}), ada);
    assert.deepStrictEqual(await api.session.give({ how: 'nested' }), { list: [ada] });
    await api.session.give({ how: 'event' });
    assert.deepStrictEqual(heard, [{ state: ada }]);
    await assert.rejects(api.session.give({ how: 'error' }), { code: 409, details: { state: ada } });
    const { values, ended } = follow(api.feed.mine, {});
    assert.strictEqual(await ended, null);
    assert.deepStrictEqual(values, [ada, { state: ada }]);
  });

  it('should reach a handler in what a hook left it and in the arguments of code', async (t) => {
    const { api, held } = await signedIn(t);
    hooked(t, async (context) => {
      context.state.user = context.session.state;
      context.client.data.user = context.session.state;
      context.client.data.timer = () => {};
    });
    const { state, data } = await api.job.whole({});
    assert.deepStrictEqual(state, { user: ada });
    assert.deepStrictEqual(data, { user: ada });
    assert.deepStrictEqual(await workers.pool('cpu').run('job/echo', { by: held.session.state }), { by: ada });
  });

  it('should not be blamed for what stands beside it', async (t) => {
    const { api, log } = await signedIn(t);
    hooked(t, async (context) => {
      context.principal = context.session.state;
      context.state.db = { query() {} };
    });
    await assert.rejects(api.job.where({}), { code: 500 });
    assert.match(log.find('rpc.error').err.message, /context\.state cannot be cloned/);
  });

  it('should tell a watch over there who its client is now', async (t) => {
    const store = new RemoteStore();
    const { api, server, log } = await signedIn(t, { auth: true, sessions: { store } });
    await api.room.watch({});
    store.rows.get('token-1').roles = ['admin'];
    await server.rpc.recheck({ subject: 'ada' });
    const admitted = async () => (await workers.pool('cpu').run('job/seen')).admitted;
    await waitFor(async () => (await admitted()).length > 0, 'the look');
    assert.deepStrictEqual((await admitted()).at(-1), { ...ada, roles: ['admin'] });
    assert.strictEqual(log.find('auth.watch'), undefined);
  });

  it('should be the principal of a call no function named one for, written to as here', async (t) => {
    const { api, held } = await signedIn(t, { auth: { authorize: () => true } });
    assert.deepStrictEqual(await api.session.who({}), { principal: ada, isOwn: true });
    await api.session.count({});
    assert.strictEqual(held.session.state.visits, 1);
    assert.strictEqual(await api.session.visit({}), 2);
  });

  it('should be no principal of a function: what that answered is a copy of its own', async (t) => {
    // The state itself is what the same function answers for a caller with a session, in the guide.
    const itself = await signedIn(t, { auth: { authenticate: (_context, { principal }) => principal } });
    assert.deepStrictEqual(await itself.api.session.who({}), { principal: ada, isOwn: true });
    const authenticate = (_context, { principal }) => (principal === null ? null : { ...principal, roles: ['admin'] });
    const { api, held } = await signedIn(t, { auth: { authenticate } });
    assert.deepStrictEqual(await api.session.who({}), { principal: { ...ada, roles: ['admin'] }, isOwn: false });
    await api.session.count({});
    assert.deepStrictEqual({ ...held.session.state }, ada);
  });

  it('should be the principal of the credential a packet brought, and not of its connection', async (t) => {
    const { url, server } = await signedIn(t, { auth: true });
    server.rpc.sessions.create('token-bob', { id: 'bob' });
    const other = await connectClient(t, url, { logger: false, credential: () => 'token-bob' });
    assert.deepStrictEqual(await other.call('session/who', {}), { principal: { id: 'bob' }, isOwn: false });
  });

  it('should be written to the session it was read of, whoever its client is by then', async (t) => {
    const { api, client, held } = await signedIn(t, { auth: true });
    const bob = { id: 'bob', visits: 1 };
    const { session } = held;
    assert.strictEqual(await api.session.swap({ token: 'token-bob', id: 'bob' }), true);
    assert.deepStrictEqual({ ...held.session.state }, bob);
    assert.deepStrictEqual({ ...session.state }, { visits: 99, late: true }, 'the one before, which is over');
    // Signed in by another call, while the handler waits.
    client.respond('room/name', () => client.call('session/swap', { token: 'token-eve', id: 'eve' }));
    await api.session.late({});
    assert.deepStrictEqual({ ...held.session.state }, { id: 'eve', visits: 1 });
    // Nobody's token: the client is who it was.
    assert.strictEqual(await api.session.swap({ token: 'nobody' }), false);
    assert.deepStrictEqual({ ...held.session.state }, { visits: 99, late: true });
  });

  it('should start no handler for a token nobody knows', async (t) => {
    const copied = (_context, { principal }) => (principal === null ? null : { ...principal });
    const callers = async () => (await workers.pool('cpu').run('job/seen')).callers.length;
    for (const auth of [true, { authorize: () => true }, { authorize: () => true, authenticate: copied }]) {
      const { url, origin } = await signedIn(t, { auth });
      const before = await callers();
      const client = await connectClient(t, url, { logger: false, headers: { cookie: 'token=nobody' } });
      await assert.rejects(client.call('session/who', {}), { code: 401, details: { reason: 'invalid' } });
      const answer = await fetch(`${origin}/api`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', cookie: 'token=nobody' },
        body: JSON.stringify({ type: 'call', id: '1', method: 'session/who', args: {} }),
      });
      assert.strictEqual((await answer.json()).error.code, 401);
      assert.strictEqual(await callers(), before);
    }
  });
});

// The context of a call of `client`'s, as the server that has it makes one.
const booted = (client, t) => {
  const rpc = new RpcServer({ router: defineRouter({}), logger: false });
  t.after(() => rpc.close());
  const { MessageChannel } = require('node:worker_threads');
  const { port1 } = new MessageChannel();
  t.after(() => port1.close());
  const context = rpc.attachPort(port1).createContext(new AbortController().signal, { method: 'feed/forever' });
  return [
    {
      client: context.client,
      session: null,
      http: null,
      uuid: 'u',
      method: 'feed/forever',
      callMeta: {},
      principal: null,
      state: {},
      meta: context.meta,
    },
  ];
};

describe('the streams of a handler in a group of threads', () => {
  it('should be read and written there, more than any window holds', async (t) => {
    const { api, client, pool } = await boot(t);
    const size = 5 * 1024 * 1024;
    const up = client.createStream('photo', size);
    const sent = up.writeAll(new Uint8Array(size)).then(() => up.end());
    const { threadId } = pool.threads[0];
    assert.deepStrictEqual(await api.file.up({ id: up.id }), { size, name: 'photo', threadId });
    await sent;
    const { id } = await api.file.down({ size });
    let got = 0;
    for await (const chunk of client.getStream(id)) got += chunk.length;
    assert.strictEqual(got, size);
    assert.strictEqual((await api.job.seen({})).whole, true);
  });

  it('should tell each end that the other let go', async (t) => {
    const { api, client } = await boot(t);
    // An upload with no end of its own: only the word of its reader stops it.
    const up = client.createStream('photo', 2 ** 40);
    const writing = (async () => {
      while (await up.writeAll(new Uint8Array(1024))) await sleep(1);
    })();
    assert.strictEqual(await api.file.refuse({ id: up.id }), 'refused');
    await writing;
    assert.strictEqual(up.error.message, 'Not this one');
    const { id } = await api.file.down({ size: 64 * 1024 * 1024 });
    const down = client.getStream(id);
    for await (const chunk of down) {
      assert.ok(chunk.length > 0);
      await down.terminate();
    }
    await waitFor(async () => (await api.job.seen({})).whole === false, 'the writer to be told');
  });
});

describe('the threads behind a call', () => {
  it('should leave the thread of the connections alone while others compute', async (t) => {
    const { api, pool } = await boot(t, { size: 2 });
    let worst = 0;
    let last = performance.now();
    const watching = setInterval(() => {
      const now = performance.now();
      worst = Math.max(worst, now - last - 5);
      last = now;
    }, 5);
    t.after(() => clearInterval(watching));
    const spinning = [api.job.spin({ ms: 200 }), api.job.spin({ ms: 200 }), api.job.spin({ ms: 200 })];
    await sleep(20);
    assert.deepStrictEqual(pool.stats.calls, 2, 'one a thread');
    assert.deepStrictEqual(pool.stats.queued, 1);
    assert.strictEqual(await api.job.here({}), 0);
    assert.strictEqual(new Set(await Promise.all(spinning)).size, 2);
    assert.ok(worst < 100, `this thread stood for ${worst.toFixed(0)} ms`);
  });

  it('should fail alone when what it threw cannot be cloned', async (t) => {
    const { api, pool } = await boot(t);
    const beside = api.job.wait({ ms: 150 });
    await assert.rejects(api.job.fail({ how: 'odd' }), { code: 500 });
    assert.strictEqual(await beside, pool.threads[0].threadId);
    assert.strictEqual(pool.stats.restarts, 0);
  });

  it('should finish a computation somebody waits for, whoever leaves the thread beside it', async (t) => {
    const { api, pool, url } = await boot(t, { stallTimeout: 100 });
    const other = await connectClient(t, url, { logger: false });
    await other.load('job');
    const [{ threadId }] = pool.threads;
    const { values, handle } = follow(api.feed.forever, {});
    await waitFor(() => values.length > 0, 'values');
    const computing = other.api.job.spin({ ms: 700 });
    await waitFor(() => pool.stats.calls === 1, 'the computation');
    handle.unsubscribe();
    assert.strictEqual(await computing, threadId);
    assert.strictEqual(pool.stats.restarts, 0);
    await waitFor(() => pool.stats.feeds === 0, 'the feed to end');
  });

  it('should answer 503 at once for the work of a thread that died, and replace one that is stuck', async (t) => {
    const { api, pool } = await boot(t, { stallTimeout: 80 });
    const started = Date.now();
    const beside = api.job.wait({ ms: 60_000 });
    await assert.rejects(api.job.die({}), { code: 503, details: { reason: 'worker-lost' } });
    await assert.rejects(beside, { code: 503, details: { reason: 'worker-lost' } });
    assert.ok(Date.now() - started < 1000);
    // Up again first: past its deadline in the queue it would hold no thread.
    await waitFor(() => pool.stats.ready === 1, 'the thread to be replaced');
    await assert.rejects(api.job.stuck({}), { code: 408 });
    await waitFor(() => pool.stats.restarts === 2 && pool.stats.ready === 1, 'another thread');
    assert.strictEqual(await api.job.where({}), pool.threads[0].threadId);
  });

  it('should name a call that shares its thread and holds it', async (t) => {
    const log = recorder();
    const workers = createWorkers({ cpu: serveWorker({ router, logger: log.writer }) }, { logger: false });
    t.after(() => workers.close());
    await workers.start();
    await workers.pool('cpu').run('job/hog', { ms: 350 });
    const line = log.find('worker.blocked');
    assert.deepStrictEqual(line.targets, ['job/hog']);
    assert.ok(line.ms >= 200);
    await workers.pool('cpu').run('job/spin', { ms: 350 }, { exclusive: true });
    assert.strictEqual(log.all('worker.blocked').length, 1, 'an exclusive one may');
  });

  it('should run a target for code, with no client', async (t) => {
    const { pool } = await boot(t);
    const { threadId } = pool.threads[0];
    assert.strictEqual(await pool.run('job/where'), threadId);
    assert.deepStrictEqual(
      await pool.run({ file: path.join(__dirname, 'fixtures', 'handler.js'), name: 'triple' }, { n: 2 }),
      {
        n: 6,
        method: path.join(__dirname, 'fixtures', 'handler.js'),
      },
    );
    await assert.rejects(pool.run('job/checked', { n: 'x' }), { code: 400 });
    await assert.rejects(pool.run('job/nothing', {}), { code: 500, message: /holds no procedure 'job\/nothing'/ });
    await assert.rejects(pool.run('feed/count', {}), { code: 400 });
    await assert.rejects(pool.run('room/join', { room: 'r' }), { name: 'TypeError' });
    await assert.rejects(pool.run('job/echo', { fn() {} }), { code: 500, message: /its arguments cannot be cloned/ });
    await assert.rejects(pool.run(7), { name: 'ArgumentError' });
    await assert.rejects(pool.run({ file: './handler.js' }), { name: 'ArgumentError', message: /absolute path/ });
    await assert.rejects(pool.run('job/echo', {}, { timeout: -1 }), { name: 'ArgumentError' });
    const bytes = new Uint8Array(8);
    assert.strictEqual((await pool.run('job/echo', transfer({ bytes }, [bytes.buffer]))).bytes.length, 8);
    assert.strictEqual(bytes.length, 0, 'moved, not copied');
    const started = Date.now();
    await assert.rejects(pool.run('job/wait', { ms: 60_000 }, { timeout: 40 }), { code: 408 });
    const controller = new AbortController();
    const waiting = pool.run('job/wait', { ms: 60_000 }, { signal: controller.signal });
    setTimeout(() => controller.abort(new Error('enough')), 20);
    await assert.rejects(waiting, /enough/);
    await assert.rejects(pool.run('job/where', {}, { signal: controller.signal }), /enough/);
    assert.ok(Date.now() - started < 1000);
    await waitFor(() => pool.stats.calls === 0, 'the handlers to end');
  });
});

describe('what a group is held to', () => {
  const handler = async () => 1;

  it('should refuse a host that has no threads for its router', () => {
    const lone = defineRouter({ a: { b: procedure({ worker: true, handler }) } });
    assert.throws(() => new RpcServer({ router: lone }), {
      name: 'ConfigError',
      message: /a\/b: .* needs a host with workers/,
    });
    assert.throws(() => new PeerHost({ router: lone }), { name: 'ConfigError' });
    assert.throws(() => new Server({ router: lone, workers: {} }), { message: /must come from createWorkers/ });
  });

  it('should refuse an option of the procedure it cannot make sense of', () => {
    const workers = createWorkers({ cpu: serveWorker({ router }), gpu: serveWorker({ router }) }, { logger: false });
    const refused = (worker, message, more = { handler }) =>
      assert.throws(
        () => new RpcServer({ router: defineRouter({ a: { b: procedure({ worker, ...more }) } }), workers }),
        {
          name: 'ConfigError',
          message,
        },
      );
    refused(true, /a\/b: worker needs a group: there are cpu, gpu/);
    refused({ group: 'tpu' }, /no worker group 'tpu'/);
    refused({ group: 'cpu', exlusive: true }, /unknown option 'exlusive'/);
    refused({ group: 7 }, /worker\.group/);
    refused({ group: 'cpu', exclusive: 1 }, /worker\.exclusive/);
    refused({ group: 'cpu', file: '/x.js', name: 7 }, /worker\.name/, {});
    refused({ group: 'cpu', file: './x.js' }, /a\/b: worker\.file must be an absolute path or a file: URL/, {});
    refused({ group: 'cpu', exclusive: true }, /a\/b: worker\.exclusive is for a call/, {
      handler,
      kind: 'subscription',
    });
    refused('cpu', /worker must be true or an object/);
    refused({ group: 'cpu', file: '/x.js' }, /requires a handler function, or worker/);
    assert.throws(() => procedure({ worker: { group: 'cpu' } }), { name: 'ConfigError' });
  });

  it('should find out as it starts that a group lacks what is to run in it', async (t) => {
    const other = defineRouter({ a: { b: procedure({ worker: { group: 'cpu' }, handler }) } });
    const starting = async (host) => {
      const workers = createWorkers({ cpu: { file: jobs, size: 1 }, ...host?.groups }, { logger: false });
      t.after(() => workers.close());
      const rpc = host?.router ? new RpcServer({ router: host.router, workers, logger: false }) : null;
      t.after(() => rpc?.close());
      await workers.start();
      return workers;
    };
    const missing = {
      name: 'ConfigError',
      message: /'cpu' cannot run what is meant for it: it holds no procedure 'a\/b'/,
    };
    await assert.rejects(starting({ router: other }), missing);
    await assert.rejects(starting({ groups: { web: serveWorker({ router: other, logger: false }) } }), missing);
    const feed = defineRouter({ job: { echo: procedure.subscription({ worker: { group: 'cpu' }, handler }) } });
    await assert.rejects(starting({ router: feed }), /'job\/echo' is a call there/);
    // Too late to refuse: said, and answered by the first call.
    const log = recorder();
    const workers = createWorkers({ cpu: { file: jobs, size: 1 } }, { logger: log.writer });
    t.after(() => workers.close());
    await workers.start();
    const late = new RpcServer({ router: other, workers, logger: false });
    t.after(() => late.close());
    await waitFor(() => log.find('worker.missing'), 'the line');
  });

  it('should reach a group from another, whose own handlers are there', async (t) => {
    const workers = createWorkers(
      {
        cpu: { file: jobs, size: 1 },
        front: serveWorker(({ workers: groups }) => ({ router: routeTo('cpu'), workers: groups, logger: false })),
      },
      { logger: false },
    );
    const routeTo = (group) =>
      defineRouter({ job: { where: procedure({ access: 'public', worker: { group }, handler }) } });
    t.after(() => workers.close());
    await workers.start();
    const client = await connect('worker://front', {
      transport: ClientWorkerTransport,
      workers,
      reconnect: false,
      logger: false,
    });
    t.after(() => client.close());
    assert.strictEqual(await client.call('job/where', {}), workers.pool('cpu').threads[0].threadId);
    await assert.rejects(client.call('job/missing', {}), WrpcError);
  });
});
