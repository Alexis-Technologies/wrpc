'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const { MessageChannel } = require('node:worker_threads');

const { createWorkers, serveWorker, ClientWorkerTransport } = require('../../src/worker/index.js');
const { Shared, sharedOf } = require('../../src/worker/shared.js');
const { Link } = require('../../src/worker/link.js');
const { MemoryBackplane } = require('../../src/scaling/index.js');
const { MemorySessionStore } = require('../../src/rpc/sessions.js');
const { connect, defineRouter } = require('../../index.js');
const { runBackplaneContract } = require('../broker/backplane-contract.js');
const { quiet } = require('../broker/support.js');
const { bootServer, connectClient } = require('../helpers/server.js');
const { recorder } = require('../helpers/recorder.js');
const { waitFor } = require('../helpers/wait.js');

const WEB = path.join(__dirname, 'fixtures', 'web.js');

// The end of a thread, without the thread.
const attach = (shared, key, log = quiet) => {
  const { port1, port2 } = new MessageChannel();
  const thread = { key, state: 'ready', link: new Link(port1, { isOwner: true, logger: false }), share: () => null };
  const { serve, stop } = shared.serve(thread);
  thread.link.serve = { __proto__: null, ...serve };
  const link = new Link(port2, { logger: false });
  link.serve = { __proto__: null };
  const init = { instanceId: `app-${key}`, store: shared.facts };
  const close = () => {
    stop();
    thread.link.close();
    link.close();
  };
  return { ...sharedOf(link, init, { log }), link, stop, close };
};

describe('the backplane of the threads', () => {
  runBackplaneContract('backplane contract', {
    open: async () => {
      const shared = new Shared({ logger: false });
      const ends = [attach(shared, 'a'), attach(shared, 'b')];
      const [a, b] = ends.map(({ backplane }) => backplane);
      a.release = () => ends.forEach(({ close }) => close());
      return [a, b];
    },
    close: async (a, b) => {
      a.close();
      b.close();
      a.release();
    },
  });

  it('should hold one subscription of the owner for each channel, and leave none behind', async (t) => {
    const backplane = new MemoryBackplane({ logger: false });
    const shared = new Shared({ backplane, logger: false });
    const a = attach(shared, 'a');
    t.after(() => a.close());
    const seen = [];
    const first = await a.backplane.subscribe('room:x', (message) => seen.push(['first', message]));
    await a.backplane.subscribe('room:x', () => {
      throw new Error('a handler that throws');
    });
    await a.backplane.subscribe('room:x', (message) => seen.push(['last', message]));
    await a.backplane.subscribe('room:y', () => {});
    assert.strictEqual(backplane.size, 2);
    backplane.publish('room:x', '1');
    await waitFor(() => seen.length === 2, 'both handlers');
    first();
    first();
    backplane.publish('room:x', '2');
    await waitFor(() => seen.length === 3, 'the one that is left');
    assert.deepStrictEqual(seen[2], ['last', '2']);
    // The thread died.
    a.stop();
    await waitFor(() => backplane.size === 0, 'its subscriptions to go');
  });

  it('should tell a subscription that failed from one that did not, and log a publish that did', async (t) => {
    const { writer: logger, all } = recorder();
    let isDown = true;
    const backplane = {
      publish: async () => {
        throw new Error('no broker');
      },
      subscribe: async () => {
        if (isDown) throw new Error('no broker');
        return () => {};
      },
      close: () => {},
    };
    const a = attach(new Shared({ backplane, logger }), 'a');
    t.after(() => a.close());
    await assert.rejects(
      a.backplane.subscribe('room:x', () => {}),
      { message: 'no broker' },
    );
    isDown = false;
    assert.strictEqual(typeof (await a.backplane.subscribe('room:x', () => {})), 'function');
    a.backplane.publish('room:x', '1');
    await waitFor(() => all('backplane.publish').length === 1, 'the line');
    assert.strictEqual(all('backplane.publish')[0].channel, 'room:x');
    a.backplane.close();
    a.backplane.close();
    a.backplane.publish('room:x', '2');
    await assert.rejects(
      a.backplane.subscribe('room:x', () => {}),
      { name: 'ClosedError' },
    );
  });
});

describe('the sessions of the threads', () => {
  it('should be the one store, its answers kept', async (t) => {
    const store = new MemorySessionStore();
    const shared = new Shared({ sessions: store, logger: false });
    const [a, b] = [attach(shared, 'a'), attach(shared, 'b')];
    t.after(() => a.close());
    t.after(() => b.close());
    const { store: near } = a.sessions;
    const { store: far } = b.sessions;
    assert.strictEqual(await near.set('t1', { id: 'ada', since: new Date(0) }, { subject: 'ada' }), true);
    assert.deepStrictEqual(await far.get('t1'), { id: 'ada', since: new Date(0) });
    await far.touch('t1');
    assert.strictEqual(await far.deleteBySubject('ada', 'other'), 1);
    assert.strictEqual(await near.get('t1'), null);
    // A row that is gone is not brought back by a write that was on its way.
    assert.strictEqual(await near.set('t1', { id: 'ada' }, { create: false }), false);
    await near.set('t2', {});
    await near.delete('t2');
    assert.strictEqual(store.size, 0);
    await assert.rejects(a.link.request('session', { call: 'constructor', args: [] }), { name: 'ConfigError' });
  });

  it('should offer no more than the store given to createWorkers() has', async (t) => {
    const rows = new Map();
    const sessions = {
      get: async (token) => rows.get(token) ?? null,
      set: async (token, data) => void rows.set(token, data),
      delete: async (token) => void rows.delete(token),
    };
    const a = attach(new Shared({ sessions, logger: false }), 'a');
    t.after(() => a.close());
    assert.deepStrictEqual(Object.keys(a.sessions.store), ['get', 'set', 'delete']);
    const groups = { web: { file: WEB } };
    for (const options of [
      { sessions: {} },
      { backplane: {} },
      { instanceId: 'a.b' },
      { instanceId: '' },
      { generateId: 'ulid' },
      { generateId: () => 7 },
      { generateId: () => 'a.b' },
      { store: 1 },
    ]) {
      assert.throws(() => createWorkers(groups, options), { name: 'ConfigError' }, JSON.stringify(options));
    }
  });
});

describe('the id of an instance', () => {
  // What the threads of a group are told theirs is.
  const instancesOf = async (t, options) => {
    const seen = [];
    const listener = (host) => {
      seen.push(host.shared.instanceId);
      return { router: defineRouter({}), logger: false };
    };
    const workers = createWorkers({ web: serveWorker(listener) }, { logger: false, ...options });
    t.after(() => workers.close());
    await workers.start();
    await workers.restart('web');
    return seen;
  };

  it('should be made by the generator of the application, another for every thread', async (t) => {
    let count = 0;
    const generateId = () => `ulid${++count}`;
    assert.deepStrictEqual(await instancesOf(t, { generateId }), ['ulid1-web0-1', 'ulid1-web0-2']);
    assert.deepStrictEqual(await instancesOf(t, { generateId, instanceId: 'pod-7' }), ['pod-7-web0-1', 'pod-7-web0-2']);
    assert.match((await instancesOf(t))[0], /^[0-9a-f]{8}-[0-9a-f-]{27}-web0-1$/);
  });
});

describe('servers of several threads', () => {
  const start = async (t) => {
    const workers = createWorkers({ a: { file: WEB, size: 1 }, b: { file: WEB, size: 1 } }, { logger: false });
    t.after(() => workers.close());
    await workers.start();
    const portOf = async (group) => {
      const client = await connect(`worker://${group}`, {
        transport: ClientWorkerTransport,
        workers,
        reconnect: false,
      });
      try {
        return await client.call('info/port', {});
      } finally {
        client.close();
      }
    };
    return { workers, portOf, a: await portOf('a'), b: await portOf('b') };
  };
  const wsOf = (port) => `ws://127.0.0.1:${port}/api`;

  it('should be one application: rooms, asks, sessions and their end', async (t) => {
    const { workers, a, b } = await start(t);
    const here = await connectClient(t, wsOf(a));
    const there = await connectClient(t, wsOf(b));
    const heard = [];
    for (const client of [here, there]) {
      await client.load('room');
      client.api.room.on('said', ({ text }) => heard.push(text));
      client.respond('room/name', () => (client === here ? 'here' : 'there'));
      await client.call('room/join', { room: 'lobby' });
    }
    assert.notStrictEqual(await here.call('info/instance', {}), await there.call('info/instance', {}));
    // The subscription of the other thread is on its way still.
    await waitFor(async () => {
      await here.call('room/say', { room: 'lobby', text: 'hi' });
      return heard.length >= 3;
    }, 'both rooms');
    assert.deepStrictEqual((await here.call('room/ask', { room: 'lobby' })).sort(), ['here', 'there']);
    // The thread that created the groups is one more instance, where it wants to be.
    const { server } = await bootServer(t, { router: require('./fixtures/web.js').routerOf(), ...workers.shared });
    heard.length = 0;
    server.rpc.to('lobby').emit('room/said', { text: 'from above' });
    await waitFor(() => heard.length === 2, 'the word of the main thread');

    const post = async (port, target, args, cookie = '') => {
      const answer = await fetch(`http://127.0.0.1:${port}/api`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', cookie },
        body: JSON.stringify({ type: 'call', id: '1', method: target, args }),
      });
      return { cookie: answer.headers.get('set-cookie')?.split(';')[0], ...(await answer.json()) };
    };
    const { cookie } = await post(a, 'auth/signIn', { id: 'ada' });
    assert.deepStrictEqual((await post(b, 'auth/visit', {}, cookie)).result, { id: 'ada', visits: 1 });
    assert.deepStrictEqual((await post(a, 'auth/visit', {}, cookie)).result, { id: 'ada', visits: 2 });
    const live = await connectClient(t, wsOf(a), { headers: { cookie } });
    assert.deepStrictEqual(await live.call('auth/visit', {}), { id: 'ada', visits: 3 });
    // A token renewed for the state there is: a proxy, on its way to the one store.
    const { cookie: renewed } = await post(b, 'auth/renew', {}, cookie);
    assert.notStrictEqual(renewed, cookie);
    assert.deepStrictEqual((await post(a, 'auth/visit', {}, renewed)).result, { id: 'ada', visits: 4 });
    // The row is gone from the one store when that answers: no thread restores it.
    assert.deepStrictEqual((await post(b, 'auth/revoke', { id: 'ada' })).result, { rows: 1 });
    assert.strictEqual((await post(a, 'auth/visit', {}, cookie)).error.code, 403);
    // A connection that holds the session is told over the backplane, in its own time.
    const isRefused = () =>
      live.call('auth/visit', {}).then(
        () => false,
        ({ code }) => code === 403,
      );
    await waitFor(isRefused, 'the end of the session on a live connection');
  });

  it('should answer the POST of an event stream where the stream is', async (t) => {
    const { workers, portOf, a, b } = await start(t);
    const opened = async (port, headers = {}) => {
      const controller = new AbortController();
      t.after(() => controller.abort());
      const answer = await fetch(`http://127.0.0.1:${port}/api/events`, { headers, signal: controller.signal });
      const state = { text: '' };
      void (async () => {
        const decoder = new TextDecoder();
        for await (const chunk of answer.body) state.text += decoder.decode(chunk);
      })().catch(() => {});
      await waitFor(() => state.text.includes('event: ready'), 'the ready frame');
      state.channel = JSON.parse(/event: ready\ndata: (.*)\n/.exec(state.text)[1]).channel;
      return state;
    };
    const post = (port, channel, target, headers = {}) =>
      fetch(`http://127.0.0.1:${port}/api`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'x-wrpc-channel': channel,
          origin: 'http://page.test',
          ...headers,
        },
        body: JSON.stringify({ type: 'call', id: target, method: target, args: {} }),
      });
    const stream = await opened(a);
    const thread = async (port) => {
      const client = await connectClient(t, wsOf(port));
      return client.call('info/thread', {});
    };
    const holder = await thread(a);
    for (let i = 0; i < 2; i++) {
      stream.text = '';
      const answer = await post(b, stream.channel, 'info/thread');
      assert.strictEqual(answer.status, 202);
      assert.ok(answer.headers.get('access-control-allow-origin'), 'the headers of an ordinary answer');
      await waitFor(() => stream.text.includes(`"result":${holder}`), 'the answer on the stream');
    }
    // The secret and the cookie are read where the stream is.
    const refusal = async (answer) => [answer.status, (await answer.json()).error.code];
    const [id] = stream.channel.split('.');
    assert.deepStrictEqual(await refusal(await post(b, `${id}.guess`, 'info/thread')), [409, 409]);
    assert.deepStrictEqual(await refusal(await post(b, 'nobody.guess', 'info/thread')), [409, 409]);
    assert.deepStrictEqual(await refusal(await post(a, 'nobody.guess', 'info/thread')), [409, 409]);
    // It dies with its thread.
    const dying = await connectClient(t, wsOf(a), { logger: false });
    await assert.rejects(dying.call('work/die', {}));
    await waitFor(
      () => workers.pool('a').stats.ready === 1 && workers.pool('a').stats.restarts === 1,
      'another thread',
    );
    assert.deepStrictEqual(await refusal(await post(b, stream.channel, 'info/thread')), [409, 409]);
    // And one opened in the thread that took its place is found.
    const next = await opened(await portOf('a'));
    assert.strictEqual((await post(b, next.channel, 'info/thread')).status, 202);
  });
});
