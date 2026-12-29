'use strict';

// The client's `retry` on a subscription: a feed that ended with a code of
// `retry.on` is opened again from the last eventId it saw, after the pause
// of a call's retry — and only once, whatever happens during the pause.

const timers = require('node:timers/promises');
const { once } = require('node:events');
const { spawn } = require('node:child_process');
const path = require('node:path');
const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { defineRouter, procedure, tracked } = require('../../index.js');
const { WrpcClientProxy, ClientEventTransport } = require('../../src/worker/index.js');
const { defineHooks } = require('../../src/client/hooks.js');
const { ClientSseTransport } = require('../../src/sse/index.js');
const { bootServer, connectClient, waitFor } = require('../helpers/server.js');
const { recorder } = require('../helpers/recorder.js');

const PUBLIC = Object.freeze({ access: 'public' });
const FAST = Object.freeze({ minDelay: 1, maxDelay: 2, jitter: false });
const RECONNECT = Object.freeze({ minDelay: 5, maxDelay: 5, jitter: false });
const HOOKS = Object.freeze({ onRequest: async () => {} });
const coded = (code) => Object.assign(new Error('Busy'), { code, expose: true });

// A feed that is refused with each code of `codes` in turn, then with
// `always`, and otherwise says a number of its own (`quiet`: nothing) and
// stays open until `cut` ends it. `opens` is what each subscribe asked for.
const boot = async (t, options = {}) => {
  const state = { opens: [], codes: [], always: 0, said: 0, signedIn: 0, cut: null };
  const router = defineRouter({
    auth: { signIn: procedure({ ...PUBLIC, handler: async () => ++state.signedIn }) },
    feed: {
      ticks: procedure.subscription({
        ...PUBLIC,
        handler: async function* (context, { quiet = false }, { lastEventId, signal }) {
          state.opens.push(lastEventId ?? null);
          const code = state.codes.shift() ?? state.always;
          if (code) throw coded(code);
          const over = new Promise((resolve) => {
            state.cut = resolve;
            signal.addEventListener('abort', () => resolve(0), { once: true });
          });
          if (!quiet) {
            state.said++;
            yield tracked(String(state.said), state.said);
          }
          const cut = await over;
          if (cut) throw coded(cut);
        },
      }),
    },
  });
  const booted = await bootServer(t, { router, ...options });
  const drop = () => {
    for (const client of booted.server.rpc.clients) client.close();
  };
  return { ...booted, state, drop };
};

const dial = async (t, url, options = {}) => {
  const client = await connectClient(t, url, { logger: false, ...options });
  client.use({ feed: { ticks: { kind: 'subscription' } } });
  return client;
};

const listen = (client, args = {}, options = {}) => {
  const seen = [];
  const ended = [];
  const handle = client.api.feed.ticks.subscribe(args, {
    onData: (value) => void seen.push(value),
    onError: (error) => void ended.push(error.code),
    onEnd: () => void ended.push('end'),
    ...options,
  });
  return { handle, seen, ended };
};

// The time in which something that must not happen would have.
const lull = (ms = 60) => timers.setTimeout(ms);

describe('client: retry of a feed', () => {
  for (const [name, hooks] of [
    ['', undefined],
    [', behind hooks', HOOKS],
  ]) {
    it(`should open again a feed refused on the way back, from where it was${name}`, async (t) => {
      const { url, state, drop } = await boot(t);
      const client = await dial(t, url, {
        hooks: defineHooks(hooks),
        reconnect: RECONNECT,
        retry: { attempts: 5, ...FAST },
      });
      const { handle, seen, ended } = listen(client);
      await waitFor(() => seen.length === 1, 'the feed never opened');
      state.codes = [503, 503, 503];
      drop();
      await waitFor(() => seen.length === 2, 'the feed never came back');
      assert.deepEqual(state.opens, [null, '1', '1', '1', '1']);
      assert.deepEqual(seen, [1, 2]);
      assert.deepEqual(ended, []);
      assert.deepEqual([handle.closed, handle.lastEventId], [false, '2']);
    });

    it(`should end with the refusal once its attempts are over${name}`, async (t) => {
      const { url, state } = await boot(t);
      state.always = 503;
      const client = await dial(t, url, { hooks: defineHooks(hooks), retry: { attempts: 2, ...FAST } });
      const { handle, seen, ended } = listen(client);
      await waitFor(() => ended.length > 0, 'the feed never ended');
      await lull();
      assert.deepEqual(ended, [503]);
      assert.deepEqual(state.opens, [null, null, null]);
      assert.deepEqual([seen, handle.closed], [[], true]);
    });
  }

  it('should keep a for await loop waiting, and throw into it at the end', async (t) => {
    const { url, state } = await boot(t);
    const client = await dial(t, url, { retry: { attempts: 2, ...FAST } });
    state.codes = [503, 503];
    const values = client.api.feed.ticks.iterate({});
    assert.deepEqual(await values.next(), { done: false, value: 1 });
    state.always = 503;
    state.cut(503);
    await assert.rejects(values.next(), { code: 503 });
    assert.deepEqual(state.opens, [null, null, null, '1', '1']);
  });

  it('should open again an open feed that failed', async (t) => {
    const { url, state } = await boot(t);
    const client = await dial(t, url, { retry: { attempts: 1, ...FAST } });
    const { seen, ended } = listen(client);
    await waitFor(() => seen.length === 1, 'the feed never opened');
    state.cut(503);
    await waitFor(() => seen.length === 2, 'the feed never came back');
    assert.deepEqual([state.opens, ended], [[null, '1'], []]);
  });

  it('should count its attempts anew once a value came', async (t) => {
    const { url, state } = await boot(t);
    const client = await dial(t, url, { retry: { attempts: 1, ...FAST } });
    const { seen, ended } = listen(client);
    for (let round = 1; round <= 3; round++) {
      await waitFor(() => seen.length === round, `the feed never opened (${round})`);
      state.codes = [];
      state.cut(503);
    }
    await waitFor(() => seen.length === 4, 'the count went on through values');
    assert.deepEqual(ended, []);
  });

  it('should count anew for a quiet feed that was open for the time of a call', async (t) => {
    const { url, state } = await boot(t);
    const client = await dial(t, url, { callTimeout: 500, retry: { attempts: 1, ...FAST } });
    const { ended } = listen(client, { quiet: true });
    await waitFor(() => state.opens.length === 1, 'the feed never opened');
    state.cut(503);
    await waitFor(() => state.opens.length === 2, 'the feed never came back');
    await timers.setTimeout(700);
    state.cut(503);
    await waitFor(() => state.opens.length === 3, 'a quiet feed was not taken for an open one');
    assert.deepEqual(ended, []);
    // Refused again at once: that was no open feed.
    state.cut(503);
    await waitFor(() => ended.length > 0, 'the count began anew for a feed just opened');
    assert.deepEqual([ended, state.opens.length], [[503], 3]);
  });

  it('should go on counting through a reconnect', async (t) => {
    const { url, state, drop } = await boot(t);
    const retry = { attempts: 1, minDelay: 40, maxDelay: 40, jitter: false };
    const client = await dial(t, url, { reconnect: RECONNECT, retry });
    state.always = 503;
    const { ended } = listen(client);
    await waitFor(() => state.opens.length === 1, 'the feed was never asked for');
    drop();
    await waitFor(() => ended.length > 0, 'the feed never ended');
    assert.deepEqual([ended, state.opens.length], [[503], 2]);
  });

  it('should take attempts: Infinity', async (t) => {
    const { url, state } = await boot(t);
    const client = await dial(t, url, { retry: { attempts: Infinity, ...FAST } });
    state.codes = Array.from({ length: 25 }, () => 503);
    const { seen, ended } = listen(client);
    await waitFor(() => seen.length === 1, 'the feed never opened');
    assert.deepEqual([state.opens.length, ended], [26, []]);
  });

  it('should say each pause in the log', async (t) => {
    const { url, state } = await boot(t);
    const log = recorder();
    const retry = { attempts: 3, minDelay: 1, maxDelay: 2, jitter: false };
    const client = await dial(t, url, { logger: log.writer, retry });
    state.codes = [503, 503];
    const { handle, seen } = listen(client);
    await waitFor(() => seen.length === 1, 'the feed never opened');
    const line = { level: 'info', event: 'subscription.retry', id: handle.id, method: 'feed/ticks', code: 503 };
    const lines = log.all('subscription.retry').map(({ level, event, id, method, code, attempt, delay }) => {
      return { level, event, id, method, code, attempt, delay };
    });
    assert.deepEqual(lines, [
      { ...line, attempt: 1, delay: 1 },
      { ...line, attempt: 2, delay: 2 },
    ]);
  });

  it('should leave a refusal the policy does not list, and a client without one, as they were', async (t) => {
    const { url, state } = await boot(t);
    for (const [code, retry] of [
      [418, { attempts: 3, ...FAST }],
      [503, undefined],
    ]) {
      state.opens = [];
      state.codes = [code];
      const client = await dial(t, url, { retry });
      const { handle, ended } = listen(client);
      await waitFor(() => ended.length > 0, 'the feed never ended');
      await lull(20);
      assert.deepEqual([ended, state.opens, handle.closed], [[code], [null], true]);
    }
  });

  it('should be the same over SSE', async (t) => {
    const { origin, state } = await boot(t);
    const client = await dial(t, `${origin}/api`, { transport: ClientSseTransport, retry: { attempts: 3, ...FAST } });
    state.codes = [503, 503];
    const { seen, ended } = listen(client);
    await waitFor(() => seen.length === 1, 'the feed never opened');
    assert.deepEqual([state.opens.length, ended], [3, []]);
  });
});

describe('client: the pause of a feed', () => {
  // Long beside what a test does in it, and over within a lull.
  const PAUSE = Object.freeze({ attempts: 5, minDelay: 300, maxDelay: 300, jitter: false });
  const OVER = 450;
  const inPause = async (t, { hooks, retry = PAUSE, ...options } = {}) => {
    const booted = await boot(t);
    const { url, state } = booted;
    const log = recorder();
    const client = await dial(t, url, { logger: log.writer, hooks: defineHooks(hooks), retry, ...options });
    const sent = t.mock.method(client, 'send');
    state.codes = [503];
    const feed = listen(client);
    await waitFor(() => log.find('subscription.retry') !== undefined, 'the feed was never refused');
    const packets = (type) => sent.mock.calls.filter(({ arguments: [packet] }) => packet.type === type).length;
    return { ...booted, client, packets, ...feed };
  };

  for (const [name, hooks] of [
    ['', undefined],
    [', behind hooks', HOOKS],
  ]) {
    it(`should end with an unsubscribe, which nobody else is told of${name}`, async (t) => {
      const { state, handle, ended, packets } = await inPause(t, { hooks });
      assert.equal(handle.closed, false);
      assert.equal(handle.unsubscribe(), true);
      await lull(OVER);
      assert.deepEqual([state.opens.length, ended, handle.closed], [1, [], true]);
      // The server has no such feed any more.
      assert.deepEqual([packets('subscribe'), packets('unsubscribe')], [1, 0]);
    });

    it(`should open the feed once for a reconnect that came first${name}`, async (t) => {
      const { state, seen, ended, drop } = await inPause(t, { hooks, reconnect: RECONNECT });
      drop();
      await waitFor(() => seen.length === 1, 'the feed never came back');
      await lull(OVER);
      assert.deepEqual([state.opens.length, seen, ended], [2, [1], []]);
    });
  }

  it('should end with the client, as an open feed does', async (t) => {
    const { client, state, ended } = await inPause(t);
    client.close();
    await lull(OVER);
    assert.deepEqual([state.opens.length, ended], [1, ['end']]);
  });

  it('should not open a feed on a new connection before its credential was presented', async (t) => {
    // How many times the feed had been asked for when each sign-in was through.
    const opened = [];
    let state = null;
    const authenticate = async (client, { reconnected }) => {
      if (reconnected) await lull(OVER);
      await client.call('auth/signIn');
      opened.push(state?.opens.length ?? 0);
    };
    const paused = await inPause(t, { authenticate, reconnect: RECONNECT });
    ({ state } = paused);
    paused.drop();
    await waitFor(() => paused.seen.length === 1, 'the feed never came back');
    // The pause of the connection before ran out during the sign-in.
    assert.deepEqual([opened, state.opens.length], [[0, 1], 2]);
  });

  // A feed whose refusal the hooks still hold when its connection goes:
  // `release` lets go of it.
  const held = async (t, options) => {
    const booted = await boot(t);
    let release = null;
    const isHeld = new Promise((resolve) => {
      release = resolve;
    });
    let refusals = 0;
    const hooks = {
      onError: async () => {
        refusals++;
        await isHeld;
      },
    };
    const authenticate = options.authenticate?.(booted.state, release);
    const settings = {
      observerTimeout: Infinity,
      reconnect: RECONNECT,
      ...options,
      hooks: defineHooks(hooks),
      authenticate,
    };
    const client = await dial(t, booted.url, settings);
    booted.state.codes = [503];
    const feed = listen(client);
    await waitFor(() => refusals === 1, 'the feed was never refused');
    const closed = once(client, 'close');
    booted.drop();
    await closed;
    return { ...booted, release, ...feed };
  };

  it('should not begin without a connection: the reconnect opens the feed', async (t) => {
    const reconnect = { minDelay: 200, maxDelay: 200, jitter: false };
    const { state, release, seen, ended } = await held(t, { reconnect, retry: { attempts: 5, ...FAST } });
    release();
    await waitFor(() => seen.length === 1, 'the feed never came back');
    await lull();
    assert.deepEqual([state.opens.length, ended], [2, []]);
  });

  for (const [name, minDelay] of [
    ['shorter', 1],
    ['longer', 300],
  ]) {
    it(`should not begin on the connection after, with a pause ${name} than its sign-in`, async (t) => {
      // How many times the feed had been asked for when each sign-in was through.
      const opened = [];
      const authenticate =
        (state, release) =>
        async (client, { reconnected }) => {
          if (reconnected) {
            release();
            await lull(100);
          }
          await client.call('auth/signIn');
          opened.push(state.opens.length);
        };
      const retry = { attempts: 5, minDelay, maxDelay: minDelay, jitter: false };
      const { state, seen, ended } = await held(t, { authenticate, retry });
      await waitFor(() => seen.length === 1, 'the feed never came back');
      await lull(minDelay + 150);
      assert.deepEqual([opened, state.opens.length, ended], [[0, 1], 2, []]);
    });
  }

  it('should not hold a process that closed its client', async (t) => {
    const { url, state } = await boot(t);
    state.always = 503;
    const script = `
      const { WrpcClient } = require('./index.js');
      (async () => {
        const retry = { attempts: 3, minDelay: 60000, maxDelay: 60000, jitter: false };
        const client = await WrpcClient.connect('${url}', { heartbeat: false, reconnect: false, logger: false, retry });
        client.use({ feed: { ticks: { kind: 'subscription' } } });
        client.api.feed.ticks.subscribe({});
        setTimeout(() => client.close(), 100);
      })();`;
    const child = spawn(process.execPath, ['-e', script], { cwd: path.resolve(__dirname, '../..'), stdio: 'ignore' });
    t.after(() => child.kill());
    const [code] = await once(child, 'exit', { signal: AbortSignal.timeout(10_000) });
    assert.deepEqual([code, state.opens.length], [0, 1]);
  });
});

describe('client: retry of a feed beside what else opens it', () => {
  it('should leave a credential that ran out to the refresh, at the cost of no attempt', async (t) => {
    for (const codes of [
      [401, 503],
      [503, 401],
    ]) {
      const { url, state } = await boot(t);
      let refreshes = 0;
      const refresh = { retry: false, handler: async () => void refreshes++ };
      const client = await dial(t, url, { refresh, retry: { attempts: 1, on: [401, 503], ...FAST } });
      state.codes = [...codes];
      const { seen, ended } = listen(client);
      await waitFor(() => seen.length === 1, `the feed never opened after ${codes}`);
      assert.deepEqual([refreshes, state.opens.length, ended], [1, 3, []]);
    }
  });

  it('should make an attempt of its own of every try, for the hooks', async (t) => {
    const { url, state } = await boot(t);
    const trace = [];
    const hooks = {
      onRequest: async (context) => void trace.push(['onRequest', context.attempt]),
      onError: async (context, error) => void trace.push(['onError', context.attempt, error.code]),
    };
    const client = await dial(t, url, { hooks: defineHooks(hooks), retry: { attempts: 2, ...FAST } });
    state.codes = [503, 503];
    const { seen } = listen(client);
    await waitFor(() => seen.length === 1, 'the feed never opened');
    assert.deepEqual(trace, [
      ['onRequest', 1],
      ['onError', 1, 503],
      ['onRequest', 2],
      ['onError', 2, 503],
      ['onRequest', 3],
    ]);
  });

  it("should not repeat what this side's own hook refused", async (t) => {
    const { url, state } = await boot(t);
    const refuse = async () => {
      throw coded(503);
    };
    // In front of the subscribe, and over the server's own refusal.
    for (const [hooks, opens] of [
      [{ onRequest: refuse }, []],
      [{ preParsing: refuse }, [null]],
    ]) {
      state.opens = [];
      state.codes = [503];
      const client = await dial(t, url, { hooks: defineHooks(hooks), retry: { attempts: 3, ...FAST } });
      const { ended } = listen(client);
      await waitFor(() => ended.length > 0, 'the feed never ended');
      await lull(20);
      assert.deepEqual([ended, state.opens], [[503], opens]);
    }
  });
});

describe('client: retry of a feed behind a worker', () => {
  // A worker in this process: what the page posts to it, its proxy hears.
  const workerOf = (t, options) => {
    const listeners = [];
    const saved = globalThis.self;
    globalThis.self = {
      addEventListener: (type, listener) => void listeners.push({ type, listener }),
      location: { protocol: 'http:', host: '127.0.0.1' },
    };
    const proxy = new WrpcClientProxy({ logger: false, ...options });
    t.after(() => {
      proxy.close();
      if (saved === undefined) delete globalThis.self;
      else globalThis.self = saved;
    });
    const postMessage = (data, ports = []) => {
      for (const { type, listener } of listeners) if (type === 'message') listener({ data, ports });
    };
    return { postMessage };
  };

  it('should bring back the feeds of a page whose worker lost its server', async (t) => {
    const first = await boot(t);
    const worker = workerOf(t, { url: first.url, reconnect: { minDelay: 20, maxDelay: 20, jitter: false } });
    const page = await dial(t, 'ws://page.test', {
      transport: ClientEventTransport,
      worker,
      retry: { attempts: Infinity, minDelay: 10, maxDelay: 20 },
    });
    page.on('error', () => {});
    const { handle, seen, ended } = listen(page);
    await waitFor(() => seen.length === 1, 'the feed never opened');
    await first.server.close();
    // Long enough for the page to ask while there is nobody to ask.
    await lull(100);
    assert.deepEqual([ended, handle.closed], [[], false]);
    const second = await boot(t, { port: first.port });
    await waitFor(() => seen.length === 2, 'the feed never came back');
    assert.deepEqual(second.state.opens, ['1']);
    assert.deepEqual(ended, []);
  });

  it('should tell a page without retry that its subscribe went nowhere', async (t) => {
    const { server, url } = await boot(t);
    const worker = workerOf(t, { url, reconnect: { minDelay: 1000, maxDelay: 1000, jitter: false } });
    const page = await dial(t, 'ws://page.test', { transport: ClientEventTransport, worker });
    await server.close();
    const { handle, ended } = listen(page);
    await waitFor(() => ended.length > 0, 'the page was told nothing');
    assert.deepEqual([ended, handle.closed], [[503], true]);
  });
});
