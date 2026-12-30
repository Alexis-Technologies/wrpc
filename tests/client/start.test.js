'use strict';

// WrpcClient.start(): a client that is there before its first connection is,
// and is not given up when that one cannot be made.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const {
  defineRouter,
  procedure,
  WrpcClient,
  WrpcError,
  ClientWsTransport,
  ClientHttpTransport,
} = require('../../index.js');
const { bootServer } = require('../helpers/server.js');
const { waitFor } = require('../helpers/wait.js');

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const RECONNECT = { minDelay: 20, maxDelay: 20, jitter: false };

const router = defineRouter({
  chat: {
    echo: procedure({ access: 'public', handler: async (_context, args) => args }),
    ticks: procedure({
      access: 'public',
      handler: async function* () {
        for (let i = 0; i < 1000; i++) {
          yield i;
          await sleep(5);
        }
      },
    }),
  },
});

// A port nobody listens on yet, and a server on it later.
const freePort = async (t) => {
  const { server, port } = await bootServer(t, { router });
  await server.close();
  return port;
};

// Refused, and says nothing of it: what its client says is the client's own.
class DeafTransport extends ClientWsTransport {
  static kind = 'deaf';
  open() {
    return Promise.reject(new Error('deaf'));
  }
}

// What a client logs above info, as `level:event`.
const listening = () => {
  const lines = [];
  const level = (name) => (entry) => lines.push(`${name}:${entry.event}`);
  const logger = { debug: () => {}, info: () => {}, warn: level('warn'), error: level('error'), child: () => logger };
  return { lines, logger };
};

const start = (t, url, options = {}) => {
  const client = WrpcClient.start(url, { heartbeat: false, reconnect: RECONNECT, ...options });
  const errors = [];
  client.on('error', (error) => errors.push(error));
  t.after(() => client.close());
  return { client, errors };
};

describe('WrpcClient.start', () => {
  it('should answer a client at once, and connect it', async (t) => {
    const { url } = await bootServer(t, { router });
    const { client, errors } = start(t, url);
    assert.ok(client instanceof WrpcClient);
    assert.strictEqual(client.active, false);
    let opened = 0;
    let reconnected = 0;
    client.on('open', () => opened++);
    client.on('reconnect', () => reconnected++);
    await waitFor(() => client.active, 'never connected');
    await client.load('chat');
    assert.strictEqual(await client.api.chat.echo(1), 1);
    assert.deepStrictEqual([opened, reconnected, errors.length], [1, 0, 0]);
  });

  it('should go on trying until there is a server, and open then what was asked for before', async (t) => {
    const port = await freePort(t);
    const { client, errors } = start(t, `ws://127.0.0.1:${port}/api`, {
      retry: { attempts: Infinity, minDelay: 5, maxDelay: 10 },
    });
    client.use({ chat: { echo: {}, ticks: { kind: 'subscription' } } });
    const values = [];
    const ends = [];
    client.api.chat.ticks.subscribe({}, { onData: (value) => values.push(value), onError: (e) => ends.push(e) });
    const dropped = client.api.chat.ticks.subscribe({}, { onData: () => assert.fail('unsubscribed') });
    assert.strictEqual(dropped.unsubscribe(), true);
    await assert.rejects(client.call('chat/echo', 1, { retry: false }), { code: 503 });
    const patient = client.api.chat.echo('waited');
    await waitFor(() => client.attempt > 2, 'it gave up');
    assert.ok(errors.length > 0);
    await bootServer(t, { router, port });
    assert.strictEqual(await patient, 'waited');
    await waitFor(() => values.length > 2, 'the feed never opened');
    assert.deepStrictEqual(values.slice(0, 3), [0, 1, 2]);
    assert.deepStrictEqual(ends, []);
  });

  it('should try each transport of a list in every round, and settle on the one that opens', async (t) => {
    const port = await freePort(t);
    const { client } = start(t, `http://127.0.0.1:${port}/api`, { transport: [DeafTransport, ClientHttpTransport] });
    const kinds = [];
    client.on('transport-fallback', ({ to }) => kinds.push(to));
    await waitFor(() => client.active, 'plain requests open without a server');
    assert.deepStrictEqual(kinds, ['http']);
    const both = start(t, `ws://127.0.0.1:${port}/api`, { transport: [DeafTransport, ClientWsTransport] });
    const turns = [];
    both.client.on('transport-fallback', ({ to }) => turns.push(to));
    await waitFor(() => turns.length > 4, 'the list was gone through once');
    assert.deepStrictEqual(turns.slice(0, 4), ['ws', 'deaf', 'ws', 'deaf']);
    await bootServer(t, { router, port });
    await waitFor(() => both.client.active, 'never connected');
    assert.strictEqual(turns.at(-1), 'ws');
  });

  it('should end with reconnect-failed once its retries are spent, the list gone through each time', async (t) => {
    const port = await freePort(t);
    const { client } = start(t, `ws://127.0.0.1:${port}/api`, { reconnect: { ...RECONNECT, retries: 2 } });
    let failed = null;
    client.on('reconnect-failed', (info) => (failed = info));
    await waitFor(() => failed !== null, 'it never gave up');
    assert.deepStrictEqual(failed, { attempts: 2 });
    const once = start(t, `ws://127.0.0.1:${port}/api`, { reconnect: false });
    let ended = 0;
    once.client.on('reconnect-failed', () => ended++);
    await waitFor(() => ended === 1, 'it never said so');
  });

  it('should say an attempt that failed once', async (t) => {
    // No port is dialled here. One that was free a moment ago may be another
    // suite's to listen on by now: an attempt is then answered, and what was
    // counted is the port, not the client.
    class LoudTransport extends ClientWsTransport {
      static kind = 'loud';
      // As a socket fails: a turn after it was asked, said and then refused.
      async open() {
        await null;
        const error = new Error('loud');
        this.emit('error', error);
        throw error;
      }
    }
    const cycle = async (Transport) => {
      const { lines, logger } = listening();
      const { client, errors } = start(t, 'ws://nobody.invalid/api', {
        transport: Transport,
        reconnect: { ...RECONNECT, retries: 2 },
        logger,
      });
      let failed = 0;
      client.on('reconnect-failed', () => failed++);
      await waitFor(() => failed === 1, 'it never gave up');
      return { lines, errors: errors.length };
    };
    // Three attempts: each was two lines and two 'error' events, the
    // transport's and the reconnect cycle's of the same failure.
    assert.deepStrictEqual(await cycle(LoudTransport), {
      lines: ['error:transport.error', 'error:transport.error', 'error:transport.error', 'warn:reconnect.failed'],
      errors: 3,
    });
    // And one whose transport announced nothing is the cycle's to say.
    assert.deepStrictEqual(await cycle(DeafTransport), {
      lines: ['warn:reconnect.open', 'warn:reconnect.open', 'warn:reconnect.open', 'warn:reconnect.failed'],
      errors: 3,
    });
  });

  it('should say a socket that was refused once, whatever answers on its port', async (t) => {
    const port = await freePort(t);
    // The attempts are counted where they fail, not assumed: three, unless
    // somebody listens on the port for a moment and one of them opens.
    let refused = 0;
    class CountedTransport extends ClientWsTransport {
      async open(options) {
        try {
          return await super.open(options);
        } catch (error) {
          refused++;
          throw error;
        }
      }
    }
    const { lines, logger } = listening();
    const { client, errors } = start(t, `ws://127.0.0.1:${port}/api`, {
      transport: CountedTransport,
      reconnect: { ...RECONNECT, retries: 2 },
      logger,
    });
    let failed = 0;
    client.on('reconnect-failed', () => failed++);
    await waitFor(() => failed === 1, 'it never gave up');
    // The two lines an attempt may be said in; whatever else a server that
    // happened to answer made the client say is not this test's.
    const said = lines.filter((line) => line.endsWith(':transport.error') || line.endsWith(':reconnect.open'));
    const told = `${refused} attempts were refused: ${errors.length} 'error' events, lines ${lines.join(', ')}`;
    assert.ok(refused > 0, told);
    assert.strictEqual(errors.length, refused, told);
    assert.deepStrictEqual(
      said,
      Array.from({ length: refused }, () => 'error:transport.error'),
      told,
    );
  });

  it('should call a reconnect only what comes after a connection that was usable', async (t) => {
    const { server, url } = await bootServer(t, { router });
    const told = [];
    const { client } = start(t, url, {
      authenticate: async (_client, info) => {
        told.push(info.reconnected);
        if (told.length === 1) throw new Error('the token store is asleep');
      },
    });
    const events = [];
    for (const name of ['open', 'reconnect', 'close']) client.on(name, () => events.push(name));
    await waitFor(() => events.includes('open'), 'the hook was not run again');
    await sleep(20);
    // The transport opened twice; the client was usable once.
    assert.deepStrictEqual(told, [false, false]);
    assert.deepStrictEqual(events, ['close', 'open']);
    // And what follows a connection that was usable is one.
    for (const each of server.rpc.clients) each.close();
    await waitFor(() => events.includes('reconnect'), 'a real reconnect was not called one');
    assert.strictEqual(told.at(-1), true);
  });

  it('should try a hook that failed again, and sign out where the credential was refused for good', async (t) => {
    const { url } = await bootServer(t, { router });
    let runs = 0;
    const flaky = start(t, url, {
      authenticate: async () => {
        if (++runs < 3) throw new Error('the token store is asleep');
      },
    });
    let opened = 0;
    flaky.client.on('open', () => opened++);
    await waitFor(() => opened === 1, 'the hook was not run again');
    assert.strictEqual(runs, 3);
    const refused = start(t, url, {
      authenticate: async () => {
        throw new WrpcError('No such user', { code: 401, details: { reason: 'unknown', signOut: true } });
      },
    });
    let signedOut = 0;
    refused.client.on('signed-out', () => signedOut++);
    await waitFor(() => signedOut === 1, 'it kept presenting it');
    assert.strictEqual(refused.client.signedOut, true);
    assert.strictEqual(await refused.client.call('chat/echo', 'public'), 'public');
  });

  it('should be over with close(), connected or not', async (t) => {
    const port = await freePort(t);
    const { client } = start(t, `ws://127.0.0.1:${port}/api`);
    const opens = t.mock.method(client, 'open');
    client.close();
    await sleep(80);
    assert.strictEqual(opens.mock.callCount(), 0);
    assert.strictEqual(WrpcClient.connections.has(client), false);
    client.use({ chat: { ticks: { kind: 'subscription' } } });
    assert.throws(() => client.api.chat.ticks.subscribe(), { code: 'ALX_ERR_CLOSED' });
  });

  it('should not open behind a close() that came while it was connecting', async (t) => {
    const { server, url } = await bootServer(t, { router });
    const { client, errors } = start(t, url);
    let opened = 0;
    client.on('open', () => opened++);
    client.close();
    await sleep(60);
    assert.deepStrictEqual([opened, client.active, server.rpc.clients.size], [0, false, 0]);
    assert.deepStrictEqual(errors, [], 'an attempt its owner gave up is nobody’s error');
    await client.open();
    assert.strictEqual(await client.call('chat/echo', 'again'), 'again');
    // Nor behind one that came while it was connecting again.
    let closed = 0;
    client.on('reconnecting', () => {
      setTimeout(() => {
        closed++;
        client.close();
      }, 21);
    });
    for (const each of server.rpc.clients) each.close();
    await waitFor(() => closed === 1, 'it never went to connect again');
    await sleep(60);
    assert.strictEqual(client.active, false);
    // And one of a list goes on to no other candidate.
    const second = start(t, url, { transport: [ClientWsTransport, ClientWsTransport] });
    second.client.on('transport-fallback', () => assert.fail('dialled on'));
    second.client.close();
    await sleep(60);
    assert.strictEqual(second.client.active, false);
  });

  it('should throw for options that are wrong, and leave nothing behind', () => {
    const before = WrpcClient.connections.size;
    assert.throws(() => WrpcClient.start('ftp://host'), { code: 'ALX_ERR_CONFIG' });
    assert.throws(() => WrpcClient.start('ws://host', { transport: 'ws' }), { code: 'ALX_ERR_CONFIG' });
    assert.throws(() => WrpcClient.start('ws://host', { callTimeout: '7' }), { code: 'ALX_ERR_CONFIG' });
    assert.strictEqual(WrpcClient.connections.size, before);
  });
});
