'use strict';

// What outlives a call (since 4.0): `context.watch()` tells the code of an
// invocation, past its end, that the identity it was admitted as is over —
// and what must not tell it so.

const timers = require('node:timers/promises');
const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { defineRouter, procedure, ClientHttpTransport } = require('../../index.js');
const { bearerTransport } = require('../../src/auth/index.js');
const { ClientSseTransport } = require('../../src/sse/index.js');
const { bootServer, connectClient, waitFor } = require('../helpers/server.js');
const { createMetrics, point } = require('../helpers/metrics.js');
const { RemoteStore } = require('../helpers/store.js');

// What a signal aborted with: the refusal's code and reason, or `closed`.
const reasonOf = (reason) => (reason?.name === 'ClosedError' ? 'closed' : [reason?.code, reason?.details?.reason]);

// `jwt:<id>:<expiresAt>` stands for a JWT: no row, a function judges it.
const authenticate = (context, { credential, principal }) => {
  if (principal !== null) return principal;
  if (!credential?.startsWith('jwt:')) return null;
  const parts = credential.split(':');
  return { id: parts[1], expiresAt: Number(parts[2]) };
};
const jwt = (id, ms) => `jwt:${id}:${Date.now() + ms}`;

const boot = async (t, { auth = {}, rows = { t: { id: 'u1' } }, hooks, units = {}, options = {} } = {}) => {
  const store = new RemoteStore();
  for (const token of Object.keys(rows)) store.rows.set(token, rows[token]);
  const seen = { ended: [], admitted: [], clients: [] };
  const watchOf = (context) => {
    const watch = context.watch((principal) => seen.admitted.push(principal));
    // A watch of an identity that is over comes back aborted: no event follows.
    const end = () => seen.ended.push(reasonOf(watch.signal.reason));
    if (watch.signal.aborted) end();
    else watch.signal.addEventListener('abort', end);
    seen.clients.push(context.client);
    return watch;
  };
  let wake = null;
  const router = defineRouter(
    {
      p: {
        watch: procedure({ handler: async (context) => void watchOf(context) }),
        released: procedure({ handler: async (context) => void watchOf(context).release() }),
        slow: procedure({
          handler: async (context) => {
            await new Promise((resolve) => (wake = resolve));
            watchOf(context);
          },
        }),
        open: procedure({ access: 'public', handler: async (context) => void watchOf(context) }),
        signIn: procedure({
          access: 'public',
          handler: async (context, { token, id }) => {
            context.client.startSession(token, { id });
            watchOf(context);
          },
        }),
        whoami: procedure({ handler: async (context) => context.principal?.id ?? context.session?.state.id }),
        renew: procedure({
          access: 'public',
          handler: async (context, { token, id }) => context.client.startSession(token, { id }),
        }),
        restore: procedure({
          access: 'public',
          handler: async (context, { token }) => context.client.restoreSession(token),
        }),
        ...units,
      },
    },
    { hooks: hooks?.(watchOf) },
  );
  const booted = await bootServer(t, {
    router,
    sessions: { store, transport: bearerTransport() },
    auth,
    logger: false,
    ...options,
  });
  return { ...booted, store, seen, wake: () => wake() };
};

const bearer = (token) => ({ headers: { authorization: `Bearer ${token}` } });

// A bare socket: packets a client of ours would not send.
const peer = async (t, url, headers = {}) => {
  const socket = new WebSocket(url, { protocols: ['wrpc.v2'], headers });
  t.after(() => socket.close());
  const packets = [];
  socket.onmessage = ({ data }) => packets.push(...[].concat(JSON.parse(data)));
  await new Promise((resolve) => (socket.onopen = resolve));
  let n = 0;
  const call = async (method, args = {}, auth = undefined) => {
    const id = `c${++n}`;
    socket.send(JSON.stringify({ type: 'call', id, method, args, auth }));
    await waitFor(() => packets.some((packet) => packet.id === id));
    return packets.find((packet) => packet.id === id);
  };
  return { call, socket };
};

const watching = async (t, booted, options = bearer('t'), method = 'p/watch') => {
  const client = await connectClient(t, booted.url, options);
  await client.call(method);
  await waitFor(() => booted.seen.clients.length === 1, 'the watch is taken');
  return client;
};

describe('Context#watch: the end of the identity a call was admitted as', () => {
  it('should abort with a revocation of its subject', async (t) => {
    const booted = await boot(t);
    await watching(t, booted);
    await booted.server.rpc.revoke({ subject: 'u1' });
    await waitFor(() => booted.seen.ended.length === 1);
    assert.deepEqual(booted.seen.ended, [[401, 'revoked']]);
  });

  it("should abort at its principal's expiresAt", async (t) => {
    const booted = await boot(t, { rows: { t: { id: 'u1', expiresAt: Date.now() + 300 } } });
    await watching(t, booted);
    await waitFor(() => booted.seen.ended.length === 1);
    assert.deepEqual(booted.seen.ended, [[401, 'expired']]);
  });

  it('should abort 403 once a look finds the right taken away', async (t) => {
    const auth = { revalidate: 40, preAuthorize: (context, principal) => principal.role === 'admin' };
    const booted = await boot(t, { auth, rows: { t: { id: 'u1', role: 'admin' } } });
    await watching(t, booted);
    booted.store.rows.set('t', { id: 'u1', role: 'guest' });
    await waitFor(() => booted.seen.ended.length === 1);
    assert.deepEqual(booted.seen.ended, [[403, 'forbidden']]);
  });

  it('should abort when the packet credential it came with is revoked', async (t) => {
    const booted = await boot(t);
    await watching(t, booted, { credential: () => 't' });
    await booted.server.rpc.revoke({ token: 't' });
    await waitFor(() => booted.seen.ended.length === 1);
    assert.deepEqual(booted.seen.ended, [[401, 'revoked']]);
  });

  it('should abort `expired` once another user signs in on the connection', async (t) => {
    const booted = await boot(t);
    const client = await watching(t, booted);
    await client.call('p/renew', { token: 't2', id: 'u2' });
    await waitFor(() => booted.seen.ended.length === 1);
    assert.deepEqual(booted.seen.ended, [[401, 'expired']]);
  });

  it('should abort `expired` once a session of another user is restored on the connection', async (t) => {
    const booted = await boot(t, { rows: { t: { id: 'u1' }, t2: { id: 'u2' } } });
    const client = await watching(t, booted);
    assert.equal(await client.call('p/restore', { token: 't2' }), true);
    await waitFor(() => booted.seen.ended.length === 1);
    assert.deepEqual(booted.seen.ended, [[401, 'expired']]);
    assert.equal(await client.call('p/whoami'), 'u2');
  });

  it('should abort at the expiresAt of a JWT the connection came with', async (t) => {
    const booted = await boot(t, { auth: { authenticate }, rows: {} });
    await watching(t, booted, bearer(jwt('u1', 300)));
    await waitFor(() => booted.seen.ended.length === 1);
    assert.deepEqual(booted.seen.ended, [[401, 'expired']]);
  });

  it('should abort with the connection', async (t) => {
    const booted = await boot(t);
    const client = await watching(t, booted);
    await client.close();
    await waitFor(() => booted.seen.ended.length === 1);
    assert.deepEqual(booted.seen.ended, ['closed']);
  });
});

describe('Context#watch: what does not end it', () => {
  it('should stay through a session renewed for the same user, and end with the new one', async (t) => {
    const booted = await boot(t);
    const client = await watching(t, booted);
    await client.call('p/renew', { token: 't2', id: 'u1' });
    await timers.setTimeout(80);
    assert.deepEqual(booted.seen.ended, []);
    await booted.server.rpc.revoke({ token: 't2' });
    await waitFor(() => booted.seen.ended.length === 1);
    assert.deepEqual(booted.seen.ended, [[401, 'revoked']]);
  });

  it('should stay through a session of the same user restored on the connection', async (t) => {
    const booted = await boot(t, { rows: { t: { id: 'u1' }, t2: { id: 'u1' } } });
    const client = await watching(t, booted);
    assert.equal(await client.call('p/restore', { token: 't2' }), true);
    await timers.setTimeout(80);
    assert.deepEqual(booted.seen.ended, []);
    await booted.server.rpc.revoke({ token: 't2' });
    await waitFor(() => booted.seen.ended.length === 1);
    assert.deepEqual(booted.seen.ended, [[401, 'revoked']]);
  });

  it('should stay through a packet credential renewed before it ran out', async (t) => {
    const booted = await boot(t, { auth: { authenticate, revalidate: 0 }, rows: {} });
    const socket = await peer(t, booted.url);
    await socket.call('p/watch', {}, jwt('u1', 300));
    assert.equal((await socket.call('p/whoami', {}, jwt('u1', 60_000))).result, 'u1');
    await timers.setTimeout(450);
    assert.deepEqual(booted.seen.ended, []);
  });

  for (const [title, id, ended] of [
    ['go on when the same user', 'u1', []],
    ['abort `expired` when another user', 'u2', [[401, 'expired']]],
  ]) {
    it(`should ${title} signed in while the handler was awaiting`, async (t) => {
      const booted = await boot(t);
      const client = await connectClient(t, booted.url, bearer('t'));
      const slow = client.call('p/slow');
      await timers.setTimeout(30);
      await client.call('p/renew', { token: 't2', id });
      booted.wake();
      await slow;
      await timers.setTimeout(80);
      assert.deepEqual(booted.seen.ended, ended);
    });
  }

  it('should not ask the functions again at once for a watch on a JWT connection older than revalidate', async (t) => {
    let runs = 0;
    const counted = (...args) => {
      runs++;
      return authenticate(...args);
    };
    const booted = await boot(t, { auth: { authenticate: counted, revalidate: 100 }, rows: {} });
    const client = await connectClient(t, booted.url, bearer(jwt('u1', 60_000)));
    assert.equal(await client.call('p/whoami'), 'u1');
    await timers.setTimeout(250);
    runs = 0;
    await client.call('p/watch');
    await timers.setTimeout(40);
    assert.equal(runs, 1, "the call's own admission, and no second look on top of it");
  });

  it('should tell onAdmitted the principal of every look that passed', async (t) => {
    const booted = await boot(t, { auth: { revalidate: 40 }, rows: { t: { id: 'u1', role: 'admin' } } });
    await watching(t, booted);
    booted.store.rows.set('t', { id: 'u1', role: 'editor' });
    await waitFor(() => booted.seen.admitted.some((principal) => principal.role === 'editor'), 'the new role is told');
    assert.deepEqual(booted.seen.ended, []);
  });
});

describe('Context#watch: a JWT a function of the router or a unit judges', () => {
  for (const level of ['router', 'unit']) {
    it(`should keep a public watch through its looks under the ${level}'s authenticate`, async (t) => {
      const ended = [];
      const open = async (context) => {
        const { signal } = context.watch();
        signal.addEventListener('abort', () => ended.push(reasonOf(signal.reason)));
      };
      const unit = {
        ping: procedure({ handler: async () => 'pong' }),
        open: procedure({ access: 'public', handler: open }),
      };
      if (level === 'unit') unit.auth = { authenticate };
      const router = defineRouter({ p: unit }, level === 'router' ? { auth: { authenticate } } : {});
      const sessions = { store: new RemoteStore(), transport: bearerTransport() };
      const { url } = await bootServer(t, { router, sessions, auth: { revalidate: 40 }, logger: false });
      const client = await connectClient(t, url, bearer(jwt('u1', 600)));
      assert.equal(await client.call('p/ping'), 'pong');
      await client.call('p/open');
      await timers.setTimeout(200);
      assert.deepEqual(ended, [], 'three looks and more, none of them `invalid`');
      await waitFor(() => ended.length === 1);
      assert.deepEqual(ended, [[401, 'expired']]);
    });
  }
});

describe('Context#watch: what it is counted as', () => {
  it('should count the live watches and holds, and what ended with its identity', async (t) => {
    const metrics = createMetrics();
    t.after(() => metrics.provider.shutdown());
    const units = { join: procedure({ handler: async (context) => context.join('r') }) };
    const booted = await boot(t, { units, options: { telemetry: { meter: metrics.meter } } });
    const client = await watching(t, booted);
    assert.equal(await client.call('p/join'), true);
    const of = async (name, match) => point(await metrics.collect(), name, match)?.value ?? 0;
    const live = (kind) => of('wrpc.server.watches', (attributes) => attributes['wrpc.watch.kind'] === kind);
    const ended = (kind) =>
      of(
        'wrpc.server.identity.ends',
        (attributes) => attributes['wrpc.watch.kind'] === kind && attributes['wrpc.auth.reason'] === 'revoked',
      );
    assert.deepEqual([await live('watch'), await live('room')], [1, 1]);
    await booted.server.rpc.revoke({ subject: 'u1' });
    await waitFor(() => booted.seen.ended.length === 1);
    assert.deepEqual(
      [await live('watch'), await live('room'), await ended('watch'), await ended('room')],
      [0, 0, 1, 1],
    );
  });
});

describe('Context#watch: its bounds', () => {
  it('should leave nothing under watch once released, however often', async (t) => {
    const booted = await boot(t);
    const client = await connectClient(t, booted.url, bearer('t'));
    for (let i = 0; i < 300; i++) await client.call('p/released');
    const memory = booted.seen.clients[0].authState;
    assert.equal(memory.feeds.size, 0);
    assert.equal(memory.timer, null);
    assert.deepEqual(booted.seen.ended, []);
  });

  it('should refuse a watch past maxSubscriptions', async (t) => {
    const booted = await boot(t, { options: { maxSubscriptions: 2 } });
    const client = await connectClient(t, booted.url, bearer('t'));
    await client.call('p/watch');
    await client.call('p/watch');
    await assert.rejects(client.call('p/watch'), { code: 429 });
  });

  it('should end with its HTTP request', async (t) => {
    const booted = await boot(t);
    await watching(t, booted, { ...bearer('t'), transport: ClientHttpTransport });
    await waitFor(() => booted.seen.ended.length === 1);
    assert.deepEqual(booted.seen.ended, ['closed']);
  });

  it('should abort on an SSE channel as on a socket', async (t) => {
    const booted = await boot(t);
    const client = await connectClient(t, `${booted.origin}${booted.server.rpc.basePath}`, {
      ...bearer('t'),
      transport: ClientSseTransport,
    });
    await client.call('p/watch');
    await booted.server.rpc.revoke({ subject: 'u1' });
    await waitFor(() => booted.seen.ended.length === 1);
    assert.deepEqual(booted.seen.ended, [[401, 'revoked']]);
  });
});

describe('Context#watch: an invocation the gate did not admit', () => {
  it('should follow the session a public procedure started', async (t) => {
    const booted = await boot(t, { rows: {} });
    const client = await connectClient(t, booted.url);
    await client.call('p/signIn', { token: 't9', id: 'u9' });
    await booted.server.rpc.revoke({ subject: 'u9' });
    await waitFor(() => booted.seen.ended.length === 1);
    assert.deepEqual(booted.seen.ended, [[401, 'revoked']]);
  });

  it('should follow the session from an onConnect hook, through client.createContext()', async (t) => {
    const hooks = (watchOf) => ({
      onConnect: async (client) => {
        await client.sessionReady;
        if (client.session) watchOf(client.createContext());
      },
    });
    const booted = await boot(t, { hooks });
    await connectClient(t, booted.url, bearer('t'));
    await waitFor(() => booted.seen.clients.length === 1);
    await booted.server.rpc.revoke({ subject: 'u1' });
    await waitFor(() => booted.seen.ended.length === 1);
    assert.deepEqual(booted.seen.ended, [[401, 'revoked']]);
  });

  it('should judge at once a JWT whose first call was public, and abort at its expiresAt', async (t) => {
    const booted = await boot(t, { auth: { authenticate }, rows: {} });
    await watching(t, booted, bearer(jwt('u1', 300)), 'p/open');
    await waitFor(() => booted.seen.admitted.length === 1, 'onAdmitted heard the first word');
    assert.equal(booted.seen.admitted[0].id, 'u1');
    await waitFor(() => booted.seen.ended.length === 1);
    assert.deepEqual(booted.seen.ended, [[401, 'expired']]);
  });

  it('should abort at once on a token the functions do not admit', async (t) => {
    const booted = await boot(t, { auth: { authenticate }, rows: {} });
    await watching(t, booted, bearer('bogus'), 'p/open');
    await waitFor(() => booted.seen.ended.length === 1);
    assert.deepEqual(booted.seen.ended, [[401, 'invalid']]);
  });

  it('should abort at once on a connection whose session was revoked', async (t) => {
    const booted = await boot(t);
    const client = await connectClient(t, booted.url, bearer('t'));
    assert.equal(await client.call('p/whoami'), 'u1');
    await booted.server.rpc.revoke({ token: 't' });
    await client.call('p/open');
    assert.deepEqual(booted.seen.ended, [[401, 'revoked']]);
  });

  it('should wait for nothing but the close on a connection that is nobody', async (t) => {
    const booted = await boot(t);
    const client = await watching(t, booted, {}, 'p/open');
    await booted.server.rpc.revoke({ subject: 'u1' });
    await timers.setTimeout(40);
    assert.deepEqual(booted.seen.ended, []);
    await client.close();
    await waitFor(() => booted.seen.ended.length === 1);
    assert.deepEqual(booted.seen.ended, ['closed']);
  });

  it('should end with the close alone on a host without auth', async (t) => {
    const store = new RemoteStore();
    store.rows.set('t', { id: 'u1' });
    const ended = [];
    const router = defineRouter({
      p: {
        watch: procedure({
          handler: async (context) => {
            const { signal } = context.watch();
            signal.addEventListener('abort', () => ended.push(reasonOf(signal.reason)));
          },
        }),
      },
    });
    const { server, url } = await bootServer(t, { router, sessions: { store, transport: bearerTransport() } });
    const client = await connectClient(t, url, bearer('t'));
    await client.call('p/watch');
    await server.rpc.revoke({ subject: 'u1' });
    await timers.setTimeout(40);
    assert.deepEqual(ended, []);
    await client.close();
    await waitFor(() => ended.length === 1);
    assert.deepEqual(ended, ['closed']);
  });

  it('should refuse an onAdmitted that is no function', async (t) => {
    const router = defineRouter({
      p: { bad: procedure({ access: 'public', handler: async (context) => context.watch('soon') }) },
    });
    const { url } = await bootServer(t, { router });
    const client = await connectClient(t, url);
    await assert.rejects(client.call('p/bad'), { code: 500 });
  });
});
