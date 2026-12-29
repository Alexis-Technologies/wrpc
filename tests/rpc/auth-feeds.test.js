'use strict';

// A feed under the per-call gate's watch (since 4.0): what must end it, what
// must not, and what it survives — whatever its peer does with ids and
// credentials.

const timers = require('node:timers/promises');
const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { defineRouter, procedure, WrpcError } = require('../../index.js');
const { bearerTransport } = require('../../src/auth/index.js');
// Registers the client transport the resume below runs on.
const { ClientSseTransport } = require('../../src/sse/index.js');
const { bootServer, connectClient, waitFor } = require('../helpers/server.js');
const { recorder } = require('../helpers/recorder.js');
const { RemoteStore } = require('../helpers/store.js');

const ticking = async function* () {
  for (let i = 0; ; i++) {
    yield i;
    await timers.setTimeout(10);
  }
};

const boot = async (t, { auth = {}, rows = { t: { id: 'u1' } }, hooks, units = {}, logger = false } = {}) => {
  const store = new RemoteStore();
  for (const token of Object.keys(rows)) store.rows.set(token, rows[token]);
  const router = defineRouter(
    {
      p: {
        feed: procedure({ handler: ticking }),
        whoami: procedure({ handler: async (context) => context.principal?.id ?? null }),
        logout: procedure({ handler: async (context) => context.client.finalizeSession() }),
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
    { hooks },
  );
  const booted = await bootServer(t, { router, sessions: { store, transport: bearerTransport() }, auth, logger });
  return { ...booted, store };
};

const bearer = (token) => ({ headers: { authorization: `Bearer ${token}` } });

// A bare socket: the packets a client of ours would not send.
const peer = async (t, url, headers = {}) => {
  const socket = new WebSocket(url, { protocols: ['wrpc.v2'], headers });
  t.after(() => socket.close());
  const packets = [];
  socket.onmessage = ({ data }) => packets.push(...[].concat(JSON.parse(data)));
  await new Promise((resolve) => (socket.onopen = resolve));
  const of = (type) => packets.filter((packet) => packet.type === type);
  return { send: (packet) => socket.send(JSON.stringify(packet)), of, socket };
};

const subscribe = (id, rest = {}) => ({ type: 'subscribe', id, method: 'p/feed', args: {}, ...rest });

// Opens the feed and answers what reached it.
const open = async (client) => {
  await client.load('p');
  const seen = { values: 0, error: null };
  client.api.p.feed.subscribe(
    {},
    {
      onData: () => seen.values++,
      onError: (error) => (seen.error = [error.code, error.details?.reason]),
    },
  );
  await waitFor(() => seen.values > 0, 'the feed is open');
  return seen;
};

const stillRuns = async (seen) => {
  const { values } = seen;
  await waitFor(() => seen.values > values + 2, 'the feed goes on');
  assert.equal(seen.error, null);
};

describe('per-call auth: a feed opened again under one id', () => {
  const twice = async (t, rows) => {
    const booted = await boot(t, { rows });
    const feed = await peer(t, booted.url, { authorization: 'Bearer t' });
    feed.send(subscribe('S'));
    await waitFor(() => feed.of('data').length > 0);
    feed.send(subscribe('S'));
    await timers.setTimeout(30);
    return { ...booted, feed };
  };

  it('should stay under watch: a revocation ends it, with one `end`', async (t) => {
    const { server, feed } = await twice(t, { t: { id: 'u1' } });
    assert.deepEqual(feed.of('end'), [], 'the replaced feed ends without a word under an id that is not its own');
    await server.rpc.revoke({ token: 't' });
    await waitFor(() => feed.of('end').length > 0, 'the feed ended');
    const count = feed.of('data').length;
    await timers.setTimeout(40);
    assert.equal(feed.of('data').length, count);
    assert.deepEqual(
      feed.of('end').map(({ error }) => error.details),
      [{ reason: 'revoked' }],
    );
  });

  it('should still end at its principal’s expiresAt', async (t) => {
    const { feed } = await twice(t, { t: { id: 'u1', expiresAt: Date.now() + 400 } });
    await waitFor(() => feed.of('end').length > 0, 'the feed expired');
    assert.equal(feed.of('end')[0].error.details.reason, 'expired');
  });
});

describe('per-call auth: a feed admitted by a packet credential', () => {
  it('should be found by a revocation after any number of other credentials', async (t) => {
    const { server, url } = await boot(t, { rows: { t: { id: 'u1' } } });
    const feed = await peer(t, url);
    feed.send(subscribe('S', { auth: 't' }));
    await waitFor(() => feed.of('data').length > 0);
    for (let i = 0; i < 20; i++) feed.send({ type: 'call', id: `c${i}`, method: 'p/whoami', args: {}, auth: `x${i}` });
    await waitFor(() => feed.of('callback').length === 20);
    await server.rpc.revoke({ token: 't' });
    await waitFor(() => feed.of('end').length === 1, 'the feed ended');
    assert.equal(feed.of('end')[0].error.details.reason, 'revoked');
  });

  it('should end once its row is gone, at the next revalidation', async (t) => {
    const { url, store } = await boot(t, { auth: { revalidate: 40 } });
    const client = await connectClient(t, url, { credential: () => 't' });
    const seen = await open(client);
    store.rows.delete('t');
    await waitFor(() => seen.error !== null);
    assert.deepEqual(seen.error, [401, 'expired']);
  });

  it('should be ended by a revoked subject that only an authenticate function names', async (t) => {
    const { server, url } = await boot(t, {
      auth: { revalidate: 40, authenticate: (context, { principal }) => ({ id: `user:${principal.id}` }) },
    });
    const client = await connectClient(t, url, bearer('t'));
    const seen = await open(client);
    await timers.setTimeout(100);
    await server.rpc.revoke({ subject: 'user:u1' });
    await waitFor(() => seen.error !== null);
    assert.deepEqual(seen.error, [401, 'revoked']);
    await assert.rejects(client.call('p/whoami'), { code: 401 });
  });
});

describe('per-call auth: a feed and the hooks in front of it', () => {
  it('should end a feed whose session ends while its onSubscribe hook is awaited', async (t) => {
    let started = 0;
    const gone = [];
    const { url } = await boot(t, {
      auth: { authenticate: 'connection' },
      hooks: {
        onSubscribe: async () => timers.setTimeout(60),
        onUnsubscribe: async () => void gone.push(1),
      },
      units: {
        feed: procedure({
          handler: async function* () {
            started++;
            yield 1;
          },
        }),
      },
    });
    const feed = await peer(t, url, { authorization: 'Bearer t' });
    const other = await connectClient(t, url, bearer('t'));
    feed.send(subscribe('S'));
    await timers.setTimeout(15);
    await other.call('p/logout');
    await waitFor(() => feed.of('end').length === 1);
    assert.equal(feed.of('end')[0].error.details.reason, 'revoked');
    assert.equal(started, 0, 'its handler never ran');
    assert.equal(gone.length, 1, 'what onSubscribe took came back');
  });

  it('should not start the handler of a feed unsubscribed meanwhile, without auth too', async (t) => {
    let started = 0;
    const { url } = await boot(t, {
      hooks: { onSubscribe: async () => timers.setTimeout(30) },
      units: {
        free: procedure({
          access: 'public',
          handler: async function* () {
            started++;
            yield 1;
          },
        }),
      },
    });
    const feed = await peer(t, url);
    feed.send(subscribe('S', { method: 'p/free' }));
    await timers.setTimeout(10);
    feed.send({ type: 'unsubscribe', id: 'S' });
    await waitFor(() => feed.of('end').length === 1);
    assert.equal(started, 0);
  });
});

describe('per-call auth: a feed takes the admission of a call again', () => {
  const roles = (extra = {}) => ({
    rows: { t: { id: 'u1', role: 'admin' } },
    auth: { revalidate: 40, preAuthorize: (context, principal) => principal.role === 'admin', ...extra },
  });

  it('should end 403 once the right it was opened with is gone', async (t) => {
    const { url, store } = await boot(t, roles());
    const seen = await open(await connectClient(t, url, bearer('t')));
    store.rows.set('t', { id: 'u1', role: 'guest' });
    await waitFor(() => seen.error !== null);
    assert.deepEqual(seen.error, [403, 'forbidden']);
  });

  it('should run the authenticate functions again, on a connection whose calls keep its row fresh', async (t) => {
    let blocked = false;
    const { url } = await boot(t, {
      auth: { revalidate: 40, authenticate: (context, { principal }) => (blocked ? null : principal) },
    });
    const client = await connectClient(t, url, bearer('t'));
    const seen = await open(client);
    blocked = true;
    await waitFor(() => {
      client.call('p/whoami').catch(() => {});
      return seen.error !== null;
    });
    assert.deepEqual(seen.error, [401, 'invalid']);
  });

  for (const [title, fail] of [
    ['a function that threw', () => new Error('policy service down')],
    ['a 503 of its own', () => new WrpcError('later', { code: 503 })],
  ]) {
    it(`should keep a feed through ${title}, and end it on the next definite answer`, async (t) => {
      let answer = () => true;
      const { url } = await boot(t, { auth: { revalidate: 30, preAuthorize: () => answer() } });
      const seen = await open(await connectClient(t, url, bearer('t')));
      answer = () => {
        throw fail();
      };
      await timers.setTimeout(80);
      await stillRuns(seen);
      answer = () => false;
      await waitFor(() => seen.error !== null);
      assert.deepEqual(seen.error, [403, 'forbidden']);
    });
  }

  it('should keep a feed whose authenticate threw, and say it', async (t) => {
    let answer = (principal) => principal;
    const log = recorder();
    const { url } = await boot(t, {
      auth: { revalidate: 30, authenticate: (context, { principal }) => answer(principal) },
      logger: log.writer,
    });
    const seen = await open(await connectClient(t, url, { ...bearer('t'), logger: false }));
    answer = () => {
      throw new Error('users are away');
    };
    await waitFor(() => log.find('auth.watch') !== undefined);
    assert.equal(log.find('auth.watch').method, 'p/feed');
    await stillRuns(seen);
  });

  it('should find whose session a renewed token is once the function answers again', async (t) => {
    let away = false;
    const authenticate = (context, { principal }) => {
      if (away) throw new Error('users are away');
      return principal;
    };
    const { url } = await boot(t, { auth: { revalidate: 0, authenticate } });
    const client = await connectClient(t, url, bearer('t'));
    const seen = await open(client);
    away = true;
    await client.call('p/renew', { token: 't2', id: 'u2' });
    await stillRuns(seen);
    away = false;
    await waitFor(() => seen.error !== null, "another user's feed ended");
    assert.deepEqual(seen.error, [401, 'expired']);
  });

  it('should ask nothing again under revalidate: 0', async (t) => {
    let asked = 0;
    const { url } = await boot(t, { auth: { revalidate: 0, preAuthorize: () => ++asked > 0 } });
    const seen = await open(await connectClient(t, url, bearer('t')));
    await timers.setTimeout(60);
    await stillRuns(seen);
    assert.equal(asked, 1);
  });

  it('should end at expiresAt while the store hangs', async (t) => {
    const { url, store } = await boot(t, {
      auth: { revalidate: 30 },
      rows: { t: { id: 'u1', expiresAt: Date.now() + 500 } },
    });
    const seen = await open(await connectClient(t, url, bearer('t')));
    store.hang = true;
    await waitFor(() => seen.error !== null);
    assert.deepEqual(seen.error, [401, 'expired']);
  });
});

describe('per-call auth: a token renewed on a live connection', () => {
  for (const auth of [{}, { authenticate: 'connection' }, { revalidate: 0 }]) {
    it(`should carry the feeds over to the new session under ${JSON.stringify(auth)}`, async (t) => {
      const { server, url } = await boot(t, { auth });
      const client = await connectClient(t, url, bearer('t'));
      const seen = await open(client);
      await client.call('p/renew', { token: 't2', id: 'u1' });
      await stillRuns(seen);
      assert.equal(await client.call('p/whoami'), 'u1');
      await server.rpc.revoke({ token: 't2' });
      await waitFor(() => seen.error !== null);
      assert.deepEqual(seen.error, [401, 'revoked']);
    });
  }

  it('should go on when the token is renewed while the row of the old one is being read again', async (t) => {
    const { url, store } = await boot(t, { auth: { revalidate: 60 } });
    const client = await connectClient(t, url, bearer('t'));
    const seen = await open(client);
    store.getDelay = 300;
    const reads = store.reads.length;
    await waitFor(() => store.reads.length > reads, 'the row of the old token is being read again');
    await client.call('p/renew', { token: 't2', id: 'u1' });
    await timers.setTimeout(400);
    await stillRuns(seen);
  });

  it('should tell the other holders of the old token `expired`, never `revoked`', async (t) => {
    const { url } = await boot(t);
    const client = await connectClient(t, url, bearer('t'));
    const other = await connectClient(t, url, bearer('t'));
    const viaPacket = await connectClient(t, url, { credential: () => 't' });
    const seen = await open(other);
    assert.equal(await viaPacket.call('p/whoami'), 'u1');
    await client.call('p/renew', { token: 't2', id: 'u1' });
    for (const holder of [other, viaPacket]) {
      await assert.rejects(holder.call('p/whoami'), { code: 401, details: { reason: 'expired' } });
      assert.equal(holder.signedOut, false);
    }
    assert.deepEqual(seen.error, [401, 'expired']);
  });

  it("should end another caller's feeds, `expired`", async (t) => {
    const { url } = await boot(t);
    const client = await connectClient(t, url, bearer('t'));
    const seen = await open(client);
    await client.call('p/renew', { token: 't2', id: 'u2' });
    await waitFor(() => seen.error !== null);
    assert.deepEqual(seen.error, [401, 'expired']);
    assert.equal(await client.call('p/whoami'), 'u2');
  });
});

describe('per-call auth: a packet credential renewed before it runs out', () => {
  // `jwt:<id>:<role>:<expiresAt>` stands for a JWT: no row, a function judges it.
  const authenticate = (context, { credential, principal }) => {
    if (principal !== null) return principal;
    if (!credential?.startsWith('jwt:')) return null;
    const parts = credential.split(':');
    return { id: parts[1], role: parts[2], expiresAt: Number(parts[3]) };
  };
  const jwt = (id, ms, role = 'user') => `jwt:${id}:${role}:${Date.now() + ms}`;
  const call = (id, auth) => ({ type: 'call', id, method: 'p/whoami', args: {}, auth });

  const renewed = async (t, next, auth = {}) => {
    const { url } = await boot(t, { auth: { authenticate, revalidate: 0, ...auth }, rows: {} });
    const feed = await peer(t, url);
    feed.send(subscribe('S', { auth: jwt('u1', 300) }));
    await waitFor(() => feed.of('data').length > 0);
    feed.send(call('c', next));
    await waitFor(() => feed.of('callback').length === 1);
    await timers.setTimeout(400);
    return feed;
  };

  it('should hand its feeds to the new credential of the same user', async (t) => {
    const feed = await renewed(t, jwt('u1', 60_000));
    assert.deepEqual(feed.of('end'), []);
    const count = feed.of('data').length;
    await waitFor(() => feed.of('data').length > count + 2, 'the feed goes on');
  });

  it("should not hand them to another user's credential", async (t) => {
    const feed = await renewed(t, jwt('u2', 60_000));
    await waitFor(() => feed.of('end').length === 1);
    assert.equal(feed.of('end')[0].error.details.reason, 'expired');
  });

  it('should check the right under the new credential', async (t) => {
    const preAuthorize = (context, principal) => principal.role === 'user';
    const feed = await renewed(t, jwt('u1', 60_000, 'guest'), { preAuthorize });
    await waitFor(() => feed.of('end').length === 1);
    assert.deepEqual(feed.of('end')[0].error.details, { reason: 'forbidden' });
  });

  it('should end with a revocation of its own token, though the new one is good', async (t) => {
    const { server, url } = await boot(t, { rows: { t: { id: 'u1' }, t2: { id: 'u1' } } });
    const feed = await peer(t, url);
    feed.send(subscribe('S', { auth: 't' }));
    await waitFor(() => feed.of('data').length > 0);
    feed.send(call('c', 't2'));
    await waitFor(() => feed.of('callback').length === 1);
    await server.rpc.revoke({ token: 't' });
    await waitFor(() => feed.of('end').length === 1);
    assert.equal(feed.of('end')[0].error.details.reason, 'revoked');
  });
});

describe("a feed's own refusal", () => {
  const units = {
    denied: procedure({
      handler: async function* () {
        yield 1;
        throw new WrpcError('Not in your scopes', { code: 403, details: { reason: 'forbidden', check: 'SCOPES' } });
      },
    }),
    broken: procedure({
      handler: async function* () {
        yield 1;
        throw new WrpcError('db at 10.0.0.7 is down', { code: 503, details: { host: '10.0.0.7' } });
      },
    }),
  };
  const ended = (client, method) =>
    new Promise((resolve) => client.api.p[method].subscribe({}, { onData: () => {}, onError: resolve }));

  it('should reach the client with its details, and refresh nothing for a 403 forbidden', async (t) => {
    let refreshes = 0;
    const { url } = await boot(t, { units });
    const handler = async () => void refreshes++;
    const client = await connectClient(t, url, { ...bearer('t'), refresh: { on: [401, 403], handler } });
    await client.load('p');
    let error = null;
    void ended(client, 'denied').then((value) => (error = value));
    // A refresh that ran is the failure: the client then opens the feed again,
    // for as long as its refusal says nothing it can act on.
    await waitFor(() => error !== null || refreshes > 0, 'the feed ended');
    assert.equal(refreshes, 0);
    assert.equal(error.code, 403);
    assert.deepEqual(error.details, { reason: 'forbidden', check: 'SCOPES' });
  });

  it('should keep the details of a 5xx that does not expose them on the server', async (t) => {
    const { url } = await boot(t, { units });
    const client = await connectClient(t, url, bearer('t'));
    await client.load('p');
    const error = await ended(client, 'broken');
    assert.equal(error.code, 503);
    assert.equal(error.details, undefined);
    assert.doesNotMatch(error.message, /10\.0\.0\.7/);
  });
});

describe('per-call auth: a session started on a connection that came with a JWT', () => {
  // `jwt:<id>` stands for a token no store knows: a function vouches for it.
  const auth = {
    authenticate: (context, { credential, principal }) => {
      if (principal !== null) return principal;
      return credential?.startsWith('jwt:') ? { id: credential.slice(4) } : null;
    },
  };

  it("should end the JWT's feeds once another user signs in on the connection", async (t) => {
    const { url } = await boot(t, { auth, rows: {} });
    const client = await connectClient(t, url, bearer('jwt:u1'));
    const seen = await open(client);
    await client.call('p/renew', { token: 't2', id: 'u2' });
    await waitFor(() => seen.error !== null, "the other user's feed ended");
    assert.deepEqual(seen.error, [401, 'expired']);
    assert.equal(await client.call('p/whoami'), 'u2');
  });

  it('should keep them when the same user signs in', async (t) => {
    const { url } = await boot(t, { auth, rows: {} });
    const client = await connectClient(t, url, bearer('jwt:u1'));
    const seen = await open(client);
    await client.call('p/renew', { token: 't2', id: 'u1' });
    await timers.setTimeout(60);
    await stillRuns(seen);
  });
});

describe('per-call auth: a session restored on a live connection', () => {
  it("should end the feeds of the one before once it is another user's", async (t) => {
    const { url } = await boot(t, { rows: { t: { id: 'u1' }, t2: { id: 'u2' } } });
    const client = await connectClient(t, url, bearer('t'));
    const seen = await open(client);
    assert.equal(await client.call('p/restore', { token: 't2' }), true);
    await waitFor(() => seen.error !== null, "the other user's feed ended");
    assert.deepEqual(seen.error, [401, 'expired']);
    assert.equal(await client.call('p/whoami'), 'u2');
  });

  it("should keep them when it is the same user's", async (t) => {
    const { url } = await boot(t, { rows: { t: { id: 'u1' }, t2: { id: 'u1' } } });
    const client = await connectClient(t, url, bearer('t'));
    const seen = await open(client);
    assert.equal(await client.call('p/restore', { token: 't2' }), true);
    await timers.setTimeout(60);
    await stillRuns(seen);
  });
});

describe('a feed resumed on an SSE channel', () => {
  it('should go on after its stream was dropped', async (t) => {
    let starts = 0;
    const router = defineRouter({
      p: {
        feed: procedure({
          access: 'public',
          handler: async function* () {
            starts++;
            yield* ticking();
          },
        }),
      },
    });
    const { server, origin } = await bootServer(t, { router });
    const client = await connectClient(t, `${origin}${server.rpc.basePath}`, {
      transport: ClientSseTransport,
      logger: false,
      reconnect: { minDelay: 5, maxDelay: 10 },
    });
    client.on('error', () => {});
    const seen = await open(client);
    server.httpServer.closeAllConnections();
    await waitFor(() => starts === 2, 'the feed was opened again');
    await timers.setTimeout(50);
    await stillRuns(seen);
  });
});
