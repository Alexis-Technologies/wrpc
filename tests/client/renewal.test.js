'use strict';

// A client whose credential runs out (since 4.0): late refusals, feeds that
// nobody's call heals, waits that end with the caller or the connection, and
// several clients on one pair of rotating tokens.

const timers = require('node:timers/promises');
const { once } = require('node:events');
const { spawn } = require('node:child_process');
const path = require('node:path');
const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { defineRouter, procedure, WrpcClient, WrpcError } = require('../../index.js');
const { bearerAuth, bearerTransport } = require('../../src/auth/index.js');
const { bootServer, connectClient, waitFor } = require('../helpers/server.js');

const coded = (code) => new WrpcError('refused', { code });

// A server that knows which access tokens are good, and rotates refresh ones.
const boot = async (t, { expires = () => undefined } = {}) => {
  const good = new Map();
  const state = { refreshes: 0, signIns: 0, down: false, blocked: false, minted: 0 };
  const mint = () => {
    const pair = { access: `a${++state.minted}`, refresh: `r${state.minted}` };
    good.set(pair.access, expires());
    good.set(pair.refresh, undefined);
    return pair;
  };
  const router = defineRouter({
    auth: {
      signIn: procedure({
        access: 'public',
        handler: async () => {
          state.signIns++;
          if (state.blocked) throw coded(401);
          return mint();
        },
      }),
      refresh: procedure({
        access: 'public',
        handler: async (context, { token }) => {
          state.refreshes++;
          if (state.down) throw coded(503);
          await timers.setTimeout(10);
          if (!good.delete(token)) throw coded(401);
          return mint();
        },
      }),
    },
    p: {
      whoami: procedure({ handler: async (context) => context.principal.id }),
      slow: procedure({
        auth: {
          authenticate: async (context, { credential }) => {
            await timers.setTimeout(80);
            return good.has(credential) ? { id: credential } : null;
          },
        },
        handler: async (context) => context.principal.id,
      }),
      ping: procedure({ access: 'public', handler: async () => 'pong' }),
      feed: procedure({
        handler: async function* () {
          yield 1;
          await new Promise(() => {});
        },
      }),
      quiet: procedure({
        // oxlint-disable-next-line require-yield -- a feed with nothing to say
        handler: async function* () {
          await new Promise(() => {});
        },
      }),
    },
  });
  const authenticate = (context, { credential }) =>
    good.has(credential) ? { id: credential, expiresAt: good.get(credential) } : null;
  const booted = await bootServer(t, { router, sessions: { transport: bearerTransport() }, auth: { authenticate } });
  return { ...booted, good, state };
};

const bearer = (store, refresh = {}) => {
  const options = bearerAuth({
    store,
    perCall: true,
    signIn: (client) => client.call('auth/signIn', {}),
    refresh: (client, tokens) => client.call('auth/refresh', { token: tokens.refresh }),
  });
  return { ...options, logger: false, refresh: { ...options.refresh, ...refresh } };
};

const refusal = async (promise) => {
  try {
    await promise;
  } catch (error) {
    return error;
  }
  return assert.fail('the call was not refused');
};

describe('client: a refusal of the credential before', () => {
  it('should go out again under the new one, with no second refresh', async (t) => {
    const { url, good, state } = await boot(t);
    const store = new Map();
    const client = await connectClient(t, url, bearer(store));
    good.delete(store.get('tokens').access);
    const ids = await Promise.all([client.call('p/whoami'), client.call('p/slow')]);
    assert.deepEqual(ids, ['a2', 'a2']);
    assert.equal(state.refreshes, 1);
  });
});

describe('client: feeds and their credential', () => {
  it('should open again by itself once the breaker rested, on a client that makes no call', async (t) => {
    const { url, state } = await boot(t, { expires: () => Date.now() + 500 });
    const client = await connectClient(
      t,
      url,
      bearer(new Map(), { retry: { attempts: 2, minDelay: 5, maxDelay: 5 }, cooldown: 150 }),
    );
    await client.load('p');
    let values = 0;
    let failed = null;
    client.api.p.feed.subscribe({}, { onData: () => values++, onError: (error) => (failed = error) });
    await waitFor(() => values === 1);
    state.down = true;
    await new Promise((resolve) => client.once('refresh-stalled', resolve));
    state.down = false;
    await waitFor(() => values === 2, 'the feed opened again');
    assert.equal(failed, null);
  });

  it('should keep trying for a feed with no breaker, every maxDelay', async (t) => {
    const { url, state } = await boot(t, { expires: () => Date.now() + 500 });
    const client = await connectClient(
      t,
      url,
      bearer(new Map(), { retry: { attempts: 1, minDelay: 5, maxDelay: 40 }, cooldown: 0 }),
    );
    await client.load('p');
    let values = 0;
    client.api.p.feed.subscribe({}, { onData: () => values++, onError: () => {} });
    await waitFor(() => values === 1);
    state.down = true;
    await waitFor(() => state.refreshes >= 3, 'it was tried for again');
    state.down = false;
    await waitFor(() => values === 2);
  });

  it('should renew a feed that has nothing to say at every expiry, not the first alone', async (t) => {
    const { url, state } = await boot(t, { expires: () => Date.now() + 250 });
    const client = await connectClient(t, url, { ...bearer(new Map()), callTimeout: 150 });
    await client.load('p');
    let failed = null;
    client.api.p.quiet.subscribe({}, { onError: (error) => (failed = error) });
    await waitFor(() => state.refreshes >= 3, 'renewed three times');
    assert.equal(failed, null);
  });

  it('should open a feed refused for the credential before under the new one, with no refresh', async (t) => {
    const { url, good, state } = await boot(t);
    const store = new Map();
    const client = await connectClient(t, url, bearer(store));
    await client.load('p');
    good.delete(store.get('tokens').access);
    let values = 0;
    // Both refused for the old token: the call's refusal renews it, and the
    // feed's, whichever comes first, does not again.
    client.api.p.feed.subscribe({}, { onData: () => values++ });
    await client.call('p/whoami');
    await waitFor(() => values === 1);
    assert.equal(state.refreshes, 1);
  });

  it('should end a feed whose session is revoked, and sign out, with no refresh', async (t) => {
    const { server, url } = await bootServer(t, {
      router: defineRouter({
        p: {
          feed: procedure({
            handler: async function* () {
              yield 1;
              await new Promise(() => {});
            },
          }),
        },
      }),
      sessions: { transport: bearerTransport() },
      auth: {},
    });
    server.rpc.sessions.create('t', { id: 'u1' });
    await timers.setImmediate();
    let refreshes = 0;
    const client = await connectClient(t, url, { credential: () => 't', refresh: () => void refreshes++ });
    await client.load('p');
    let failed = null;
    let open = false;
    client.api.p.feed.subscribe({}, { onData: () => (open = true), onError: (error) => (failed = error) });
    await waitFor(() => open);
    await server.rpc.revoke({ token: 't' });
    await waitFor(() => failed !== null);
    assert.deepEqual([failed.details.reason, client.signedOut, refreshes], ['revoked', true, 0]);
  });

  it('should fail the feeds a refresh owed once the client signs out', async (t) => {
    const { url, good, state } = await boot(t);
    const store = new Map();
    const client = await connectClient(
      t,
      url,
      bearer(store, { retry: { attempts: 1, minDelay: 5, maxDelay: 5 }, cooldown: 60 }),
    );
    await client.load('p');
    good.delete(store.get('tokens').access);
    state.down = true;
    let failed = null;
    client.api.p.feed.subscribe({}, { onError: (error) => (failed = error) });
    await new Promise((resolve) => client.once('refresh-stalled', resolve));
    // While the breaker rests, another feed is only added to the owed ones.
    let second = null;
    client.api.p.feed.subscribe({}, { onError: (error) => (second = error) });
    await timers.setTimeout(20);
    assert.deepEqual([failed, second, state.refreshes], [null, null, 1]);
    good.clear();
    state.down = false;
    await waitFor(() => failed !== null && second !== null, 'both were told');
    assert.equal(client.signedOut, true);
  });

  it('should still fail a feed a new credential does not help, after one refresh', async (t) => {
    const { url } = await bootServer(t, {
      router: defineRouter({ p: { feed: procedure({ handler: async function* () {} }) } }),
    });
    let refreshes = 0;
    const client = await connectClient(t, url, {
      logger: false,
      refresh: { on: [401, 403], handler: () => void refreshes++ },
    });
    await client.load('p');
    const error = await new Promise((resolve) => client.api.p.feed.subscribe({}, { onError: resolve }));
    assert.equal(error.code, 403);
    assert.equal(refreshes, 1);
  });
});

describe('client: what ends a wait for a refresh', () => {
  const hanging = { retry: false, cooldown: 0, handler: () => new Promise(() => {}) };

  it('should answer 499 the moment the signal aborts', async (t) => {
    const { url, good } = await boot(t);
    const store = new Map();
    const client = await connectClient(t, url, bearer(store, hanging));
    good.delete(store.get('tokens').access);
    const started = Date.now();
    const error = await refusal(client.call('p/whoami', {}, { signal: AbortSignal.timeout(40) }));
    assert.equal(error.code, 499);
    assert.ok(Date.now() - started < 1_000);
  });

  it('should give a caller its refusal when the client closes', async (t) => {
    const { url, good } = await boot(t);
    const store = new Map();
    const client = await connectClient(t, url, bearer(store, hanging));
    good.delete(store.get('tokens').access);
    const asked = refusal(client.call('p/whoami', {}, { timeout: 60_000 }));
    await timers.setTimeout(40);
    client.close();
    assert.equal((await asked).code, 401);
  });

  it('should not hold a process that closed its client during a backoff', async (t) => {
    const { url } = await boot(t);
    const script = `
      const { WrpcClient, WrpcError } = require('./index.js');
      (async () => {
        const handler = async () => { throw new WrpcError('later', { code: 503 }); };
        const retry = { attempts: 3, minDelay: 60000, maxDelay: 60000, jitter: false };
        const client = await WrpcClient.connect('${url}', { heartbeat: false, reconnect: false, logger: false, refresh: { handler, retry } });
        client.call('p/whoami').catch(() => {});
        setTimeout(() => client.close(), 100);
      })();`;
    const child = spawn(process.execPath, ['-e', script], { cwd: path.resolve(__dirname, '../..'), stdio: 'ignore' });
    t.after(() => child.kill());
    const [code] = await once(child, 'exit', { signal: AbortSignal.timeout(10_000) });
    assert.equal(code, 0);
  });
});

describe('client: signing out, and in again', () => {
  it("should say 'signed-out' once onSignOut is done, so its listener may sign in", async (t) => {
    const { url, good } = await boot(t);
    const store = new Map();
    const client = await connectClient(t, url, bearer(store));
    good.clear();
    const signedIn = new Promise((resolve, reject) => {
      client.once('signed-out', () => void client.reauthenticate().then(resolve, reject));
    });
    assert.equal((await refusal(client.call('p/whoami'))).code, 401);
    assert.equal(client.signedOut, true);
    await signedIn;
    assert.equal(client.signedOut, false);
    assert.equal(await client.call('p/whoami'), store.get('tokens').access);
  });

  it('should not wait for good for a hook that signs in itself', async (t) => {
    const { url, good } = await boot(t);
    const client = await connectClient(t, url, {
      ...bearer(new Map()),
      callTimeout: 100,
      onSignOut: async (self) => self.reauthenticate().catch(() => {}),
    });
    const said = new Promise((resolve) => client.once('signed-out', resolve));
    good.clear();
    await refusal(client.call('p/whoami'));
    assert.equal((await said).reason, 'refresh');
  });

  it('should sign out when a reconnect is refused its credential, and keep the connection', async (t) => {
    const { server, url, state } = await boot(t);
    const client = await WrpcClient.connect(url, {
      heartbeat: false,
      logger: false,
      reconnect: { minDelay: 5, maxDelay: 10 },
      authenticate: (self) => self.call('auth/signIn', {}),
    });
    t.after(() => void client.close());
    client.on('error', () => {});
    const said = new Promise((resolve) => client.once('signed-out', resolve));
    state.blocked = true;
    for (const peer of server.rpc.clients) peer.close();
    assert.equal((await said).reason, 'authenticate');
    await timers.setTimeout(100);
    assert.equal(state.signIns, 2, 'the same credential was not presented again and again');
    assert.equal(await client.call('p/ping'), 'pong');
  });

  it('should close instead under signOut: close', async (t) => {
    const { server, url, state } = await boot(t);
    const client = await WrpcClient.connect(url, {
      heartbeat: false,
      logger: false,
      signOut: 'close',
      reconnect: { minDelay: 5, maxDelay: 10 },
      authenticate: (self) => self.call('auth/signIn', {}),
    });
    t.after(() => void client.close());
    client.on('error', () => {});
    state.blocked = true;
    for (const peer of server.rpc.clients) peer.close();
    await waitFor(() => client.signedOut && !client.active);
    await timers.setTimeout(60);
    assert.equal(state.signIns, 2);
  });
});

describe('bearerAuth: several clients on one store', () => {
  // A store that hands out copies and takes a moment, as localStorage behind
  // another tab, or IndexedDB, does.
  const shared = () => {
    const rows = new Map();
    return {
      rows,
      get: async (key) => structuredClone(rows.get(key)),
      set: async (key, value) => void rows.set(key, structuredClone(value)),
      delete: async (key) => void rows.delete(key),
    };
  };

  for (const [title, tab] of [
    ['one store object', (store) => store],
    ['a store object each, as two tabs have', (store) => ({ ...store })],
  ]) {
    it(`should renew once and keep both signed in: ${title}`, async (t) => {
      const { url, good, state } = await boot(t);
      const store = shared();
      const one = await connectClient(t, url, bearer(tab(store)));
      const two = await connectClient(t, url, bearer(tab(store)));
      good.delete(store.rows.get('tokens').access);
      const ids = await Promise.all([one.call('p/whoami'), two.call('p/whoami')]);
      const { access } = store.rows.get('tokens');
      assert.deepEqual(ids, [access, access]);
      assert.deepEqual([one.signedOut, two.signedOut], [false, false]);
      assert.ok(state.refreshes <= 2);
    });
  }

  it('should keep both signed in where there are no Web Locks', async (t) => {
    const own = Object.getOwnPropertyDescriptor(globalThis, 'navigator');
    Object.defineProperty(globalThis, 'navigator', { value: {}, configurable: true });
    t.after(() => {
      if (own) Object.defineProperty(globalThis, 'navigator', own);
      else delete globalThis.navigator;
    });
    const { url, good } = await boot(t);
    const store = shared();
    // The winner's pair lands after the loser heard its refusal.
    const set = async (key, value) => {
      await timers.setTimeout(30);
      await store.set(key, value);
    };
    const one = await connectClient(t, url, bearer({ ...store, set }));
    const two = await connectClient(t, url, bearer({ ...store, set }));
    good.delete(store.rows.get('tokens').access);
    const ids = await Promise.all([one.call('p/whoami'), two.call('p/whoami')]);
    const { access } = store.rows.get('tokens');
    assert.deepEqual(ids, [access, access]);
    assert.deepEqual([one.signedOut, two.signedOut], [false, false]);
  });

  it('should renew on a live connection, feeds and all, and leave the other tab signed in', async (t) => {
    // The renewal docs/guide/sessions.md describes: startSession in the
    // refresh, the pair on the connection's headers and not on its packets.
    let minted = 0;
    const start = async (context) => {
      const pair = { access: `s${++minted}`, refresh: `r${minted}` };
      context.client.startSession(pair.access, { id: 'u1' });
      return pair;
    };
    let stale = false;
    const { url } = await bootServer(t, {
      router: defineRouter({
        auth: {
          signIn: procedure({ access: 'public', handler: start }),
          refresh: procedure({ access: 'public', handler: start }),
        },
        p: {
          whoami: procedure({ handler: async (context) => context.principal.id }),
          edit: procedure({
            handler: async () => {
              if (!stale) return 'edited';
              stale = false;
              throw coded(401);
            },
          }),
          feed: procedure({
            handler: async function* () {
              for (let i = 0; ; i++) {
                yield i;
                await timers.setTimeout(10);
              }
            },
          }),
        },
      }),
      sessions: { transport: bearerTransport() },
      auth: {},
    });
    const store = shared();
    const options = () => ({
      ...bearerAuth({
        store,
        signIn: (client) => client.call('auth/signIn', {}),
        refresh: (client, tokens) => client.call('auth/refresh', { token: tokens.refresh }),
      }),
      logger: false,
    });
    const one = await connectClient(t, url, options());
    const two = await connectClient(t, url, options());
    await one.load('p');
    let values = 0;
    let failed = null;
    one.api.p.feed.subscribe({}, { onData: () => values++, onError: (error) => (failed = error) });
    await waitFor(() => values > 0);
    stale = true;
    assert.equal(await one.call('p/edit'), 'edited');
    const seen = values;
    await waitFor(() => values > seen + 2, 'the feed goes on');
    assert.equal(failed, null);
    assert.equal(await two.call('p/whoami'), 'u1');
    assert.deepEqual([one.signedOut, two.signedOut], [false, false]);
    assert.equal(store.rows.get('tokens').access, `s${minted}`);
  });

  it('should not clear the pair another client stored since', async () => {
    const store = shared();
    const { headers, onSignOut } = bearerAuth({ store, signIn: () => null });
    await store.set('tokens', { access: 'a1' });
    await headers();
    await store.set('tokens', { access: 'a2' });
    await onSignOut();
    assert.deepEqual(store.rows.get('tokens'), { access: 'a2' });
    await headers();
    await onSignOut();
    assert.equal(store.rows.size, 0);
  });
});

describe('bearerAuth: nobody is signed in', () => {
  it('should give a call its refusal at once, with nothing to renew', async (t) => {
    const { url } = await boot(t);
    const options = bearerAuth({
      store: new Map(),
      signIn: () => null,
      refresh: (client, tokens) => client.call('auth/refresh', { token: tokens.refresh }),
    });
    const client = await connectClient(t, url, { ...options, logger: false });
    const started = Date.now();
    const error = await refusal(client.call('p/whoami'));
    assert.deepEqual([error.code, error.details], [401, { reason: 'missing' }]);
    assert.ok(Date.now() - started < 400);
  });

  it('should still renew by a refresh token it does not see (an HttpOnly cookie)', async (t) => {
    const { url, good } = await boot(t);
    good.set('cookie', undefined);
    const store = new Map();
    const options = bearerAuth({
      store,
      perCall: true,
      signIn: () => null,
      refresh: (client) => client.call('auth/refresh', { token: 'cookie' }),
    });
    const client = await connectClient(t, url, { ...options, logger: false });
    assert.equal(await client.call('p/whoami'), store.get('tokens').access);
  });
});

describe('client: the advisory pre-check of a feed', () => {
  const guarded = async (t, authorize) => {
    let started = 0;
    const feed = procedure({
      auth: { authz: { action: 'watch' } },
      handler: async function* () {
        started++;
        yield 1;
        await new Promise(() => {});
      },
    });
    const { server, url } = await bootServer(t, {
      router: defineRouter({ p: { feed } }),
      introspection: { authz: true },
      auth: { authenticate: () => ({ id: 'u1' }) },
    });
    const client = await WrpcClient.connect(url, {
      heartbeat: false,
      logger: false,
      reconnect: { minDelay: 5, maxDelay: 10 },
      credential: () => 'token',
      authorize,
    });
    t.after(() => void client.close());
    await client.load('p');
    return { server, client, count: () => started };
  };

  it('should leave nothing behind when it throws', async (t) => {
    const { server, client, count } = await guarded(t, () => {
      throw new Error('boom');
    });
    assert.throws(() => client.api.p.feed.subscribe({}, {}), /boom/);
    const back = new Promise((resolve) => client.once('reconnect', resolve));
    for (const peer of server.rpc.clients) peer.close();
    assert.equal((await back).subscriptions, 0);
    assert.equal(count(), 0);
  });

  it('should refuse anything but true, and leave a promise to the server', async (t) => {
    const refused = await guarded(t, () => undefined);
    const error = await new Promise((resolve) => refused.client.api.p.feed.subscribe({}, { onError: resolve }));
    assert.deepEqual([error.code, error.details.local], [403, true]);
    const asked = await guarded(t, async () => false);
    await new Promise((resolve) => asked.client.api.p.feed.subscribe({}, { onData: resolve }));
    assert.equal(asked.count(), 1);
  });
});

describe('client: the options of a renewal', () => {
  const refuses = (options, message) =>
    assert.rejects(WrpcClient.connect('ws://127.0.0.1:1', { logger: false, ...options }), (error) => {
      assert.equal(error.code, 'ALX_ERR_CONFIG');
      assert.match(error.message, message);
      return true;
    });
  const handler = () => {};

  for (const [title, options, message] of [
    ['a signOut that is no mode', { signOut: 'logout' }, /signOut must be 'anonymous' or 'close'/],
    ['an onSignOut that is no function', { onSignOut: true }, /onSignOut must be a function/],
    ['a credential that is no function', { credential: 'token' }, /credential must be a function/],
    ['an authorize that is no function', { authorize: {} }, /authorize must be a function/],
    ['a refresh without a handler', { refresh: { on: [401] } }, /refresh must be a function or/],
    ['fatal codes that are no list', { refresh: { handler, fatal: 401 } }, /refresh\.fatal must be an array/],
    ['no attempts', { refresh: { handler, retry: { attempts: 0 } } }, /retry\.attempts must be a positive integer/],
    ['a cooldown that is no delay', { refresh: { handler, cooldown: -1 } }, /cooldown must be milliseconds/],
    ['an onExhausted that is no mode', { refresh: { handler, onExhausted: 'stop' } }, /onExhausted must be/],
  ]) {
    it(`should refuse ${title}`, () => refuses(options, message));
  }

  const outcome = async (t, refresh, failure) => {
    const { url, good } = await boot(t);
    const store = new Map();
    const client = await connectClient(
      t,
      url,
      bearer(store, {
        retry: false,
        cooldown: 0,
        handler: () => {
          throw failure;
        },
        ...refresh,
      }),
    );
    good.clear();
    await refusal(client.call('p/whoami'));
    return client.signedOut;
  };

  it('should sign out on the codes of refresh.fatal, and on those alone', async (t) => {
    assert.equal(await outcome(t, { fatal: [409] }, coded(409)), true);
    assert.equal(await outcome(t, { fatal: [409] }, coded(401)), false);
  });

  it('should sign out on an error that says so itself, whatever its code', async (t) => {
    assert.equal(await outcome(t, {}, Object.assign(coded(503), { signOut: true })), true);
    assert.equal(await outcome(t, {}, coded(503)), false);
  });

  it("should sign out once a run is exhausted under onExhausted: 'signOut'", async (t) => {
    assert.equal(await outcome(t, { onExhausted: 'signOut' }, coded(503)), true);
  });

  it('should say a sign-out hook that throws, and sign out all the same', async (t) => {
    const { url, good } = await boot(t);
    const client = await connectClient(t, url, {
      ...bearer(new Map()),
      onSignOut: () => {
        throw new Error('store is full');
      },
    });
    const errors = [];
    client.on('error', (error) => errors.push(error.message));
    const said = new Promise((resolve) => client.once('signed-out', resolve));
    good.clear();
    await refusal(client.call('p/whoami'));
    await said;
    assert.deepEqual(errors, ['store is full']);
  });

  it('should carry the credential of the moment on an event too', async (t) => {
    const heard = [];
    const { url } = await bootServer(t, {
      router: defineRouter({ p: { on: { note: async (context) => void heard.push(context.principal.id) } } }),
      auth: { authenticate: (context, { credential }) => (credential === null ? null : { id: credential }) },
    });
    let token = 'a';
    const client = await connectClient(t, url, { credential: () => token });
    client.sendEvent('p/note', {});
    token = 'b';
    await client.reauthenticate();
    client.sendEvent('p/note', {});
    await waitFor(() => heard.length === 2);
    assert.deepEqual(heard, ['a', 'b']);
  });
});
