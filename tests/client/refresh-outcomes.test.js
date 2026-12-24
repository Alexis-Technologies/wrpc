'use strict';

// The client's side of per-call auth (since 4.0): which refusal a refresh
// renews, which failure of a refresh signs the user out and which is the
// server's moment (tried again, a growing wait apart, rested by a breaker),
// how long a caller waits for it, and the advisory pre-check of `authz`.

const timers = require('node:timers/promises');
const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { defineRouter, procedure, WrpcError } = require('../../index.js');
const { bearerTransport } = require('../../src/auth/index.js');
const { bootServer, connectClient, waitFor } = require('../helpers/server.js');

const coded = (code, message = 'refused') => new WrpcError(message, { code });

const definition = (seen = []) =>
  defineRouter(
    {
      profile: {
        whoami: procedure({ auth: { authz: { action: 'read' } }, handler: async (context) => context.principal.id }),
        edit: procedure({ auth: { authz: { action: 'edit' } }, handler: async () => 'edited' }),
        ping: procedure({ access: 'public', handler: async () => 'pong' }),
        ticks: procedure({
          auth: { authz: { action: 'watch' } },
          handler: async function* () {
            yield 'first';
            await new Promise(() => {});
          },
        }),
      },
    },
    { hooks: { onRequest: async (context) => void seen.push(context.method) } },
  );

const boot = (t, options = {}) =>
  bootServer(t, {
    router: definition(options.seen),
    sessions: { transport: bearerTransport() },
    auth: {
      preAuthorize: async (context, principal, authz) =>
        authz.action === 'read' || authz.action === 'watch' || principal.role === 'admin',
      ...options.auth,
    },
    ...options.server,
  });

const signIn = async (server, token, state) => {
  server.rpc.sessions.create(token, state);
  await timers.setImmediate();
  return token;
};

const refusal = async (promise) => {
  try {
    await promise;
  } catch (error) {
    return error;
  }
  return assert.fail('the call was not refused');
};

describe('client: which refusal a refresh renews', () => {
  it('should never refresh a 403 forbidden, even with 403 in refresh.on', async (t) => {
    const { server, url } = await boot(t);
    let refreshes = 0;
    const client = await connectClient(t, url, {
      credential: () => 'reader',
      refresh: { on: [401, 403], handler: () => void refreshes++ },
    });
    await signIn(server, 'reader', { id: 'r', role: 'reader' });
    const error = await refusal(client.call('profile/edit'));
    assert.deepEqual([error.code, error.details], [403, { reason: 'forbidden' }]);
    assert.equal(refreshes, 0);
  });

  it('should still refresh a 403 without a reason (a server without auth) when it is listed', async (t) => {
    const plain = defineRouter({ profile: { edit: procedure({ handler: async () => 'edited' }) } });
    const { url } = await bootServer(t, { router: plain });
    let refreshes = 0;
    const client = await connectClient(t, url, {
      refresh: { on: [401, 403], retry: false, handler: () => void refreshes++ },
    });
    assert.equal((await refusal(client.call('profile/edit'))).code, 403);
    assert.equal(refreshes, 1);
  });

  it('should sign out on a 401 revoked, without a refresh, and call onSignOut', async (t) => {
    const { server, url } = await boot(t);
    await signIn(server, 'x', { id: 'u1' });
    let refreshes = 0;
    const hooked = [];
    const client = await connectClient(t, url, {
      credential: () => 'x',
      refresh: () => void refreshes++,
      onSignOut: (self, info) => void hooked.push(info.reason),
    });
    const signedOut = new Promise((resolve) => client.once('signed-out', resolve));
    assert.equal(await client.call('profile/whoami'), 'u1');
    await server.rpc.revoke({ token: 'x' });
    assert.equal((await refusal(client.call('profile/whoami'))).details.reason, 'revoked');
    assert.equal((await signedOut).reason, 'revoked');
    assert.equal(client.signedOut, true);
    assert.equal(refreshes, 0);
    await waitFor(() => hooked.length === 1, 'onSignOut ran');
    assert.deepEqual(hooked, ['revoked']);
    assert.equal(await client.call('profile/ping'), 'pong', "'anonymous' keeps the public methods");
  });
});

describe('client: what a refresh that failed means', () => {
  it('should sign out on a refused credential, refresh no more, and sign back in with reauthenticate()', async (t) => {
    const { server, url } = await boot(t);
    let token = 'stale';
    let refreshes = 0;
    const client = await connectClient(t, url, {
      credential: () => token,
      refresh: () => {
        refreshes++;
        throw coded(401, 'refresh token expired');
      },
    });
    const first = await refusal(client.call('profile/whoami'));
    assert.equal(first.code, 401);
    assert.equal(client.signedOut, true);
    await refusal(client.call('profile/whoami'));
    assert.equal(refreshes, 1, 'signed out: no refresh for the second refusal');
    token = await signIn(server, 'fresh', { id: 'u1' });
    await client.reauthenticate();
    assert.equal(client.signedOut, false);
    assert.equal(await client.call('profile/whoami'), 'u1');
  });

  it('should try a refresh that failed for now again, rest it with the breaker, and not sign out', async (t) => {
    const { url } = await boot(t);
    let refreshes = 0;
    const client = await connectClient(t, url, {
      credential: () => 'unknown',
      refresh: {
        retry: { attempts: 3, minDelay: 1, maxDelay: 5 },
        cooldown: 60_000,
        handler: () => {
          refreshes++;
          throw coded(503, 'restarting');
        },
      },
    });
    const stalled = new Promise((resolve) => client.once('refresh-stalled', resolve));
    const error = await refusal(client.call('profile/whoami'));
    assert.equal(error.code, 401);
    assert.equal(error.details.refresh, 'pending');
    assert.equal(refreshes, 3);
    assert.equal((await stalled).cooldown, 60_000);
    assert.equal(client.signedOut, false);
    const rested = await refusal(client.call('profile/whoami'));
    assert.equal(rested.details.refresh, 'pending');
    assert.equal(refreshes, 3, 'the breaker rests the refresh');
  });

  it('should let one attempt through once the breaker rested, and sign out under onExhausted signOut', async (t) => {
    const { server, url } = await boot(t);
    let token = 'unknown';
    let refreshes = 0;
    let fail = true;
    const client = await connectClient(t, url, {
      credential: () => token,
      refresh: {
        retry: { attempts: 2, minDelay: 1, maxDelay: 2 },
        cooldown: 60,
        handler: async () => {
          refreshes++;
          if (fail) throw coded(503);
          token = await signIn(server, 'fresh', { id: 'u1' });
        },
      },
    });
    await refusal(client.call('profile/whoami'));
    assert.equal(refreshes, 2);
    await timers.setTimeout(80);
    fail = false;
    assert.equal(await client.call('profile/whoami'), 'u1');
    assert.equal(refreshes, 3, 'one probe after the rest');

    const strict = await connectClient(t, url, {
      credential: () => 'unknown',
      refresh: { retry: false, onExhausted: 'signOut', handler: () => Promise.reject(coded(503)) },
    });
    const signedOut = new Promise((resolve) => strict.once('signed-out', resolve));
    await refusal(strict.call('profile/whoami'));
    assert.equal((await signedOut).reason, 'refresh-unavailable');
  });

  it('should give a caller its refusal at its own deadline, while the refresh goes on', async (t) => {
    const { server, url } = await boot(t);
    let token = 'unknown';
    let release = null;
    // Opened once: a call still in flight with the old token may start a
    // second run, which must not hang on it.
    const opened = new Promise((resolve) => (release = resolve));
    const client = await connectClient(t, url, {
      credential: () => token,
      refresh: async () => {
        await opened;
        token = await signIn(server, 'fresh', { id: 'u1' });
      },
    });
    const error = await refusal(client.call('profile/whoami', {}, { timeout: 400 }));
    assert.deepEqual([error.code, error.details.refresh], [401, 'pending']);
    release();
    await waitFor(async () => (await client.call('profile/whoami').catch(() => null)) === 'u1', 'the run finished');
  });

  it("should close the client on a sign-out under signOut: 'close'", async (t) => {
    const { url } = await boot(t);
    const client = await connectClient(t, url, {
      credential: () => 'unknown',
      signOut: 'close',
      refresh: () => Promise.reject(coded(401)),
    });
    await refusal(client.call('profile/whoami'));
    await waitFor(() => client.active === false, 'the client closed');
  });

  it('should re-open a feed whose refresh failed for now, once a later refresh succeeds', async (t) => {
    const { server, url } = await boot(t);
    let token = await signIn(server, 'short', { id: 'u1', expiresAt: Date.now() + 600 });
    let fail = true;
    const client = await connectClient(t, url, {
      credential: () => token,
      refresh: {
        retry: false,
        cooldown: 0,
        handler: async () => {
          if (fail) throw coded(503);
          token = await signIn(server, 'long', { id: 'u1', expiresAt: Date.now() + 60_000 });
        },
      },
    });
    await client.load('profile');
    const values = [];
    client.api.profile.ticks.subscribe({}, { onData: (value) => values.push(value) });
    const stalled = new Promise((resolve) => client.once('refresh-failed', resolve));
    await waitFor(() => values.length === 1, 'the feed is open');
    await stalled;
    fail = false;
    assert.equal(await client.call('profile/whoami'), 'u1');
    await waitFor(() => values.length === 2, 'the feed opened again');
  });
});

describe('client: the advisory authorize pre-check', () => {
  it('should refuse locally what introspected authz forbids, with nothing on the wire', async (t) => {
    const seen = [];
    const { server, url } = await boot(t, { seen, server: { introspection: { authz: true } } });
    await signIn(server, 'reader', { id: 'r', role: 'reader' });
    const checked = [];
    const client = await connectClient(t, url, {
      credential: () => 'reader',
      authorize: (authz, { method, kind }) => {
        checked.push([method, kind]);
        return authz.action === 'read';
      },
    });
    await client.load('profile');
    seen.length = 0;
    assert.equal(await client.api.profile.whoami(), 'r');
    const error = await refusal(client.api.profile.edit());
    assert.deepEqual([error.code, error.details], [403, { reason: 'forbidden', local: true }]);
    assert.deepEqual(seen, ['profile/whoami'], 'the refused call never reached the server');
    assert.deepEqual(checked, [
      ['profile/whoami', 'call'],
      ['profile/edit', 'call'],
    ]);
  });

  it('should refuse a feed locally on a synchronous false', async (t) => {
    const { server, url } = await boot(t, { server: { introspection: { authz: true } } });
    await signIn(server, 'reader', { id: 'r' });
    const client = await connectClient(t, url, { credential: () => 'reader', authorize: () => false });
    await client.load('profile');
    const error = await new Promise((resolve) => client.api.profile.ticks.subscribe({}, { onError: resolve }));
    assert.deepEqual(error.details, { reason: 'forbidden', local: true });
  });
});
