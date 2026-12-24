'use strict';

const timers = require('node:timers/promises');
const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { defineRouter, procedure, WrpcError, MemorySessionStore } = require('../../index.js');
const { bearerTransport } = require('../../src/auth/index.js');
const { bootServer, connectClient, waitFor } = require('../helpers/server.js');

// How long a principal that is to expire lives: what a loaded machine needs to
// connect, load and open a feed, several times over.
const LIFE = 600;
const expired = () => timers.setTimeout(LIFE + 20);

const whoami = procedure({ handler: async (context) => context.principal });

const definition = () => ({
  auth: { signIn: procedure({ access: 'public', handler: async () => 'ok' }) },
  profile: { whoami },
});

// A server whose sessions ride a bearer header, so a Node client can present
// one on the ws handshake and on every HTTP request alike.
const boot = (t, options = {}) =>
  bootServer(t, {
    router: defineRouter(options.definition ?? definition(), options.routerOptions),
    sessions: { transport: bearerTransport(), ...options.sessions },
    ...options.server,
  });

const signedIn = async (server, state = { id: 'u1' }, token = `t-${Math.random()}`) => {
  server.rpc.sessions.create(token, state);
  // create() persists through the store on its own turn
  await timers.setImmediate();
  return token;
};

const bearer = (token) => ({ headers: { authorization: `Bearer ${token}` } });

const refusal = async (promise) => {
  try {
    await promise;
  } catch (error) {
    return error;
  }
  assert.fail('the call was not refused');
};

describe('per-call auth: without auth anywhere', () => {
  it('should refuse a session procedure 403 as 3.1 did', async (t) => {
    const { url } = await boot(t);
    const client = await connectClient(t, url);
    const error = await refusal(client.call('profile/whoami'));
    assert.equal(error.code, 403);
    assert.equal(error.details, undefined);
  });
});

describe('per-call auth: identity on a socket', () => {
  it('should refuse a caller with no token 401 missing', async (t) => {
    const { url } = await boot(t, { server: { auth: {} } });
    const client = await connectClient(t, url);
    const error = await refusal(client.call('profile/whoami'));
    assert.ok(error instanceof WrpcError);
    assert.equal(error.code, 401);
    assert.deepEqual(error.details, { reason: 'missing' });
  });

  it('should refuse a token the store does not know 401 invalid', async (t) => {
    const { url } = await boot(t, { server: { auth: {} } });
    const client = await connectClient(t, url, bearer('nobody'));
    const error = await refusal(client.call('profile/whoami'));
    assert.equal(error.code, 401);
    assert.deepEqual(error.details, { reason: 'invalid' });
  });

  it('should admit a live session and hand the handler its principal', async (t) => {
    const { server, url } = await boot(t, { server: { auth: {} } });
    const token = await signedIn(server, { id: 'u1', role: 'reader' });
    const client = await connectClient(t, url, bearer(token));
    assert.deepEqual(await client.call('profile/whoami'), { id: 'u1', role: 'reader' });
  });

  it('should refuse a principal past its expiresAt on the live socket', async (t) => {
    const { server, url } = await boot(t, { server: { auth: {} } });
    const token = await signedIn(server, { id: 'u1', expiresAt: Date.now() + LIFE });
    const client = await connectClient(t, url, bearer(token));
    assert.equal((await client.call('profile/whoami')).id, 'u1');
    await expired();
    const error = await refusal(client.call('profile/whoami'));
    assert.equal(error.code, 401);
    assert.deepEqual(error.details, { reason: 'expired' });
  });

  it('should refuse 401 revoked once the same token logged out on another connection', async (t) => {
    const definitionWithLogout = definition();
    definitionWithLogout.profile.logout = procedure({ handler: async (context) => context.client.finalizeSession() });
    const { server, url } = await boot(t, { definition: definitionWithLogout, server: { auth: {} } });
    const token = await signedIn(server);
    const first = await connectClient(t, url, bearer(token));
    const second = await connectClient(t, url, bearer(token));
    await first.call('profile/logout');
    const error = await refusal(second.call('profile/whoami'));
    assert.equal(error.code, 401);
    assert.deepEqual(error.details, { reason: 'revoked' });
  });

  it('should refuse 401 revoked after a logout on the same connection', async (t) => {
    const definitionWithLogout = definition();
    definitionWithLogout.profile.logout = procedure({ handler: async (context) => context.client.finalizeSession() });
    const { server, url } = await boot(t, { definition: definitionWithLogout, server: { auth: {} } });
    const client = await connectClient(t, url, bearer(await signedIn(server)));
    await client.call('profile/whoami');
    await client.call('profile/logout');
    const error = await refusal(client.call('profile/whoami'));
    assert.deepEqual([error.code, error.details], [401, { reason: 'revoked' }]);
  });

  it('should leave the session of another token alone on a logout', async (t) => {
    const definitionWithLogout = definition();
    definitionWithLogout.profile.logout = procedure({ handler: async (context) => context.client.finalizeSession() });
    const { server, url } = await boot(t, { definition: definitionWithLogout, server: { auth: {} } });
    const phone = await connectClient(t, url, bearer(await signedIn(server, { id: 'u1' })));
    const laptop = await connectClient(t, url, bearer(await signedIn(server, { id: 'u1' })));
    await phone.call('profile/logout');
    assert.equal((await laptop.call('profile/whoami')).id, 'u1');
  });
});

describe('per-call auth: revalidation', () => {
  it("should notice a row deleted from the store under 'call'", async (t) => {
    const store = new MemorySessionStore();
    const { server, url } = await boot(t, { sessions: { store }, server: { auth: { revalidate: 'call' } } });
    const token = await signedIn(server);
    const client = await connectClient(t, url, bearer(token));
    assert.equal((await client.call('profile/whoami')).id, 'u1');
    await store.delete(token);
    const first = await refusal(client.call('profile/whoami'));
    assert.deepEqual([first.code, first.details], [401, { reason: 'expired' }]);
    const second = await refusal(client.call('profile/whoami'));
    assert.deepEqual([second.code, second.details], [401, { reason: 'expired' }]);
  });

  it('should read a fresher row: a role removed in the store is gone from the next revalidation', async (t) => {
    const store = new MemorySessionStore();
    const { server, url } = await boot(t, { sessions: { store }, server: { auth: { revalidate: 'call' } } });
    const token = await signedIn(server, { id: 'u1', role: 'admin' });
    const client = await connectClient(t, url, bearer(token));
    assert.equal((await client.call('profile/whoami')).role, 'admin');
    await store.set(token, { id: 'u1', role: 'reader' }, { create: false });
    assert.equal((await client.call('profile/whoami')).role, 'reader');
  });

  it("should answer 503 under 'call' while the store fails, and keep the session under an interval", async (t) => {
    const store = new MemorySessionStore();
    const definitionWithLoose = definition();
    definitionWithLoose.profile.loose = procedure({
      auth: { revalidate: 1 },
      handler: async (context) => context.principal.id,
    });
    const { server, url } = await boot(t, {
      definition: definitionWithLoose,
      sessions: { store },
      server: { auth: { revalidate: 'call' } },
    });
    const token = await signedIn(server);
    const client = await connectClient(t, url, bearer(token));
    assert.equal((await client.call('profile/whoami')).id, 'u1');
    store.get = async () => {
      throw new Error('store down');
    };
    const error = await refusal(client.call('profile/whoami'));
    assert.equal(error.code, 503);
    await timers.setTimeout(5);
    assert.equal(await client.call('profile/loose'), 'u1');
  });
});

describe('per-call auth: functions', () => {
  it('should hand the handler what authenticate resolved, and refuse 401 invalid on null', async (t) => {
    const authenticate = async (context, { principal }) => (principal.id === 'u1' ? { ...principal, via: 'fn' } : null);
    const { server, url } = await boot(t, { server: { auth: { authenticate } } });
    const good = await connectClient(t, url, bearer(await signedIn(server, { id: 'u1' })));
    assert.deepEqual(await good.call('profile/whoami'), { id: 'u1', via: 'fn' });
    const bad = await connectClient(t, url, bearer(await signedIn(server, { id: 'u2' })));
    const error = await refusal(bad.call('profile/whoami'));
    assert.deepEqual([error.code, error.details], [401, { reason: 'invalid' }]);
  });

  it('should refuse 403 forbidden when preAuthorize says no, with the merged authz', async (t) => {
    const seen = [];
    const preAuthorize = async (context, principal, authz) => {
      seen.push(authz);
      return principal.role === 'admin';
    };
    const { server, url } = await boot(t, {
      definition: {
        patient: {
          auth: { authz: { resource: 'patient' } },
          update: procedure({ auth: { authz: { action: 'update' } }, handler: async () => 'updated' }),
        },
      },
      server: { auth: { preAuthorize } },
    });
    const admin = await connectClient(t, url, bearer(await signedIn(server, { id: 'a', role: 'admin' })));
    assert.equal(await admin.call('patient/update'), 'updated');
    const reader = await connectClient(t, url, bearer(await signedIn(server, { id: 'r', role: 'reader' })));
    const error = await refusal(reader.call('patient/update'));
    assert.deepEqual([error.code, error.details], [403, { reason: 'forbidden' }]);
    assert.deepEqual(seen[0], { resource: 'patient', action: 'update' });
  });

  it('should fail closed when preAuthorize throws, and keep a coded error of its own', async (t) => {
    const preAuthorize = async (context) => {
      if (context.method === 'profile/whoami') throw new Error('policy store down');
      throw new WrpcError('Too many', { code: 429 });
    };
    const definitionWithOther = definition();
    definitionWithOther.profile.other = procedure({ handler: async () => 'never' });
    const { server, url } = await boot(t, { definition: definitionWithOther, server: { auth: { preAuthorize } } });
    const client = await connectClient(t, url, bearer(await signedIn(server)));
    assert.equal((await refusal(client.call('profile/whoami'))).code, 503);
    assert.equal((await refusal(client.call('profile/other'))).code, 429);
  });

  it('should compose the server authorizer with a procedure one', async (t) => {
    const calls = [];
    const server = async () => {
      calls.push('server');
      return true;
    };
    const own = async () => {
      calls.push('own');
      return false;
    };
    const { server: host, url } = await boot(t, {
      definition: { doc: { write: procedure({ auth: { preAuthorize: own }, handler: async () => 'written' }) } },
      server: { auth: { preAuthorize: server, merge: 'compose' } },
    });
    const client = await connectClient(t, url, bearer(await signedIn(host)));
    assert.equal((await refusal(client.call('doc/write'))).code, 403);
    assert.deepEqual(calls, ['server', 'own']);
  });
});

describe('per-call auth: levels', () => {
  it('should keep the 3.1 check on a procedure with auth false', async (t) => {
    const definitionWithLegacy = definition();
    definitionWithLegacy.profile.legacy = procedure({ auth: false, handler: async () => 'legacy' });
    const { url } = await boot(t, { definition: definitionWithLegacy, server: { auth: {} } });
    const client = await connectClient(t, url);
    const error = await refusal(client.call('profile/legacy'));
    assert.equal(error.code, 403);
    assert.equal(error.details, undefined);
  });

  it('should enable a procedure under an opt-in server', async (t) => {
    const definitionOptIn = definition();
    definitionOptIn.profile.strict = procedure({ auth: true, handler: async () => 'strict' });
    const { url } = await boot(t, { definition: definitionOptIn, server: { auth: { enabled: false } } });
    const client = await connectClient(t, url);
    assert.equal((await refusal(client.call('profile/whoami'))).code, 403);
    assert.equal((await refusal(client.call('profile/strict'))).code, 401);
  });

  it('should run the router level with no server auth at all', async (t) => {
    const { url } = await boot(t, { routerOptions: { auth: true } });
    const client = await connectClient(t, url);
    assert.equal((await refusal(client.call('profile/whoami'))).code, 401);
  });

  it('should not check a public procedure', async (t) => {
    const { url } = await boot(t, { server: { auth: { preAuthorize: async () => false } } });
    const client = await connectClient(t, url);
    assert.equal(await client.call('auth/signIn'), 'ok');
  });
});

describe('per-call auth: subscriptions and events', () => {
  it('should end a refused subscription with the 401 and its reason', async (t) => {
    const { url } = await boot(t, {
      definition: {
        feed: {
          ticks: async function* () {
            yield 1;
          },
        },
      },
      server: { auth: {} },
    });
    const client = await connectClient(t, url);
    await client.load('feed');
    const error = await new Promise((resolve) => client.api.feed.ticks.subscribe({}, { onError: resolve }));
    assert.deepEqual([error.code, error.details], [401, { reason: 'missing' }]);
  });

  it('should not run an inbound event handler the gate refused', async (t) => {
    const seen = [];
    const { server, url } = await boot(t, {
      definition: {
        cursor: {
          on: { moved: procedure({ handler: async (context, data) => seen.push(data) }) },
          ping: procedure({ access: 'public', handler: async () => 'pong' }),
        },
      },
      server: { auth: {} },
    });
    const anonymous = await connectClient(t, url);
    anonymous.sendEvent('cursor/moved', { x: 1 });
    await anonymous.call('cursor/ping');
    const signed = await connectClient(t, url, bearer(await signedIn(server)));
    signed.sendEvent('cursor/moved', { x: 2 });
    await waitFor(() => seen.length === 1, 'the admitted event ran');
    assert.deepEqual(seen, [{ x: 2 }]);
  });
});

describe('per-call auth: HTTP', () => {
  it('should answer a REST call 401 with WWW-Authenticate from auth.challenge', async (t) => {
    const definitionWithRest = {
      profile: {
        me: procedure({ http: { method: 'GET', path: '/me' }, handler: async (context) => context.principal }),
      },
    };
    const { server, origin } = await boot(t, {
      definition: definitionWithRest,
      server: { auth: { challenge: 'Bearer realm="api"' } },
    });
    const base = `${origin}${server.rpc.basePath}`;
    const anonymous = await fetch(`${base}/me`);
    assert.equal(anonymous.status, 401);
    assert.equal(anonymous.headers.get('www-authenticate'), 'Bearer realm="api"');
    assert.deepEqual((await anonymous.json()).details, { reason: 'missing' });
    const token = await signedIn(server, { id: 'u1' });
    const signed = await fetch(`${base}/me`, { headers: { authorization: `Bearer ${token}` } });
    assert.equal(signed.status, 200);
    assert.deepEqual(await signed.json(), { id: 'u1' });
  });
});

describe('per-call auth: introspection', () => {
  it('should carry authz only under introspection.authz', async (t) => {
    const read = procedure({ auth: { authz: { action: 'read' } }, handler: async () => 'doc' });
    const { url } = await boot(t, {
      definition: { doc: { read } },
      server: { auth: { enabled: false }, introspection: { authz: true } },
    });
    const client = await connectClient(t, url);
    const described = await client.call('system/introspect', null);
    assert.deepEqual(described.doc.read.authz, { action: 'read' });
  });
});

describe('per-call auth: the packet credential', () => {
  it('should admit a call by the credential its packet carries, on an anonymous connection', async (t) => {
    const { server, url } = await boot(t, { sessions: { transport: undefined }, server: { auth: {} } });
    const token = await signedIn(server, { id: 'u7' });
    const client = await connectClient(t, url, { credential: () => token });
    assert.equal((await client.call('profile/whoami')).id, 'u7');
    const bare = await connectClient(t, url);
    assert.deepEqual((await refusal(bare.call('profile/whoami'))).details, { reason: 'missing' });
  });

  it('should take the credential off the packet before any hook sees it, with or without a gate', async (t) => {
    for (const auth of [{}, undefined]) {
      const seen = [];
      const onRequest = async (context, packet) => seen.push(packet.auth);
      const { server, url } = await boot(t, { routerOptions: { hooks: { onRequest } }, server: { auth } });
      const token = await signedIn(server);
      const client = await connectClient(t, url, { ...bearer(token), credential: () => token });
      await client.call('profile/whoami');
      assert.deepEqual(seen, [undefined]);
    }
  });

  it('should let the credential win over the connection session for that call', async (t) => {
    const { server, url } = await boot(t, { server: { auth: {} } });
    const connection = await signedIn(server, { id: 'connection' });
    const packet = await signedIn(server, { id: 'packet' });
    const client = await connectClient(t, url, { ...bearer(connection), credential: () => packet });
    assert.equal((await client.call('profile/whoami')).id, 'packet');
  });

  it('should refuse an unknown credential 401 invalid and a malformed one 400', async (t) => {
    const { server, url, origin } = await boot(t, { server: { auth: {} } });
    const client = await connectClient(t, url, { credential: () => 'nobody' });
    assert.deepEqual((await refusal(client.call('profile/whoami'))).details, { reason: 'invalid' });
    const response = await fetch(`${origin}${server.rpc.basePath}`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ type: 'call', id: 'c1', method: 'profile/whoami', args: {}, auth: 42 }),
    });
    const answer = await response.json();
    assert.equal(answer.error.code, 400);
  });

  it('should let an authenticate function decide a credential the store does not hold (a JWT)', async (t) => {
    const authenticate = async (context, { credential, principal }) =>
      principal ?? (credential.startsWith('jwt:') ? { id: credential.slice(4), expiresAt: Date.now() + 60_000 } : null);
    const { url } = await boot(t, { server: { auth: { authenticate } } });
    const client = await connectClient(t, url, { credential: () => 'jwt:u9' });
    assert.equal((await client.call('profile/whoami')).id, 'u9');
    const forged = await connectClient(t, url, { credential: () => 'forged' });
    assert.deepEqual((await refusal(forged.call('profile/whoami'))).details, { reason: 'invalid' });
  });

  it("should notice a credential's row gone from the store under revalidate 'call'", async (t) => {
    const store = new MemorySessionStore();
    const { server, url } = await boot(t, { sessions: { store }, server: { auth: { revalidate: 'call' } } });
    const token = await signedIn(server);
    const client = await connectClient(t, url, { credential: () => token });
    assert.equal((await client.call('profile/whoami')).id, 'u1');
    await store.delete(token);
    assert.deepEqual((await refusal(client.call('profile/whoami'))).details, { reason: 'expired' });
  });

  it('should read the credential again after a refresh, and retry with it', async (t) => {
    const { server, url } = await boot(t, { server: { auth: {} } });
    let token = await signedIn(server, { id: 'u1', expiresAt: Date.now() + LIFE });
    const fresh = await signedIn(server, { id: 'u1', expiresAt: Date.now() + 60_000 });
    const refreshed = [];
    const client = await connectClient(t, url, {
      credential: () => token,
      refresh: async (self, error) => {
        refreshed.push(error.details.reason);
        token = fresh;
      },
    });
    assert.equal((await client.call('profile/whoami')).id, 'u1');
    await expired();
    assert.equal((await client.call('profile/whoami')).id, 'u1');
    assert.deepEqual(refreshed, ['expired']);
  });

  it('should send the stored access token per packet with bearerAuth({ perCall: true })', async (t) => {
    const { bearerAuth, memoryStore } = require('../../src/auth/index.js');
    // The cookie carrier: the Authorization header bearerAuth also sends restores nothing here.
    const { server, url } = await boot(t, { sessions: { transport: undefined }, server: { auth: {} } });
    const store = memoryStore();
    store.set('tokens', { access: await signedIn(server, { id: 'u5' }) });
    const client = await connectClient(t, url, bearerAuth({ store, signIn: async () => null, perCall: true }));
    assert.equal((await client.call('profile/whoami')).id, 'u5');
  });
});

describe('per-call auth: feeds under watch', () => {
  // A feed that says one value and then waits for good: what ends it is the gate.
  const feedDefinition = (extra = {}) => ({
    feed: {
      ticks: procedure({
        ...extra,
        handler: async function* () {
          yield 'first';
          await new Promise(() => {});
        },
      }),
      logout: procedure({ handler: async (context) => context.client.finalizeSession() }),
    },
  });

  const open = async (client) => {
    await client.load('feed');
    const values = [];
    const ended = new Promise((resolve) => {
      client.api.feed.ticks.subscribe({}, { onData: (value) => values.push(value), onError: resolve });
    });
    await waitFor(() => values.length === 1, 'the first value');
    return { values, ended };
  };

  it('should end a waiting feed 401 expired once its principal expires', async (t) => {
    const { server, url } = await boot(t, { definition: feedDefinition(), server: { auth: {} } });
    const token = await signedIn(server, { id: 'u1', expiresAt: Date.now() + LIFE });
    const client = await connectClient(t, url, bearer(token));
    const { ended } = await open(client);
    const error = await ended;
    assert.deepEqual([error.code, error.details], [401, { reason: 'expired' }]);
  });

  it('should end a feed 401 revoked when its token logs out on another connection', async (t) => {
    const { server, url } = await boot(t, { definition: feedDefinition(), server: { auth: {} } });
    const token = await signedIn(server);
    const watcher = await connectClient(t, url, bearer(token));
    const { ended } = await open(watcher);
    const other = await connectClient(t, url, bearer(token));
    await other.call('feed/logout');
    const error = await ended;
    assert.deepEqual([error.code, error.details], [401, { reason: 'revoked' }]);
  });

  it('should end a feed whose row a revalidation finds gone, and keep it through a store failure', async (t) => {
    const store = new MemorySessionStore();
    const { server, url } = await boot(t, {
      definition: feedDefinition(),
      sessions: { store },
      server: { auth: { revalidate: 40 } },
    });
    const token = await signedIn(server);
    const client = await connectClient(t, url, bearer(token));
    const { ended } = await open(client);
    const get = store.get.bind(store);
    let failures = 0;
    store.get = async () => {
      failures++;
      throw new Error('store down');
    };
    await waitFor(() => failures >= 1, 'a revalidation that failed');
    let settled = false;
    void ended.then(() => (settled = true));
    await timers.setTimeout(20);
    assert.equal(settled, false, 'a store failure keeps the feed');
    store.get = get;
    await store.delete(token);
    const error = await ended;
    assert.deepEqual([error.code, error.details], [401, { reason: 'expired' }]);
  });

  it('should take in a generator that throws after the gate ended its feed, with no unhandled rejection', async (t) => {
    const unhandled = [];
    const onUnhandled = (reason) => unhandled.push(reason);
    process.on('unhandledRejection', onUnhandled);
    t.after(() => process.off('unhandledRejection', onUnhandled));
    const definitionLate = {
      feed: {
        ticks: procedure({
          handler: async function* () {
            yield 'first';
            await timers.setTimeout(LIFE + 100);
            throw new Error('late');
          },
        }),
      },
    };
    const { server, url } = await boot(t, { definition: definitionLate, server: { auth: {} } });
    const token = await signedIn(server, { id: 'u1', expiresAt: Date.now() + LIFE });
    const client = await connectClient(t, url, bearer(token));
    const { ended } = await open(client);
    assert.equal((await ended).details.reason, 'expired');
    await timers.setTimeout(200);
    assert.deepEqual(unhandled, []);
  });

  it('should leave a feed with auth false alone, as 3.1 did', async (t) => {
    const { server, url } = await boot(t, { definition: feedDefinition({ auth: false }), server: { auth: {} } });
    const token = await signedIn(server);
    const watcher = await connectClient(t, url, bearer(token));
    const { ended } = await open(watcher);
    const other = await connectClient(t, url, bearer(token));
    await other.call('feed/logout');
    let settled = false;
    void ended.then(() => (settled = true));
    await timers.setTimeout(50);
    assert.equal(settled, false);
  });

  it('should end a feed admitted by a packet credential when that credential expires', async (t) => {
    const { server, url } = await boot(t, { definition: feedDefinition(), server: { auth: {} } });
    const token = await signedIn(server, { id: 'u1', expiresAt: Date.now() + LIFE });
    const client = await connectClient(t, url, { credential: () => token });
    const { ended } = await open(client);
    const error = await ended;
    assert.deepEqual([error.code, error.details], [401, { reason: 'expired' }]);
  });

  it('should refresh and open the feed again with the new credential', async (t) => {
    const { server, url } = await boot(t, { definition: feedDefinition(), server: { auth: {} } });
    let token = await signedIn(server, { id: 'u1', expiresAt: Date.now() + LIFE });
    const fresh = await signedIn(server, { id: 'u1', expiresAt: Date.now() + 60_000 });
    const client = await connectClient(t, url, {
      credential: () => token,
      refresh: async () => {
        token = fresh;
      },
    });
    const { values } = await open(client);
    await waitFor(() => values.length === 2, 'the feed opened again after the refresh');
    assert.deepEqual(values, ['first', 'first']);
  });
});
