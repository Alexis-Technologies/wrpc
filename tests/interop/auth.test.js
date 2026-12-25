'use strict';

// Per-call auth (since 4.0) against the PUBLISHED 3.0 (`wrpc-v3`), both
// ways: an older client meets the 401 of a server with `auth`, and a 4.0
// client that sends the packet `auth` credential to an older server is
// checked by its connection's session — the field ignored, as any unknown
// field is (and seen by that server's hooks: the documented caveat).

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { next, legacy, previous, last, boot } = require('./peers.js');
const { waitFor } = require('../helpers/wait.js');

const skip = last ? false : 'wrpc-v3 (the published 3.0.0) is not installed';

const routerOf = (lib, seen = []) =>
  lib.defineRouter(
    {
      profile: {
        whoami: lib.procedure({ handler: async (context) => context.session?.state ?? null }),
        ping: lib.procedure({ access: 'public', handler: async () => 'pong' }),
      },
    },
    { hooks: { onRequest: async (context, packet) => void seen.push(Object.hasOwn(packet, 'auth')) } },
  );

const defineRouterOf = (lib) =>
  lib.defineRouter({
    room: {
      join: lib.procedure({ handler: async (context) => context.join('r') }),
      ping: lib.procedure({ access: 'public', handler: async () => 'pong' }),
    },
  });

const connectRaw = async (t, lib, url, options = {}) => {
  const client = await lib.WrpcClient.connect(url, { heartbeat: false, reconnect: false, ...options });
  t.after(() => void client.close());
  return client;
};

const refusal = async (promise) => {
  try {
    await promise;
  } catch (error) {
    return error;
  }
  return assert.fail('the call was not refused');
};

describe('per-call auth with the published 3.0', () => {
  it('should answer a 3.0 client 401 with its reason, and run its default refresh on it', { skip }, async (t) => {
    const { ws } = await boot(t, next, { router: routerOf(next), auth: {} });
    const reasons = [];
    const client = await connectRaw(t, last, ws, {
      refresh: async (self, error) => void reasons.push(error.code),
    });
    const error = await refusal(client.call('profile/whoami'));
    assert.equal(error.code, 401);
    assert.deepEqual(error.details, { reason: 'missing' });
    assert.deepEqual(reasons, [401]);
  });

  it('should leave a 3.0 client its 403 from a server without auth', { skip }, async (t) => {
    const { ws } = await boot(t, next, { router: routerOf(next) });
    const client = await connectRaw(t, last, ws);
    assert.equal((await refusal(client.call('profile/whoami'))).code, 403);
  });

  it(
    'should be checked by the connection session on a 3.0 server, which ignores the credential',
    { skip },
    async (t) => {
      const seen = [];
      const { ws } = await boot(t, last, { router: routerOf(last, seen) });
      const client = await connectRaw(t, next, ws, { credential: () => 'a-token' });
      assert.equal(await client.call('profile/ping'), 'pong');
      assert.equal((await refusal(client.call('profile/whoami'))).code, 403);
      // The caveat: an older server hands the packet to its hooks as it came.
      assert.deepEqual(seen, [true, true]);
    },
  );
});

describe('a room left with its identity, against the published clients', () => {
  const store = () => {
    const rows = new Map([['t', { id: 'u1' }]]);
    return {
      get: async (token) => rows.get(token) ?? null,
      set: async (token, data) => void rows.set(token, data),
      delete: async (token) => void rows.delete(token),
    };
  };
  const rooms = defineRouterOf(next);

  for (const [version, lib] of [
    ['1.0', legacy],
    ['2.0.1', previous],
    ['3.0', last],
  ]) {
    it(
      `should reach a ${version} client as an event it takes in silence`,
      { skip: !lib && `${version} is not installed` },
      async (t) => {
        const { bearerTransport } = require('../../src/auth/index.js');
        const { server, ws } = await boot(t, next, {
          router: rooms,
          sessions: { store: store(), transport: bearerTransport() },
          auth: {},
        });
        const errors = [];
        const client = await connectRaw(t, lib, ws, { headers: { authorization: 'Bearer t' }, logger: false });
        client.on('error', (error) => errors.push(error));
        assert.equal(await client.call('room/join'), true);
        await server.rpc.revoke({ subject: 'u1' });
        await waitFor(() => server.rpc.rooms.count('r') === 0, 'the room was left');
        assert.equal(await client.call('room/ping'), 'pong');
        assert.deepEqual(errors, []);
      },
    );
  }
});
