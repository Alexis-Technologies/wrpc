'use strict';

// The per-call auth gate over every way wrpc is stood up (since 4.0). The
// gate runs in the core, so each boot must answer as the others do: over
// HTTP with the challenge, on a socket, for a credential in the packet, for
// a token the store does not know, and for a feed whose session is revoked.

const timers = require('node:timers/promises');
const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { buildBoots } = require('./boots.js');
const { defineRouter, procedure } = require('../../index.js');
const { bearerTransport } = require('../../src/auth/index.js');
const { connectClient, waitFor } = require('../helpers/server.js');

const router = defineRouter({
  records: {
    read: procedure({
      http: { method: 'GET', path: '/records' },
      auth: { authz: { action: 'read' } },
      handler: async (context) => ({ id: context.principal.id }),
    }),
    erase: procedure({
      http: { method: 'DELETE', path: '/records' },
      auth: { authz: { action: 'erase' } },
      handler: async () => 'erased',
    }),
    feed: procedure({
      auth: { authz: { action: 'read' } },
      handler: async function* () {
        yield 1;
        await new Promise(() => {});
      },
    }),
  },
});

const auth = {
  challenge: 'Bearer',
  authenticate: (context, { credential, principal }) =>
    principal ?? (credential?.startsWith('jwt:') ? { id: credential.slice(4) } : null),
  preAuthorize: (context, principal, authz) => authz.action === 'read' || principal.role === 'admin',
};

for (const entry of buildBoots()) {
  describe(`per-call auth over ${entry.name}`, { concurrency: 1 }, () => {
    const boot = async (t) => {
      const booted = await entry.boot({ router, sessions: { transport: bearerTransport() }, auth });
      t.after(() => booted.close());
      booted.rpc.sessions.create('t', { id: 'u1' });
      await timers.setImmediate();
      const origin = `http://127.0.0.1:${booted.port}/api`;
      return { rpc: booted.rpc, origin, ws: origin.replace('http', 'ws') };
    };
    const bearer = (token) => ({ authorization: `Bearer ${token}` });

    it('should answer REST 401 with its challenge, 403, and the handler', { skip: entry.skip }, async (t) => {
      const { origin } = await boot(t);
      const ask = async (method, headers) => {
        const response = await fetch(`${origin}/records`, { method, headers });
        const { code, details, id } = await response.json();
        return [response.status, response.headers.get('www-authenticate'), code ?? id, details?.reason];
      };
      assert.deepEqual(await ask('GET', {}), [401, 'Bearer', 401, 'missing']);
      assert.deepEqual(await ask('GET', bearer('nobody')), [401, 'Bearer', 401, 'invalid']);
      assert.deepEqual(await ask('DELETE', bearer('t')), [403, null, 403, 'forbidden']);
      assert.deepEqual(await ask('GET', bearer('t')), [200, null, 'u1', undefined]);
      assert.deepEqual(await ask('GET', bearer('jwt:ada')), [200, null, 'ada', undefined]);
    });

    it('should check a socket by its session, its token, and its packets', { skip: entry.skip }, async (t) => {
      const { ws } = await boot(t);
      const whoami = async (options) => (await (await connectClient(t, ws, options)).call('records/read')).id;
      assert.equal(await whoami({ headers: bearer('t') }), 'u1');
      assert.equal(await whoami({ headers: bearer('jwt:ada') }), 'ada');
      assert.equal(await whoami({ headers: bearer('t'), credential: () => 'jwt:bob' }), 'bob');
      await assert.rejects(whoami({}), { code: 401, details: { reason: 'missing' } });
    });

    it('should end a feed whose session is revoked', { skip: entry.skip }, async (t) => {
      const { rpc, ws } = await boot(t);
      const client = await connectClient(t, ws, { headers: bearer('t') });
      await client.load('records');
      let open = false;
      let ended = null;
      client.api.records.feed.subscribe({}, { onData: () => (open = true), onError: (error) => (ended = error) });
      await waitFor(() => open);
      await rpc.revoke({ token: 't' });
      await waitFor(() => ended !== null);
      assert.deepEqual([ended.code, ended.details], [401, { reason: 'revoked' }]);
    });
  });
}
