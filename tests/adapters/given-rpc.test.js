'use strict';

// An adapter that is handed a core — `wrpcFastify({ rpc })`,
// `createWrpc({ rpc })` — stands on what that core was built with. What was
// said beside it in vain is refused (since 4.0), and what the core says holds
// on the adapter's side of the wire too: its origins, on the upgrade.

const crypto = require('node:crypto');
const http = require('node:http');
const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { defineRouter, RpcServer } = require('../../index.js');
const { createWrpc } = require('../../src/adapters/express.js');
const { wrpcFastify } = require('../../src/adapters/fastify.js');
const { optional } = require('./boots.js');

const fastify = optional('fastify');
const APP = 'https://app.example';
const EVIL = 'https://evil.example';

const router = defineRouter({ p: { a: async () => 1 } });
const coreOf = (t, options = {}) => {
  const rpc = new RpcServer({ router, logger: false, ...options });
  t.after(() => rpc.close());
  return rpc;
};

// Each answers the port it listens on.
const hosts = {
  wrpcFastify: {
    skip: fastify ? false : 'fastify unavailable',
    open: async (t, options) => {
      const app = fastify();
      t.after(() => app.close());
      await app.register(wrpcFastify, options);
      await app.listen({ port: 0, host: '127.0.0.1' });
      return app.server.address().port;
    },
  },
  createWrpc: {
    skip: false,
    open: async (t, options) => {
      const wrpc = createWrpc(options);
      const server = http.createServer(wrpc.handler);
      server.on('upgrade', wrpc.upgrade);
      await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
      t.after(async () => {
        await wrpc.close();
        server.close();
      });
      return server.address().port;
    },
  },
};

const upgrade = (port, origin) =>
  new Promise((resolve, reject) => {
    const headers = {
      connection: 'Upgrade',
      upgrade: 'websocket',
      'sec-websocket-version': 13,
      'sec-websocket-key': crypto.randomBytes(16).toString('base64'),
      origin,
    };
    const request = http.request({ host: '127.0.0.1', port, path: '/api', headers });
    request.on('upgrade', (response, socket) => {
      socket.destroy();
      resolve(response.statusCode);
    });
    request.on('response', (response) => {
      response.resume();
      resolve(response.statusCode);
    });
    request.on('error', reject);
    request.end();
  });

for (const [name, { skip, open }] of Object.entries(hosts)) {
  describe(`${name} over a core it is given`, { skip }, () => {
    it('should keep the origins of the core on the upgrade', async (t) => {
      const port = await open(t, { rpc: coreOf(t, { cors: { origins: [APP] } }) });
      assert.deepEqual([await upgrade(port, APP), await upgrade(port, EVIL)], [101, 403]);
    });

    it('should let a cors of its own say it for the upgrade', async (t) => {
      const rpc = coreOf(t, { cors: { origins: [APP] } });
      const port = await open(t, { rpc, cors: { origins: [EVIL] } });
      assert.deepEqual([await upgrade(port, APP), await upgrade(port, EVIL)], [403, 101]);
    });

    it('should keep the origins of the core beside a cors that names none, and refuse one misspelled', async (t) => {
      const rpc = coreOf(t, { cors: { origins: [APP] } });
      const port = await open(t, { rpc, cors: { credentials: true } });
      assert.deepEqual([await upgrade(port, APP), await upgrade(port, EVIL)], [101, 403]);
      for (const cors of [{ origin: APP }, { origns: [APP] }, { origins: 42 }]) {
        await assert.rejects(open(t, { rpc: coreOf(t), cors }), { code: 'ALX_ERR_CONFIG' });
      }
    });

    it('should take any origin where neither names one, as before', async (t) => {
      const port = await open(t, { rpc: coreOf(t) });
      assert.equal(await upgrade(port, EVIL), 101);
    });

    const beside = {
      auth: { authorize: () => false },
      hooks: { onRequest: async () => {} },
      sessions: {},
      router,
      maxCalls: 1,
      logger: false,
    };
    for (const [key, value] of Object.entries(beside)) {
      it(`should refuse '${key}' beside it, which the core would never see`, async (t) => {
        await assert.rejects(open(t, { rpc: coreOf(t), [key]: value }), (error) => {
          assert.equal(error.code, 'ALX_ERR_CONFIG');
          assert.equal(
            error.message,
            `${name}: options: '${key}' is an option of the RpcServer given as 'rpc': say it there`,
          );
          return true;
        });
      });
    }

    it('should take what is its own beside it, and an option set to undefined', async (t) => {
      const port = await open(t, { rpc: coreOf(t), maxBodySize: 1024, ws: {}, auth: undefined, logger: undefined });
      assert.equal(await upgrade(port, APP), 101);
    });
  });
}
