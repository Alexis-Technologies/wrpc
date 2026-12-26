'use strict';

// A server of its own in every thread: what they have in common is
// `host.shared`. Which one it is, a group that listens says with workerData.

const http = require('node:http');
const { threadId, workerData } = require('node:worker_threads');

const { serveWorker } = require('../../../src/worker/index.js');
const { defineRouter, procedure, Server } = require('../../../index.js');

const open = (handler, options) => procedure({ access: 'public', handler, ...options });

const spin = (ms) => {
  const until = Date.now() + ms;
  while (Date.now() < until);
  return threadId;
};

const routerOf = (address = () => null, isApart = false) =>
  defineRouter({
    info: {
      port: open(async () => address()?.port ?? null),
      thread: open(async () => threadId),
      instance: open(async ({ server }) => server.instanceId),
    },
    auth: {
      signIn: open(async ({ client }, { id }) => {
        await client.startSession(undefined, { id, visits: 0 }, { subject: id });
        return client.session.token;
      }),
      visit: procedure({ handler: async ({ session }) => ({ id: session.state.id, visits: ++session.state.visits }) }),
      renew: procedure({ handler: async ({ client }) => client.startSession(undefined, client.session.state) }),
      revoke: open(async ({ server }, { id }) => server.revoke({ subject: id })),
    },
    room: {
      join: open(async ({ client }, { room }) => client.join(room)),
      say: open(async ({ server }, { room, text }) => server.to(room).emit('room/said', { text, threadId })),
      ask: open(async ({ server }, { room }) => (await server.to(room).ask('room/name', {})).answers),
      emits: { said: {}, name: {} },
    },
    work: {
      die: open(async () => process.exit(1)),
      wait: open(async (_context, { ms }) => new Promise((resolve) => setTimeout(resolve, ms, threadId))),
      spin: open(async (_context, { ms }) => spin(ms)),
      heavy: open(async (_context, { ms }) => spin(ms), isApart ? { worker: { exclusive: true } } : {}),
    },
  });

// The options of the core in a thread, whoever is around it.
const coreOf = (host, address) => ({
  router: routerOf(address, host.workers.groups.includes('cpu')),
  logger: false,
  workers: host.workers,
  ...host.shared,
});

const kinds = {
  fastify: async (host) => {
    const { wrpcFastify } = require('../../../src/adapters/fastify.js');
    const app = require('fastify')();
    const address = () => app.server.address();
    await app.register(wrpcFastify, coreOf(host, address));
    await app.ready();
    return { rpc: app.wrpc, address, listen: () => app.listen(host.listen), close: () => app.close() };
  },
  express: (host) => {
    const { createWrpc } = require('../../../src/adapters/express.js');
    const express = require('express');
    const app = express();
    const server = http.createServer(app);
    const address = () => server.address();
    const wrpc = createWrpc(coreOf(host, address));
    // Parsed before it comes to wRPC, as in an application that has routes of its own.
    app.use(express.json());
    app.use(wrpc.handler);
    server.on('upgrade', wrpc.upgrade);
    return {
      rpc: wrpc.rpc,
      address,
      listen: () => new Promise((resolve) => server.listen(host.listen, resolve)),
      close: async (options) => {
        const closed = new Promise((resolve) => server.close(resolve));
        await wrpc.close(options);
        server.closeAllConnections();
        await closed;
      },
    };
  },
  // It was not told where to listen.
  deaf: () => new Server({ router: routerOf(), host: '127.0.0.1', port: 0, protocol: 'http', logger: false }),
};

module.exports = serveWorker((host) => {
  const kind = kinds[workerData?.kind];
  if (kind !== undefined) return kind(host);
  const server = new Server({
    ...coreOf(host, () => server.address()),
    host: '127.0.0.1',
    port: 0,
    protocol: 'http',
    timeouts: { bind: 50 },
    ...host.listen,
  });
  return server;
});
module.exports.routerOf = routerOf;
