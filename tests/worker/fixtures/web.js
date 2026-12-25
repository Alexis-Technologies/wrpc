'use strict';

// A server of its own in every thread, on a port of its own: what they have
// in common is `host.shared`.

const { threadId } = require('node:worker_threads');

const { serveWorker } = require('../../../src/worker/index.js');
const { defineRouter, procedure, Server } = require('../../../index.js');

const open = (handler, options) => procedure({ access: 'public', handler, ...options });

const routerOf = (address = () => null) =>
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
      revoke: open(async ({ server }, { id }) => server.cluster.revoke({ subject: id })),
    },
    room: {
      join: open(async ({ client }, { room }) => client.join(room)),
      say: open(async ({ server }, { room, text }) => server.to(room).emit('room/said', { text, threadId })),
      ask: open(async ({ server }, { room }) => (await server.to(room).ask('room/name', {})).answers),
      emits: { said: {}, name: {} },
    },
    work: { die: open(async () => process.exit(1)) },
  });

module.exports = serveWorker((host) => {
  const server = new Server({
    router: routerOf(() => server.address()),
    host: '127.0.0.1',
    port: 0,
    protocol: 'http',
    logger: false,
    workers: host.workers,
    ...host.shared,
  });
  return server;
});
module.exports.routerOf = routerOf;
