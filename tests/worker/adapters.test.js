'use strict';

// The specification every way of standing wRPC up is held to
// (tests/adapters/spec.js), once more with a group around each: its server
// built by serveWorker(), told where to listen, its sessions and its rooms
// those of the threads. In this very thread — the cases look at the router's
// state — over the port a thread would have; what a real one adds is in
// tests/worker/listen.test.js.

const { describe } = require('node:test');
const http = require('node:http');
const { MessageChannel } = require('node:worker_threads');

const { Server } = require('../../index.js');
const { createWorkers, serveWorker } = require('../../src/worker/index.js');
const { createUwsEngine } = require('../../src/adapters/uws.js');
const { wrpcFastify } = require('../../src/adapters/fastify.js');
const { createWrpc } = require('../../src/adapters/express.js');
const { runAdapterSpec } = require('../adapters/spec.js');
const { optional, requireUws } = require('../adapters/boots.js');

const coreOf = (host, options) => ({ ...options, workers: host.workers, logger: false, ...host.shared });

const serverOf = (engine) => (host, options) =>
  new Server({ ...coreOf(host, options), protocol: 'http', ...host.listen, ...(engine && { engine: engine() }) });

const fastifyOf = async (host, options) => {
  const app = optional('fastify')();
  await app.register(wrpcFastify, coreOf(host, options));
  await app.ready();
  return {
    rpc: app.wrpc,
    address: () => app.server.address(),
    listen: () => app.listen(host.listen),
    close: () => app.close(),
  };
};

const expressOf = (host, options) => {
  const app = optional('express')();
  const wrpc = createWrpc(coreOf(host, options));
  app.use(wrpc.handler);
  const server = http.createServer(app);
  server.on('upgrade', wrpc.upgrade);
  return {
    rpc: wrpc.rpc,
    address: () => server.address(),
    listen: () => new Promise((resolve) => server.listen(host.listen, resolve)),
    close: async (closing) => {
      const closed = new Promise((resolve) => server.close(resolve));
      await wrpc.close(closing);
      server.closeAllConnections();
      await closed;
    },
  };
};

const grouped = (build) => async (options) => {
  let built = null;
  const spawn = () => {
    const { port1, port2 } = new MessageChannel();
    const entry = serveWorker(async (host) => {
      built = await build(host, options);
      return built;
    });
    entry.attach(port2);
    return port1;
  };
  const web = { spawn, size: 1, listen: { port: 0, host: '127.0.0.1' } };
  const workers = createWorkers({ web }, { logger: false });
  await workers.start();
  const [{ address }] = workers.pool('web').threads;
  return { port: address.port, rpc: built.rpc, close: () => workers.close() };
};

const uws = requireUws();
const entries = [
  { name: 'Server', pathMiss: 'wrpc', build: serverOf(null) },
  {
    name: 'Server + uws engine',
    pathMiss: 'wrpc',
    skip: uws ? false : 'uWebSockets.js unavailable',
    build: serverOf(() => createUwsEngine({ uws })),
  },
  {
    name: 'fastify',
    pathMiss: 'framework',
    skip: optional('fastify') ? false : 'fastify unavailable',
    build: fastifyOf,
  },
  {
    name: 'express',
    pathMiss: 'framework',
    skip: optional('express') ? false : 'express unavailable',
    build: expressOf,
  },
];

describe('adapters in a group that listens', () => {
  for (const { name, pathMiss, skip = false, build } of entries) {
    describe(name, () => {
      runAdapterSpec({ name, pathMiss, streams: true, skip, boot: grouped(build) });
    });
  }
});
