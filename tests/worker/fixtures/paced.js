'use strict';

// A thread that comes up as its test says, by its slot: `workerData.listen`
// is how long its server takes to listen, `workerData.die` how long after
// that it leaves. Told `{ do: 'exit' }`, it leaves at once.

const { parentPort, workerData } = require('node:worker_threads');

const { serveWorker } = require('../../../src/worker/index.js');
const { defineRouter, procedure, RpcServer } = require('../../../index.js');

const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

parentPort.on('message', (message) => message?.do === 'exit' && process.exit(1));

const router = defineRouter({
  job: { wait: procedure({ access: 'public', handler: async (_context, { ms }) => pause(ms) }) },
});

module.exports = serveWorker(({ slot }) => ({
  rpc: new RpcServer({ router, logger: false }),
  listen: async () => {
    await pause(workerData?.listen?.[slot] ?? 0);
    const life = workerData?.die?.[slot];
    if (life !== undefined) setTimeout(() => process.exit(1), life);
  },
  close: () => {},
}));
