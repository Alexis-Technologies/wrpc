'use strict';

// A thread that does as its test says over parentPort, which wRPC leaves to
// the application: spin, throw, leave.

const { parentPort, workerData, threadId } = require('node:worker_threads');

const { serveWorker } = require('../../../src/worker/index.js');
const { defineRouter, procedure } = require('../../../index.js');

const ACTIONS = {
  exit: ({ code }) => process.exit(code),
  throw: () => {
    throw new Error('thrown in the thread');
  },
  spin: ({ ms }) => {
    const until = Date.now() + ms;
    while (Date.now() < until);
  },
  echo: ({ value }) => parentPort.postMessage({ echo: value, threadId, workerData }),
};

parentPort.on('message', (message) => ACTIONS[message?.do]?.(message));

const router = defineRouter({
  math: { add: procedure({ access: 'public', handler: async (_context, { a, b }) => a + b }) },
});

module.exports = serveWorker({
  router,
  logger: false,
  onStop: () => parentPort.postMessage({ stopped: threadId }),
});
