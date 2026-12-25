'use strict';

// Loads the first time and never again: `workerData.flag` is a shared count
// of the threads that tried.

const { workerData } = require('node:worker_threads');

const { serveWorker } = require('../../../src/worker/index.js');
const { defineRouter } = require('../../../index.js');

const tries = Atomics.add(new Int32Array(workerData.flag), 0, 1);
if (tries >= workerData.good) process.exit(workerData.code ?? 1);

module.exports = serveWorker({ router: defineRouter({}), logger: false });
