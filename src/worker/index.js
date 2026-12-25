'use strict';

// @alexify/wrpc/worker — the threads of a server process. Node-only.

const { createWorkers } = require('./workers.js');
const { serveWorker } = require('./host.js');
const { isWorkerPool } = require('./port.js');
const { WorkerError } = require('./errors.js');
const { ClientWorkerTransport } = require('./transport.js');

module.exports = { createWorkers, serveWorker, isWorkerPool, WorkerError, ClientWorkerTransport };
