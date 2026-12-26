'use strict';

// @alexify/wrpc/worker — the threads of a server process. Node-only.

const { createWorkers } = require('./workers.js');
const { serveWorker } = require('./host.js');
const { isWorkerPool } = require('./port.js');
const { WorkerError } = require('./errors.js');
const { Moved } = require('./link.js');
const { ClientWorkerTransport } = require('./transport.js');

/**
 * Marks `value` — a result, a feed's value, the arguments of `run()` — to
 * hand over the buffers and ports of `list` instead of copying them: they are
 * gone here once it is sent.
 */
const transfer = (value, list) => new Moved(value, list);

module.exports = { createWorkers, serveWorker, isWorkerPool, WorkerError, ClientWorkerTransport, transfer };
