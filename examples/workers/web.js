'use strict';

// A thread with a server of its own. `host.shared` makes the two one
// application: a session or a room of one is known to the other.

const { Server } = require('@alexify/wrpc');
const { serveWorker } = require('@alexify/wrpc/worker');

const router = require('./router.js');

module.exports = serveWorker(
  (host) => new Server({ router, protocol: 'http', workers: host.workers, ...host.listen, ...host.shared }),
);
