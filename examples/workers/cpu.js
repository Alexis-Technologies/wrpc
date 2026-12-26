'use strict';

// A thread that computes: the handlers of the procedures marked `worker`.

const { serveWorker } = require('@alexify/wrpc/worker');

module.exports = serveWorker({ router: require('./router.js') });
