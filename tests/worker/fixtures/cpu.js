'use strict';

// Where the handlers of web.js that compute run.

const { serveWorker } = require('../../../src/worker/index.js');
const { routerOf } = require('./web.js');

module.exports = serveWorker({ router: routerOf(), logger: false });
