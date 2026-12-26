'use strict';

// A group whose procedures run in another one.

const { serveWorker } = require('../../../src/worker/index.js');
const { defineRouter, procedure } = require('../../../index.js');

const far = () => procedure({ access: 'public', worker: { group: 'cpu' }, handler: async () => 'not here' });

module.exports = serveWorker({ router: defineRouter({ job: { where: far(), fail: far() } }), logger: false });
