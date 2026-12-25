'use strict';

// A group that takes its time to load.

const { serveWorker } = require('../../../src/worker/index.js');
const { defineRouter } = require('../../../index.js');

module.exports = serveWorker(async () => {
  await new Promise((resolve) => setTimeout(resolve, 400));
  return { router: defineRouter({}), logger: false };
});
