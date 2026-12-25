'use strict';

// What bench/worker-pool.js runs in its threads, by every way there is to run
// it: a router for wRPC's groups, plain functions for a bare piscina.run().

const { serveWorker } = require('../../src/worker/index.js');
const { defineRouter, procedure } = require('../../index.js');

const spin = (ms) => {
  const until = performance.now() + ms;
  while (performance.now() < until);
};

const open = (handler, options) => procedure({ access: 'public', handler, ...options });
const echo = async (_context, args) => args;
const compute = async (_context, { ms }) => spin(ms);

const router = defineRouter({
  here: { echo: open(echo), compute: open(compute) },
  there: { echo: open(echo, { worker: true }), compute: open(compute, { worker: { exclusive: true } }) },
});

module.exports = serveWorker({ router, logger: false });
module.exports.router = router;
module.exports.echo = async (args) => args;
