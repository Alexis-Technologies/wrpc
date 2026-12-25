'use strict';

// What bench/worker-listen.js runs in every thread: a server of its own, on
// one port where the kernel shares it out and on one for each elsewhere.

const { serveWorker } = require('../../src/worker/index.js');
const { defineRouter, procedure, Server } = require('../../index.js');

const spin = (ms) => {
  const until = performance.now() + ms;
  while (performance.now() < until);
};

const router = defineRouter({
  bench: {
    echo: procedure({ access: 'public', handler: async (_context, args) => args }),
    compute: procedure({ access: 'public', handler: async (_context, { ms }) => spin(ms) }),
  },
});

module.exports = serveWorker(
  (host) => new Server({ router, protocol: 'http', logger: false, ...host.listen, ...host.shared }),
);
