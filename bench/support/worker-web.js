'use strict';

// What bench/worker-listen.js runs in every thread: a server of its own, on
// one port where the kernel shares it out and on one for each elsewhere.

const { serveWorker } = require('../../src/worker/index.js');
const { defineRouter, procedure, Server } = require('../../index.js');

const spin = (ms) => {
  const until = performance.now() + ms;
  while (performance.now() < until);
};

// How often the sessions, which the first thread keeps, are read from here.
const readingOf =
  ({ slot, shared }) =>
  async (_context, { ms }) => {
    const { store } = shared.sessions;
    const token = `bench-${slot}`;
    await store.set(token, { id: 7, name: 'ada', roles: ['reader', 'writer'] }, { create: true });
    const until = performance.now() + ms;
    let count = 0;
    const reader = async () => {
      for (; performance.now() < until; count++) await store.get(token);
    };
    await Promise.all(Array.from({ length: 32 }, reader));
    return count;
  };

const routerOf = (host) =>
  defineRouter({
    bench: {
      echo: procedure({ access: 'public', handler: async (_context, args) => args }),
      compute: procedure({ access: 'public', handler: async (_context, { ms }) => spin(ms) }),
      sessions: procedure({ access: 'public', handler: readingOf(host) }),
    },
  });

module.exports = serveWorker(
  (host) => new Server({ router: routerOf(host), protocol: 'http', logger: false, ...host.listen, ...host.shared }),
);
