'use strict';

// Loaded by every thread; where a handler runs is a word of its procedure.

const { threadId } = require('node:worker_threads');

const { defineRouter, procedure } = require('@alexify/wrpc');

const isPrime = (n) => {
  for (let i = 2; i * i <= n; i++) if (n % i === 0) return false;
  return n > 1;
};

module.exports = defineRouter({
  primes: {
    // A second or so for ten million: in the thread of the connections it
    // would hold up all of them.
    count: procedure({
      access: 'public',
      worker: { exclusive: true },
      timeout: 60_000,
      handler: async (_context, { to }) => {
        let count = 0;
        for (let n = 2; n <= to; n++) if (isPrime(n)) count++;
        return { count, threadId };
      },
    }),
    // And this one answers at once all the while.
    ping: procedure({ access: 'public', handler: async () => ({ threadId }) }),
  },
});
