'use strict';

// What the suites of the threads have in common. Not a *.test.js.

const { Piscina } = require('piscina');

/**
 * A Piscina that is over when the test is. `destroy()` waits for its threads
 * to end and tells each once. Under coverage, a thread that stands in
 * Atomics.wait (`atomics: 'sync'`) misses that now and then, on Node.js 22 and
 * 24: `destroy()` never answered, and the thread held its test file until the
 * runner's timeout. Told again, it ends.
 */
const createPiscina = (t, options = {}) => {
  const piscina = new Piscina({ minThreads: 1, maxThreads: 1, ...options });
  piscina.on('error', () => {});
  t.after(async () => {
    const { threads } = piscina;
    const again = setInterval(() => {
      for (const thread of threads) void thread.terminate();
    }, 500);
    try {
      await piscina.destroy();
    } finally {
      clearInterval(again);
    }
  });
  return piscina;
};

/**
 * Puts the clock of this thread forward by hand: `skip(ms)`. What a group
 * makes of the time a thread has worked is then the test's to say, and not
 * the machine's, which takes its own time to start one.
 */
const createClock = (t) => {
  const now = performance.now.bind(performance);
  let skipped = 0;
  t.mock.method(performance, 'now', () => now() + skipped);
  return {
    skip: (ms) => {
      skipped += ms;
    },
  };
};

module.exports = { createPiscina, createClock };
