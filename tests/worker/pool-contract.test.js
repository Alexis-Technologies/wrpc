'use strict';

const path = require('node:path');

const { Piscina } = require('piscina');

const { createWorkers, serveWorker } = require('../../src/worker/index.js');
const { createPiscinaPool } = require('../../src/worker/piscina/index.js');
const { router } = require('./fixtures/jobs.js');
const { runWorkerPoolContract } = require('./pool-contract.js');

const file = path.join(__dirname, 'fixtures', 'jobs.js');

const start = async (t, group, prepare = () => {}) => {
  const workers = createWorkers({ cpu: group }, { logger: false });
  t.after(() => workers.close());
  prepare(workers);
  await workers.start();
  return workers;
};

runWorkerPoolContract("a group of wRPC's own", {
  open: (t, { size = 1, stallTimeout }, prepare) =>
    start(t, { file, size, ...(stallTimeout ? { stallTimeout } : {}) }, prepare),
});

runWorkerPoolContract('a group in this very thread', {
  threads: false,
  open: (t, _options, prepare) => start(t, serveWorker({ router, logger: false }), prepare),
});

// The three ways a thread of Piscina waits for its next task: the first
// stands still between two of them.
for (const atomics of ['sync', 'async', 'disabled']) {
  runWorkerPoolContract(`a group over Piscina, atomics: '${atomics}'`, {
    open: (t, { size = 1, links = 0, stallTimeout }, prepare) => {
      const piscina = new Piscina({ minThreads: size, maxThreads: size, concurrentTasksPerWorker: 4, atomics });
      piscina.on('error', () => {});
      t.after(() => piscina.destroy());
      return start(t, createPiscinaPool({ piscina, file, links, ...(stallTimeout ? { stallTimeout } : {}) }), prepare);
    },
  });
}
