'use strict';

// What a group of threads is to whoever gives it work — the built-in one
// (pool.js), Piscina behind its adapter (piscina/index.js), or one of the
// application's own:
//
//   claim({ use, exclusive, signal }) -> Promise<ticket>
//     The right to one thread for one piece of work. `use` is 'call', 'feed'
//     (a subscription, which has no end of its own) or 'session' (a client's
//     connection). An `exclusive` call has its thread to itself, but for the
//     feeds and the sessions that live there. Rejects with a 503 when no
//     thread will come free, and with the signal's reason once it aborts.
//   start() -> Promise, close({ drain }) -> Promise
//   healthy: boolean
//
// A ticket:
//
//   link       the Link (link.js) to the thread, whose far end serveWorker()
//              answers: `link.open('call', …)` and the rest
//   release()  the work is over, whatever became of it; more than once is once
//   overdue()  the work is past its deadline, or taken back, and goes on: the
//              group finds out whether its thread still answers, and replaces
//              one that does not

const { ConfigError } = require('../errors.js');

const USES = new Set(['call', 'feed', 'session']);

const hasFunctions = (value, names) => {
  if (typeof value !== 'object' || value === null) return false;
  for (let i = 0; i < names.length; i++) if (typeof value[names[i]] !== 'function') return false;
  return true;
};

/** Structural check of a group of threads: the built-in one, Piscina's adapter, an application's own. */
const isWorkerPool = (value) => hasFunctions(value, ['claim', 'start', 'close']);

const checkUse = (use) => {
  if (!USES.has(use)) throw new ConfigError(`Worker group: use must be 'call', 'feed' or 'session', got '${use}'`);
  return use;
};

module.exports = { hasFunctions, isWorkerPool, checkUse };
