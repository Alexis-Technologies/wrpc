'use strict';

// What it costs to run a handler in another thread, and what it buys.
//
//   run()       a target from code, sixty-four at a time: a group of wRPC's,
//               the same over Piscina, and piscina.run() by itself
//   call        a whole call over a WebSocket, its handler here or there
//   delay       how late the timers of the thread with the connections are
//               while handlers compute for 20 ms at a time, here or there
//
//   node bench/worker-pool.js
//
// Measured on Node 24 (2026-12, M-series), two threads: 183k run() a second in
// a group of wRPC, 49k over Piscina — a port for every call — and 225k by a
// bare piscina.run(). A whole call: 138k here, 58k there: some 10 µs of the
// connection's thread for sending a handler away, which is what it has to
// take longer than. And what that is for: the most the loop was late under
// forty jobs of 20 ms is 801 ms with them here, 2 ms with them there.

const { monitorEventLoopDelay } = require('node:perf_hooks');

const { Piscina } = require('piscina');

const { createWorkers } = require('../src/worker/index.js');
const { createPiscinaPool } = require('../src/worker/piscina/index.js');
const { Server, connect } = require('../index.js');
const { router } = require('./support/worker-jobs.js');

const FILE = require.resolve('./support/worker-jobs.js');
const THREADS = 2;
const WINDOW = 64;
const SECONDS = 1.5;

const say = (label, text) => console.log(`${label.padEnd(52)} ${text}`);
const round = (value) => Math.round(value).toLocaleString('en-US');

// Calls a second of `call`, WINDOW of them in flight, past a warm-up.
const rate = async (call) => {
  let done = 0;
  const state = { isOver: false };
  const caller = async () => {
    while (!state.isOver) {
      await call();
      done++;
    }
  };
  const callers = Array.from({ length: WINDOW }, caller);
  const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
  await pause(SECONDS * 250);
  const from = done;
  const started = performance.now();
  await pause(SECONDS * 1000);
  const perSecond = ((done - from) / (performance.now() - started)) * 1000;
  state.isOver = true;
  await Promise.all(callers);
  return perSecond;
};

const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const delayUnder = async (call) => {
  const histogram = monitorEventLoopDelay({ resolution: 1 });
  histogram.enable();
  // It counts from its first tick, and the one that was held up comes after:
  // without a pause on either side the delay was in it or not, by chance.
  await pause(20);
  await Promise.all(Array.from({ length: 40 }, () => call()));
  await pause(20);
  histogram.disable();
  // Not a percentile: one long hold is one sample, and p99 of a hundred leaves it out.
  return histogram.max / 1e6;
};

const main = async () => {
  const piscina = new Piscina({ minThreads: THREADS, maxThreads: THREADS, concurrentTasksPerWorker: WINDOW });
  const threads = createWorkers(
    { own: { file: FILE, size: THREADS }, theirs: createPiscinaPool({ piscina, file: FILE }) },
    { logger: false },
  );
  await threads.start();
  const args = { room: 'lobby', text: 'hello world', n: 1 };
  say('run(): a group of wRPC', `${round(await rate(() => threads.pool('own').run('here/echo', args)))} calls/s`);
  say(
    'run(): a group over Piscina',
    `${round(await rate(() => threads.pool('theirs').run('here/echo', args)))} calls/s`,
  );
  const bare = { filename: FILE, name: 'echo' };
  say('piscina.run() by itself', `${round(await rate(() => piscina.run(args, bare)))} calls/s`);
  await threads.close();
  await piscina.close();

  const workers = createWorkers({ cpu: { file: FILE, size: THREADS } }, { logger: false });
  const server = new Server({ router, workers, host: '127.0.0.1', port: 0, protocol: 'http', logger: false });
  await workers.start();
  await server.listen();
  const client = await connect(`ws://127.0.0.1:${server.address().port}/api`, {
    reconnect: false,
    callTimeout: 60_000,
  });
  for (const where of ['here', 'there']) {
    say(`call over ws, its handler ${where}`, `${round(await rate(() => client.call(`${where}/echo`, args)))} calls/s`);
  }
  for (const where of ['here', 'there']) {
    const most = await delayUnder(() => client.call(`${where}/compute`, { ms: 20 }));
    say(`loop delay, the most, 40 × 20 ms ${where}`, `${most.toFixed(1)} ms`);
  }
  client.close();
  await server.close();
  await workers.close();
};

void main();
