'use strict';

// The network in every thread (`listen` of a group) against one thread:
// whole calls over WebSockets, a handler that does nothing and one that
// computes for a millisecond.
//
//   node bench/worker-listen.js
//
// The clients are threads of the same machine, so what is said of four
// threads of the server is said of a machine with cores for both.

const net = require('node:net');
const path = require('node:path');
const { Worker } = require('node:worker_threads');

const { createWorkers } = require('../src/worker/index.js');

const FILE = require.resolve('./support/worker-web.js');
const LOAD = path.join(__dirname, 'support', 'worker-load.js');
const HOST = '127.0.0.1';
const LOADERS = 4;
const CONNECTIONS = 32;

const canShare = async () => {
  const servers = [];
  const listen = (port) =>
    new Promise((resolve, reject) => {
      const server = net.createServer().once('error', reject);
      server.listen({ host: HOST, port, reusePort: true }, () => resolve(servers.push(server)));
    });
  try {
    await listen(0);
    await listen(servers[0].address().port);
    return true;
  } catch {
    return false;
  } finally {
    for (const server of servers) server.close();
  }
};

const rateOf = (workerData) =>
  new Promise((resolve, reject) => {
    const worker = new Worker(LOAD, { workerData });
    worker.once('message', resolve);
    worker.once('error', reject);
  });

const measure = async (listen, size, target, args) => {
  const threads = createWorkers({ web: { file: FILE, size, listen } }, { logger: false });
  await threads.start();
  const ports = threads.pool('web').threads.map(({ address }) => address.port);
  const load = { ports, connections: CONNECTIONS, target, args, warmup: 500, ms: 2500 };
  const rates = await Promise.all(Array.from({ length: LOADERS }, () => rateOf(load)));
  await threads.close();
  return rates.reduce((sum, rate) => sum + rate, 0);
};

const main = async () => {
  const isShared = await canShare();
  console.log(isShared ? 'one port, shared out by the kernel' : 'a port for each thread');
  for (const [target, args] of [
    ['bench/echo', { text: 'hello world', n: 1 }],
    ['bench/compute', { ms: 1 }],
  ]) {
    let base = 0;
    for (const size of [1, 2, 4]) {
      const listen =
        isShared || size === 1 ? { host: HOST, port: 0 } : { host: HOST, ports: Array.from({ length: size }, () => 0) };
      const rate = await measure(listen, size, target, args);
      if (size === 1) base = rate;
      const label = `${target}, ${size} thread${size === 1 ? '' : 's'}`;
      const times = `${(rate / base).toFixed(1)}×`;
      console.log(`${label.padEnd(28)} ${Math.round(rate).toLocaleString('en-US').padStart(9)} calls/s  ${times}`);
    }
  }
};

void main();
