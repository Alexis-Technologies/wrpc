'use strict';

// A thread of clients for bench/worker-listen.js: so many WebSockets with one
// call at a time each, for so long. More than one of these, or the clients
// are what is measured.

const { parentPort, workerData } = require('node:worker_threads');

const { connect } = require('../../index.js');

const run = async ({ ports, connections, target, args, warmup, ms }) => {
  const clients = [];
  for (let i = 0; i < connections; i++) {
    const url = `ws://127.0.0.1:${ports[i % ports.length]}/api`;
    clients.push(await connect(url, { reconnect: false, heartbeat: false, callTimeout: 60_000 }));
  }
  let done = 0;
  const state = { isOver: false };
  const callers = clients.map(async (client) => {
    while (!state.isOver) {
      await client.call(target, args);
      done++;
    }
  });
  await new Promise((resolve) => setTimeout(resolve, warmup));
  const from = done;
  const started = performance.now();
  await new Promise((resolve) => setTimeout(resolve, ms));
  const rate = ((done - from) / (performance.now() - started)) * 1000;
  state.isOver = true;
  await Promise.all(callers);
  for (const client of clients) client.close();
  parentPort.postMessage(rate);
};

void run(workerData);
