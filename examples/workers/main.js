'use strict';

// The supervisor: it describes the threads, starts them and ends them, and
// touches neither the network nor the work.
//
//   node examples/workers/main.js

const net = require('node:net');

const { createWorkers } = require('@alexify/wrpc/worker');

const PORT = Number(process.env.PORT ?? 8000);
const SIZE = 2;

// One port for all where the kernel shares it out (Linux), a port for each
// thread elsewhere: here to run anywhere, in production you know which.
const canShare = async () => {
  const listen = (port) =>
    new Promise((resolve, reject) => {
      const server = net.createServer().once('error', reject);
      server.listen({ port, reusePort: true }, () => resolve(server));
    });
  const servers = [];
  try {
    servers.push(await listen(0));
    servers.push(await listen(servers[0].address().port));
    return true;
  } catch {
    return false;
  } finally {
    for (const server of servers) server.close();
  }
};

const main = async () => {
  const ports = Array.from({ length: SIZE }, (_, slot) => PORT + slot);
  const threads = createWorkers({
    web: { file: require.resolve('./web.js'), size: SIZE, listen: (await canShare()) ? { port: PORT } : { ports } },
    cpu: { file: require.resolve('./cpu.js'), size: 2 },
  });
  threads.on('lost', ({ group, slot, error }) => console.log(`${group}-${slot} died:`, error?.message ?? 'no reason'));

  await threads.start();
  for (const { slot, threadId, address } of threads.pool('web').threads) {
    console.log(`web-${slot} (thread ${threadId}) on http://localhost:${address.port}`);
  }

  let isStopping = false;
  const stop = async () => {
    if (isStopping) return;
    isStopping = true;
    await threads.close({ drain: 5000 });
  };
  process.on('SIGINT', stop);
  process.on('SIGTERM', stop);
};

void main();
