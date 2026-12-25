'use strict';

// What a frame between two threads costs, by how it is posted: one message
// for each, messages of a turn's worth, or a port for every channel — the
// choice src/worker/link.js makes, and the link itself on top of it.
//
//   node bench/worker-link.js

const { Worker, MessageChannel, isMainThread, parentPort } = require('node:worker_threads');

const { Link } = require('../src/worker/link.js');

const FRAMES = 200_000;
// How many frames may be on their way: what keeps the queue of either port short.
const WINDOW = 6400;
const PORTS = 10_000;
const PACKET = JSON.stringify({
  type: 'call',
  id: '0123456789abcdef',
  method: 'chat/send',
  args: { room: 'lobby', text: 'hello world', n: 1 },
});

const echo = () => {
  const answer = (port) => port.on('message', (message) => port.postMessage(message));
  parentPort.on('message', (message) => {
    if (message?.port === undefined) return void parentPort.postMessage(message);
    if (!message.isLink) return void answer(message.port);
    const link = new Link(message.port);
    link.onOpen = (channel) => {
      channel.onMessage = (type, data) => channel.write(type, data);
    };
  });
};

const say = (label, frames, ms, note = '') => {
  const rate = Math.round((frames / ms) * 1000).toLocaleString('en-US');
  console.log(`${label.padEnd(44)} ${rate.padStart(12)} frames/s both ways${note}`);
};

// Sends FRAMES through `send(count)`, a window at a time; `arrived` is told how many came back.
const drive = (send, listen) =>
  new Promise((resolve) => {
    let sent = 0;
    let back = 0;
    let started = 0;
    const pump = () => {
      while (sent < FRAMES && sent - back < WINDOW) sent += send();
    };
    const stop = listen((count) => {
      back += count;
      if (back < FRAMES) return void pump();
      stop();
      resolve(performance.now() - started);
    });
    started = performance.now();
    pump();
  });

const over = (port, count) => (arrived) => {
  const onMessage = (message) => arrived(count(message));
  port.on('message', onMessage);
  return () => port.off('message', onMessage);
};

const main = async () => {
  const worker = new Worker(__filename);
  await new Promise((resolve) => worker.once('online', resolve));

  const one = () => {
    worker.postMessage(PACKET);
    return 1;
  };
  const many = () => {
    const batch = [];
    for (let i = 0; i < 64; i++) batch.push(i, PACKET);
    worker.postMessage(batch);
    return 64;
  };
  // A round that is not counted: both ends compile first.
  await drive(
    one,
    over(worker, () => 1),
  );
  say(
    'one port, a message for a frame',
    FRAMES,
    await drive(
      one,
      over(worker, () => 1),
    ),
  );
  await drive(
    many,
    over(worker, (batch) => batch.length / 2),
  );
  say(
    'one port, 64 frames a message',
    FRAMES,
    await drive(
      many,
      over(worker, (batch) => batch.length / 2),
    ),
  );

  const before = process.memoryUsage().rss;
  const ports = [];
  for (let i = 0; i < PORTS; i++) {
    const { port1, port2 } = new MessageChannel();
    worker.postMessage({ port: port2 }, [port2]);
    ports.push(port1);
  }
  let next = 0;
  const each = () => {
    const port = ports[next % PORTS];
    port.postMessage(PACKET);
    next++;
    return 1;
  };
  const all = (arrived) => {
    const onMessage = () => arrived(1);
    for (const port of ports) port.on('message', onMessage);
    return () => {
      for (const port of ports) port.off('message', onMessage);
    };
  };
  const ms = await drive(each, all);
  const kib = ((process.memoryUsage().rss - before) / PORTS / 1024).toFixed(1);
  say(`${PORTS} ports, a message for a frame`, FRAMES, ms, `, ${kib} KiB a port`);
  for (const port of ports) port.close();

  const { port1, port2 } = new MessageChannel();
  worker.postMessage({ port: port2, isLink: true }, [port2]);
  const link = new Link(port1, { isOwner: true });
  const channel = link.open('bench', null);
  const write = () => {
    channel.write(1, PACKET);
    return 1;
  };
  const listen = (arrived) => {
    channel.onMessage = () => arrived(1);
    return () => {};
  };
  await drive(write, listen);
  say('a channel of a link', FRAMES, await drive(write, listen));
  link.close();
  await worker.terminate();
};

if (isMainThread) void main();
else echo();
