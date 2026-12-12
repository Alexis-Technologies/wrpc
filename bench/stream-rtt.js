/**
 * A stream held to a window, over a link with a round trip (src/streams.js).
 *
 * Where a carrier cannot be paused the receiver says how far its sender may
 * go, and the sender waits for the next word: a window is a round trip's
 * worth at most. Two megabytes a round trip is 20 MiB/s over a link of
 * 100 ms, however fast the link and the reader are — so a window follows a
 * reader that keeps up (PACE_FAST), and the rows here are what that buys.
 *
 * The sender is a real `WrpcWritable`, the receiver a real `RpcServer` over
 * a carrier it cannot pause (`attach`), its reader as fast as it can be. The
 * link between them is this file's: `RATE` bytes a second, a delay each way,
 * packets and chunks in the order they were written, and a `write()` that
 * answers `false` above a megabyte queued — what a ws client's does.
 *
 * The last row asks for no window at all (what a sender older than 3.1
 * does): the link alone, the ceiling the others are read against.
 *
 * One case per process (bench/support/isolate.js): `PACE_FAST` in
 * src/streams.js cites these rows.
 *
 * Run with `node bench/stream-rtt.js` or `pnpm bench`.
 */

'use strict';

const { performance } = require('node:perf_hooks');

const { isolate, selected, isLeader } = require('./support/isolate.js');
const { ServerTransport } = require('../src/rpc/server-transport.js');
const { defineRouter, procedure, RpcServer } = require('../index.js');
const { WrpcWritable } = require('../src/streams.js');
const { Emitter } = require('../src/utils.js');

const MIB = 1024 * 1024;
const RATE = 200 * MIB;
const SIZE = 256 * MIB;
const HIGH = MIB;
const LOW = MIB / 4;

// The far end as the server sees it: what it writes goes to `out`.
class Attached extends ServerTransport {
  out = null;

  constructor() {
    super();
    this.connection = {};
  }

  write(data) {
    this.out(data);
    return true;
  }

  close() {
    this.emit('close');
  }
}

// The sender's transport: a queue the link empties at RATE, each item at
// the far end `delay` ms after it left.
class Link extends Emitter {
  queue = [];
  head = 0;
  queued = 0;
  blocked = false;
  timer = null;
  last = 0;

  constructor(server, delay) {
    super();
    this.server = server;
    this.delay = delay;
  }

  later(deliver) {
    setTimeout(deliver, this.delay);
  }

  put(item, length) {
    this.queue.push(item);
    this.queued += length;
    if (this.timer !== null) return;
    this.last = performance.now();
    this.timer = setInterval(() => this.pump(), 1);
  }

  send(packet) {
    this.put(JSON.stringify(packet), 0);
  }

  write(chunk) {
    this.put(chunk, chunk.length);
    if (this.queued <= HIGH) return true;
    this.blocked = true;
    return false;
  }

  pump() {
    const now = performance.now();
    let budget = (RATE * (now - this.last)) / 1000;
    this.last = now;
    while (this.head < this.queue.length && budget > 0) {
      const item = this.queue[this.head];
      this.queue[this.head++] = null;
      if (typeof item === 'string') {
        this.later(() => this.server.emit('packet', item));
        continue;
      }
      budget -= item.length;
      this.queued -= item.length;
      this.later(() => this.server.emit('chunk', item));
    }
    if (this.head === this.queue.length) {
      this.queue.length = 0;
      this.head = 0;
      clearInterval(this.timer);
      this.timer = null;
    }
    if (!this.blocked || this.queued > LOW) return;
    this.blocked = false;
    void this.emit('drain');
  }
}

const router = defineRouter({
  files: {
    sink: procedure({
      access: 'public',
      handler: async (context, { id }) => {
        let stored = 0;
        for await (const chunk of context.client.getStream(id)) stored += chunk.length;
        return stored;
      },
    }),
  },
});

// One upload of SIZE bytes; answers MiB a second and how many limits were said.
const upload = async (delay, paced) => {
  const rpc = new RpcServer({ logger: false, router, streamIdleTimeout: Infinity });
  const server = new Attached();
  rpc.attach(server, { session: {} });
  const link = new Link(server, delay);
  link.pacing = paced;
  const registry = new Map();
  let words = 0;
  let answer = null;
  const stored = new Promise((resolve) => {
    answer = resolve;
  });
  server.out = (data) => {
    if (typeof data !== 'string') return;
    const packet = JSON.parse(data);
    link.later(() => {
      if (packet.type === 'callback' && packet.id === 'c') return void answer(packet);
      if (packet.type !== 'stream' || packet.status !== 'limit') return;
      words++;
      registry.get(packet.id)?.pace(packet.limit);
    });
  };
  const writable = new WrpcWritable('up', 'file.bin', SIZE, link, null, registry);
  link.send({ type: 'call', id: 'c', method: 'files/sink', args: { id: 'up' } });
  const start = performance.now();
  await writable.writeAll(new Uint8Array(SIZE));
  writable.end();
  const { result, error } = await stored;
  const seconds = (performance.now() - start) / 1000;
  server.close();
  await rpc.close();
  if (error || result !== SIZE) throw new Error(`the upload was not stored: ${JSON.stringify(error ?? result)}`);
  return { rate: SIZE / MIB / seconds, words };
};

const CASES = [
  { delay: 1, paced: true },
  { delay: 10, paced: true },
  { delay: 50, paced: true },
  { delay: 100, paced: true },
  { delay: 50, paced: false },
];

const main = async () => {
  if (isLeader) {
    console.log(`Stream window over a round trip — Node ${process.version}`);
    console.log(`a link of ${RATE / MIB} MiB/s, ${SIZE / MIB} MiB sent, a reader as fast as it can be\n`);
  }
  for (const { delay, paced } of CASES) {
    if (!selected()) continue;
    const { rate, words } = await upload(delay, paced);
    const name = paced ? `a window, round trip ${delay * 2} ms` : `no window asked for, round trip ${delay * 2} ms`;
    console.log(`${name.padEnd(44)} ${rate.toFixed(1).padStart(7)} MiB/s   ${String(words).padStart(4)} limits`);
  }
};

const run = () =>
  main().catch((error) => {
    console.error(error);
    process.exitCode = 1;
  });

if (!isolate(__filename)) void run();
