/**
 * A stream's window (src/streams.js) — what the limit a receiver says costs
 * on the path every chunk takes.
 *
 * The sender: `WrpcWritable.write` counts what it sent and compares it with
 * the limit, said or not. The receiver: `WrpcReadable` looks at how far its
 * reader is on every chunk it takes (`#pace`) — a subtraction, a comparison
 * and the clock — and says a limit only each half window.
 *
 * And the connection: where its carrier can pause, a readable counts what
 * it queues and hands over in the ledger its connection's streams share
 * (`ledgerOf`), and asks it before a chunk is let in — two additions and a
 * comparison of two numbers with a cap, whatever the number of open streams.
 *
 * All are per chunk, and a chunk on the wire is 64 KiB that was encoded,
 * sent and copied: the rows are here to show that the window is not what a
 * stream costs. They push a kilobyte at a time, so that the copy does not
 * hide what is measured, into a transport that is a no-op: the ceiling of
 * the classes alone.
 *
 * One case per process (bench/support/isolate.js): `#pace` in src/streams.js
 * cites these rows.
 *
 * Run with `node bench/stream-window.js` or `pnpm bench`.
 */

'use strict';

const { bench } = require('./support/harness.js');
const { isolate, isLeader } = require('./support/isolate.js');
const { WrpcReadable, WrpcWritable, ledgerOf } = require('../src/streams.js');

const CHUNK = new Uint8Array(1024);
const SIZE = Number.MAX_SAFE_INTEGER;

const transport = {
  send() {},
  write() {
    return true;
  },
};

let sink = 0;

const main = async () => {
  if (isLeader) console.log(`Stream window benchmark — Node ${process.version}\n`);
  {
    const stream = new WrpcWritable('up', 'bench', SIZE, transport, null, new Map());
    await bench('write — no limit said', () => {
      if (stream.write(CHUNK)) sink++;
    });
  }
  {
    const stream = new WrpcWritable('up', 'bench', SIZE, transport, null, new Map());
    stream.pace(SIZE - 1);
    await bench('write — under the limit its receiver said', () => {
      if (stream.write(CHUNK)) sink++;
    });
  }
  {
    const stream = new WrpcReadable('down', 'bench', SIZE);
    await stream.push(CHUNK);
    await stream.read();
    await bench('push + read — a stream paced by its carrier', async () => {
      await stream.push(CHUNK);
      sink += (await stream.read()).length;
    });
  }
  {
    // As a server hands one out over a socket it can pause: no count ends
    // the wait, and what the stream queues is its connection's to count.
    const stream = new WrpcReadable('down', 'bench', SIZE);
    stream.maxWaiting = Infinity;
    stream.ledger = ledgerOf({ maxStreamBuffer: 64 * 1024 * 1024 });
    await stream.push(CHUNK);
    await stream.read();
    await bench('push + read — a stream paced by its carrier, counted with its connection', async () => {
      await stream.push(CHUNK);
      sink += (await stream.read()).length;
    });
  }
  {
    const stream = new WrpcReadable('down', 'bench', SIZE);
    stream.window = () => 2 * 1024 * 1024;
    stream.onPace = (limit) => {
      sink += limit > 0 ? 1 : 0;
    };
    await stream.push(CHUNK);
    await stream.read();
    await bench('push + read — a stream whose sender is told a limit', async () => {
      await stream.push(CHUNK);
      sink += (await stream.read()).length;
    });
  }
  if (sink < 0) console.log(sink);
};

const run = () =>
  main().catch((error) => {
    console.error(error);
    process.exitCode = 1;
  });

if (!isolate(__filename)) void run();
