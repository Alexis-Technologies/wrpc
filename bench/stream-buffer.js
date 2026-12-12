/**
 * `overCap` — the rule that admits a chunk of a binary stream under
 * `maxStreamBuffer` (src/streams.js), called once per chunk by a server's
 * dispatcher and by a client.
 *
 * What it costs depends on who reads the stream, and on the carrier. A
 * reader that keeps up is the hot case and takes no sum at all: two property
 * reads and a return.
 *
 * Where the carrier CANNOT pause, the sum over the connection's open streams
 * (`heldBytes`) is taken for a chunk of a stream nobody reads yet, or of one
 * whose reader is behind; it is one addition per open stream, and a
 * connection has `maxStreams` of them at most (256 by default) — the rows of
 * a peer that opened 256 streams and read none.
 *
 * Where it CAN, the count is kept in step instead (`ledgerOf`): there a
 * chunk of a stream being read waits for the connection, so the question is
 * asked of EVERY chunk and a sum would be an addition per open stream on
 * each — and a reader that takes a chunk has to tell whoever waits for the
 * room anyway. The ledger rows are what that costs `overCap`: nothing that
 * depends on how many streams are open. What it costs a chunk on its way
 * through a readable is in bench/stream-window.js.
 *
 * One case per process (bench/support/isolate.js): `overCap` in
 * src/streams.js cites these rows.
 *
 * Run with `node bench/stream-buffer.js` or `pnpm bench`.
 */

'use strict';

const { bench } = require('./support/harness.js');
const { isolate, isLeader } = require('./support/isolate.js');
const { WrpcReadable, overCap, heldBytes, ledgerOf } = require('../src/streams.js');

const CAP = 64 * 1024 * 1024;
const CHUNK = 64 * 1024;

// `count` open streams with a chunk in each, the first of them returned —
// counted in a ledger where `paced`, as on a connection that can pause.
const connection = async (count, read, paced = false) => {
  const streams = new Map();
  const ledger = paced ? ledgerOf({ maxStreamBuffer: CAP }) : null;
  for (let i = 0; i < count; i++) {
    const stream = new WrpcReadable(`s${i}`, 'bench', Number.MAX_SAFE_INTEGER);
    stream.ledger = ledger;
    await stream.push(new Uint8Array(16));
    await stream.push(new Uint8Array(16));
    // A reader that took one chunk and has one waiting: keeping up.
    if (read) await stream.read();
    streams.set(stream.id, stream);
  }
  return { streams, stream: streams.get('s0') };
};

let sink = 0;

const main = async () => {
  if (isLeader) console.log(`Stream buffer benchmark — Node ${process.version}\n`);
  {
    const { streams, stream } = await connection(1, true, true);
    await bench('overCap — a stream being read, 1 open (paced)', () => {
      if (overCap(streams, stream, CHUNK, CAP, true) !== null) sink++;
    });
  }
  {
    const { streams, stream } = await connection(1, true);
    await bench('overCap — a stream being read, 1 open (carrier cannot pause)', () => {
      if (overCap(streams, stream, CHUNK, CAP, false) !== null) sink++;
    });
  }
  {
    const { streams, stream } = await connection(256, true, true);
    await bench('overCap — a stream being read, 256 open', () => {
      if (overCap(streams, stream, CHUNK, CAP, true) !== null) sink++;
    });
  }
  for (const count of [1, 16, 256]) {
    const { streams, stream } = await connection(count, false);
    await bench(`overCap — a stream nobody reads, ${count} open`, () => {
      if (overCap(streams, stream, CHUNK, CAP, false) !== null) sink++;
    });
  }
  for (const count of [1, 256]) {
    const { streams, stream } = await connection(count, false, true);
    await bench(`overCap — a stream nobody reads, ${count} open (paced: the ledger)`, () => {
      if (overCap(streams, stream, CHUNK, CAP, true) !== null) sink++;
    });
  }
  {
    const { streams } = await connection(256, false);
    await bench('heldBytes — 256 open streams, summed', () => {
      sink += heldBytes(streams);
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
