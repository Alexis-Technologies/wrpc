/**
 * What the mark of a ws client buys, and what it costs (src/client/transports.js).
 *
 * A WebSocket takes whatever it is sent, so the client paces its writers:
 * `write()` answers `false` above `ws.highWaterMark` of unsent bytes, and
 * the socket is asked on a timer until it is back at the low mark. The mark
 * is one trade and nothing else: a call made while an upload runs waits
 * behind what the socket holds, and an upload moves faster the fuller the
 * socket is kept. So a higher mark is more megabytes a second and more
 * milliseconds in front of a call, and no way of asking the socket sooner
 * changes that — a first look a turn of the loop after a refused write was
 * +21% of stream throughput in Node for +20% of a call's median under load,
 * and a MessageChannel hop in Chrome +32% for twice the median.
 *
 * The rows: a 256 MiB upload into a server that reads as fast as it can,
 * over loopback, and small calls made for as long as one more such upload
 * runs — for the default mark, a larger one, and one no upload reaches (a
 * client older than 3.1, which never answered `false`).
 *
 * One case per process (bench/support/isolate.js): docs/guide/performance.md
 * prints these rows.
 *
 * Run with `node bench/ws-marks.js` or `pnpm bench`.
 */

'use strict';

const { performance } = require('node:perf_hooks');

const { isolate, selected, isLeader } = require('./support/isolate.js');
const { createWrpcServer } = require('./support/wrpc-echo.js');
const { api, pump } = require('./support/transport-api.js');
const { WrpcClient } = require('../src/client.js');

const MIB = 1024 * 1024;
const BYTES = 256 * MIB;
const RUNS = 7;

const CASES = [
  { name: 'ws.highWaterMark 1 MiB (the default)', ws: undefined },
  { name: 'ws.highWaterMark 4 MiB', ws: { highWaterMark: 4 * MIB } },
  { name: 'no mark an upload reaches (before 3.1)', ws: { highWaterMark: 2 ** 30, maxHighWaterMark: 2 ** 30 } },
];

const percentile = (sorted, p) => sorted[Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length))];

const measure = async ({ name, ws }) => {
  const { server, port } = await createWrpcServer(api);
  const client = await WrpcClient.connect(`ws://127.0.0.1:${port}/`, { ws });
  await client.load('bench');
  const upload = async () => {
    const start = performance.now();
    const stream = client.createStream('blob', BYTES);
    const stored = client.api.bench.sink({ stream: stream.id });
    await pump(stream, BYTES);
    if ((await stored) !== BYTES) throw new Error(`${name}: the upload was not stored whole`);
    return BYTES / MIB / ((performance.now() - start) / 1000);
  };
  await upload();
  const rates = [];
  for (let i = 0; i < RUNS; i++) rates.push(await upload());
  rates.sort((a, b) => a - b);
  // Small calls for as long as one more upload runs.
  const waits = [];
  const state = { running: true };
  const loaded = upload().then(() => {
    state.running = false;
  });
  while (state.running) {
    const start = performance.now();
    await client.api.bench.echo({ at: waits.length });
    waits.push(performance.now() - start);
  }
  await loaded;
  waits.sort((a, b) => a - b);
  client.close();
  await server.close();
  const rate = `${rates[RUNS >> 1].toFixed(0).padStart(4)} MiB/s (${rates[0].toFixed(0)}–${rates[RUNS - 1].toFixed(0)})`;
  const call = `a call under it p50 ${percentile(waits, 50).toFixed(1)} ms p99 ${percentile(waits, 99).toFixed(1)} ms`;
  console.log(`${name.padEnd(40)} ${rate}   ${call} (${waits.length} calls)`);
};

const main = async () => {
  if (isLeader) console.log(`ws client marks — Node ${process.version}, ${BYTES / MIB} MiB uploads over loopback\n`);
  for (const each of CASES) {
    if (!selected()) continue;
    await measure(each);
  }
};

const run = () =>
  main()
    .then(() => process.exit(process.exitCode ?? 0))
    .catch((error) => {
      console.error(error);
      process.exit(1);
    });

if (!isolate(__filename)) void run();
