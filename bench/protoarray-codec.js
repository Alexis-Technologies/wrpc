'use strict';

// The protoarray packet codec (@alexify/wrpc/protoarray) against JSON, on
// the packets a connection carries most: what each form writes, in bytes —
// as it is and deflated, which is what a compressed connection sends — and
// how fast it writes and reads them, a serializer's payload spliced in
// included (the Serialization stage's text is never parsed again).
//
//   node bench/protoarray-codec.js

const zlib = require('node:zlib');
const { bench } = require('./support/harness.js');
const { protoarrayCodec } = require('../src/protoarray/index.js');

const codec = protoarrayCodec();
const [TEXT, BINARY] = codec.offers();
const text = codec.open(TEXT);
const binary = codec.open(BINARY);

const id = 'b1f0c9d2-4c1a-4a56-9d7e-2f3a4b5c6d7e';
const result = {
  id: 'p_812',
  orgId: 'org_42',
  name: 'A project with a reasonably long name',
  archived: false,
  members: 12,
  tags: ['alpha', 'beta', 'gamma'],
};
const PACKETS = [
  { type: 'call', id, method: 'projects/get', args: { id: 'p_812' } },
  { type: 'callback', id, result },
  { type: 'event', name: 'chat/message', data: { from: 'ada', text: 'hello there', at: 1734400000000 } },
  { type: 'data', id, data: { price: 101.25, symbol: 'ACME' }, eventId: '42' },
  { type: 'callback', id: '7', result: { ok: true } },
  { type: 'ping' },
];
const payload = JSON.stringify(result);
const serialized = { field: 'result', payload, projected: true };

const BATCH = 1000;
const sizeOf = (value) => (typeof value === 'string' ? Buffer.byteLength(value) : value.length);

const report = () => {
  const forms = [
    ['JSON', (packet) => JSON.stringify(packet)],
    ['protoarray text', (packet) => text.encode(packet)],
    ['protoarray binary', (packet) => binary.encode(packet)],
  ];
  console.log('| form | bytes (6 packets) | 100 mixed, deflate-raw |');
  console.log('| --- | --- | --- |');
  for (const [name, write] of forms) {
    let bytes = 0;
    for (const packet of PACKETS) bytes += sizeOf(write(packet));
    const many = [];
    for (let i = 0; i < 100; i++) many.push(PACKETS[i % PACKETS.length]);
    const whole = name === 'JSON' ? JSON.stringify(many) : (name.endsWith('text') ? text : binary).encode(many);
    console.log(`| ${name} | ${bytes} | ${zlib.deflateRawSync(whole).length} |`);
  }
};

const run = async () => {
  report();
  const texts = PACKETS.map((packet) => JSON.stringify(packet));
  const pas = PACKETS.map((packet) => text.encode(packet));
  const frames = PACKETS.map((packet) => binary.encode(packet));
  const rows = [
    ['encode: JSON.stringify', (i) => JSON.stringify(PACKETS[i % 6])],
    ['encode: protoarray text', (i) => text.encode(PACKETS[i % 6])],
    ['encode: protoarray binary', (i) => binary.encode(PACKETS[i % 6])],
    ['decode: JSON.parse', (i) => JSON.parse(texts[i % 6])],
    ['decode: protoarray text', (i) => text.decode(pas[i % 6])],
    ['decode: protoarray binary', (i) => binary.decode(frames[i % 6])],
    [
      'serializer payload: JSON envelope surgery',
      () => `{"type":"callback","id":${JSON.stringify(id)},"result":${payload}}`,
    ],
    ['serializer payload: protoarray text splice', () => text.encode(PACKETS[1], serialized)],
    ['serializer payload: protoarray binary', () => binary.encode(PACKETS[1], serialized)],
  ];
  for (const [name, fn] of rows) {
    await bench(
      name,
      () => {
        let out = null;
        for (let i = 0; i < BATCH; i++) out = fn(i);
        return out;
      },
      { opsPerIteration: BATCH },
    );
  }
};

run().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
