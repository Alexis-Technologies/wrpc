/**
 * `Broadcast.emit` over a room whose clients do not all speak the same
 * protocol revision (docs/reference/protocol.md#versioning).
 *
 * An event holding bytes is ONE attachments frame for the whole fan-out —
 * that is the single-encode property the broadcast path has always had. A
 * 1.0 client negotiated revision 1 and reads no frame, so in a mixed room
 * the same event also exists as the JSON 1.0 sent: built on the first
 * revision-1 recipient and shared by the rest (the `plain` twin in
 * src/rpc/rooms.js). The rows below are what that costs:
 *
 *   - a text event must cost the same whatever the room is made of — the
 *     twin is only ever looked for when the packet holds bytes;
 *   - a bytes event to an all-2.x room is the baseline (one frame);
 *   - a mixed room pays ONE extra JSON.stringify per emit, not one per
 *     revision-1 member — compare it with the all-1.0 row, which is that
 *     stringify alone.
 *
 * Measured when the negotiation landed (Node 24, 100 members): a text event
 * 686K ops/s before and after; a 1 KB bytes event to an all-2.x room 287K
 * before, 297K after; a half-1.0 room 21.0K against 21.4K for an all-1.0
 * one — the whole cost is the stringify of a typed array, which is what 1.0
 * paid on every event, and it is paid once.
 *
 * A member that negotiated a packet codec (protocol.md#packet-codecs) gets
 * the event in its codec's form, built on the first such member and shared
 * by the rest — one more form, like the JSON twin. What must NOT be paid is
 * anything per member to find that form: a key written for each one (two
 * template strings and a Map lookup) cost a member of a codec room 270 ns
 * against a JSON member's 50 (1500 members over real sockets); with the
 * forms of one emit found by comparing a token and two flags it is 90–110.
 * What is left is the encode of the form itself, once an emit — which at
 * 100 members is most of the difference. Measured after that change (Node
 * 24, 100 members, a text event): 898K ops/s all revision 2, 477K all in
 * the codec's text form, 304K all in its binary one (an envelope, the
 * payload's UTF-8 and a frame to allocate), 277K for a room of all three.
 *
 * Run with `node bench/broadcast-revisions.js` or `pnpm bench`.
 */

'use strict';

const { bench } = require('./support/harness.js');
const { RpcServer } = require('../src/rpc/core.js');
const { defineRouter, procedure } = require('../src/rpc/router.js');
const { protoarrayCodec } = require('../src/protoarray/index.js');

const MEMBERS = 100;

// Enough of the WrpcSocket shape for attachSocket; `send` is where the wire
// would be, so what is measured is the fan-out, not a socket.
let sink = 0;
const fakeSocket = (protocol) => ({
  protocol,
  on() {},
  once() {},
  off() {},
  send(data) {
    sink += data.length;
  },
  close() {},
  terminate() {},
});

const room = (protocols, options = {}) => {
  const router = defineRouter({ unit: { ping: procedure({ access: 'public', handler: async () => 'pong' }) } });
  const rpc = new RpcServer({ router, logger: false, sse: false, ...options });
  for (let i = 0; i < MEMBERS; i++) {
    const client = rpc.attachSocket(fakeSocket(protocols[i % protocols.length]), { headers: {} });
    client.join('room');
  }
  return rpc;
};

const TEXT = { user: 'ada', text: 'a chat line of ordinary length', at: 1790000000000 };
const BYTES = { name: 'thumb.png', body: new Uint8Array(1024).fill(7) };

const main = async () => {
  console.log(`Broadcast over mixed revisions — Node ${process.version}, ${MEMBERS} members\n`);

  const modern = room(['wrpc.v2']);
  const mixed = room(['wrpc.v2', 'wrpc.v1']);
  const old = room(['wrpc.v1']);

  await bench('text event — all revision 2', () => modern.to('room').emit('chat/message', TEXT));
  await bench('text event — half revision 1', () => mixed.to('room').emit('chat/message', TEXT));
  await bench('1 KB bytes event — all revision 2 (one frame)', () => modern.to('room').emit('files/ready', BYTES));
  await bench('1 KB bytes event — half revision 1 (frame + JSON)', () => mixed.to('room').emit('files/ready', BYTES));
  await bench('1 KB bytes event — all revision 1 (JSON)', () => old.to('room').emit('files/ready', BYTES));

  // The codec's rooms: its text form, its binary one, and half of each beside
  // revision-2 members — the subprotocol a codec connection was answered.
  const codec = protoarrayCodec();
  const tokens = codec.offers('ws');
  const text = `wrpc.${tokens[0]}`;
  const framed = `wrpc.${tokens[1]}`;
  const coded = room([text], { codec });
  const codedBinary = room([framed], { codec });
  const codedMixed = room(['wrpc.v2', text, framed], { codec });

  await bench('text event — all in the codec, text form', () => coded.to('room').emit('chat/message', TEXT));
  await bench('text event — all in the codec, binary form', () => codedBinary.to('room').emit('chat/message', TEXT));
  await bench('text event — JSON, codec text and codec binary members', () =>
    codedMixed.to('room').emit('chat/message', TEXT));

  await Promise.all([
    modern.close(),
    mixed.close(),
    old.close(),
    coded.close(),
    codedBinary.close(),
    codedMixed.close(),
  ]);
  if (sink < 0) console.log(sink);
};

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
