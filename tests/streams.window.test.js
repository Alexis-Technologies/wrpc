'use strict';

// A stream's window. Where a carrier cannot hold a sender back — a
// uWebSockets.js socket has no pause, neither has a WebRTC channel, a broker
// session or a browser's WebSocket — whatever the peer sent arrived, reader
// or not, and a reader slower than its sender ended in the 413 of
// `maxStreamBuffer`: an upload into slow storage failed where it should have
// waited. A sender that asks (`pace` on its announcement) is told how far it
// may send instead (`status: 'limit'`), and keeps to it.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { Emitter } = require('../src/utils.js');
const {
  WrpcReadable,
  WrpcWritable,
  windowOf,
  roomOf,
  paceReader,
  heldBytes,
  overCap,
  sweepWritables,
  sweepStreams,
} = require('../src/streams.js');
const { chunkEncode } = require('../src/chunks.js');
const { ServerTransport } = require('../src/rpc/server-transport.js');
const { WrpcClient } = require('../src/client.js');
const { defineRouter, procedure, RpcServer } = require('../index.js');
const { bootServer, waitFor } = require('./helpers/server.js');
const { keepAlive } = require('./helpers/wait.js');
const { recorder } = require('./helpers/recorder.js');
const { KIB, MIB, bytes, tick, outcome, rawPeer } = require('./helpers/streams.js');

// Its tests await the sweep of a connection over a fake, and that timer is
// unref'd: see keepAlive.
keepAlive();

// A transport as a WrpcWritable sees one: what it was handed, and an answer
// the test sets.
class Carrier extends Emitter {
  sent = [];
  accepts = true;

  send(packet) {
    this.sent.push(packet);
  }

  write(chunk) {
    this.sent.push(chunk);
    return this.accepts;
  }

  chunks() {
    return this.sent.filter((data) => data instanceof Uint8Array);
  }
}

const writer = (size, carrier = new Carrier()) => {
  const stream = new WrpcWritable('up', 'file', size, carrier, null, new Map());
  stream.drains = 0;
  stream.on('drain', () => stream.drains++);
  return stream;
};

describe('WrpcWritable: the limit its receiver says', () => {
  it('should ask to be told a limit beside `cancel`, where its owner can route one and the transport carries it', () => {
    const announced = (id, carrier, registry) => {
      const stream = new WrpcWritable(id, 'file', 1, carrier, null, registry);
      assert.strictEqual(stream.id, id);
      return carrier.sent[0];
    };
    const asked = { type: 'stream', id: 'a', name: 'file', size: 1, cancel: true, pace: true };
    assert.deepStrictEqual(announced('a', new Carrier(), new Map()), asked);
    assert.deepStrictEqual(announced('b', new Carrier(), null), { type: 'stream', id: 'b', name: 'file', size: 1 });
    // A worker's port whose far end said nothing of limits.
    const port = new Carrier();
    port.pacing = false;
    const unpaced = { type: 'stream', id: 'c', name: 'file', size: 1, cancel: true };
    assert.deepStrictEqual(announced('c', port, new Map()), unpaced);
  });

  it('should be held by nothing until a limit is said', () => {
    const stream = writer(10 * KIB);
    for (let i = 0; i < 9; i++) assert.strictEqual(stream.write(bytes(KIB)), true);
  });

  it('should answer false at its limit, send the chunk all the same, and drain when the limit moves past it', () => {
    const stream = writer(10 * KIB);
    stream.pace(2 * KIB);
    assert.strictEqual(stream.write(bytes(KIB)), true);
    assert.strictEqual(stream.write(bytes(KIB)), false, 'two of two kilobytes went, and a third was welcome');
    assert.strictEqual(stream.write(bytes(KIB)), false);
    assert.strictEqual(stream.transport.chunks().length, 3, 'a refused write is sent all the same');
    stream.pace(3 * KIB);
    assert.strictEqual(stream.drains, 0, 'three kilobytes went, and the limit is three');
    stream.pace(4 * KIB);
    assert.strictEqual(stream.drains, 1);
    assert.strictEqual(stream.write(bytes(KIB)), false, 'four of four');
  });

  it('should take a first limit below what it already sent, and wait for one above it', () => {
    const stream = writer(10 * KIB);
    for (let i = 0; i < 4; i++) stream.write(bytes(KIB));
    stream.pace(2 * KIB);
    assert.strictEqual(stream.write(bytes(KIB)), false);
    stream.pace(5 * KIB);
    assert.strictEqual(stream.drains, 0, 'five went, and five is the limit');
    stream.pace(6 * KIB);
    assert.strictEqual(stream.drains, 1);
  });

  it('should move its limit forward only, and take nothing else of a peer for one', () => {
    const stream = writer(10 * KIB);
    stream.pace(4 * KIB);
    for (const limit of [2 * KIB, -1, 1.5, NaN, '9000', null, undefined, Infinity]) stream.pace(limit);
    for (let i = 0; i < 3; i++) assert.strictEqual(stream.write(bytes(KIB)), true);
    assert.strictEqual(stream.write(bytes(KIB)), false, 'the limit moved off four kilobytes');
  });

  // The writer of a whole stream that is answered false parks before its
  // end() — on a 'drain' that a reader which let go of the stream, every
  // byte of it there, was never going to bring.
  it('should not hold a stream whose every byte went, so its writer reaches end()', async () => {
    const stream = writer(4 * KIB);
    stream.pace(2 * KIB);
    const written = stream.writeAll(bytes(2 * KIB), KIB);
    assert.strictEqual((await outcome(written, 30)).status, 'pending', 'the limit did not hold it');
    stream.pace(4 * KIB);
    assert.strictEqual(await written, true);
    assert.strictEqual(await stream.writeAll(bytes(2 * KIB), KIB), true, 'its last byte was held back');
    const empty = writer(0);
    empty.pace(0);
    assert.strictEqual(await empty.writeAll(new Uint8Array(0)), true);
  });

  it('should owe one drain for a transport that is full and a receiver that holds, once both let go', () => {
    const carrier = new Carrier();
    const stream = writer(10 * KIB, carrier);
    stream.pace(KIB);
    carrier.accepts = false;
    assert.strictEqual(stream.write(bytes(KIB)), false);
    void carrier.emit('drain');
    assert.strictEqual(stream.drains, 0, 'its receiver still holds it');
    stream.pace(2 * KIB);
    assert.strictEqual(stream.drains, 1);
    // And the other way round.
    assert.strictEqual(stream.write(bytes(KIB)), false);
    stream.pace(3 * KIB);
    assert.strictEqual(stream.drains, 1, 'its transport is still full');
    void carrier.emit('drain');
    assert.strictEqual(stream.drains, 2);
  });

  for (const [how, finish] of [
    ['ended', (stream) => stream.end()],
    ['terminated', (stream) => stream.terminate()],
    ['cancelled by its receiver', (stream) => stream.cancel(Object.assign(new Error('gone'), { code: 499 }))],
    ['closed with its transport', (stream) => void stream.transport.emit('close')],
  ]) {
    it(`should let a producer it holds go when the stream is ${how}`, async () => {
      const stream = writer(10 * KIB);
      stream.pace(KIB);
      const written = stream.writeAll(bytes(3 * KIB), KIB);
      await tick();
      finish(stream);
      assert.strictEqual(await written, false, 'writeAll() did not say that not all of it went');
      // A limit that crossed the end on the wire is nobody's.
      assert.doesNotThrow(() => stream.pace(9 * KIB));
      assert.strictEqual(stream.transport.listenerCount('drain'), 0);
    });
  }
});

describe('WrpcWritable: a receiver that holds it and went silent', () => {
  it('should say stalled after two silent asks, and start over at every word', () => {
    const stream = writer(10 * KIB);
    assert.strictEqual(stream.stalled(), false, 'nothing holds it');
    stream.pace(KIB);
    stream.write(bytes(KIB));
    assert.deepStrictEqual([stream.stalled(), stream.stalled()], [false, false]);
    stream.pace(KIB); // the same limit, said again: a receiver that is there
    assert.deepStrictEqual([stream.stalled(), stream.stalled(), stream.stalled()], [false, false, true]);
  });

  // A word that repeats a limit says a reader is there, not that it reads:
  // twenty downloads stood for good behind a receiver that took no byte and
  // said `limit: 0` again each time it was due.
  it('should say stalled once it stood at one limit past the hold, whatever was repeated', (t) => {
    t.mock.timers.enable({ apis: ['Date'] });
    const stream = writer(10 * KIB);
    stream.pace(KIB);
    stream.write(bytes(KIB));
    for (let i = 0; i < 9; i++) {
      t.mock.timers.setTime(Date.now() + 100);
      stream.pace(KIB); // the same limit, again: never silent
      assert.strictEqual(stream.stalled(1000), false, `after ${(i + 1) * 100} ms`);
    }
    t.mock.timers.setTime(Date.now() + 101);
    stream.pace(KIB);
    assert.strictEqual(stream.stuck, 1001);
    assert.strictEqual(stream.stalled(1000), true);
  });

  it('should start over when its limit moves by a byte, and not count the time nothing held it', (t) => {
    t.mock.timers.enable({ apis: ['Date'] });
    const stream = writer(10 * KIB);
    stream.pace(KIB);
    for (let i = 0; i < 4; i++) stream.write(bytes(KIB)); // written past its limit: sent all the same
    t.mock.timers.setTime(Date.now() + 900);
    stream.pace(KIB + 1); // moved, and four kilobytes went: held still
    t.mock.timers.setTime(Date.now() + 900);
    assert.deepStrictEqual([stream.stuck, stream.stalled(1000)], [900, false]);
    stream.pace(8 * KIB); // room: nothing holds it
    t.mock.timers.setTime(Date.now() + 5000);
    assert.deepStrictEqual([stream.stuck, stream.stalled(1000)], [0, false]);
    for (let i = 0; i < 4; i++) stream.write(bytes(KIB)); // at eight of eight: held from here
    t.mock.timers.setTime(Date.now() + 1000);
    assert.strictEqual(stream.stalled(1000), false, 'the time nothing held it was counted');
    t.mock.timers.setTime(Date.now() + 1);
    assert.strictEqual(stream.stalled(1000), true);
  });

  it('should hold at one limit for good under a hold of Infinity, for a receiver that keeps saying it', (t) => {
    t.mock.timers.enable({ apis: ['Date'] });
    const stream = writer(10 * KIB);
    stream.pace(KIB);
    stream.write(bytes(KIB));
    for (let i = 0; i < 5; i++) {
      t.mock.timers.setTime(Date.now() + 86_400_000);
      stream.pace(KIB);
      assert.strictEqual(stream.stalled(), false);
    }
  });

  it('should stop what stood at one limit with a 408 of its own, and count it as stalled', (t) => {
    t.mock.timers.enable({ apis: ['Date'] });
    const registry = new Map();
    const carrier = new Carrier();
    const counted = [];
    const otel = { recordStream: (...args) => counted.push(args), recordStreamBytes() {} };
    const held = new WrpcWritable('held', 'file', 10 * KIB, carrier, otel, registry);
    held.pace(KIB);
    held.write(bytes(KIB));
    t.mock.timers.setTime(Date.now() + 500);
    held.pace(KIB);
    assert.strictEqual(sweepWritables(registry, 1000), null);
    t.mock.timers.setTime(Date.now() + 501);
    held.pace(KIB);
    assert.deepStrictEqual(sweepWritables(registry, 1000), ['held']);
    assert.deepStrictEqual([held.closed, held.error.code], [true, 408]);
    assert.match(held.error.message, /^Stream file was held at one limit by its receiver$/);
    assert.deepStrictEqual(carrier.sent.at(-1), { type: 'stream', id: 'held', status: 'terminate' });
    // Not 'cancelled': that is a receiver's word, and this end stopped it.
    assert.deepStrictEqual(counted, [['send', 'stalled', 408]]);
  });

  it('should stop what stalled with a 408, tell its receiver, and answer which', () => {
    const registry = new Map();
    const carrier = new Carrier();
    const held = new WrpcWritable('held', 'file', 10 * KIB, carrier, null, registry);
    const free = new WrpcWritable('free', 'file', 10 * KIB, carrier, null, registry);
    held.pace(KIB);
    held.write(bytes(KIB));
    free.write(bytes(KIB));
    assert.strictEqual(sweepWritables(registry), null);
    assert.strictEqual(sweepWritables(registry), null);
    assert.deepStrictEqual(sweepWritables(registry), ['held']);
    assert.deepStrictEqual([held.closed, held.error.code], [true, 408]);
    assert.match(held.error.message, /receiver that went silent/);
    assert.deepStrictEqual(carrier.sent.at(-1), { type: 'stream', id: 'held', status: 'terminate' });
    assert.deepStrictEqual([...registry.keys()], ['free']);
  });

  it('should not throw from a sweep whose transport refuses the terminate', () => {
    const registry = new Map();
    const carrier = new Carrier();
    const stream = new WrpcWritable('held', 'file', 10 * KIB, carrier, null, registry);
    stream.pace(KIB);
    stream.write(bytes(KIB));
    carrier.send = () => {
      throw new Error('Not connected');
    };
    sweepWritables(registry);
    sweepWritables(registry);
    assert.doesNotThrow(() => sweepWritables(registry));
  });
});

describe('windowOf: how far past its reader a stream may be sent', () => {
  it('should be a share of half the cap, two megabytes at most, a chunk at least, in whole bytes', () => {
    assert.strictEqual(windowOf(64 * MIB, 1), 2 * MIB);
    assert.strictEqual(windowOf(64 * MIB, 16), 2 * MIB);
    assert.strictEqual(windowOf(64 * MIB, 40), Math.floor((64 * MIB) / 80));
    assert.strictEqual(windowOf(MIB, 1), 512 * KIB);
    assert.strictEqual(windowOf(Infinity, 3), 2 * MIB);
    // A cap that is no multiple of anything, and one below a chunk.
    assert.strictEqual(windowOf(300 * KIB + 1, 1), 150 * KIB);
    assert.strictEqual(windowOf(3, 1), 64 * KIB);
    // Forty streams, each held to its share, stay under the cap together.
    assert.ok(40 * windowOf(64 * MIB, 40) <= 32 * MIB);
  });
});

// What roomOf reads of a connection's streams: what each was promised.
const promises = (...promised) => new Map(promised.map((value, index) => [`s${index}`, { promised: value }]));

describe('roomOf: what is left of half the cap for one more word', () => {
  it('should be the share of a stream while the others were promised less than is left', () => {
    const streams = promises(0, 2 * MIB, 2 * MIB);
    assert.strictEqual(roomOf(streams, streams.get('s0'), 64 * MIB), 2 * MIB);
    assert.strictEqual(roomOf(streams, streams.get('s0'), Infinity), 2 * MIB);
  });

  it('should give a squeezed stream a chunk of room, and more once the others read', () => {
    // Sixteen streams told two megabytes each, none read: half the cap.
    const streams = promises(0, ...Array.from({ length: 16 }, () => 2 * MIB));
    const late = streams.get('s0');
    assert.strictEqual(roomOf(streams, late, 64 * MIB), 64 * KIB, 'a stream was squeezed to nothing, for good');
    for (const stream of streams.values()) if (stream !== late) stream.promised = MIB;
    // Sixteen megabytes are left of thirty-two, and its share of seventeen streams is less.
    assert.strictEqual(roomOf(streams, late, 64 * MIB), windowOf(64 * MIB, 17));
    streams.get('s1').promised = 16 * MIB + 100 * KIB;
    assert.strictEqual(roomOf(streams, late, 64 * MIB), 924 * KIB, 'what was left was not what it was told');
  });

  it('should not count what a stream promised itself', () => {
    const streams = promises(31 * MIB);
    assert.strictEqual(roomOf(streams, streams.get('s0'), 64 * MIB), 2 * MIB);
  });
});

// A readable told how far its sender may go, the limits it said in `said`.
const reader = (size, window = 4 * KIB) => {
  const readable = new WrpcReadable('down', 'file', size);
  const said = [];
  readable.window = () => window;
  readable.onPace = (limit) => said.push(limit);
  return { readable, said };
};

// A readable wired as a feeder wires one (paceReader), alone on a connection
// of `cap` bytes but for what `others` were promised: how far its window
// reached at each word in `reaches`, and the window it said in `windows`.
const wired = (size, cap, others = []) => {
  const streams = new Map(others.map((promised, index) => [`other${index}`, { promised }]));
  const readable = new WrpcReadable('down', 'file', size);
  streams.set('down', readable);
  const reaches = [];
  const windows = [];
  paceReader(streams, readable, cap, ({ limit }) => windows.push(limit - readable.bytesRead));
  const { window } = readable;
  readable.window = (reach) => {
    reaches.push(reach);
    return window(reach);
  };
  return { readable, reaches, windows };
};

// A reader that keeps up with its sender: it waits for every chunk, and a
// chunk takes `ms` to come.
const keepUp = async (t, readable, chunks, ms, piece = 256 * KIB) => {
  for (let i = 0; i < chunks; i++) {
    const reading = readable.read();
    t.mock.timers.setTime(Date.now() + ms);
    await readable.push(bytes(piece));
    await reading;
  }
};

// A window is a round trip's worth at most: two megabytes a round trip were
// 20 MiB/s over a link of 100 ms that carried 200 (bench/stream-rtt.js).
describe('WrpcReadable: a window that follows its reader', () => {
  it('should double its window while half of it is read in under a second, up to what the connection has left', async (t) => {
    t.mock.timers.enable({ apis: ['Date'] });
    const { readable, reaches, windows } = wired(128 * MIB, 64 * MIB);
    // 31 MiB, ten milliseconds a chunk: five words past the first.
    await keepUp(t, readable, 124, 10);
    assert.deepStrictEqual(
      reaches.map((reach) => reach / MIB),
      [2, 4, 8, 16, 32, 64],
    );
    // No further than half the cap, the share of the one stream there is.
    assert.deepStrictEqual(
      windows.map((window) => window / MIB),
      [2, 4, 8, 16, 32, 32],
    );
  });

  it('should leave the window of a slow link alone, however dry its queue', async (t) => {
    t.mock.timers.enable({ apis: ['Date'] });
    const { readable, reaches, windows } = wired(128 * MIB, 64 * MIB);
    // A megabyte — half a window — every 1.2 seconds: the link is the limit.
    await keepUp(t, readable, 12, 300);
    assert.deepStrictEqual(
      reaches.map((reach) => reach / MIB),
      [2, 2, 2, 2],
    );
    assert.deepStrictEqual(
      windows.map((window) => window / MIB),
      [2, 2, 2, 2],
    );
  });

  it('should not widen for a reader that had chunks waiting, however fast it reads them', async (t) => {
    t.mock.timers.enable({ apis: ['Date'] });
    const { readable, reaches } = wired(128 * MIB, 64 * MIB);
    // It waited for its first chunk: the word after that one widens.
    await keepUp(t, readable, 4, 10);
    assert.deepStrictEqual(
      reaches.map((reach) => reach / MIB),
      [2, 4],
    );
    // From here its sender is ahead: sixteen chunks wait, taken at once —
    // two words more, and neither widens.
    for (let i = 0; i < 16; i++) await readable.push(bytes(256 * KIB));
    for (let i = 0; i < 16; i++) await readable.read();
    assert.deepStrictEqual(
      reaches.map((reach) => reach / MIB),
      [2, 4, 4, 4],
    );
  });

  it('should come back to two megabytes when half a window takes long', async (t) => {
    t.mock.timers.enable({ apis: ['Date'] });
    const { readable, reaches } = wired(128 * MIB, 64 * MIB);
    await keepUp(t, readable, 12, 10);
    assert.strictEqual(reaches.at(-1), 8 * MIB);
    // The same reader behind a sender that slowed down: 0.6 s a chunk.
    await keepUp(t, readable, 40, 600);
    assert.strictEqual(reaches.at(-1), 2 * MIB);
    assert.ok(Math.min(...reaches) >= 2 * MIB, 'a window came back to less than it started with');
  });

  it('should never promise more than half the cap however far it grew', async (t) => {
    t.mock.timers.enable({ apis: ['Date'] });
    const alone = wired(128 * MIB, 8 * MIB);
    await keepUp(t, alone.readable, 30, 10);
    assert.deepStrictEqual(
      alone.windows.map((window) => window / MIB),
      [2, 4, 4, 4, 4],
    );
    assert.ok(alone.readable.promised <= 4 * MIB);
    // Beside a stream that was promised three megabytes of the four.
    const squeezed = wired(128 * MIB, 8 * MIB, [3 * MIB]);
    await keepUp(t, squeezed.readable, 30, 10);
    assert.ok(Math.max(...squeezed.windows) <= MIB, `${Math.max(...squeezed.windows)} bytes were promised`);
  });
});

describe('WrpcReadable: the limit it says', () => {
  it('should say nothing before a reader, and a window past what was read once one comes', async () => {
    const { readable, said } = reader(100 * KIB);
    for (let i = 0; i < 40; i++) await readable.push(bytes(KIB));
    assert.deepStrictEqual(said, [], 'a sender was held before the call that brings its reader');
    await readable.read();
    assert.deepStrictEqual(said, [KIB + 4 * KIB]);
  });

  it('should say its limit to a reader that comes to an empty queue', async () => {
    const { readable, said } = reader(100 * KIB);
    const reading = readable.read();
    assert.deepStrictEqual(said, [4 * KIB]);
    await readable.push(bytes(KIB));
    await reading;
  });

  it('should say more each time half a window was read, and nothing in between', async () => {
    const { readable, said } = reader(100 * KIB);
    for (let i = 0; i < 8; i++) await readable.push(bytes(KIB));
    for (let i = 0; i < 8; i++) await readable.read();
    // Read 1, 3, 5 and 7 KiB: the first read, then every two more.
    assert.deepStrictEqual(said, [5 * KIB, 7 * KIB, 9 * KIB, 11 * KIB]);
  });

  it('should say its limit again to a sender whose reader takes long over half a window', async (t) => {
    t.mock.timers.enable({ apis: ['Date'] });
    const { readable, said } = reader(100 * KIB, 64 * KIB);
    for (let i = 0; i < 3; i++) await readable.push(bytes(KIB));
    await readable.read();
    t.mock.timers.setTime(Date.now() + 9000);
    await readable.read();
    assert.deepStrictEqual(said, [65 * KIB], 'nine seconds are no reason to say it again');
    t.mock.timers.setTime(Date.now() + 1000);
    await readable.read();
    assert.deepStrictEqual(said, [65 * KIB, 67 * KIB], 'a reader that is slow and alive said nothing for ten seconds');
  });

  it('should never say less than it said, when its window shrinks', async () => {
    const { readable, said } = reader(100 * KIB);
    for (let i = 0; i < 4; i++) await readable.push(bytes(KIB));
    await readable.read();
    readable.window = () => KIB; // more streams opened: a smaller share
    for (let i = 0; i < 3; i++) await readable.read();
    assert.deepStrictEqual(said, [5 * KIB]);
  });

  it('should ask its window once per word, not per chunk', async () => {
    const { readable, said } = reader(100 * KIB, 8 * KIB);
    let asked = 0;
    readable.window = () => {
      asked++;
      return 8 * KIB;
    };
    for (let i = 0; i < 20; i++) await readable.push(bytes(KIB));
    for (let i = 0; i < 20; i++) await readable.read();
    // The first read, then every four kilobytes — half a window — more.
    assert.deepStrictEqual(
      said,
      [9, 13, 17, 21, 25].map((limit) => limit * KIB),
    );
    assert.strictEqual(asked, said.length, 'the connection was summed for a chunk that said nothing');
  });

  it('should ask a window that shrank under what it said once, then wait for half of the new one', async () => {
    const { readable, said } = reader(100 * KIB, 8 * KIB);
    let asked = 0;
    for (let i = 0; i < 12; i++) await readable.push(bytes(KIB));
    await readable.read();
    readable.window = () => {
      asked++;
      return 2 * KIB;
    };
    for (let i = 0; i < 9; i++) await readable.read();
    // Told nine kilobytes; read ten: asked at five read (half the old window
    // left), then at eight (a kilobyte left of nine), which moves the limit.
    assert.deepStrictEqual(said, [9 * KIB, 10 * KIB, 11 * KIB, 12 * KIB]);
    assert.strictEqual(asked, 4);
  });

  it('should count as promised what it was told and its reader has not taken, no more than its size', async () => {
    const { readable } = reader(6 * KIB, 4 * KIB);
    assert.strictEqual(readable.promised, 0, 'a stream nobody was told a limit for promised something');
    for (let i = 0; i < 2; i++) await readable.push(bytes(KIB));
    await readable.read();
    assert.strictEqual(readable.promised, 4 * KIB, 'told five kilobytes, one read');
    for (let i = 0; i < 3; i++) await readable.push(bytes(KIB));
    for (let i = 0; i < 3; i++) await readable.read();
    // Told seven by now, and it is six long: two are left to read.
    assert.strictEqual(readable.promised, 2 * KIB);
    await readable.terminate();
    assert.strictEqual(readable.promised, 0, 'a stream that is over still held room');
  });

  it('should say nothing once every byte is here, and nothing of a stream that is over', async () => {
    const { readable, said } = reader(2 * KIB);
    await readable.push(bytes(KIB));
    await readable.push(bytes(KIB));
    await readable.read();
    assert.deepStrictEqual(said, []);
    const { readable: open, said: words } = reader(10 * KIB);
    await open.terminate();
    assert.strictEqual(open.onPace, null);
    await open.read();
    assert.deepStrictEqual(words, []);
  });

  // A chunk parked behind the high-water mark holds nobody back where the
  // carrier cannot pause, and each one is a listener: a reader a thousand
  // behind used to fail the stream by count.
  it('should park no chunk of a sender that is told its limit, however far its reader is behind', async () => {
    const { readable } = reader(4000);
    await readable.push(bytes(1));
    await readable.read();
    for (let i = 0; i < 2000; i++) {
      const pushed = await outcome(readable.push(bytes(1)), 50);
      assert.strictEqual(pushed.status, 'fulfilled', `chunk ${i} waited for room`);
    }
    assert.deepStrictEqual([readable.queued, readable.error], [2000, null]);
  });

  it('should not fail a reader whose limit could not be said', async () => {
    const { readable } = reader(10 * KIB);
    readable.onPace = () => {
      throw new Error('Not connected');
    };
    await readable.push(bytes(KIB));
    assert.strictEqual((await readable.read()).length, KIB);
    assert.strictEqual(readable.error, null);
  });

  describe('idle(): a reader that stopped taking what waits for it', () => {
    it('should be idle after a whole interval with chunks waiting and none taken', async () => {
      const { readable } = reader(100 * KIB);
      await readable.push(bytes(KIB));
      await readable.read();
      assert.strictEqual(readable.idle(), false, 'nothing waits for it');
      await readable.push(bytes(KIB));
      assert.strictEqual(readable.idle(), false, 'the chunk arrived since it was last asked');
      assert.strictEqual(readable.idle(), true);
    });

    it('should not be idle while its reader takes anything, or waits for bytes that are not here', async () => {
      const { readable } = reader(100 * KIB);
      for (let i = 0; i < 4; i++) await readable.push(bytes(KIB));
      await readable.read();
      assert.strictEqual(readable.idle(), false);
      await readable.read();
      assert.strictEqual(readable.idle(), false, 'it took a chunk since it was last asked');
      await readable.read();
      await readable.read();
      assert.deepStrictEqual([readable.idle(), readable.idle(), readable.idle()], [false, false, false]);
    });

    it('should leave alone a reader of a stream that is here whole, and one nobody told a limit', async () => {
      const { readable: whole } = reader(2 * KIB);
      await whole.push(bytes(KIB));
      await whole.push(bytes(KIB));
      await whole.read();
      assert.deepStrictEqual([whole.idle(), whole.idle()], [false, false], 'its sender waits for nothing');
      const plain = new WrpcReadable('s', 'file', 100 * KIB);
      await plain.push(bytes(KIB));
      await plain.push(bytes(KIB));
      await plain.read();
      assert.deepStrictEqual([plain.idle(), plain.idle()], [false, false], 'a stream that is being read');
    });

    it('should fail it with a 408 on the sweep, and tell its sender', async () => {
      const { readable } = reader(100 * KIB);
      const told = [];
      readable.onCancel = (error) => told.push(error.code);
      const streams = new Map([['down', readable]]);
      await readable.push(bytes(KIB));
      await readable.push(bytes(KIB));
      await readable.read();
      sweepStreams(streams);
      assert.strictEqual(readable.error, null);
      sweepStreams(streams);
      assert.strictEqual(readable.error.code, 408);
      assert.match(readable.error.message, /left unread by its reader/);
      assert.deepStrictEqual(told, [408]);
    });
  });
});

// What `RpcServer.attach` binds — a WebRTC channel, a broker session — has
// no socket to pause: what the peer sends arrives, whatever the reader does.
class Attached extends ServerTransport {
  sent = [];

  constructor() {
    super();
    this.connection = {};
  }

  write(data) {
    this.sent.push(data);
    return true;
  }

  close() {
    this.emit('close');
  }

  packets() {
    return this.sent.filter((data) => typeof data === 'string').map((data) => JSON.parse(data));
  }

  limits(id) {
    return this.packets()
      .filter((packet) => packet.type === 'stream' && packet.id === id && packet.status === 'limit')
      .map((packet) => packet.limit);
  }

  answer(id) {
    return this.packets().find((packet) => packet.id === id && packet.type === 'callback');
  }

  say(packet) {
    this.emit('packet', JSON.stringify(packet));
  }
}

const storage = () => {
  let release = null;
  const stalled = new Promise((resolve) => {
    release = resolve;
  });
  const downloads = new Map();
  const router = defineRouter({
    files: {
      // A sink that stalls after its first chunk, then catches up.
      store: procedure({
        access: 'public',
        handler: async (context, { id }) => {
          let stored = 0;
          for await (const chunk of context.client.getStream(id)) {
            stored += chunk.length;
            if (stored === chunk.length) await stalled;
          }
          return stored;
        },
      }),
      // A reader that takes one chunk and never comes back.
      stall: procedure({
        access: 'public',
        handler: async (context, { id }) => {
          await context.client.getStream(id).read();
          await new Promise(() => {});
        },
      }),
      download: procedure({
        access: 'public',
        handler: async (context, { size }) => {
          const stream = context.client.createStream('down.bin', size);
          downloads.set(stream.id, stream);
          return stream.id;
        },
      }),
    },
  });
  return { router, release: () => release(), downloads };
};

// A sender that keeps to its limit: `chunks` of `piece` bytes, a turn of the
// loop apart as a network delivers them, each sent only while what went is
// under the last limit the server said — or under none, before it said any.
const sendKeeping = async (transport, id, chunks, piece) => {
  let sent = 0;
  let waits = 0;
  while (sent < chunks) {
    await tick();
    const limit = transport.limits(id).at(-1) ?? Infinity;
    if (sent * piece >= limit) {
      waits++;
      continue;
    }
    transport.emit('chunk', chunkEncode(id, new Uint8Array(piece)));
    sent++;
  }
  transport.say({ type: 'stream', id, status: 'end' });
  return waits;
};

describe('a server over a carrier it cannot pause', () => {
  // A megabyte of cap, an upload of sixteen, a sink that stalls: the 413 of
  // "too far ahead of its reader", for a sender that had no way to know.
  it('should hold a sender that asked to its limit, and store every byte of an upload into a sink that stalls', async () => {
    const { router, release } = storage();
    const rpc = new RpcServer({ logger: false, maxStreamBuffer: MIB, router });
    const transport = new Attached();
    const peer = rpc.attach(transport, { session: {} });
    assert.strictEqual(peer.paced, false);
    const size = 16 * MIB;
    transport.say({ type: 'stream', id: 'up', name: 'big', size, cancel: true, pace: true });
    transport.say({ type: 'call', id: 'c', method: 'files/store', args: { id: 'up' } });
    const uploading = sendKeeping(transport, 'up', 256, 64 * KIB);
    await waitFor(() => transport.limits('up').length > 0, 'the server never said a limit');
    // Half the cap for the one stream open, past what its reader took.
    assert.strictEqual(transport.limits('up')[0], 512 * KIB);
    const stream = peer.streams.get('up');
    await waitFor(() => stream.bytesReceived >= 512 * KIB, 'the upload never reached its limit');
    for (let i = 0; i < 8; i++) await tick();
    assert.strictEqual(stream.bytesReceived, 512 * KIB, 'the sender went on past its limit');
    assert.strictEqual(stream.error, null);
    release();
    assert.ok((await uploading) > 0, 'the sender never had to wait');
    await waitFor(() => transport.answer('c'), 'the handler was never answered');
    assert.deepStrictEqual(transport.answer('c').result, size);
    assert.strictEqual(transport.answer('up'), undefined, 'a sender that kept to its limit was refused');
    transport.close();
    await rpc.close();
  });

  it('should say nothing to a sender that did not ask, and fail its stream at the cap as before', async () => {
    const { router } = storage();
    const rpc = new RpcServer({ logger: false, maxStreamBuffer: MIB, router });
    const transport = new Attached();
    const peer = rpc.attach(transport, { session: {} });
    transport.say({ type: 'stream', id: 'up', name: 'big', size: 16 * MIB, cancel: true });
    transport.say({ type: 'call', id: 'c', method: 'files/stall', args: { id: 'up' } });
    const stream = peer.streams.get('up');
    await waitFor(() => stream.consuming, 'the handler never came for its stream');
    for (let i = 0; i < 64 && stream.streaming; i++) {
      transport.emit('chunk', chunkEncode('up', new Uint8Array(64 * KIB)));
    }
    assert.deepStrictEqual(transport.limits('up'), []);
    assert.strictEqual(stream.error.code, 413);
    assert.match(stream.error.message, /too far ahead of its reader/);
    assert.strictEqual(transport.answer('up').error.code, 413);
    transport.close();
    await rpc.close();
  });

  it('should still stop a sender that asked and then ran past its limit, at the cap', async () => {
    const { router } = storage();
    const rpc = new RpcServer({ logger: false, maxStreamBuffer: MIB, router });
    const transport = new Attached();
    const peer = rpc.attach(transport, { session: {} });
    transport.say({ type: 'stream', id: 'up', name: 'big', size: 16 * MIB, cancel: true, pace: true });
    transport.say({ type: 'call', id: 'c', method: 'files/stall', args: { id: 'up' } });
    const stream = peer.streams.get('up');
    await waitFor(() => transport.limits('up').length > 0, 'the server never said a limit');
    for (let i = 0; i < 64 && stream.streaming; i++) {
      transport.emit('chunk', chunkEncode('up', new Uint8Array(64 * KIB)));
    }
    assert.strictEqual(stream.error.code, 413);
    assert.match(stream.error.message, /too far ahead of its reader/);
    transport.close();
    await rpc.close();
  });

  it('should share the cap between the uploads of one connection', async () => {
    const { router, release } = storage();
    const rpc = new RpcServer({ logger: false, maxStreamBuffer: 4 * MIB, router });
    const transport = new Attached();
    rpc.attach(transport, { session: {} });
    const uploads = [];
    for (let i = 0; i < 8; i++) {
      const id = `up${i}`;
      transport.say({ type: 'stream', id, name: 'part', size: MIB, cancel: true, pace: true });
      transport.say({ type: 'call', id: `c${i}`, method: 'files/store', args: { id } });
    }
    for (let i = 0; i < 8; i++) uploads.push(sendKeeping(transport, `up${i}`, 16, 64 * KIB));
    await waitFor(() => transport.limits('up7').length > 0, 'the last upload was never told a limit');
    // Eight streams share half of four megabytes: a quarter each.
    assert.strictEqual(transport.limits('up7')[0], 256 * KIB);
    release();
    await Promise.all(uploads);
    await waitFor(() => transport.answer('c7'), 'the uploads were not all stored');
    for (let i = 0; i < 8; i++) assert.strictEqual(transport.answer(`c${i}`).result, MIB, `upload ${i}`);
    transport.close();
    await rpc.close();
  });

  // The mark of a stream being read counted chunks, and the size of a chunk
  // is its sender's: eight streams with slow readers held 2048 MiB under a
  // cap of 64, in 33 chunks of 8 MiB each, and nothing was refused.
  it('should refuse by bytes a chunk for a stream whose reader is behind, however few chunks wait', async () => {
    const { router } = storage();
    const rpc = new RpcServer({ logger: false, maxStreamBuffer: 4 * MIB, router });
    const transport = new Attached();
    const peer = rpc.attach(transport, { session: {} });
    transport.say({ type: 'stream', id: 'up', name: 'big', size: 64 * MIB, cancel: true });
    transport.say({ type: 'call', id: 'c', method: 'files/stall', args: { id: 'up' } });
    await waitFor(() => peer.streams.get('up')?.consuming, 'the reader never came');
    // The reader takes the first; three megabytes more fit under four.
    transport.emit('chunk', chunkEncode('up', new Uint8Array(MIB)));
    await waitFor(() => peer.streams.get('up').bytesRead === MIB, 'the reader never took its chunk');
    for (let i = 0; i < 3; i++) transport.emit('chunk', chunkEncode('up', new Uint8Array(MIB)));
    for (let i = 0; i < 4; i++) await tick();
    assert.strictEqual(transport.answer('up'), undefined, 'three megabytes were refused under a cap of four');
    assert.strictEqual(peer.streams.get('up').queued, 3);
    transport.emit('chunk', chunkEncode('up', new Uint8Array(MIB)));
    await waitFor(() => transport.answer('up'), 'a fifth megabyte was kept under a cap of four');
    assert.strictEqual(transport.answer('up').error.code, 413);
    assert.match(transport.answer('up').error.message, /too far ahead of its reader/);
    transport.close();
    await rpc.close();
  });

  it('should hold its cap and a mark a stream at most across slow readers, whatever the size of a chunk', async () => {
    const { router } = storage();
    const cap = 16 * MIB;
    const rpc = new RpcServer({ logger: false, maxStreamBuffer: cap, router });
    const transport = new Attached();
    const peer = rpc.attach(transport, { session: {} });
    const count = 4;
    const piece = 3 * MIB;
    for (let k = 0; k < count; k++) {
      transport.say({ type: 'stream', id: `up${k}`, name: 'big', size: 1024 * MIB, cancel: true });
      transport.say({ type: 'call', id: `c${k}`, method: 'files/stall', args: { id: `up${k}` } });
    }
    await waitFor(() => peer.streams.get(`up${count - 1}`)?.consuming, 'the readers never came');
    let most = 0;
    // Twelve chunks each, 144 MiB offered: the readers take one apiece.
    for (let i = 0; i < 12; i++) {
      for (let k = 0; k < count; k++) {
        transport.emit('chunk', chunkEncode(`up${k}`, new Uint8Array(piece)));
        await tick();
        most = Math.max(most, heldBytes(peer.streams, false));
      }
    }
    // The cap, and what is under the mark of each stream: two megabytes.
    assert.ok(most <= cap + count * 2 * MIB, `${most} bytes were held`);
    const refused = transport.packets().filter((packet) => packet.type === 'callback' && packet.error?.code === 413);
    assert.ok(refused.length > 0, 'nothing was refused');
    transport.close();
    await rpc.close();
  });

  it('should take no sum for a cap of Infinity', () => {
    const streams = {
      values() {
        throw new Error('summed');
      },
    };
    const unread = { streaming: true, consuming: false, behind: () => true, ledger: null };
    assert.strictEqual(overCap(streams, unread, 1, Infinity, false), null);
    assert.throws(() => overCap(streams, unread, 1, 2 ** 40, false), /summed/);
  });

  // A share is the share of the streams open when it is said, and a limit
  // never moves back: uploads opened one after another were told two
  // megabytes each, then a sixteenth, a seventeenth — and the 44th, which
  // had kept to its limit, was refused for the room the first had been given.
  for (const piece of [16 * KIB, 64 * KIB]) {
    it(`should keep what it promised under half the cap for uploads opened one after another, ${piece / KIB} KiB a chunk`, async () => {
      const { router, release } = storage();
      const cap = 64 * MIB;
      const rpc = new RpcServer({ logger: false, router });
      const transport = new Attached();
      const peer = rpc.attach(transport, { session: {} });
      assert.strictEqual(peer.maxStreamBuffer, cap);
      const count = 120;
      for (let i = 0; i < count; i++) {
        const id = `up${i}`;
        transport.say({ type: 'stream', id, name: 'part', size: 4 * MIB, cancel: true, pace: true });
        transport.say({ type: 'call', id: `c${i}`, method: 'files/store', args: { id } });
        await waitFor(() => transport.limits(id).length > 0, `upload ${i} was never told a limit`);
        const limit = transport.limits(id).at(-1);
        // Everything it may send, at once: a sender as fast as its limit.
        for (let sent = 0; sent < limit; sent += piece) transport.emit('chunk', chunkEncode(id, new Uint8Array(piece)));
        await tick();
        assert.strictEqual(transport.answer(id), undefined, `upload ${i} kept to its limit and was refused`);
      }
      let promised = 0;
      for (const stream of peer.streams.values()) promised += stream.promised;
      assert.ok(promised <= cap / 2 + count * 64 * KIB, `${promised} bytes were promised`);
      assert.ok(heldBytes(peer.streams, false) <= cap, `${heldBytes(peer.streams, false)} bytes are held`);
      // The first were told two megabytes; the last, a chunk at a time.
      assert.strictEqual(transport.limits('up0')[0], 2 * MIB);
      assert.strictEqual(transport.limits(`up${count - 1}`)[0], 64 * KIB);
      release();
      transport.close();
      await rpc.close();
    });
  }

  // What a port's page paces what it posts by: it tells this pong from the
  // one that answers its heartbeat.
  it('should answer a pacing ping with a pong that says pace, and a heartbeat with one that does not', async () => {
    const { router } = storage();
    const rpc = new RpcServer({ logger: false, router });
    const transport = new Attached();
    rpc.attach(transport, { session: {} });
    transport.say({ type: 'ping', pace: true });
    transport.say({ type: 'ping' });
    await waitFor(() => transport.packets().length === 2, 'the pings were not answered');
    assert.deepStrictEqual(transport.packets(), [{ type: 'pong', pace: true }, { type: 'pong' }]);
    transport.close();
    await rpc.close();
  });

  it('should fail an upload whose reader stopped reading with a 408, and tell its sender', async () => {
    const { router } = storage();
    const rpc = new RpcServer({ logger: false, streamIdleTimeout: 30, router });
    const transport = new Attached();
    const peer = rpc.attach(transport, { session: {} });
    transport.say({ type: 'stream', id: 'up', name: 'big', size: MIB, cancel: true, pace: true });
    transport.say({ type: 'call', id: 'c', method: 'files/stall', args: { id: 'up' } });
    for (let i = 0; i < 4; i++) transport.emit('chunk', chunkEncode('up', new Uint8Array(KIB)));
    const stream = peer.streams.get('up');
    await waitFor(() => stream.error !== null, 'a reader that stopped reading held its sender for good');
    assert.strictEqual(stream.error.code, 408);
    assert.strictEqual(transport.answer('up').error.code, 408);
    transport.close();
    await rpc.close();
  });

  it('should keep a download to the limit its receiver says, and take a word for no stream in silence', async () => {
    const { router, downloads } = storage();
    const log = recorder();
    const rpc = new RpcServer({ logger: log.writer, router });
    const transport = new Attached();
    rpc.attach(transport, { session: {} });
    transport.say({ type: 'call', id: 'c', method: 'files/download', args: { size: 10 * KIB } });
    await waitFor(() => transport.answer('c'), 'no download');
    const id = transport.answer('c').result;
    const stream = downloads.get(id);
    transport.say({ type: 'stream', id, status: 'limit', limit: 2 * KIB });
    assert.strictEqual(stream.write(bytes(KIB)), true);
    assert.strictEqual(stream.write(bytes(KIB)), false);
    transport.say({ type: 'stream', id, status: 'limit', limit: 10 * KIB });
    assert.strictEqual(stream.write(bytes(KIB)), true);
    // Of a stream that is over, or never was: crossed its end on the wire.
    const before = transport.sent.length;
    transport.say({ type: 'stream', id: 'nobody', status: 'limit', limit: 1 });
    await tick();
    assert.strictEqual(transport.sent.length, before, 'a word for no stream was answered');
    assert.deepStrictEqual(log.loud(), []);
    transport.close();
    await rpc.close();
  });

  it('should stop a download whose receiver holds it and went silent, with a 408 and a line at debug', async () => {
    const { router, downloads } = storage();
    const log = recorder();
    const rpc = new RpcServer({ logger: log.writer, streamIdleTimeout: 20, router });
    const transport = new Attached();
    rpc.attach(transport, { session: {} });
    transport.say({ type: 'call', id: 'c', method: 'files/download', args: { size: 10 * KIB } });
    await waitFor(() => transport.answer('c'), 'no download');
    const id = transport.answer('c').result;
    const stream = downloads.get(id);
    transport.say({ type: 'stream', id, status: 'limit', limit: KIB });
    const written = stream.writeAll(bytes(4 * KIB), KIB);
    assert.strictEqual(await written, false, 'a writer held for good by a receiver that went silent');
    assert.deepStrictEqual([stream.closed, stream.error.code], [true, 408]);
    assert.deepStrictEqual(transport.packets().at(-1), { type: 'stream', id, status: 'terminate' });
    const line = log.find('stream.stalled');
    assert.deepStrictEqual([line.level, line.id, line.code], ['debug', id, 408]);
    // What the receiver says of it now crossed the stop on the wire.
    transport.say({
      type: 'callback',
      id,
      error: { message: 'Stream down.bin was left unread by its reader', code: 408 },
    });
    await tick();
    assert.deepStrictEqual(log.loud(), []);
    transport.close();
    await rpc.close();
  });

  it('should stop a download whose receiver repeats one limit past streamHoldTimeout', async () => {
    const { router, downloads } = storage();
    const log = recorder();
    const rpc = new RpcServer({ logger: log.writer, streamIdleTimeout: 20, streamHoldTimeout: 120, router });
    const transport = new Attached();
    const peer = rpc.attach(transport, { session: {} });
    assert.strictEqual(peer.streamHoldTimeout, 120);
    transport.say({ type: 'call', id: 'c', method: 'files/download', args: { size: 10 * KIB } });
    await waitFor(() => transport.answer('c'), 'no download');
    const id = transport.answer('c').result;
    const stream = downloads.get(id);
    transport.say({ type: 'stream', id, status: 'limit', limit: 0 });
    const written = stream.writeAll(bytes(4 * KIB), KIB);
    // A receiver that takes no byte and is never silent.
    const repeat = setInterval(() => transport.say({ type: 'stream', id, status: 'limit', limit: 0 }), 10);
    assert.strictEqual(await written, false, 'a writer held for good at a limit that never moved');
    clearInterval(repeat);
    assert.deepStrictEqual([stream.closed, stream.error.code], [true, 408]);
    assert.match(stream.error.message, /held at one limit by its receiver/);
    assert.strictEqual(log.find('stream.stalled').code, 408);
    transport.close();
    await rpc.close();
  });

  it('should keep a download alive for a receiver that says its limit again', async () => {
    const { router, downloads } = storage();
    const rpc = new RpcServer({ logger: false, streamIdleTimeout: 20, router });
    const transport = new Attached();
    rpc.attach(transport, { session: {} });
    transport.say({ type: 'call', id: 'c', method: 'files/download', args: { size: 10 * KIB } });
    await waitFor(() => transport.answer('c'), 'no download');
    const id = transport.answer('c').result;
    const stream = downloads.get(id);
    transport.say({ type: 'stream', id, status: 'limit', limit: KIB });
    stream.write(bytes(KIB));
    for (let i = 0; i < 8; i++) {
      await new Promise((resolve) => setTimeout(resolve, 20));
      transport.say({ type: 'stream', id, status: 'limit', limit: KIB });
    }
    assert.strictEqual(stream.closed, false, 'a receiver that kept saying its limit was taken for silent');
    transport.close();
    await rpc.close();
  });

  it('should turn both deadlines off with streamIdleTimeout: Infinity', async () => {
    const { router, downloads } = storage();
    const rpc = new RpcServer({ logger: false, streamIdleTimeout: Infinity, router });
    const transport = new Attached();
    const peer = rpc.attach(transport, { session: {} });
    transport.say({ type: 'call', id: 'c', method: 'files/download', args: { size: 10 * KIB } });
    await waitFor(() => transport.answer('c'), 'no download');
    const stream = downloads.get(transport.answer('c').result);
    transport.say({ type: 'stream', id: stream.id, status: 'limit', limit: KIB });
    stream.write(bytes(KIB));
    transport.say({ type: 'stream', id: 'up', name: 'big', size: MIB, cancel: true, pace: true });
    transport.say({ type: 'call', id: 's', method: 'files/stall', args: { id: 'up' } });
    for (let i = 0; i < 4; i++) transport.emit('chunk', chunkEncode('up', new Uint8Array(KIB)));
    await new Promise((resolve) => setTimeout(resolve, 80));
    assert.deepStrictEqual([stream.closed, peer.streams.get('up').error], [false, null]);
    transport.close();
    await rpc.close();
  });

  it('should not arm a sweep for a stream opened on a client that left', async () => {
    const { router } = storage();
    const rpc = new RpcServer({ logger: false, streamIdleTimeout: 10, router });
    const transport = new Attached();
    const peer = rpc.attach(transport, { session: {} });
    transport.close();
    await tick();
    const stream = peer.createStream('late.bin', KIB);
    stream.pace(0);
    stream.write(bytes(1));
    await new Promise((resolve) => setTimeout(resolve, 60));
    assert.strictEqual(stream.error, null, 'a connection that is gone was swept');
    await rpc.close();
  });
});

describe('a server over a socket it can pause', () => {
  it('should hold a sender back by its socket alone, and say no limit', async (t) => {
    const { router, release } = storage();
    const { url } = await bootServer(t, { router });
    const peer = await rawPeer(t, url, { ping: 'files/download' });
    const said = [];
    peer.socket.addEventListener('message', ({ data }) => {
      if (typeof data === 'string' && data.includes('"limit"')) said.push(data);
    });
    peer.send({ type: 'stream', id: 'up', name: 'big', size: 4 * KIB, cancel: true, pace: true });
    peer.call('c', 'files/store', { id: 'up' });
    for (let i = 0; i < 4; i++) peer.socket.send(chunkEncode('up', new Uint8Array(KIB)));
    peer.send({ type: 'stream', id: 'up', status: 'end' });
    release();
    await waitFor(() => peer.answer('c'), 'the upload was not stored');
    assert.strictEqual(peer.answer('c').result, 4 * KIB);
    assert.deepStrictEqual(said, []);
  });
});

// A transport as a WrpcClient holds one, the test at the far end.
class Wire extends Emitter {
  active = false;
  sent = [];

  constructor(url) {
    super();
    this.url = url;
  }

  async open() {
    this.active = true;
    this.emit('open');
  }

  close() {
    this.active = false;
    this.emit('close');
  }

  write(data) {
    this.sent.push(data);
  }

  send(packet) {
    this.write(JSON.stringify(packet));
  }

  online() {}

  offline() {}

  packets() {
    return this.sent.filter((data) => typeof data === 'string').map((data) => JSON.parse(data));
  }

  say(packet) {
    this.emit('message', JSON.stringify(packet));
  }
}

const dial = async (t, options = {}) => {
  const wire = new Wire('fake://x');
  const client = new WrpcClient('fake://x', wire, { heartbeat: false, reconnect: false, ...options });
  const escalated = [];
  client.on('error', (error) => escalated.push(error));
  await client.open();
  t.after(() => void client.close());
  return { client, wire, escalated };
};

describe('a client: the limit it keeps, and the one it says', () => {
  it('should keep an upload to the limit its server says', async (t) => {
    const { client, wire, escalated } = await dial(t);
    const upload = client.createStream('up.bin', 10 * KIB);
    wire.say({ type: 'stream', id: upload.id, status: 'limit', limit: 2 * KIB });
    await tick();
    assert.strictEqual(upload.write(bytes(KIB)), true);
    assert.strictEqual(upload.write(bytes(KIB)), false);
    wire.say({ type: 'stream', id: upload.id, status: 'limit', limit: 4 * KIB });
    await tick();
    assert.strictEqual(upload.write(bytes(KIB)), true);
    // Of a stream this client does not send: it crossed its end on the wire.
    wire.say({ type: 'stream', id: 'nobody', status: 'limit', limit: 1 });
    await tick();
    assert.deepStrictEqual(escalated, []);
  });

  it('should tell a server that asked how far it may send, a share of maxStreamBuffer past its reader', async (t) => {
    const { client, wire } = await dial(t, { maxStreamBuffer: MIB });
    wire.say({ type: 'stream', id: 'down', name: 'file', size: 4 * MIB, cancel: true, pace: true });
    await tick();
    const readable = client.getStream('down');
    const reading = readable.read();
    const limits = () => wire.packets().filter((packet) => packet.status === 'limit');
    assert.deepStrictEqual(limits(), [{ type: 'stream', id: 'down', status: 'limit', limit: 512 * KIB }]);
    wire.emit('message', chunkEncode('down', new Uint8Array(64 * KIB)));
    assert.strictEqual((await reading).length, 64 * KIB);
  });

  it('should share half of maxStreamBuffer between its downloads by what is left of it', async (t) => {
    const { client, wire } = await dial(t, { maxStreamBuffer: MIB });
    const limitOf = (id) => wire.packets().find((packet) => packet.status === 'limit' && packet.id === id)?.limit;
    wire.say({ type: 'stream', id: 'first', name: 'file', size: 4 * MIB, cancel: true, pace: true });
    await tick();
    void client.getStream('first').read();
    // Alone, it is told half the megabyte — and nothing of it is read.
    assert.strictEqual(limitOf('first'), 512 * KIB);
    wire.say({ type: 'stream', id: 'second', name: 'file', size: 4 * MIB, cancel: true, pace: true });
    await tick();
    void client.getStream('second').read();
    // Its share of two would be a quarter; a chunk is what is left.
    assert.strictEqual(limitOf('second'), 64 * KIB);
  });

  it('should fail a download past maxStreamBuffer by bytes, a few chunks behind', async (t) => {
    const { client, wire } = await dial(t, { maxStreamBuffer: 4 * MIB });
    wire.say({ type: 'stream', id: 'down', name: 'big', size: 64 * MIB, cancel: true });
    await tick();
    const readable = client.getStream('down');
    const first = readable.read();
    wire.emit('message', chunkEncode('down', new Uint8Array(MIB)));
    assert.strictEqual((await first).length, MIB);
    for (let i = 0; i < 3; i++) wire.emit('message', chunkEncode('down', new Uint8Array(MIB)));
    for (let i = 0; i < 4; i++) await tick();
    assert.strictEqual(readable.error, null, 'three megabytes were refused under a cap of four');
    wire.emit('message', chunkEncode('down', new Uint8Array(MIB)));
    await waitFor(() => readable.error !== null, 'a fifth megabyte was kept under a cap of four');
    assert.strictEqual(readable.error.code, 413);
  });

  it('should say no limit to a server that did not ask, and none through a transport that carries none', async (t) => {
    const { client, wire } = await dial(t);
    wire.say({ type: 'stream', id: 'plain', name: 'file', size: MIB, cancel: true });
    await tick();
    void client.getStream('plain').read();
    wire.pacing = false; // a worker's port whose far end said nothing of limits
    wire.say({ type: 'stream', id: 'ported', name: 'file', size: MIB, cancel: true, pace: true });
    await tick();
    void client.getStream('ported').read();
    assert.deepStrictEqual(
      wire.packets().filter((packet) => packet.status === 'limit'),
      [],
    );
    const upload = client.createStream('up.bin', KIB);
    assert.strictEqual(wire.packets().find((packet) => packet.id === upload.id).pace, undefined);
  });

  it('should stop an upload its server holds at one limit past streamHoldTimeout, and say so at debug', async (t) => {
    const log = recorder();
    const { client, wire } = await dial(t, { streamIdleTimeout: 20, streamHoldTimeout: 120, logger: log.writer });
    const upload = client.createStream('up.bin', 10 * KIB);
    const again = () => wire.say({ type: 'stream', id: upload.id, status: 'limit', limit: KIB });
    again();
    await tick();
    const written = upload.writeAll(bytes(4 * KIB), KIB);
    const repeat = setInterval(again, 10);
    assert.strictEqual(await written, false);
    clearInterval(repeat);
    assert.match(upload.error.message, /held at one limit by its receiver/);
    const line = log.find('stream.stalled');
    assert.deepStrictEqual([line.level, line.id, line.code], ['debug', upload.id, 408]);
    assert.throws(() => new WrpcClient('fake://x', new Wire('fake://x'), { streamHoldTimeout: -1 }), {
      code: 'ALX_ERR_CONFIG',
    });
  });

  it('should stop an upload its server holds and went silent on, and take a late word for it in silence', async (t) => {
    const { client, wire, escalated } = await dial(t, { streamIdleTimeout: 20 });
    const upload = client.createStream('up.bin', 10 * KIB);
    wire.say({ type: 'stream', id: upload.id, status: 'limit', limit: KIB });
    await tick();
    assert.strictEqual(await upload.writeAll(bytes(4 * KIB), KIB), false);
    assert.deepStrictEqual([upload.closed, upload.error.code], [true, 408]);
    assert.deepStrictEqual(wire.packets().at(-1), { type: 'stream', id: upload.id, status: 'terminate' });
    wire.say({ type: 'callback', id: upload.id, error: { message: 'left unread', code: 408 } });
    await tick();
    assert.deepStrictEqual(escalated, []);
  });

  it('should sweep what it sends while that is all it has open, and stop when the connection does', async (t) => {
    const { client, wire } = await dial(t, { streamIdleTimeout: 20 });
    const first = client.createStream('one.bin', 10 * KIB);
    wire.say({ type: 'stream', id: first.id, status: 'limit', limit: 0 });
    await tick();
    first.write(bytes(1));
    await waitFor(() => first.closed, 'an upload with no download beside it was never swept');
    assert.strictEqual(first.error.code, 408);
    const second = client.createStream('two.bin', 10 * KIB);
    wire.say({ type: 'stream', id: second.id, status: 'limit', limit: 0 });
    await tick();
    second.write(bytes(1));
    wire.close();
    await new Promise((resolve) => setTimeout(resolve, 80));
    assert.strictEqual(second.error, null, 'a stream its connection closed was swept afterwards');
  });
});
