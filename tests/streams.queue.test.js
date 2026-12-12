'use strict';

// The queue of a readable: what a stream holds between the chunk that
// arrived and the reader that takes it. How long it gets is the sender's
// choice, so what reading it costs, and what holding it costs, are the
// receiver's to bound. Each test below failed before the fix it names.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { WrpcReadable, heldBytes, ledgerOf, overCap, CHUNK_COST } = require('../src/streams.js');
const { defineRouter, procedure, RpcServer } = require('../index.js');
const { ServerTransport } = require('../src/rpc/server-transport.js');
const { chunkEncode } = require('../src/chunks.js');
const { bootServer, waitFor } = require('./helpers/server.js');
const { KIB, MIB, rawPeer } = require('./helpers/streams.js');

// What a connection holds of the peer's streams, as the server sees it.
const router = () =>
  defineRouter({
    files: {
      ping: procedure({ access: 'public', handler: async () => 'pong' }),
      held: procedure({
        access: 'public',
        handler: async (context) => {
          const streams = [];
          for (const stream of context.client.streams.values()) {
            streams.push({
              id: stream.id,
              queued: stream.queued,
              received: stream.bytesReceived,
              status: stream.status,
              code: stream.error === null ? null : stream.error.code,
            });
          }
          return streams;
        },
      }),
    },
  });

const held = async (peer, id) => {
  const call = `held-${peer.answers.length}-${Math.random()}`;
  peer.call(call, 'files/held');
  await waitFor(() => peer.answer(call), 'what the server holds');
  return peer.answer(call).result.find((stream) => stream.id === id);
};

const numbered = (value) => Uint8Array.of(value & 0xff, (value >> 8) & 0xff, (value >> 16) & 0xff);
const valueOf = (chunk) => chunk[0] | (chunk[1] << 8) | (chunk[2] << 16);

// Nanoseconds per chunk to read back `count` chunks that were queued whole.
const readBack = async (count) => {
  const chunk = new Uint8Array(1);
  const readable = new WrpcReadable('s', 'queued', count);
  for (let i = 0; i < count; i++) await readable.push(chunk);
  const ended = readable.end();
  const started = process.hrtime.bigint();
  let read = 0;
  for await (const piece of readable) read += piece.length;
  const elapsed = Number(process.hrtime.bigint() - started);
  await ended;
  assert.strictEqual(read, count);
  return elapsed / count;
};

describe('the queue of a readable', () => {
  // `queue.shift()` copied the rest of the array on every read: 1.6 µs a chunk
  // at a thousand queued, 88 µs at 256,000 — 22 seconds, on microtasks, with
  // the event loop standing still. A ratio, not a time: both sizes run on the
  // same machine under the same load, and the quadratic read was 30 times
  // slower per chunk at the larger one.
  it('should read a long queue back in linear time', async () => {
    await readBack(2000);
    const short = await readBack(8000);
    const long = await readBack(256_000);
    assert.ok(long < short * 8, `${long.toFixed(0)} ns a chunk at 256,000 queued against ${short.toFixed(0)} at 8,000`);
  });

  it('should keep its order across the moves that keep it short', async () => {
    // A handful of pushes in waiting: ten parked at once is where a readable
    // starts raising its high-water mark instead.
    const total = 6005;
    const readable = new WrpcReadable('s', 'ordered', total * 3);
    // Nobody reads yet, so nothing holds a push back.
    for (let i = 0; i < 6000; i++) await readable.push(numbered(i));
    const seen = [];
    // Past the head's run and past half of the array: what is left moves down.
    for (let i = 0; i < 3500; i++) seen.push(valueOf(await readable.read()));
    assert.strictEqual(readable.queued, 2500);
    // It has a reader now, and is over its high-water mark: these wait for
    // room, in order, behind what is queued.
    const parked = [];
    for (let i = 6000; i < total; i++) parked.push(readable.push(numbered(i)));
    const ended = readable.end();
    for await (const chunk of readable) seen.push(valueOf(chunk));
    await Promise.all(parked);
    await ended;
    assert.strictEqual(seen.length, total);
    for (let i = 0; i < seen.length; i++) assert.strictEqual(seen[i], i);
    assert.strictEqual(readable.queued, 0);
    assert.strictEqual(readable.bytesRead, total * 3);
  });

  it('should give a snapshot of what waits in readable.queue, and its count in readable.queued', async () => {
    const readable = new WrpcReadable('s', 'seen', 5);
    for (let i = 0; i < 5; i++) await readable.push(Uint8Array.of(i));
    await readable.read();
    await readable.read();
    assert.strictEqual(readable.queued, 3);
    const snapshot = readable.queue;
    assert.deepStrictEqual(
      snapshot.map((chunk) => chunk[0]),
      [2, 3, 4],
    );
    // What the stream holds is not reachable through it.
    snapshot.length = 0;
    assert.strictEqual(readable.queued, 3);
    assert.strictEqual((await readable.read())[0], 2);
    await readable.terminate();
    assert.strictEqual(readable.queued, 0);
    assert.deepStrictEqual(readable.queue, []);
  });

  // A chunk of no bytes counted for nothing — not against the announced size,
  // not against `maxStreamBuffer` — and each one took a slot in the queue: a
  // million and a half of them grew a server by 305 MiB under a 1 MiB cap.
  it('should not keep a chunk of no bytes', async (t) => {
    const readable = new WrpcReadable('s', 'empty', 4);
    assert.strictEqual(await readable.push(new Uint8Array(0)), undefined);
    assert.strictEqual(readable.queued, 0);
    await readable.push(Uint8Array.of(1, 2, 3, 4));
    assert.strictEqual(readable.queued, 1);

    const { url } = await bootServer(t, { router: router(), maxStreamBuffer: 1 * MIB });
    const peer = await rawPeer(t, url);
    peer.announce('void', 1 * MIB);
    for (let i = 0; i < 20_000; i++) peer.chunk('void', new Uint8Array(0));
    await peer.settle();
    assert.deepStrictEqual(await held(peer, 'void'), {
      id: 'void',
      queued: 0,
      received: 0,
      status: 'active',
      code: null,
    });
    assert.strictEqual(peer.answer('void'), undefined, 'a chunk of no bytes was answered');
  });

  // `maxStreamBuffer` counted the bytes of a chunk and nothing of what holding
  // one costs: 0.95 MiB of one-byte chunks passed under a 1 MiB cap and grew
  // the server by 204 MiB. A chunk is counted as its bytes plus CHUNK_COST.
  it('should count what a chunk costs to hold against maxStreamBuffer, not its bytes alone', async (t) => {
    const { url } = await bootServer(t, { router: router(), maxStreamBuffer: 1 * MIB });
    const peer = await rawPeer(t, url);
    peer.announce('drip', 1 * MIB);
    const one = new Uint8Array(1);
    for (let i = 0; i < 6000; i++) peer.chunk('drip', one);
    await waitFor(() => peer.answer('drip'), 'the stream that went past the cap was never refused');
    assert.strictEqual(peer.answer('drip').error.code, 413);
    const stream = await held(peer, 'drip');
    // It failed where the cap was reached — a megabyte in chunks that cost
    // 257 bytes each — and let go of what it held.
    assert.ok(
      stream.received <= Math.ceil((1 * MIB) / (1 + CHUNK_COST)),
      `${stream.received} one-byte chunks were held`,
    );
    assert.deepStrictEqual([stream.queued, stream.status, stream.code], [0, 'terminated', 413]);
    // A stream of ordinary chunks still has the whole megabyte, less a chunk's cost each.
    peer.end('drip', 'terminate');
    peer.announce('plain', 1 * MIB);
    for (let i = 0; i < 15; i++) peer.chunk('plain', new Uint8Array(64 * KIB));
    await peer.settle();
    assert.strictEqual(peer.answer('plain'), undefined, 'fifteen 64 KiB chunks did not fit under a megabyte');
  });

  it('should sum in heldBytes what readers have not taken, each queued chunk with its cost', async () => {
    const streams = new Map();
    const unread = new WrpcReadable('a', 'unread', 100);
    const read = new WrpcReadable('b', 'read', 100);
    const over = new WrpcReadable('c', 'over', 100);
    streams.set('a', unread).set('b', read).set('c', over);
    await unread.push(new Uint8Array(10));
    await unread.push(new Uint8Array(20));
    await read.push(new Uint8Array(40));
    await read.read();
    await read.push(new Uint8Array(40));
    await over.push(new Uint8Array(50));
    await over.terminate();
    // Two chunks of thirty bytes nobody reads, and the forty a reader is
    // behind by: whatever the peer sent is here, reader or not. The stream
    // that is over holds nothing.
    assert.strictEqual(heldBytes(streams), 30 + 2 * CHUNK_COST + 40 + CHUNK_COST);
  });

  // Where the carrier can pause, the same count is kept in step by the
  // streams themselves — it is asked for every chunk — and by who reads what:
  // a stream that had a reader used not to be counted at all there, and took
  // its backlog out of the count with it.
  describe('the ledger of a connection that can pause', () => {
    const streamsOf = (cap) => {
      const ledger = ledgerOf({ maxStreamBuffer: cap });
      const open = (id, size = 1000) => {
        const readable = new WrpcReadable(id, id, size);
        readable.ledger = ledger;
        readable.maxWaiting = Infinity;
        return readable;
      };
      return { ledger, open };
    };
    const counted = (ledger) => [ledger.readers, ledger.unread];

    it('should count what a stream queues as unread until its first reader comes, then as its readers', async () => {
      const { ledger, open } = streamsOf(10_000);
      const ahead = open('ahead');
      await ahead.push(new Uint8Array(10));
      await ahead.push(new Uint8Array(20));
      assert.deepStrictEqual(counted(ledger), [0, 30 + 2 * CHUNK_COST]);
      // Its first reader takes a chunk, and brings the rest with it.
      assert.strictEqual((await ahead.read()).length, 10);
      assert.deepStrictEqual(counted(ledger), [20 + CHUNK_COST, 0]);
      await ahead.push(new Uint8Array(40));
      assert.deepStrictEqual(counted(ledger), [60 + 2 * CHUNK_COST, 0]);
      ahead.pull();
      ahead.pull();
      assert.deepStrictEqual(counted(ledger), [0, 0]);
    });

    it('should count a reader that came before the first byte from the start', async () => {
      const { ledger, open } = streamsOf(10_000);
      const stream = open('early');
      const first = stream.read();
      await stream.push(new Uint8Array(10));
      assert.strictEqual((await first).length, 10);
      await stream.push(new Uint8Array(7));
      assert.deepStrictEqual(counted(ledger), [7 + CHUNK_COST, 0]);
    });

    it('should give back every byte of a stream that ends, fails or is let go of', async () => {
      const { ledger, open } = streamsOf(10_000);
      const unread = open('unread');
      const failed = open('failed');
      const dropped = open('dropped');
      const whole = open('whole', 10);
      await unread.push(new Uint8Array(10));
      await failed.push(new Uint8Array(20));
      await failed.read();
      await failed.push(new Uint8Array(30));
      await dropped.push(new Uint8Array(40));
      await whole.push(new Uint8Array(10));
      assert.deepStrictEqual(counted(ledger), [30 + CHUNK_COST, 60 + 3 * CHUNK_COST]);
      unread.fail('never read', 408);
      failed.fail('cut short');
      await dropped.terminate();
      assert.deepStrictEqual(counted(ledger), [0, 10 + CHUNK_COST]);
      await whole.read();
      await whole.end();
      assert.deepStrictEqual(counted(ledger), [0, 0]);
      assert.strictEqual(ledger.waiting.size, 0);
    });

    // A stream being read, with `bytes` in its queue and a reader that took
    // one byte and stopped.
    const reading = async (open, id, bytes) => {
      const stream = open(id, 1_000_000);
      await stream.push(new Uint8Array(1));
      stream.pull();
      if (bytes > 0) await stream.push(new Uint8Array(bytes));
      return stream;
    };
    const turn = () => new Promise((resolve) => setImmediate(resolve));
    // Whether `push` has settled by the next turn of the loop.
    const settled = async (push) => {
      let done = false;
      void push.then(() => void (done = true));
      await turn();
      return done;
    };

    it('should make a chunk wait while the readers hold more than half the cap, and let it in when ANOTHER stream makes room', async () => {
      const { ledger, open } = streamsOf(20_000);
      const slow = await reading(open, 'slow', 9_000);
      const mine = await reading(open, 'mine', 2_000);
      assert.ok(ledger.readers > 10_000);
      const push = mine.push(new Uint8Array(500));
      assert.strictEqual(await settled(push), false, 'a chunk was let into a connection over its half');
      assert.deepStrictEqual([mine.waiting, ledger.waiting.has(mine)], [1, true]);
      // Its own reader made no room: the other stream's did.
      slow.pull();
      assert.strictEqual(await settled(push), true, 'room another reader made let nothing in');
      assert.deepStrictEqual([mine.waiting, mine.queued, ledger.waiting.size], [0, 2, 0]);
    });

    it('should let it in when another stream ends, fails or is let go of', async () => {
      for (const end of [(stream) => stream.fail('cut short'), (stream) => stream.terminate()]) {
        const { ledger, open } = streamsOf(20_000);
        const other = await reading(open, 'other', 9_000);
        const mine = await reading(open, 'mine', 2_000);
        const push = mine.push(new Uint8Array(500));
        assert.strictEqual(await settled(push), false);
        await end(other);
        assert.strictEqual(await settled(push), true);
        assert.deepStrictEqual([ledger.readers, ledger.waiting.size], [2_500 + 2 * CHUNK_COST, 0]);
      }
    });

    // Its reader is waiting for exactly that chunk — and may be the one who
    // reads the other streams next. A wait for "any reader" stopped a
    // handler that took one chunk of a backlog and read another upload first.
    it('should let a stream with nothing queued take a chunk, whatever the connection holds', async () => {
      const { ledger, open } = streamsOf(20_000);
      await reading(open, 'backlog', 19_000);
      const mine = await reading(open, 'mine', 0);
      assert.ok(ledger.readers > 10_000);
      assert.strictEqual(await settled(mine.push(new Uint8Array(500))), true);
      // The next one waits for its own reader to take that.
      const push = mine.push(new Uint8Array(500));
      assert.strictEqual(await settled(push), false);
      mine.pull();
      assert.strictEqual(await settled(push), true);
    });

    it('should wait while everything the connection holds is over the cap, whoever holds it', async () => {
      const { ledger, open } = streamsOf(20_000);
      const ahead = open('ahead', 1_000_000);
      await ahead.push(new Uint8Array(19_000)); // sent ahead of its reader
      const mine = await reading(open, 'mine', 2_000);
      assert.ok(ledger.readers < 10_000 && ledger.readers + ledger.unread > 20_000);
      const push = mine.push(new Uint8Array(500));
      assert.strictEqual(await settled(push), false);
      // The stream nobody read is swept: its bytes are room.
      ahead.fail('never read', 408);
      assert.strictEqual(await settled(push), true);
    });

    it('should keep the order of the chunks that waited for the connection', async () => {
      const { open } = streamsOf(20_000);
      const slow = await reading(open, 'slow', 12_000);
      const mine = await reading(open, 'mine', 100);
      const pushes = [];
      for (let i = 1; i <= 5; i++) pushes.push(mine.push(Uint8Array.of(i)));
      await turn();
      assert.strictEqual(mine.waiting, 5);
      slow.pull();
      await Promise.all(pushes);
      mine.pull();
      const order = [];
      while (mine.queued > 0) order.push(mine.pull()[0]);
      assert.deepStrictEqual(order, [1, 2, 3, 4, 5]);
    });

    it('should follow a maxStreamBuffer its owner changed', async () => {
      const owner = { maxStreamBuffer: 20_000 };
      const ledger = ledgerOf(owner);
      const open = (id) => {
        const readable = new WrpcReadable(id, id, 1_000_000);
        readable.ledger = ledger;
        readable.maxWaiting = Infinity;
        return readable;
      };
      await reading(open, 'slow', 12_000);
      const mine = await reading(open, 'mine', 100);
      owner.maxStreamBuffer = 100_000;
      assert.strictEqual(await settled(mine.push(new Uint8Array(500))), true);
      owner.maxStreamBuffer = 20_000;
      assert.strictEqual(await settled(mine.push(new Uint8Array(500))), false);
    });

    it('should hold nothing back for the connection under maxStreamBuffer: Infinity', async () => {
      const { ledger, open } = streamsOf(Infinity);
      await reading(open, 'slow', 500_000);
      const mine = await reading(open, 'mine', 100);
      assert.strictEqual(await settled(mine.push(new Uint8Array(500))), true);
      assert.strictEqual(ledger.waiting.size, 0);
    });

    // The wait for the connection has a deadline, and only that wait: a
    // reader that is slow under what its connection may hold is nobody's to
    // end — and one that set its stream aside holds a socket every other
    // stream of the connection is behind.
    it('should call a stream being read idle only while a chunk waits for the connection, and only one not all here', async () => {
      const { ledger, open } = streamsOf(20_000);
      const aside = await reading(open, 'aside', 12_000);
      const whole = open('whole', 1_001);
      await whole.push(new Uint8Array(1));
      whole.pull();
      await whole.push(new Uint8Array(1_000)); // all of it is here
      const mine = await reading(open, 'mine', 100);
      // Nothing waits: no stream that is being read is idle, however long.
      assert.deepStrictEqual([aside.idle(), aside.idle(), mine.idle(), mine.idle()], [false, false, false, false]);
      const push = mine.push(new Uint8Array(500));
      assert.strictEqual(await settled(push), false);
      assert.strictEqual(ledger.waiting.size, 1);
      // Asked twice with nothing read between: a whole interval.
      assert.deepStrictEqual([aside.idle(), mine.idle(), whole.idle()], [false, false, false]);
      assert.deepStrictEqual([aside.idle(), mine.idle(), whole.idle()], [true, true, false]);
      // A reader that took something starts over.
      aside.pull();
      assert.strictEqual(aside.idle(), false);
      void push;
    });

    it('should count a stream whose last chunk waits as not all here', async () => {
      const { ledger, open } = streamsOf(20_000);
      await reading(open, 'slow', 12_000);
      const last = open('last', 601);
      await last.push(new Uint8Array(1));
      last.pull();
      await last.push(new Uint8Array(100));
      const push = last.push(new Uint8Array(500)); // every announced byte is here, the last 500 waiting
      assert.strictEqual(await settled(push), false);
      assert.deepStrictEqual([last.bytesReceived, last.waiting, ledger.waiting.has(last)], [601, 1, true]);
      assert.deepStrictEqual([last.idle(), last.idle()], [false, true]);
    });

    // The rules together, over what a socket does: the next message is
    // handed over only while no chunk waits (attachSocket's `inflight`), so a
    // chunk that waits holds every stream behind it. Random traffic, readers
    // that are slow and alive — a model of the readables alone, without that
    // socket, passed two designs that hang on a real connection.
    it('should keep the order, deliver every stream that is read and come back to nothing held, whatever arrives', async () => {
      let seed = 20261210;
      const random = (below) => {
        seed = (seed * 1103515245 + 12345) & 0x7fffffff;
        return seed % below;
      };
      const sizes = [1, 100, 1024, 16 * 1024, 64 * 1024, 200 * 1024];
      for (let round = 0; round < 25; round++) {
        const cap = [256 * 1024, 1024 * 1024, 4 * 1024 * 1024][random(3)];
        const { ledger, open } = streamsOf(cap);
        const count = 1 + random(8);
        // What each stream is sent, decided up front: the size is announced.
        const plans = Array.from({ length: count }, () =>
          Array.from({ length: 20 + random(60) }, () => sizes[random(sizes.length)]),
        );
        const streams = plans.map((plan, k) =>
          open(
            `s${k}`,
            plan.reduce((sum, length) => sum + length, 0),
          ),
        );
        const traffic = [];
        const cursors = plans.map(() => 0);
        for (let left = plans.reduce((sum, plan) => sum + plan.length, 0); left > 0; left--) {
          let k = random(count);
          while (cursors[k] === plans[k].length) k = (k + 1) % count;
          traffic.push([k, plans[k][cursors[k]], cursors[k]++]);
        }
        // The socket: paused while any chunk waits.
        let inflight = 0;
        let at = 0;
        let largest = 0;
        let peak = 0;
        const pump = () => {
          while (inflight === 0 && at < traffic.length) {
            const [k, length, sequence] = traffic[at++];
            const chunk = new Uint8Array(length);
            chunk[0] = sequence % 251;
            largest = Math.max(largest, length + CHUNK_COST);
            inflight++;
            void streams[k].push(chunk).then(() => {
              inflight--;
              peak = Math.max(peak, ledger.readers + ledger.unread);
              pump();
            });
          }
        };
        // A reader each, one of them a turn or two a chunk behind.
        const readers = streams.map(async (stream, k) => {
          let sequence = 0;
          for await (const chunk of stream) {
            assert.strictEqual(chunk[0], sequence++ % 251, `stream ${k} out of order (round ${round})`);
            for (let wait = random(3); wait > 0; wait--) await turn();
          }
          assert.strictEqual(sequence, plans[k].length, `stream ${k} was not delivered whole (round ${round})`);
        });
        pump();
        // Each is ended once it is all here; a chunk may still be waiting.
        const ends = streams.map(async (stream) => {
          await waitFor(() => stream.bytesReceived === stream.size, `a stream was never sent whole (round ${round})`);
          await stream.end();
        });
        await Promise.all([...readers, ...ends]);
        assert.deepStrictEqual([ledger.readers, ledger.unread, ledger.waiting.size], [0, 0, 0]);
        // Half the cap for what is read, and a chunk for each stream.
        assert.ok(peak <= cap / 2 + count * largest, `${peak} bytes were queued under a cap of ${cap}`);
      }
    });

    it('should refuse a chunk for a stream nobody reads by everything the connection has queued', async () => {
      // Room for a thousand bytes in three chunks.
      const cap = 1000 + 3 * CHUNK_COST;
      const { ledger, open } = streamsOf(cap);
      const streams = new Map();
      const read = open('read');
      const unread = open('unread');
      streams.set('read', read).set('unread', unread);
      await read.push(new Uint8Array(1));
      await read.read();
      await read.push(new Uint8Array(600));
      await unread.push(new Uint8Array(300));
      assert.deepStrictEqual(counted(ledger), [600 + CHUNK_COST, 300 + CHUNK_COST]);
      // What its reader is behind by is counted: a hundred bytes fit, 101 do not.
      assert.strictEqual(overCap(streams, unread, 100, cap, true), null);
      assert.match(overCap(streams, unread, 101, cap, true), /nobody reads yet/);
      // A stream that is being read is never refused where its socket is paused for it.
      assert.strictEqual(overCap(streams, read, 10_000, cap, true), null);
    });
  });

  // A carrier `RpcServer.attach` binds — a WebRTC channel, a broker session —
  // has no socket to pause: what the peer sends arrives, whatever the reader does.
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

    answer(id) {
      for (const data of this.sent) {
        if (typeof data !== 'string') continue;
        const packet = JSON.parse(data);
        if (packet.id === id) return packet;
      }
      return undefined;
    }
  }

  // A readable whose reader fell a thousand chunks behind threw a plain error
  // for the chunk it could not take — a chunk push() had already counted. The
  // stream went on, short of bytes it had "received": its `end` passed the size
  // check and its reader waited for the dropped chunks for as long as the
  // connection lived. On uWebSockets.js a 100 MiB upload into a sink that
  // stalled once was read to 75.2 MiB and never answered.
  it('should fail the stream when a reader falls too far behind; nothing is dropped in silence', async (t) => {
    // Thirty-three are queued, a thousand wait behind them, and the chunk
    // after those fails the stream: the default of a readable whose feeder
    // set no limit on the wait (maxWaiting).
    const chunks = 2600;
    const readable = new WrpcReadable('s', 'behind', chunks);
    const first = Uint8Array.of(1);
    await readable.push(first);
    assert.strictEqual(await readable.read(), first); // it has a reader, which now stalls
    const warned = [];
    t.mock.method(console, 'warn', (...args) => warned.push(args));
    const settle = (push) =>
      push.then(
        () => null,
        (error) => error,
      );
    const pushes = [];
    for (let i = 1; i < chunks; i++) pushes.push(settle(readable.push(Uint8Array.of(1))));
    const outcomes = await Promise.all(pushes);
    // A chunk waiting for room is no leak: a line on the console for each was
    // a thousand lines a peer could have a server print.
    assert.deepStrictEqual(warned, []);
    const rejected = outcomes.filter((error) => error !== null);
    assert.strictEqual(rejected.length, 1, 'the stream fails once, for the chunk that went too far');
    assert.strictEqual(rejected[0], readable.error);
    assert.strictEqual(readable.error.code, 413);
    assert.deepStrictEqual([readable.streaming, readable.status, readable.queued], [false, 'terminated', 0]);
    // Its sender's end is not short of anything — and does not hang.
    await readable.end();
    // Its reader is told why, where it used to wait for the missing chunks.
    await assert.rejects(
      readable
        .read()
        .then((chunk) => assert.strictEqual(chunk, null))
        .then(async () => {
          for await (const chunk of readable) assert.fail(`read ${chunk.length} bytes of a failed stream`);
        }),
      (error) => error === readable.error,
    );
  });

  // A chunk used to wait for room here too, where nothing waits for its
  // push: sixteen hundred of them behind a sink that stalled once ran the
  // count to a thousand and failed an upload of 1.6 MiB under a cap of 64 —
  // what a 3.0.0 client, which keeps to no limit, sends in one burst.
  it('should store what ran ahead of a handler that stalled once, on a carrier with no socket to pause', async () => {
    let release;
    const stalled = new Promise((resolve) => {
      release = resolve;
    });
    const rpc = new RpcServer({
      logger: false,
      router: defineRouter({
        files: {
          store: procedure({
            access: 'public',
            handler: async (context, { id }) => {
              let stored = 0;
              for await (const chunk of context.client.getStream(id)) {
                stored += chunk.length;
                if (stored === chunk.length) await stalled; // the sink stalls once, then catches up
              }
              return stored;
            },
          }),
        },
      }),
    });
    const transport = new Attached();
    rpc.attach(transport, { session: {} });
    const chunks = 1600;
    transport.emit('packet', JSON.stringify({ type: 'stream', id: 'up', name: 'big', size: chunks * KIB }));
    transport.emit('packet', JSON.stringify({ type: 'call', id: 'c', method: 'files/store', args: { id: 'up' } }));
    for (let i = 0; i < chunks; i++) {
      transport.emit('chunk', chunkEncode('up', new Uint8Array(KIB)));
      if (i % 100 === 99) await new Promise((resolve) => setImmediate(resolve));
    }
    transport.emit('packet', JSON.stringify({ type: 'stream', id: 'up', status: 'end' }));
    release();
    await waitFor(() => transport.answer('c'), 'the handler of a stream that ran ahead of it was never answered');
    assert.deepStrictEqual(transport.answer('c').result, chunks * KIB);
    // Nothing was said on the stream's id: it arrived, and was read.
    const told = transport.sent.filter((data) => typeof data === 'string' && JSON.parse(data).id === 'up');
    assert.deepStrictEqual(told, []);
    transport.close();
    await rpc.close();
  });

  // `maxStreamBuffer` counted the streams nobody reads. One that HAS a reader
  // was left to its high-water mark — which holds the sender back only where
  // the carrier can be paused. Over `attach()` (and on uWebSockets.js) a
  // handler that read one chunk and stalled held 116 MiB past a 64 MiB cap.
  it('should hold a reader that is behind to maxStreamBuffer on a carrier with no socket to pause', async () => {
    let reading;
    const started = new Promise((resolve) => {
      reading = resolve;
    });
    const rpc = new RpcServer({
      logger: false,
      maxStreamBuffer: 1 * MIB,
      router: defineRouter({
        files: {
          stall: procedure({
            access: 'public',
            handler: async (context, { id }) => {
              const stream = context.client.getStream(id);
              await stream.read();
              reading(stream);
              await new Promise(() => {}); // one chunk, and the sink never comes back
            },
          }),
        },
      }),
    });
    const transport = new Attached();
    const peer = rpc.attach(transport, { session: {} });
    assert.strictEqual(peer.paced, false);
    transport.emit('packet', JSON.stringify({ type: 'stream', id: 'up', name: 'big', size: 64 * MIB }));
    transport.emit('chunk', chunkEncode('up', new Uint8Array(64 * KIB)));
    transport.emit('packet', JSON.stringify({ type: 'call', id: 'c', method: 'files/stall', args: { id: 'up' } }));
    const stream = await started;
    let sent = 0;
    while (stream.streaming && sent < 200) {
      transport.emit('chunk', chunkEncode('up', new Uint8Array(64 * KIB)));
      sent++;
    }
    // Refused once what its reader is behind by passed a megabyte: some
    // sixteen chunks of 64 KiB, not the thousand its queue would have taken.
    assert.ok(sent <= 40, `${sent} chunks of 64 KiB were taken under a 1 MiB cap`);
    assert.deepStrictEqual([stream.error.code, stream.queued], [413, 0]);
    assert.match(stream.error.message, /too far ahead of its reader/);
    assert.strictEqual(transport.answer('up').error.code, 413);
    transport.close();
    await rpc.close();
  });

  // The terminate of a stream was awaited before the stream was forgotten, and
  // the packet behind it is dispatched in the same turn: at `maxStreams` a
  // sender that gave one stream up to open another was answered 429 for a
  // slot it had just freed. A sender told to stop does exactly that.
  it('should free the slot of a terminate for the announcement right behind it', async (t) => {
    const { url } = await bootServer(t, { router: router(), maxStreams: 2 });
    const peer = await rawPeer(t, url);
    peer.announce('one', 10);
    peer.announce('two', 10);
    await peer.settle();
    // Two frames written back to back.
    peer.end('one', 'terminate');
    peer.announce('three', 10);
    await peer.settle();
    assert.strictEqual(peer.answer('three'), undefined, 'the slot a terminate freed was still counted');
    peer.call('h', 'files/held');
    await waitFor(() => peer.answer('h'), 'held');
    assert.deepStrictEqual(
      peer.answer('h').result.map((stream) => stream.id),
      ['two', 'three'],
    );
  });
});
