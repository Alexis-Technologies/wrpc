'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { Writable } = require('node:stream');

const { Emitter } = require('../src/utils.js');
const { WrpcReadable, WrpcWritable } = require('../src/streams.js');
const { waitFor } = require('./helpers/wait.js');

// A sink as pipe() needs one: write(), end(), once() and off() — what a node
// Writable and a WrpcWritable have in common.
class FakeSink extends Emitter {
  chunks = [];
  ended = false;

  write(chunk) {
    this.chunks.push(Buffer.from(chunk));
    return true;
  }

  end() {
    this.ended = true;
    queueMicrotask(() => this.emit('close'));
  }
}

describe('WrpcReadable internals', () => {
  it('should drain into a writable-like sink through finalize/pipe', async () => {
    const readable = new WrpcReadable('id', 'name', 6);
    const sink = new FakeSink();
    const piped = readable.pipe(sink);
    assert.strictEqual(piped, sink);

    await readable.push(Buffer.from('abc'));
    await readable.push(Buffer.from('def'));
    await readable.close();

    await new Promise((resolve) => sink.once('close', resolve));
    await new Promise((resolve) => setImmediate(resolve));

    assert.strictEqual(Buffer.concat(sink.chunks).toString(), 'abcdef');
    assert.strictEqual(sink.ended, true);
    assert.strictEqual(readable.status, 'closed');
  });

  it('should wait for drain in finalize when the sink reports backpressure', async () => {
    const readable = new WrpcReadable('id', 'name', 3);
    const sink = new FakeSink();
    sink.write = (chunk) => {
      sink.chunks.push(Buffer.from(chunk));
      return false; // signal backpressure on every write
    };

    readable.pipe(sink);
    const pushed = readable.push(Buffer.from('abc'));
    await new Promise((resolve) => setImmediate(resolve));
    sink.emit('drain');
    await pushed;
    await readable.close();
    await new Promise((resolve) => setImmediate(resolve));

    assert.strictEqual(Buffer.concat(sink.chunks).toString(), 'abc');
  });

  // The documented pipe: `readable.pipe(fs.createWriteStream(path))`. A node
  // Writable has no waitEvent(), which is what finalize() waited with — so
  // the first write a slow sink answered false to ended the pipe with a
  // TypeError, one buffer of the upload stored and the rest dropped.
  // A sink that goes away while its 'drain' is waited for will never say
  // it: the wait ends at its 'close', and the stream is let go of.
  it('should stop waiting for the drain of a sink that closed instead, and let go of the stream', async () => {
    const readable = new WrpcReadable('id', 'file', 4096);
    const errors = [];
    readable.on('error', (error) => errors.push(error));
    const sink = new Writable({
      highWaterMark: 1,
      write() {}, // never calls back: it answers false and never drains
    });
    sink.on('error', () => {});
    readable.pipe(sink);
    await readable.push(new Uint8Array(1024));
    await waitFor(() => sink.writableNeedDrain, 'the sink never pushed back');
    sink.destroy();
    await waitFor(() => sink.closed, 'the sink was never closed');
    await readable.push(new Uint8Array(1024));
    await waitFor(() => readable.status === 'terminated', 'a pipe waited for the drain of a sink that was gone');
    assert.deepStrictEqual(errors, []);
  });

  // 'close' is said once: a sink that is closed by the time its end() is
  // through was waited on for good.
  it('should not wait for the close of a sink that closed at its end()', async () => {
    const readable = new WrpcReadable('id', 'file', 1024);
    let stored = 0;
    const sink = new Writable({
      write(chunk, encoding, callback) {
        stored += chunk.length;
        callback();
      },
    });
    const end = sink.end.bind(sink);
    // Closed before end() returns: nothing is left to announce it.
    sink.end = () => {
      end();
      sink.destroy();
      Object.defineProperty(sink, 'closed', { value: true });
      sink.removeAllListeners('close');
    };
    sink.on('error', () => {});
    readable.pipe(sink);
    await readable.push(new Uint8Array(1024));
    await readable.end();
    await waitFor(() => readable.status === 'closed', 'a pipe waited for a close that was already said');
    assert.strictEqual(stored, 1024);
  });

  it('should pipe every byte into a node Writable that answers false, and wait for its close', async () => {
    const size = 8 * 1024;
    const readable = new WrpcReadable('id', 'file', size);
    const errors = [];
    readable.on('error', (error) => errors.push(error));
    let stored = 0;
    let falses = 0;
    const sink = new Writable({
      highWaterMark: 1024,
      write(chunk, encoding, callback) {
        stored += chunk.length;
        setImmediate(callback); // a slow disk
      },
    });
    const write = sink.write.bind(sink);
    sink.write = (chunk) => {
      const accepted = write(chunk);
      if (!accepted) falses++;
      return accepted;
    };
    readable.pipe(sink);
    for (let i = 0; i < 8; i++) await readable.push(new Uint8Array(1024));
    await readable.end();
    // The readable is over once its reader has the last byte; the sink is,
    // once that byte is on the disk and the file closed.
    await waitFor(() => sink.closed, 'the sink was never closed');
    assert.deepStrictEqual(errors, []);
    assert.strictEqual(stored, size);
    assert.ok(falses > 0, 'the sink never pushed back');
    assert.strictEqual(readable.status, 'closed');
  });

  // A relay: what one peer uploads goes out as a stream to another. A
  // WrpcWritable has neither waitEvent() nor removeListener(), and announces
  // 'close' for its transport only — the pipe threw, or waited for the
  // connection to go.
  it('should pipe into a WrpcWritable, wait out its drain, and finish at its end()', async () => {
    class Carrier extends Emitter {
      sent = [];
      accepts = false;
      send(packet) {
        this.sent.push(packet);
      }
      write(chunk) {
        this.sent.push(chunk);
        return this.accepts;
      }
    }
    const carrier = new Carrier();
    const sink = new WrpcWritable('out', 'relayed', 3 * 1024, carrier);
    const readable = new WrpcReadable('in', 'upload', 3 * 1024);
    const errors = [];
    readable.on('error', (error) => errors.push(error));
    readable.pipe(sink);
    await readable.push(new Uint8Array(1024));
    await new Promise((resolve) => setImmediate(resolve));
    // One chunk went, was answered false, and the pipe is parked on 'drain'.
    assert.strictEqual(carrier.sent.length, 2);
    carrier.accepts = true;
    await carrier.emit('drain');
    await readable.push(new Uint8Array(1024));
    await readable.push(new Uint8Array(1024));
    await readable.end();
    // The announcement, three chunks, the end.
    await waitFor(() => carrier.sent.length === 5, 'the relay never ended its stream');
    assert.deepStrictEqual(errors, []);
    assert.deepStrictEqual(carrier.sent[4], { type: 'stream', id: 'out', status: 'end' });
    assert.strictEqual(readable.status, 'closed');
  });

  it('should surface finalize() rejections in pipe as an error event', async () => {
    const readable = new WrpcReadable('id', 'name', 3);
    const sink = new FakeSink();
    sink.write = () => {
      throw new Error('sink exploded');
    };
    const errorPromise = new Promise((resolve) => readable.once('error', resolve));
    readable.pipe(sink);
    await readable.push(Buffer.from('abc'));
    const error = await errorPromise;
    assert.match(error.message, /sink exploded/);
  });

  it('should apply backpressure in push once a consumer attached and the high water mark is exceeded', async () => {
    const readable = new WrpcReadable('id', 'name', 10, { highWaterMark: 1 });
    // The high-water mark only applies after the first read: the consumer
    // attaches, and PULL_EVENTs become possible.
    await readable.push(Buffer.from('a'));
    assert.strictEqual((await readable.read()).toString(), 'a');

    await readable.push(Buffer.from('b'));
    await readable.push(Buffer.from('c'));

    let fourthResolved = false;
    const fourth = readable.push(Buffer.from('d')).then(() => (fourthResolved = true));

    await new Promise((resolve) => setImmediate(resolve));
    assert.strictEqual(fourthResolved, false);

    assert.strictEqual((await readable.read()).toString(), 'b');
    await fourth;
    assert.strictEqual(fourthResolved, true);
    assert.strictEqual((await readable.read()).toString(), 'c');
    assert.strictEqual((await readable.read()).toString(), 'd');
  });

  it('should buffer freely in push before any consumer attaches', async () => {
    // 70 bytes below, so a size they fit in: past it the stream fails.
    const readable = new WrpcReadable('id', 'name', 100, { highWaterMark: 1 });
    // No consumer yet: pushes far beyond the high-water mark must resolve
    // immediately — blocking here would deadlock the upload-then-call wire
    // pattern (chunks arrive before the call that starts the consumer).
    for (let i = 0; i < 40; i++) {
      await readable.push(Buffer.from(String(i)));
    }
    assert.strictEqual(readable.queue.length, 40);
    assert.strictEqual((await readable.read()).toString(), '0');
  });

  it('should mark the stream terminated on terminate without waiting for all bytes', async () => {
    const readable = new WrpcReadable('id', 'name', 1000);
    await readable.terminate();
    assert.strictEqual(readable.status, 'terminated');
    assert.strictEqual(readable.streaming, false);
  });

  // The wait for room. Chunks used to wait side by side, each on a listener
  // of its own and each with an answer of its own to "is there room": the
  // tests below are the ways that went wrong.
  const turn = () => new Promise((resolve) => setImmediate(resolve));
  const tagged = (length, tag) => {
    const chunk = new Uint8Array(length);
    chunk[0] = tag;
    return chunk;
  };
  // A readable with a reader that has taken one byte and stopped.
  const behind = async (size, options) => {
    const readable = new WrpcReadable('id', 'name', size, options);
    await readable.push(tagged(1, 255));
    readable.pull();
    return readable;
  };

  // Each waiting chunk was held to what the others had sent, its own length
  // taken off: a chunk of 64 KiB behind one of 1 KiB saw less in its way than
  // the one in front of it, and was let in first.
  it('should let chunks that wait in, in the order they came', async () => {
    const readable = await behind(64 * 1024 * 1024);
    for (let i = 0; i < 31; i++) await readable.push(tagged(64 * 1024, 0));
    await readable.push(tagged(65 * 1024, 0)); // 2 MiB and a kilobyte queued
    const pushes = [readable.push(tagged(1024, 1)), readable.push(tagged(64 * 1024, 2))];
    await turn();
    assert.strictEqual(readable.waiting, 2);
    const order = [];
    while (order.length < 2) {
      const chunk = readable.pull();
      if (chunk[0] !== 0) order.push(chunk[0]);
      await turn();
    }
    assert.deepStrictEqual(order, [1, 2]);
    await Promise.all(pushes);
    assert.strictEqual(readable.waiting, 0);
  });

  // Past ten waiting chunks each one more raised the mark, and the chunk
  // behind it found the queue under the mark and went straight in — ahead of
  // the eleven that waited. 2.0.1 and 3.0.0 gave a download read slower than
  // it was sent back whole and out of order.
  it('should keep the order of a burst nobody awaits, however far its reader is behind', async () => {
    const total = 600;
    const readable = await behind(total);
    const pushes = [];
    for (let i = 0; i < total - 1; i++) pushes.push(readable.push(Uint8Array.of(i % 251)));
    await turn();
    assert.strictEqual(readable.waiting, total - 1 - 33);
    const got = [];
    while (got.length < total - 1) {
      if (readable.queued > 0) got.push(readable.pull()[0]);
      else await turn();
    }
    assert.deepStrictEqual(
      got,
      Array.from({ length: total - 1 }, (_, i) => i % 251),
    );
    await Promise.all(pushes);
    assert.strictEqual(readable.highWaterMark, 32, "the mark is the reader's to set, and nothing raises it");
  });

  // Each of three waiting chunks of 1.5 MiB counted the other two — three
  // megabytes, past the mark — so none was let in on a queue its reader had
  // emptied: they waited for good, and the socket was paused under them.
  it('should let the head in once the queue is empty, however many wait', async () => {
    const mib = 1024 * 1024;
    const readable = await behind(64 * mib);
    await readable.push(new Uint8Array(mib));
    await readable.push(new Uint8Array(mib));
    await readable.push(new Uint8Array(1)); // a byte past the mark
    const pushes = [];
    for (let i = 0; i < 3; i++) pushes.push(readable.push(new Uint8Array(1.5 * mib)));
    await turn();
    assert.strictEqual(readable.waiting, 3);
    let read = 0;
    await waitFor(() => {
      while (readable.queued > 0) read += readable.pull().length;
      return readable.waiting === 0 && readable.queued === 0;
    }, 'chunks waited on a queue their reader had emptied');
    await Promise.all(pushes);
    assert.strictEqual(read, 2 * mib + 1 + 4.5 * mib);
  });

  // A chunk waiting for room is the stream's own: the Emitter's leak warning
  // was a console line per waiting chunk — a peer's to print.
  it('should print nothing however many chunks wait, and hand them over in order', async (t) => {
    const warned = [];
    t.mock.method(console, 'warn', (...args) => warned.push(args));
    const readable = await behind(100, { highWaterMark: 1 });
    const pushes = [];
    for (let i = 0; i < 40; i++) pushes.push(readable.push(Uint8Array.of(i)));
    await turn();
    assert.strictEqual(readable.waiting, 38);
    for (let i = 0; i < 40; i++) {
      assert.strictEqual((await readable.read())[0], i);
    }
    await Promise.all(pushes);
    assert.deepStrictEqual(warned, []);
  });

  // The chunk past the limit throws, once; the ones that waited wake to a
  // stream that is over. Each used to throw an error of its own, and a
  // server answered every one of them.
  it('should fail once, for the chunk past maxWaiting', async () => {
    const readable = await behind(5000, { highWaterMark: 1 });
    readable.maxWaiting = 100;
    const outcomes = [];
    for (let i = 0; i < 400; i++) {
      outcomes.push(
        readable.push(Uint8Array.of(1)).then(
          (taken) => (taken === undefined ? 'dropped' : 'taken'),
          (error) => error,
        ),
      );
    }
    const settled = await Promise.all(outcomes);
    const failures = settled.filter((outcome) => typeof outcome !== 'string');
    assert.strictEqual(failures.length, 1);
    assert.strictEqual(failures[0], readable.error);
    assert.strictEqual(readable.error.code, 413);
    assert.strictEqual(settled.filter((outcome) => outcome === 'taken').length, 2, 'what was queued before the wait');
    assert.deepStrictEqual([readable.streaming, readable.queued, readable.waiting], [false, 0, 0]);
  });

  it('should fail for no count where no limit was set on the wait', async () => {
    const readable = await behind(3000, { highWaterMark: 1 });
    readable.maxWaiting = Infinity;
    const pushes = [];
    for (let i = 0; i < 2500; i++) pushes.push(readable.push(Uint8Array.of(1)));
    await turn();
    assert.strictEqual(readable.waiting, 2498);
    assert.strictEqual(readable.error, null);
    let read = 0;
    while (read < 2500) read += (await readable.read()).length;
    await Promise.all(pushes);
  });

  // Where nothing waits for push() a parked chunk held nobody back: it was a
  // listener, and one more towards the count that failed the stream.
  it('should queue at once where the carrier cannot pause', async () => {
    const mib = 1024 * 1024;
    const readable = await behind(64 * mib);
    readable.maxWaiting = 0;
    for (let i = 0; i < 2000; i++) void readable.push(tagged(4096, i % 251));
    assert.deepStrictEqual([readable.queued, readable.waiting], [2000, 0]);
    for (let i = 0; i < 2000; i++) assert.strictEqual(readable.pull()[0], i % 251);
    assert.strictEqual(readable.error, null);
  });

  it('should drop the chunks that waited when the stream ends under them', async () => {
    const readable = await behind(100, { highWaterMark: 1 });
    const pushes = [];
    for (let i = 0; i < 10; i++) pushes.push(readable.push(Uint8Array.of(i)));
    await turn();
    assert.strictEqual(readable.waiting, 8);
    await readable.terminate();
    assert.deepStrictEqual(
      (await Promise.all(pushes)).map((taken) => taken !== undefined),
      [true, true, false, false, false, false, false, false, false, false],
    );
    assert.deepStrictEqual([readable.queued, readable.waiting], [0, 0]);
  });

  it('should leave a stream alone when checkStreamLimits is asked with nothing waiting', () => {
    const readable = new WrpcReadable('id', 'name', 10);
    readable.maxWaiting = 0;
    readable.checkStreamLimits();
    assert.strictEqual(readable.streaming, true);
  });
});
