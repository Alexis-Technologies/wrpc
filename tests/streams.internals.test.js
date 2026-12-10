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

  it('should grow the high water mark in checkStreamLimits under listener pressure', async () => {
    const readable = new WrpcReadable('id', 'name', 100, { highWaterMark: 1 });
    await readable.push(Buffer.from('0'));
    assert.strictEqual((await readable.read()).toString(), '0'); // attach a consumer
    await readable.push(Buffer.from('a'));
    await readable.push(Buffer.from('b'));

    // 10 concurrent stalled pushes fill PULL_EVENT's listener count to the
    // MAX_LISTENERS(10) threshold that checkStreamLimits watches for.
    const stalled = [];
    for (let i = 0; i < 10; i++) {
      stalled.push(readable.push(Buffer.from(String(i))));
    }
    await new Promise((resolve) => setImmediate(resolve));

    // An 11th waiter trips checkStreamLimits' threshold (raising highWaterMark)
    // and stalls like the others. It prints nothing: a chunk waiting for room
    // is bounded by the readable itself, and the Emitter's leak warning was a
    // console line per waiting chunk — a peer's to print.
    const warnings = [];
    const originalWarn = globalThis.console.warn;
    globalThis.console.warn = (message) => warnings.push(message);
    const eleventh = readable.push(Buffer.from('x'));
    await new Promise((resolve) => setImmediate(resolve));
    globalThis.console.warn = originalWarn;

    assert.strictEqual(readable.highWaterMark, 2);
    assert.deepStrictEqual(warnings, []);

    for (let i = 0; i < 13; i++) await readable.read();
    await Promise.all([...stalled, eleventh]);
  });
});
