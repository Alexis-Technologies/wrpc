'use strict';

// The sending half of a binary stream: what a writer is told, and what it
// is not allowed to say. Each test below failed before the fix it names.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const timers = require('node:timers/promises');

const { defineRouter, procedure } = require('../index.js');
const { bootServer, connectClient, waitFor } = require('./helpers/server.js');
const { recorder } = require('./helpers/recorder.js');
const { KIB, bytes, outcome, drain } = require('./helpers/streams.js');

const fixture = () => {
  const router = defineRouter({
    files: {
      ping: procedure({ access: 'public', handler: async () => 'pong' }),
      refuse: procedure({
        access: 'public',
        handler: async (context, { id }) => {
          await context.client.getStream(id).terminate('Quota exceeded', 413);
          return 'refused';
        },
      }),
      hangUp: procedure({ access: 'public', handler: async (context) => void context.client.close() }),
    },
  });
  return { router };
};

// A Blob-shaped source whose last read comes a while after its last chunk:
// a file read from disk, a body from the network.
const lagging = (size, gap, name = 'report.pdf') => ({
  name,
  size,
  stream: () =>
    (async function* source() {
      yield bytes(size / 2);
      await timers.setTimeout(gap);
    })(),
});

describe('upload()', () => {
  // upload() looked at `closed` after each write — and not after the wait for
  // the source's end, in which the server's refusal had arrived. `end()` on a
  // closed stream is a no-op: the upload RESOLVED, no 'error' was raised, and
  // the reason the server gave was on a writable nobody looked at again.
  it('should reject with a refusal that arrived while its source was ending', async (t) => {
    const { router } = fixture();
    const { url } = await bootServer(t, { router });
    const client = await connectClient(t, url);
    const escalated = [];
    client.on('error', (error) => escalated.push(error));
    await client.load('files');
    const { id, upload } = client.createBlobUploader(lagging(128 * KIB, 150));
    const uploading = outcome(upload(), 2000);
    assert.strictEqual(await client.api.files.refuse({ id }), 'refused');
    const { status, error } = await uploading;
    assert.strictEqual(status, 'rejected', 'an upload its server refused resolved');
    assert.deepStrictEqual([error.code, error.message], [413, 'Quota exceeded']);
    assert.deepStrictEqual(escalated, []);
  });

  it('should reject when the connection closes while its source is ending', async (t) => {
    const { router } = fixture();
    const { url } = await bootServer(t, { router });
    const client = await connectClient(t, url);
    client.on('error', () => {});
    await client.load('files');
    const { upload } = client.createBlobUploader(lagging(128 * KIB, 150));
    const uploading = outcome(upload(), 2000);
    await client.api.files.ping({});
    client.api.files.hangUp({}).catch(() => {});
    await waitFor(() => !client.active, 'the connection closed');
    const { status, error } = await uploading;
    assert.strictEqual(status, 'rejected', 'an upload cut by its connection resolved');
    assert.strictEqual(error.code, 503);
  });
});

describe('writeAll()', () => {
  // writeAll() took whatever it was handed. An ArrayBuffer or a DataView has
  // no `length`: nothing was written and the answer was `true`. A chunkSize
  // of zero never advanced: empty chunks, synchronously, until the process
  // ran out of memory.
  it('should refuse what it cannot write, instead of writing nothing or forever', async (t) => {
    const { router } = fixture();
    const { url } = await bootServer(t, { router });
    const client = await connectClient(t, url);
    await client.load('files');
    const writable = client.createStream('checked.bin', 8);
    const wrong = { name: 'ArgumentError', code: 'ALX_ERR_ARGUMENT', message: 'writeAll: data must be a Uint8Array' };
    await assert.rejects(writable.writeAll(new ArrayBuffer(8)), wrong);
    await assert.rejects(writable.writeAll(new DataView(new ArrayBuffer(8))), wrong);
    await assert.rejects(writable.writeAll('12345678'), wrong);
    const size = {
      name: 'ArgumentError',
      code: 'ALX_ERR_ARGUMENT',
      message: 'writeAll: chunkSize must be a positive integer of bytes',
    };
    for (const chunkSize of [0, -1, 1.5, '4', NaN]) await assert.rejects(writable.writeAll(bytes(8), chunkSize), size);
    // A Buffer is a Uint8Array, and the default piece is still there.
    assert.strictEqual(await writable.writeAll(Buffer.alloc(4)), true);
    assert.strictEqual(await writable.writeAll(bytes(4), 1), true);
    writable.end();
  });
});

// `maxStreams` counts what the PEER announces. What this end opens was
// counted by nothing: a handler that answers a call with a download holds a
// writable, and whatever feeds it, for as long as its receiver likes — a
// receiver that takes no byte and repeats its limit keeps it for
// `streamHoldTimeout` — and a peer that calls it in a loop decides how many.
describe('maxOutboundStreams: the streams one connection sends', () => {
  // Downloads a handler opens and leaves open, to be ended by the test.
  const downloads = () => {
    const open = new Map();
    const router = defineRouter({
      files: {
        ping: procedure({ access: 'public', handler: async () => 'pong' }),
        open: procedure({
          access: 'public',
          handler: async (context) => {
            const stream = context.client.createStream('down.bin', 8);
            open.set(stream.id, stream);
            return stream.id;
          },
        }),
        count: procedure({ access: 'public', handler: async () => open.size }),
      },
    });
    return { router, open };
  };

  it('should refuse the stream a handler opens past maxOutboundStreams with 429, as the answer of its call', async (t) => {
    const { router, open } = downloads();
    const { url } = await bootServer(t, { router, maxOutboundStreams: 3 });
    const client = await connectClient(t, url);
    await client.load('files');
    const ids = [];
    for (let i = 0; i < 3; i++) ids.push(await client.api.files.open({}));
    await assert.rejects(client.api.files.open({}), { code: 429, message: 'Too many open streams' });
    // Nothing was announced, and nothing is kept, for the one that was refused.
    assert.strictEqual(open.size, 3);
    assert.throws(() => client.getStream('none'), /not initialized/);
    assert.strictEqual(await client.api.files.ping({}), 'pong');
  });

  it('should give the slot back when a stream ends, is let go of by its reader, or is terminated', async (t) => {
    const { router, open } = downloads();
    const { url } = await bootServer(t, { router, maxOutboundStreams: 3 });
    const client = await connectClient(t, url);
    await client.load('files');
    const ids = [];
    for (let i = 0; i < 3; i++) ids.push(await client.api.files.open({}));
    await assert.rejects(client.api.files.open({}), { code: 429 });
    // Ended by its writer, and read.
    open.get(ids[0]).write(bytes(8));
    open.get(ids[0]).end();
    assert.strictEqual(await drain(client.getStream(ids[0])), 8);
    // Let go of by its reader.
    await client.getStream(ids[1]).terminate();
    await waitFor(() => open.get(ids[1]).closed, 'the writer never heard that its reader let go');
    // Given up by its writer.
    open.get(ids[2]).terminate();
    for (let i = 0; i < 3; i++) await client.api.files.open({});
    await assert.rejects(client.api.files.open({}), { code: 429 });
  });

  it('should give every slot back with the connection', async (t) => {
    const { router, open } = downloads();
    const { url } = await bootServer(t, { router, maxOutboundStreams: 2 });
    const first = await connectClient(t, url);
    await first.load('files');
    await first.api.files.open({});
    await first.api.files.open({});
    // Counted for each connection, not for the server.
    const second = await connectClient(t, url);
    await second.load('files');
    await second.api.files.open({});
    await second.api.files.open({});
    await assert.rejects(second.api.files.open({}), { code: 429 });
    first.close();
    await waitFor(
      () => Array.from(open.values()).filter((stream) => stream.closed).length === 2,
      'the streams of a closed connection',
    );
  });

  // A refused call is the caller's to drive in a loop: one warning, then
  // debug — where every one of them was an error with a stack.
  it('should say it at debug as it is refused, and not write an error with a stack for every call', async (t) => {
    const { router } = downloads();
    const log = recorder();
    const { url } = await bootServer(t, { router, maxOutboundStreams: 1, logger: log.writer });
    const client = await connectClient(t, url);
    await client.load('files');
    await client.api.files.open({});
    for (let i = 0; i < 5; i++) await assert.rejects(client.api.files.open({}), { code: 429 });
    const refused = log.all('stream.capacity');
    assert.strictEqual(refused.length, 5);
    for (const line of refused) {
      assert.deepStrictEqual([line.level, line.code, line.max, line.direction], ['debug', 429, 1, 'send']);
    }
    // The call's own line: a warning for the first on this server, debug for
    // the ones behind it.
    assert.deepStrictEqual(
      log.all('rpc.error').map((line) => [line.level, line.code]),
      [
        ['warn', 429],
        ['debug', 429],
        ['debug', 429],
        ['debug', 429],
        ['debug', 429],
      ],
    );
    assert.strictEqual(log.entries.filter((line) => line.level === 'error').length, 0);
  });

  it("should lift the cap under Infinity, and open as many of its own as of its peer's unless said", async (t) => {
    const { router, open } = downloads();
    const { url } = await bootServer(t, { router, maxOutboundStreams: Infinity });
    const client = await connectClient(t, url, { maxStreams: Infinity });
    await client.load('files');
    for (let i = 0; i < 300; i++) await client.api.files.open({});
    assert.strictEqual(open.size, 300);
    const defaults = await bootServer(t, { router: downloads().router });
    const other = await connectClient(t, defaults.url, { maxStreams: Infinity });
    await other.load('files');
    for (let i = 0; i < 256; i++) await other.api.files.open({});
    await assert.rejects(other.api.files.open({}), { code: 429 });
  });

  it('should throw 429 from createStream and createBlobUploader on a client, and announce nothing', async (t) => {
    const { router } = downloads();
    const { url } = await bootServer(t, { router });
    const log = recorder();
    const client = await connectClient(t, url, { maxOutboundStreams: 2, logger: log.writer });
    const escalated = [];
    client.on('error', (error) => escalated.push(error));
    await client.load('files');
    const held = [client.createStream('a', 8), client.createStream('b', 8)];
    const refusal = { name: 'WrpcError', code: 429, message: 'Too many open streams' };
    assert.throws(() => client.createStream('c', 8), refusal);
    assert.throws(() => client.createBlobUploader(new Blob([bytes(8)])), refusal);
    assert.deepStrictEqual(
      log.all('stream.capacity').map((line) => [line.level, line.direction, line.max]),
      [
        ['debug', 'send', 2],
        ['debug', 'send', 2],
      ],
    );
    // A slot is back as soon as a stream is ended.
    held[0].write(bytes(8));
    held[0].end();
    client.createStream('c', 8).terminate();
    held[1].terminate();
    await client.api.files.ping({});
    assert.deepStrictEqual(escalated, []);
  });

  it('should refuse every stream under 0', async (t) => {
    const { router } = downloads();
    const { url } = await bootServer(t, { router, maxOutboundStreams: 0 });
    const client = await connectClient(t, url, { maxOutboundStreams: 0 });
    await client.load('files');
    await assert.rejects(client.api.files.open({}), { code: 429 });
    assert.throws(() => client.createStream('a', 8), { code: 429 });
  });
});

describe('createStream()', () => {
  // createStream() was checked on one end only, and there with a plain Error
  // (next to a TypeError two lines below it) and a name that could be a
  // number. A client checked nothing: it announced whatever it was given and
  // was closed by the server's 400 a round trip later — a mistake in a program
  // told through the network.
  it('should refuse a name or a size that is none, on both ends, where the mistake is made', async (t) => {
    const router = defineRouter({
      files: {
        ping: procedure({ access: 'public', handler: async () => 'pong' }),
        make: procedure({
          access: 'public',
          handler: async (context, { name, size }) => {
            try {
              context.client.createStream(name, size).terminate();
              return 'created';
            } catch (error) {
              return `${error.name}: ${error.message}`;
            }
          },
        }),
      },
    });
    const { url } = await bootServer(t, { router });
    const client = await connectClient(t, url);
    const escalated = [];
    client.on('error', (error) => escalated.push(error));
    await client.load('files');
    const nameError = 'ArgumentError: createStream: name must be a non-empty string';
    const sizeError = 'ArgumentError: createStream: size must be a non-negative integer of bytes';
    const cases = [
      ['x', -1, sizeError],
      ['x', '10', sizeError],
      ['x', 1.5, sizeError],
      ['x', undefined, sizeError],
      [undefined, 10, nameError],
      ['', 10, nameError],
      [42, 10, nameError],
    ];
    for (const [name, size, expected] of cases) {
      // A client throws at once — and announces nothing.
      assert.throws(
        () => client.createStream(name, size),
        (error) => `${error.name}: ${error.message}` === expected,
        `client.createStream(${JSON.stringify(name)}, ${JSON.stringify(size)})`,
      );
      // A server-side Client throws the same thing.
      assert.strictEqual(await client.api.files.make({ name, size }), expected);
    }
    assert.strictEqual(await client.api.files.make({ name: 'fine', size: 0 }), 'created');
    await client.api.files.ping({});
    assert.deepStrictEqual(escalated, [], 'a refused createStream still reached the server');
    // A Blob has no name: its uploader gives it one.
    const { upload } = client.createBlobUploader(new Blob([bytes(4)]));
    await upload();
  });
});
