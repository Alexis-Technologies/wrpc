'use strict';

// The published 3.0.0 and this tree, talking to each other for real. 3.0.0
// is the peer the 2.0.1 suite cannot be: it knows `cancel` and not `pace`,
// its worker proxy answers every ping at once and alike, and it is what a
// tab that loaded its bundle a release ago runs — beside a worker, or
// behind one, of this release. Every case is a sentence of
// protocol.md#changes-since-1-0 about "an older end", run against the
// package that shipped.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { next, last, boot, connect, sip } = require('./peers.js');
const { waitFor } = require('../helpers/wait.js');

const skip = last ? false : 'wrpc-v3 (the published 3.0.0) is not installed';

const PAIRS = last
  ? [
      { name: '3.0.0 client → this server', server: next, client: last },
      { name: 'this client → 3.0.0 server', server: last, client: next },
    ]
  : [];

const MIB = 1024 * 1024;

// A worker as a page sees one, in this process: `self` is what the proxy
// listens on, and a page's postMessage reaches it. One at a time — `self`
// is a global.
const workerOf = (t, lib, url) => {
  const listeners = [];
  const saved = globalThis.self;
  globalThis.self = {
    addEventListener: (type, listener) => listeners.push({ type, listener }),
    location: { protocol: 'http:', host: '127.0.0.1' },
  };
  const proxy = new lib.WrpcClientProxy({ url, logger: false });
  t.after(() => {
    proxy.close();
    if (saved === undefined) delete globalThis.self;
    else globalThis.self = saved;
  });
  const postMessage = (data, transfer = []) => {
    for (const { type, listener } of listeners) if (type === 'message') listener({ data, ports: transfer });
  };
  return { postMessage };
};

// A megabyte past the worker's last answer a page of this tree waits for
// the next one: an upload of four is three rounds of it.
const roundTrip = async (client, size) => {
  const upload = client.createStream('up.bin', size);
  const received = client.api.echo.upload({ id: upload.id });
  if (typeof upload.writeAll === 'function') await upload.writeAll(new Uint8Array(size));
  else upload.write(new Uint8Array(size));
  upload.end();
  assert.deepStrictEqual(await received, { name: 'up.bin', size });
  const readable = client.getStream(await client.api.echo.download({ size, pieces: 4 }));
  let downloaded = 0;
  for await (const chunk of readable) downloaded += chunk.length;
  assert.strictEqual(downloaded, size);
};

describe('interop with the published 3.0.0', () => {
  it('should resolve the alias to the published 3.0.0', { skip }, () => {
    assert.strictEqual(require('wrpc-v3/package.json').version, '3.0.0');
    assert.notStrictEqual(last.WrpcClient, next.WrpcClient, 'two packages, not one module twice');
    // It listens for its receiver's word, and has never heard of a limit.
    assert.strictEqual(typeof last.WrpcWritable.prototype.cancel, 'function');
    assert.strictEqual(last.WrpcWritable.prototype.pace, undefined);
    assert.strictEqual(typeof next.WrpcWritable.prototype.pace, 'function');
  });

  for (const pair of PAIRS) {
    it(`should carry a stream each way, say no limit and hear none — ${pair.name}`, { skip }, async (t) => {
      const paced = t.mock.method(next.WrpcWritable.prototype, 'pace');
      const { ws } = await boot(t, pair.server);
      const client = await connect(t, pair.client, ws);
      const escalated = [];
      client.on('error', (error) => escalated.push(error));
      await roundTrip(client, 4 * MIB);
      // A round trip later nothing more is on its way.
      assert.deepStrictEqual(await client.api.echo.say({ at: 9 }), { at: 9 });
      assert.strictEqual(paced.mock.callCount(), 0, 'a limit was said on a pairing with an older peer');
      assert.deepStrictEqual(escalated, []);
    });

    // 3.0.0 knows `cancel`: unlike 2.0.1 it is told when its reader's end lets go.
    it(`should tell a sender that its reader let go — ${pair.name}`, { skip }, async (t) => {
      const { ws } = await boot(t, pair.server);
      const client = await connect(t, pair.client, ws);
      const escalated = [];
      client.on('error', (error) => escalated.push(error));
      const upload = client.createStream('refused.bin', MIB);
      upload.write(new Uint8Array(16 * 1024));
      assert.strictEqual(await client.api.echo.refuse({ id: upload.id }), true);
      await waitFor(() => upload.closed, 'a sender that listens was never told its reader let go');
      assert.strictEqual(upload.error.code, 499);
      assert.deepStrictEqual(escalated, []);
    });
  }

  // A release that asks for no limit sends a download in one burst, and
  // nothing on a client holds it back. This tree made every chunk past the
  // mark wait for room all the same — a wait that held nobody — and failed
  // the stream at the thousandth: 8 MiB read a chunk a turn ended in a 413
  // at its second megabyte. And 3.0.0 itself, like every release before
  // this one, let the chunk behind the eleventh waiting one in ahead of
  // them: the same download "arrived", its chunks out of order.
  it('should read a download of the published 3.0.0 to its end and in order, a chunk a turn', { skip }, async (t) => {
    const { ws } = await boot(t, last);
    const client = await connect(t, next, ws);
    const escalated = [];
    client.on('error', (error) => escalated.push(error));
    const inOrder = (pieces) => Array.from({ length: pieces }, (_, i) => i + 1);
    // Chunks of 64 KiB run past the mark in bytes, chunks of 4 KiB in count.
    assert.deepStrictEqual(await sip(client, 8 * MIB, 128), inOrder(128));
    assert.deepStrictEqual(await sip(client, 800 * 1024, 200), inOrder(200));
    assert.deepStrictEqual(escalated, []);
  });

  // A worker shared by tabs that loaded their bundle a release apart: the one
  // place two releases of this package meet inside one deployment.
  describe('a page and a worker a release apart', () => {
    // The worker says nothing of limits in its first pong, so the page asks
    // for none; its pacing ping is answered at once, by a pong like any
    // other — and so is its heartbeat, which this release keeps with a worker.
    it('should carry a page of this tree behind a worker of 3.0.0', { skip }, async (t) => {
      const paced = t.mock.method(next.WrpcWritable.prototype, 'pace');
      const { ws } = await boot(t, next);
      const worker = workerOf(t, last, ws);
      const page = await connect(t, next, 'ws://page.test', { worker, heartbeat: { interval: 10, timeout: 2000 } });
      const escalated = [];
      let timeouts = 0;
      page.on('error', (error) => escalated.push(error));
      page.on('heartbeat-timeout', () => timeouts++);
      assert.strictEqual(page.pacing, false, 'a worker of 3.0.0 was taken for one that carries limits');
      await roundTrip(page, 4 * MIB);
      assert.deepStrictEqual(await page.api.echo.say({ at: 9 }), { at: 9 });
      assert.deepStrictEqual([paced.mock.callCount(), timeouts, page.active], [0, 0, true]);
      assert.deepStrictEqual(escalated, []);
    });

    // Behind such a worker the page asks for no limit, so the server keeps
    // to none: the same burst, into the same reader.
    it('should read a download in order behind a worker of 3.0.0, a chunk a turn', { skip }, async (t) => {
      const { ws } = await boot(t, next);
      const worker = workerOf(t, last, ws);
      const page = await connect(t, next, 'ws://page.test', { worker });
      const escalated = [];
      page.on('error', (error) => escalated.push(error));
      assert.deepStrictEqual(
        await sip(page, 8 * MIB, 128),
        Array.from({ length: 128 }, (_, i) => i + 1),
      );
      assert.deepStrictEqual(escalated, []);
    });

    // The page sends no pacing ping, asks for no limit and says none: the
    // worker's first pong says `pace`, which it does not read.
    it('should carry a page of 3.0.0 behind a worker of this tree', { skip }, async (t) => {
      const paced = t.mock.method(next.WrpcWritable.prototype, 'pace');
      const { ws } = await boot(t, next);
      const worker = workerOf(t, next, ws);
      const page = await connect(t, last, 'ws://page.test', { worker });
      const escalated = [];
      page.on('error', (error) => escalated.push(error));
      await roundTrip(page, 4 * MIB);
      assert.deepStrictEqual(await page.api.echo.say({ at: 9 }), { at: 9 });
      assert.strictEqual(paced.mock.callCount(), 0, 'a page of 3.0.0 was said a limit');
      assert.deepStrictEqual(escalated, []);
    });
  });
});
