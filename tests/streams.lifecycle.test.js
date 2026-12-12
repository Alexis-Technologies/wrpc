'use strict';

// A WrpcWritable watches its transport's 'close' so a disconnect mid-stream
// is noticed — and lets go of it once the stream is finished. Before, the
// listener stayed for the transport's whole life: a client that streamed N
// times held N 'close' listeners (and printed MaxListenersExceededWarning
// from the 11th), and the server-side Client also kept every writable in
// `streams`, where the 256th download locked the peer's uploads out with 429.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { Emitter } = require('../src/utils.js');
const { WrpcWritable } = require('../src/streams.js');
const { Client } = require('../src/rpc/client.js');
const { defineRouter, procedure } = require('../index.js');
const { bootServer, connectClient } = require('./helpers/server.js');

const ROUNDS = 12; // past the Emitter's default cap of 10

// The default cap on purpose — the one a WrpcClient has — so a leak also
// trips the warning the regression was found by.
class FakeTransport extends Emitter {
  connection = {};
  accept = true;
  sent = [];

  send(packet) {
    this.sent.push(packet);
  }

  write() {
    return this.accept;
  }
}

const leakWarnings = (t) => {
  const warn = t.mock.method(globalThis.console, 'warn', () => {});
  return () => warn.mock.calls.filter(({ arguments: [message] }) => /MaxListenersExceeded/.test(String(message)));
};

describe('stream lifecycle', () => {
  describe('WrpcWritable: a finished stream takes its close listener off the transport', () => {
    it('should leave no listener behind for ended and terminated streams', (sub) => {
      const warnings = leakWarnings(sub);
      const transport = new FakeTransport();
      for (let i = 0; i < ROUNDS; i++) {
        const stream = new WrpcWritable(`s${i}`, 'blob', 1, transport);
        assert.strictEqual(transport.listenerCount('close'), 1, 'armed while open');
        stream.write(new Uint8Array([i]));
        if (i % 2 === 0) stream.end();
        else stream.terminate();
        assert.strictEqual(transport.listenerCount('close'), 0, `stream ${i} let go`);
      }
      assert.deepStrictEqual(warnings(), []);
    });

    it('should still let an unfinished stream notice the disconnect', () => {
      const transport = new FakeTransport();
      for (let i = 0; i < ROUNDS; i++) new WrpcWritable(`done${i}`, 'blob', 1, transport).end();
      const open = new WrpcWritable('open', 'blob', 1, transport);
      let closes = 0;
      open.on('close', () => closes++);
      void transport.emit('close');
      assert.strictEqual(open.closed, true);
      assert.strictEqual(closes, 1);
      assert.strictEqual(open.write(new Uint8Array([1])), false);
    });

    it("should keep a stream ended while a 'drain' is owed until the drain releases it", () => {
      const transport = new FakeTransport();
      const stream = new WrpcWritable('s', 'blob', 2, transport);
      transport.accept = false;
      assert.strictEqual(stream.write(new Uint8Array([1])), false);
      stream.end();
      assert.strictEqual(transport.listenerCount('close'), 1, 'the close may still have a drain to release');
      let drained = 0;
      stream.on('drain', () => drained++);
      void transport.emit('drain');
      assert.strictEqual(drained, 1);
      assert.strictEqual(transport.listenerCount('close'), 0);
      assert.strictEqual(transport.listenerCount('drain'), 0);
    });

    it("should release a stream ended while a 'drain' is owed on a disconnect too", () => {
      const transport = new FakeTransport();
      const stream = new WrpcWritable('s', 'blob', 2, transport);
      transport.accept = false;
      stream.write(new Uint8Array([1]));
      stream.terminate();
      const events = [];
      stream.on('drain', () => events.push('drain'));
      stream.on('close', () => events.push('close'));
      void transport.emit('close');
      assert.deepStrictEqual(events, ['drain', 'close']);
      assert.strictEqual(stream.closed, true);
      assert.strictEqual(transport.listenerCount('close'), 0);
    });

    it('should still end cleanly on a transport with once() but no off()', () => {
      const sent = [];
      const transport = { send: (packet) => sent.push(packet), write: () => true, once: () => {} };
      const stream = new WrpcWritable('s', 'blob', 1, transport);
      assert.doesNotThrow(() => stream.end());
      assert.deepStrictEqual(sent.at(-1), { type: 'stream', id: 's', status: 'end' });
    });
  });

  // Each stream a transport held back parked its own once('drain') on it. On
  // a server transport that has no cap; a WrpcClient is an Emitter of ten —
  // the eleventh upload held back printed the warning, and a listener a
  // stream left behind outlived its close.
  describe("WrpcWritable: one 'drain' listener on the transport for every stream it holds back", () => {
    const held = (transport, count) => {
      const streams = [];
      for (let i = 0; i < count; i++) {
        const stream = new WrpcWritable(`s${i}`, 'blob', 4, transport);
        stream.drains = 0;
        stream.on('drain', () => stream.drains++);
        assert.strictEqual(stream.write(new Uint8Array([i])), false);
        streams.push(stream);
      }
      return streams;
    };

    it('should park every held stream behind one listener, and tell each of the drain once', (sub) => {
      const warnings = leakWarnings(sub);
      const transport = new FakeTransport();
      transport.accept = false;
      const streams = held(transport, ROUNDS);
      assert.strictEqual(transport.listenerCount('drain'), 1);
      assert.deepStrictEqual(warnings(), []);
      void transport.emit('drain');
      assert.deepStrictEqual(
        streams.map((stream) => stream.drains),
        new Array(ROUNDS).fill(1),
      );
      assert.strictEqual(transport.listenerCount('drain'), 0, 'nothing waits, so nothing listens');
    });

    it("should owe one 'drain' for however many writes were refused", () => {
      const transport = new FakeTransport();
      transport.accept = false;
      const [stream] = held(transport, 1);
      assert.strictEqual(stream.write(new Uint8Array([2])), false);
      assert.strictEqual(stream.write(new Uint8Array([3])), false);
      void transport.emit('drain');
      void transport.emit('drain');
      assert.strictEqual(stream.drains, 1);
    });

    it('should let a stream that is told of a drain be held back again in the same turn', () => {
      const transport = new FakeTransport();
      transport.accept = false;
      const [stream] = held(transport, 1);
      stream.once('drain', () => assert.strictEqual(stream.write(new Uint8Array([2])), false));
      void transport.emit('drain');
      assert.strictEqual(transport.listenerCount('drain'), 1, 'it waits again, in a hub of its own');
      void transport.emit('drain');
      assert.strictEqual(stream.drains, 2);
      assert.strictEqual(transport.listenerCount('drain'), 0);
    });

    it('should leave no drain listener behind when the transport closes under held streams', () => {
      const transport = new FakeTransport();
      transport.accept = false;
      const streams = held(transport, ROUNDS);
      void transport.emit('close');
      assert.ok(streams.every((stream) => stream.closed && stream.drains === 1));
      assert.strictEqual(transport.listenerCount('drain'), 0);
      assert.strictEqual(transport.listenerCount('close'), 0);
    });

    // A client between two connections throws from send(). The stream had
    // put itself in the registry and on the transport's close before it
    // announced itself — and stayed in both for as long as the client lived.
    it('should keep nothing of a stream its transport refused to announce', () => {
      const transport = new FakeTransport();
      transport.send = () => {
        throw new Error('Not connected');
      };
      const registry = new Map();
      assert.throws(() => new WrpcWritable('s', 'blob', 1, transport, null, registry), /Not connected/);
      assert.strictEqual(registry.size, 0);
      assert.strictEqual(transport.listenerCount('close'), 0);
    });
  });

  it('should leave neither a listener nor a streams entry for finished downloads of server Client.createStream', (t) => {
    const warnings = leakWarnings(t);
    const transport = new FakeTransport();
    const client = new Client(transport, { log: null });
    const baseline = transport.listenerCount('close');
    for (let i = 0; i < ROUNDS; i++) {
      const stream = client.createStream('down', 1);
      stream.write(new Uint8Array([i]));
      stream.end();
    }
    assert.strictEqual(transport.listenerCount('close'), baseline);
    assert.strictEqual(client.streams.size, 0);
    assert.deepStrictEqual(warnings(), []);
  });

  it('should keep listeners flat and never lock uploads out with many streams both ways on one connection', async (t) => {
    const warnings = leakWarnings(t);
    const router = defineRouter({
      files: {
        upload: procedure({
          access: 'public',
          handler: async (context, { id }) => {
            let size = 0;
            for await (const chunk of context.client.getStream(id)) size += chunk.length;
            return size;
          },
        }),
        download: procedure({
          access: 'public',
          handler: async (context, { size }) => {
            const stream = context.client.createStream('down', size);
            queueMicrotask(() => {
              stream.write(new Uint8Array(size).fill(7));
              stream.end();
            });
            return stream.id;
          },
        }),
        held: procedure({ access: 'public', handler: async (context) => context.client.streams.size }),
      },
    });
    // A cap far below ROUNDS: a download used to count against it for good.
    const { url } = await bootServer(t, { router, maxStreams: 2 });
    const client = await connectClient(t, url);
    await client.load('files');
    const baseline = client.listenerCount('close');
    const size = 1024;
    for (let round = 0; round < ROUNDS; round++) {
      const upload = client.createStream('up', size);
      const received = client.api.files.upload({ id: upload.id });
      upload.write(new Uint8Array(size).fill(1));
      upload.end();
      assert.strictEqual(await received, size, `upload ${round}`);
      const id = await client.api.files.download({ size });
      let downloaded = 0;
      for await (const chunk of client.getStream(id)) downloaded += chunk.length;
      assert.strictEqual(downloaded, size, `download ${round}`);
    }
    assert.strictEqual(client.listenerCount('close'), baseline);
    assert.strictEqual(await client.api.files.held({}), 0);
    assert.deepStrictEqual(warnings(), []);
  });
  // A subscription parked on backpressure waited for 'drain' or 'close' and
  // nothing else: an unsubscribe could not wake it, so its generator's
  // `finally` waited on the peer.
  it('should let a signal end the wait for drain', async () => {
    const transport = new FakeTransport();
    const client = new Client(transport, { log: null });
    const controller = new AbortController();
    const waiting = client.drain(controller.signal);
    controller.abort();
    await waiting;
    assert.strictEqual(transport.listenerCount('drain'), 0);
    assert.strictEqual(transport.listenerCount('close'), 0);
    await client.drain(controller.signal);
  });
  // EMPTY_META, the meta of a client built without one, had no `declared`:
  // the documented `ctx.meta.declared.includes(name)` threw a TypeError.
  it('should give a client built without meta the same keys as one built with it', () => {
    const bare = new Client(new FakeTransport(), { log: null });
    assert.deepStrictEqual(bare.meta.declared, []);
    assert.strictEqual(bare.meta.declared.includes('x-tenant'), false);
    const { buildMeta } = require('../src/rpc/client.js');
    assert.deepStrictEqual(Object.keys(bare.meta), Object.keys(buildMeta({ url: '/', headers: {} })));
  });
});
