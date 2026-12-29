'use strict';

const { describe, it, before, after } = require('node:test');
const assert = require('node:assert/strict');
const zlib = require('node:zlib');
const timers = require('node:timers/promises');

const { defineRouter, procedure, tracked } = require('../../index.js');
const { attachSession, acceptSessions } = require('../../src/webtransport/index.js');
const { WtSocket } = require('../../src/webtransport/socket.js');
const { ClientWtTransport } = require('../../src/client/webtransport.js');
const {
  StreamParser,
  frame,
  frameText,
  frameCaps,
  KIND_TEXT,
  KIND_CAPS,
  KIND_TEXT_COMPRESSED,
  KIND_BINARY_COMPRESSED,
} = require('../../src/webtransport/framing.js');
const { chunkEncode } = require('../../src/chunks.js');
const { createFakeWt } = require('./fake-web-transport.js');
const { bootServer, connectClient, waitFor } = require('../helpers/server.js');

const DEFLATE = 'deflate-raw';
const big = JSON.stringify({
  type: 'event',
  name: 'x',
  data: { rows: Array.from({ length: 120 }, (_, i) => ({ i, name: `row-${i}`, tags: ['a', 'b'] })) },
});
const small = JSON.stringify({ type: 'ping' });
const encoder = new TextEncoder();

// A codec that answers later, so order across compressed and plain
// messages is actually exercised — a CompressionStream's shape.
const slowCodec = (delay = 5) => ({
  id: DEFLATE,
  threshold: 64,
  encode: async (bytes) => {
    await timers.setTimeout(delay);
    return zlib.deflateRawSync(bytes);
  },
  decode: async (bytes, max) => {
    await timers.setTimeout(delay);
    return zlib.inflateRawSync(bytes, { maxOutputLength: max });
  },
});

// The peer end of a server socket, by hand: a parser over what the socket
// sends (caps kept apart), and a writer to talk to it.
const serverPair = async (t, options = {}) => {
  const world = createFakeWt();
  const client = new world.WebTransport('https://h/api');
  await client.ready;
  const session = await world.next();
  const stream = await client.createBidirectionalStream();
  const reader = session.incomingBidirectionalStreams.getReader();
  const { value: control } = await reader.read();
  reader.releaseLock();
  const socket = new WtSocket(session, control, options);
  t.after(() => socket.terminate());
  const received = [];
  const caps = [];
  const parser = new StreamParser({
    onMessage: (kind, data) => {
      if (kind === KIND_CAPS) caps.push(JSON.parse(data));
      else received.push({ kind, data });
    },
  });
  parser.compressed = true;
  void (async () => {
    const r = stream.readable.getReader();
    try {
      for (;;) {
        const { value, done } = await r.read();
        if (done) return;
        parser.push(value);
      }
    } catch {
      // closed under the read
    }
  })();
  const writer = stream.writable.getWriter();
  const messages = [];
  socket.on('message', (data, isBinary) => messages.push({ data, isBinary }));
  return { world, client, session, socket, received, caps, writer, messages };
};

describe('wt compression', () => {
  it('should be off by default — nothing announced, a compressed kind from the peer is a 1002', async (t) => {
    const pair = await serverPair(t);
    await waitFor(() => pair.caps.length === 1);
    assert.strictEqual(pair.caps[0].enc, undefined);
    const closed = new Promise((resolve) => pair.socket.once('close', (code) => resolve(code)));
    await pair.writer.write(frameCaps(JSON.stringify({ enc: [DEFLATE] })));
    await pair.writer.write(frame(KIND_TEXT_COMPRESSED, zlib.deflateRawSync(encoder.encode(big))));
    assert.strictEqual(await closed, 1002);
  });

  // One socket for the six cases, which run in order: the first sees the
  // wire before the peer announced, the second makes the announcement the
  // rest stand on. The setup and its teardown are the suite's; serverPair
  // takes anything with an after(), and gets the suite's list.
  describe('announced, negotiated, and applied past the threshold in both directions', () => {
    const teardown = [];
    let pair = null;

    before(async () => {
      pair = await serverPair({ after: (fn) => teardown.push(fn) }, { compression: true });
      await waitFor(() => pair.caps.length === 1);
      assert.deepStrictEqual(pair.caps[0].enc, [DEFLATE]);
      assert.strictEqual(pair.socket.compression, null, 'not until the peer named it');
    });

    after(() => {
      for (const fn of teardown) fn();
    });

    it('should send everything plain before the peer announced', async () => {
      pair.socket.send(big);
      await waitFor(() => pair.received.length === 1);
      assert.strictEqual(pair.received[0].kind, KIND_TEXT);
      pair.received.length = 0;
    });

    it('should send a large packet as KIND 3 that reads back, and keep a small one KIND 0', async () => {
      // The peer announces deflate: from here on the socket compresses.
      await pair.writer.write(frameCaps(JSON.stringify({ streams: false, enc: [DEFLATE] })));
      await waitFor(() => pair.socket.compression?.encode === DEFLATE);
      pair.socket.send(big);
      pair.socket.send(small);
      await waitFor(() => pair.received.length === 2);
      assert.strictEqual(pair.received[0].kind, KIND_TEXT_COMPRESSED);
      assert.ok(pair.received[0].data.length < big.length / 4, `${big.length} -> ${pair.received[0].data.length}`);
      assert.strictEqual(zlib.inflateRawSync(pair.received[0].data).toString(), big);
      assert.deepStrictEqual(pair.received[1], { kind: KIND_TEXT, data: small });
      pair.received.length = 0;
    });

    it('should send a large chunk as KIND 4 (the mux is off, the peer announced no streams)', async () => {
      const chunk = chunkEncode('s1', new Uint8Array(4096).fill(7));
      pair.socket.send(chunk);
      await waitFor(() => pair.received.length === 1);
      assert.strictEqual(pair.received[0].kind, KIND_BINARY_COMPRESSED);
      assert.deepStrictEqual(new Uint8Array(zlib.inflateRawSync(pair.received[0].data)), chunk);
      pair.received.length = 0;
    });

    it('should send a message with compress: false plain whatever was negotiated', async () => {
      pair.socket.send(big, { compress: false });
      await waitFor(() => pair.received.length === 1);
      assert.strictEqual(pair.received[0].kind, KIND_TEXT);
      pair.received.length = 0;
    });

    it('should inflate inbound KIND 3 and KIND 4 before delivery', async () => {
      await pair.writer.write(frame(KIND_TEXT_COMPRESSED, zlib.deflateRawSync(encoder.encode(big))));
      const chunk = chunkEncode('s2', new Uint8Array(2048).fill(9));
      await pair.writer.write(frame(KIND_BINARY_COMPRESSED, zlib.deflateRawSync(chunk)));
      await pair.writer.write(frameText(small));
      await waitFor(() => pair.messages.length === 3);
      assert.deepStrictEqual(pair.messages[0], { data: big, isBinary: false });
      assert.strictEqual(pair.messages[1].isBinary, true);
      assert.deepStrictEqual(new Uint8Array(pair.messages[1].data), chunk);
      assert.deepStrictEqual(pair.messages[2], { data: small, isBinary: false });
      pair.messages.length = 0;
    });

    it('should answer a packet that inflates past maxMessage with a 1002', async () => {
      const closed = new Promise((resolve) => pair.socket.once('close', (code) => resolve(code)));
      const bomb = zlib.deflateRawSync(Buffer.alloc(20 * 1024 * 1024, 0x20));
      await pair.writer.write(frame(KIND_TEXT_COMPRESSED, bomb));
      assert.strictEqual(await closed, 1002);
    });
  });

  it('should leave compressed a message past the threadpool threshold with async, in order with the ones behind it', async (t) => {
    const pair = await serverPair(t, { compression: { async: { threshold: 2048 } } });
    await waitFor(() => pair.caps.length === 1);
    await pair.writer.write(frameCaps(JSON.stringify({ streams: false, enc: [DEFLATE] })));
    await waitFor(() => pair.socket.compression?.encode === DEFLATE);
    assert.ok(big.length >= 2048, `${big.length} B goes to the threadpool`);
    const medium = JSON.stringify({
      type: 'event',
      name: 'm',
      data: { rows: Array.from({ length: 40 }, (_, i) => ({ i, name: `r${i}`, tags: ['aa', 'bb'] })) },
    });
    assert.ok(medium.length >= 1024 && medium.length < 2048, `${medium.length} B deflates on the loop`);
    pair.socket.send(big);
    pair.socket.send(medium);
    pair.socket.send(small);
    pair.socket.send(big);
    await waitFor(() => pair.received.length === 4);
    assert.deepStrictEqual(
      pair.received.map((m) => m.kind),
      [KIND_TEXT_COMPRESSED, KIND_TEXT_COMPRESSED, KIND_TEXT, KIND_TEXT_COMPRESSED],
    );
    assert.strictEqual(zlib.inflateRawSync(pair.received[0].data).toString(), big);
    assert.strictEqual(zlib.inflateRawSync(pair.received[1].data).toString(), medium);
    assert.strictEqual(pair.received[2].data, small);
    assert.strictEqual(zlib.inflateRawSync(pair.received[3].data).toString(), big);
  });

  it('should keep the wire plain for a peer naming another codec, or none', async (t) => {
    const pair = await serverPair(t, { compression: true });
    await pair.writer.write(frameCaps(JSON.stringify({ enc: ['brotli'] })));
    await timers.setTimeout(10);
    assert.strictEqual(pair.socket.compression, null);
    pair.socket.send(big);
    await waitFor(() => pair.received.length === 1);
    assert.strictEqual(pair.received[0].kind, KIND_TEXT);
    // And a compressed kind from such a peer is still a violation.
    const closed = new Promise((resolve) => pair.socket.once('close', (code) => resolve(code)));
    await pair.writer.write(frame(KIND_TEXT_COMPRESSED, zlib.deflateRawSync(encoder.encode(big))));
    assert.strictEqual(await closed, 1002);
  });

  it('should take for each direction the sender’s first codec the peer announced (list)', async (t) => {
    const mine = { id: 'mine', encode: (b) => zlib.deflateRawSync(b), decode: (b) => zlib.inflateRawSync(b) };
    const pair = await serverPair(t, { compression: { codec: [mine, 'brotli', DEFLATE] } });
    await waitFor(() => pair.caps.length === 1);
    assert.deepStrictEqual(pair.caps[0].enc, ['mine', 'brotli', DEFLATE], 'the whole list, in order');
    // The peer prefers deflate, holds Brotli too, and has never heard of `mine`.
    await pair.writer.write(frameCaps(JSON.stringify({ streams: false, enc: [DEFLATE, 'brotli', 7, null] })));
    await waitFor(() => pair.socket.compression !== null);
    assert.deepStrictEqual(pair.socket.compression, { encode: 'brotli', decode: DEFLATE });
    // Out: Brotli — this side's first codec the peer holds.
    pair.socket.send(big);
    await waitFor(() => pair.received.length === 1);
    assert.strictEqual(pair.received[0].kind, KIND_TEXT_COMPRESSED);
    assert.strictEqual(zlib.brotliDecompressSync(pair.received[0].data).toString(), big);
    // In: deflate — the peer's first codec this side holds; no frame names its codec.
    await pair.writer.write(frame(KIND_TEXT_COMPRESSED, zlib.deflateRawSync(encoder.encode(big))));
    await waitFor(() => pair.messages.length === 1);
    assert.strictEqual(pair.messages[0].data.toString(), big);
    // The legacy shape — one id, not a list — still negotiates.
    const single = await serverPair(t, { compression: { codec: ['brotli', DEFLATE] } });
    await single.writer.write(frameCaps(JSON.stringify({ enc: DEFLATE })));
    await waitFor(() => single.socket.compression !== null);
    assert.deepStrictEqual(single.socket.compression, { encode: DEFLATE, decode: DEFLATE });
  });

  it('should keep the wire in order both ways with an asynchronous codec', async (t) => {
    const pair = await serverPair(t, { compression: { codec: slowCodec(4) } });
    await pair.writer.write(frameCaps(JSON.stringify({ enc: [DEFLATE] })));
    await waitFor(() => pair.socket.compression?.encode === DEFLATE);
    // Outbound: big (slow), small (would overtake), big, small, and a stream
    // control packet through the mux path — all in send order.
    const order = [];
    for (let i = 0; i < 4; i++) {
      const text = i % 2 === 0 ? big.replace('"i":0', `"i":${100 + i}`) : small.replace('ping', `p${i}`);
      order.push(text);
      pair.socket.send(text);
    }
    await waitFor(() => pair.received.length === 4);
    const sent = pair.received.map((m) =>
      m.kind === KIND_TEXT_COMPRESSED ? zlib.inflateRawSync(m.data).toString() : m.data,
    );
    assert.deepStrictEqual(sent, order);
    assert.deepStrictEqual(
      pair.received.map((m) => m.kind),
      [KIND_TEXT_COMPRESSED, KIND_TEXT, KIND_TEXT_COMPRESSED, KIND_TEXT],
    );
    // Inbound: compressed, plain, compressed, plain — delivered in wire order.
    const inbound = ['a', 'b', 'c', 'd'].map((k) => big.replace('"i":0', `"${k}":0`));
    await pair.writer.write(frame(KIND_TEXT_COMPRESSED, zlib.deflateRawSync(encoder.encode(inbound[0]))));
    await pair.writer.write(frameText(inbound[1]));
    await pair.writer.write(frame(KIND_TEXT_COMPRESSED, zlib.deflateRawSync(encoder.encode(inbound[2]))));
    await pair.writer.write(frameText(inbound[3]));
    await waitFor(() => pair.messages.length === 4);
    assert.deepStrictEqual(
      pair.messages.map((m) => m.data),
      inbound,
    );
  });

  it('should send plain a message the codec fails on or does not shrink', async (t) => {
    let calls = 0;
    const codec = {
      id: DEFLATE,
      threshold: 16,
      encode: (bytes) => {
        calls++;
        if (calls === 1) throw new Error('encoder broke');
        if (calls === 2) return Promise.reject(new Error('encoder broke later'));
        return bytes; // "compressed" to the same size: not worth the kind
      },
      decode: (bytes) => bytes,
    };
    const failures = [];
    const pair = await serverPair(t, {
      compression: { codec },
      onCodecError: (id, error) => failures.push([id, error.message]),
    });
    await pair.writer.write(frameCaps(JSON.stringify({ enc: [DEFLATE] })));
    await waitFor(() => pair.socket.compression?.encode === DEFLATE);
    pair.socket.send(big);
    pair.socket.send(big);
    pair.socket.send(big);
    await waitFor(() => pair.received.length === 3);
    assert.deepStrictEqual(
      pair.received.map((m) => m.kind),
      [KIND_TEXT, KIND_TEXT, KIND_TEXT],
    );
    assert.strictEqual(calls, 3);
    // The two failures are said — at once and later alike; a codec that
    // merely did not shrink the message is a decision, not a failure.
    assert.deepStrictEqual(failures, [
      [DEFLATE, 'encoder broke'],
      [DEFLATE, 'encoder broke later'],
    ]);
  });

  it('should validate the option at construction', async (t) => {
    const world = createFakeWt();
    const client = new world.WebTransport('https://h/api');
    await client.ready;
    const session = await world.next();
    await client.createBidirectionalStream();
    const reader = session.incomingBidirectionalStreams.getReader();
    const { value: control } = await reader.read();
    reader.releaseLock();
    t.after(() => client.close());
    assert.throws(() => new WtSocket(session, control, { compression: 'yes' }), /compression must be true, false/);
    assert.throws(() => new WtSocket(session, control, { compression: { codec: {} } }), /compression\.codec/);
  });

  // --- the client transport --------------------------------------------

  it('should run no more than four inflates at once — the reader waits for them, and the wire stays in order', async (t) => {
    let inflight = 0;
    let peak = 0;
    const codec = {
      id: DEFLATE,
      threshold: 64,
      encode: (bytes) => zlib.deflateRawSync(bytes),
      decode: async (bytes, max) => {
        inflight++;
        peak = Math.max(peak, inflight);
        await timers.setTimeout(10);
        inflight--;
        return zlib.inflateRawSync(bytes, { maxOutputLength: max });
      },
    };
    const pair = await serverPair(t, { compression: { codec } });
    await pair.writer.write(frameCaps(JSON.stringify({ enc: [DEFLATE] })));
    await waitFor(() => pair.socket.compression !== null, 'negotiated');
    const sent = [];
    for (let i = 0; i < 12; i++) {
      const text = big.replace('"i":0', `"i":${100 + i}`);
      sent.push(text);
      // One write per frame, back to back: each is its own read at the socket.
      await pair.writer.write(frame(KIND_TEXT_COMPRESSED, zlib.deflateRawSync(encoder.encode(text))));
    }
    await waitFor(() => pair.messages.length === 12, 'all delivered');
    assert.deepStrictEqual(
      pair.messages.map((m) => m.data),
      sent,
    );
    assert.ok(peak <= 4, `${peak} inflates ran at once`);
    assert.ok(peak >= 2, 'and more than one: the limit is a bound, not a serialization');
  });
});

const ENDPOINT = 'https://127.0.0.1:4433/api';

// The server side of a control stream by hand, deflate accepted.
const controlStream = async (session) => {
  const reader = session.incomingBidirectionalStreams.getReader();
  const { value: stream } = await reader.read();
  reader.releaseLock();
  const received = [];
  const caps = [];
  const parser = new StreamParser({
    onMessage: (kind, data) => {
      if (kind === KIND_CAPS) caps.push(JSON.parse(data));
      else received.push({ kind, data });
    },
  });
  parser.compressed = true;
  void (async () => {
    const streamReader = stream.readable.getReader();
    try {
      for (;;) {
        const { value, done } = await streamReader.read();
        if (done) return;
        parser.push(value);
      }
    } catch {
      // The session closed under the read.
    }
  })();
  return { received, caps, writer: stream.writable.getWriter() };
};

describe('wt compression (client)', () => {
  it('should name it in the wt bag or connect(), negotiated against the server caps', async (t) => {
    const world = createFakeWt();
    const transport = new ClientWtTransport(ENDPOINT, { WebTransport: world.WebTransport, compression: true });
    t.after(() => transport.close());
    const messages = [];
    transport.on('message', (data) => messages.push(data));
    await transport.open();
    const session = await world.next();
    const server = await controlStream(session);
    await waitFor(() => server.caps.length === 1);
    // `f`: this client reads framed messages (revision 2, protocol.md#webtransport-streams).
    assert.deepStrictEqual(server.caps[0], { streams: true, enc: [DEFLATE], f: 1 });
    assert.strictEqual(transport.compression, null);
    await server.writer.write(frameCaps(JSON.stringify({ streams: true, enc: [DEFLATE] })));
    await waitFor(() => transport.compression?.encode === DEFLATE);
    transport.write(big);
    transport.write(small);
    await waitFor(() => server.received.length === 2);
    assert.strictEqual(server.received[0].kind, KIND_TEXT_COMPRESSED);
    assert.strictEqual(zlib.inflateRawSync(server.received[0].data).toString(), big);
    assert.strictEqual(server.received[1].kind, KIND_TEXT);
    await server.writer.write(frame(KIND_TEXT_COMPRESSED, zlib.deflateRawSync(encoder.encode(big))));
    await waitFor(() => messages.length === 1);
    assert.strictEqual(messages[0], big);
    // A chunk of a stream the mux never opened (no `stream` packet preceded
    // it) falls back to the control stream — and is compressed there.
    const chunk = chunkEncode('up', new Uint8Array(4096));
    transport.write(chunk);
    await waitFor(() => server.received.length === 3);
    assert.strictEqual(server.received[2].kind, KIND_BINARY_COMPRESSED);
    assert.deepStrictEqual(new Uint8Array(zlib.inflateRawSync(server.received[2].data)), chunk);
  });

  it('should carry connect()-level `compression` to the transport, a bad value throwing at open', async (t) => {
    const world = createFakeWt();
    const transport = new ClientWtTransport(ENDPOINT, { WebTransport: world.WebTransport });
    t.after(() => transport.close());
    await assert.rejects(transport.open({ compression: 'zstd' }), /compression must be true, false/);
    await transport.open({ compression: { threshold: 32 } });
    const session = await world.next();
    const server = await controlStream(session);
    await waitFor(() => server.caps.length === 1);
    assert.deepStrictEqual(server.caps[0].enc, [DEFLATE]);
  });

  it('should hang up on a server that inflates past maxMessage, or sends a compressed kind unannounced', async (t) => {
    const world = createFakeWt();
    const transport = new ClientWtTransport(ENDPOINT, {
      WebTransport: world.WebTransport,
      compression: true,
      maxMessage: 4096,
    });
    t.after(() => transport.close());
    const errors = [];
    transport.on('error', (error) => errors.push(error));
    await transport.open();
    const session = await world.next();
    const server = await controlStream(session);
    await server.writer.write(frameCaps(JSON.stringify({ enc: [DEFLATE] })));
    await waitFor(() => transport.compression?.encode === DEFLATE);
    const closed = new Promise((resolve) => transport.once('close', resolve));
    await server.writer.write(frame(KIND_TEXT_COMPRESSED, zlib.deflateRawSync(Buffer.alloc(64 * 1024, 0x20))));
    await closed;
    assert.strictEqual(transport.active, false);
    assert.ok(errors.length >= 1);
  });
});

// --- end to end ------------------------------------------------------

// The fake's WebTransport with the control stream's writer spied on: the
// KIND byte of every frame the client sends, since neither side's
// transport is reachable through a WrpcClient or a server Client.
const spied = (world) => {
  const kinds = [];
  class SpiedWebTransport extends world.WebTransport {
    async createBidirectionalStream() {
      const stream = await super.createBidirectionalStream();
      return {
        readable: stream.readable,
        writable: {
          getWriter: () => {
            const writer = stream.writable.getWriter();
            return {
              write: (bytes) => {
                kinds.push(bytes[4]);
                return writer.write(bytes);
              },
              close: () => writer.close(),
              abort: (reason) => writer.abort(reason),
              releaseLock: () => writer.releaseLock(),
            };
          },
        },
      };
    }
  }
  return { WebTransport: SpiedWebTransport, kinds };
};

const router = () =>
  defineRouter({
    data: {
      big: procedure({
        access: 'public',
        handler: async (_ctx, { rows }) => Array.from({ length: rows }, (_, i) => ({ i, name: `row-${i}` })),
      }),
      echo: procedure({ access: 'public', handler: async (_ctx, args) => args }),
      ticks: procedure.subscription({
        access: 'public',
        handler: async function* (_ctx, { count }) {
          for (let i = 0; i < count; i++) yield tracked(String(i), { i, pad: 'x'.repeat(2000) });
        },
      }),
      upload: procedure({
        access: 'public',
        handler: async (ctx, { stream }) => {
          let bytes = 0;
          for await (const chunk of ctx.client.getStream(stream)) bytes += chunk.length;
          return bytes;
        },
      }),
    },
  });

describe('wt compression (e2e)', () => {
  it('should do everything it did plain with a WrpcClient and an attached session both on', async (t) => {
    const { server, url } = await bootServer(t, { router: router() });
    const world = createFakeWt();
    const acceptor = acceptSessions(server, world.sessions, {
      compression: true,
      onError: (error) => t.diagnostic(String(error)),
    });
    t.after(() => acceptor.stop());
    const spy = spied(world);
    const client = await connectClient(t, url, {
      transport: ClientWtTransport,
      wt: { WebTransport: spy.WebTransport },
      compression: true,
    });
    await client.load('data');
    const api = client.api.data;
    const rows = await api.big({ rows: 500 });
    assert.strictEqual(rows.length, 500);
    assert.strictEqual(rows[499].name, 'row-499');
    // A large argument goes UP compressed too: the frame left as KIND 3.
    const sentBefore = spy.kinds.length;
    const echoed = await api.echo({ text: 'y'.repeat(50_000) });
    assert.strictEqual(echoed.text.length, 50_000);
    assert.ok(
      spy.kinds.slice(sentBefore).includes(KIND_TEXT_COMPRESSED),
      `kinds after: ${spy.kinds.slice(sentBefore)}`,
    );
    const seen = [];
    api.ticks.subscribe({ count: 5 }, { onData: (v) => seen.push(v.i) });
    await waitFor(() => seen.length === 5);
    assert.deepStrictEqual(seen, [0, 1, 2, 3, 4]);
    const up = client.createStream('blob', 10_000);
    const call = api.upload({ stream: up.id });
    up.write(new Uint8Array(10_000).fill(1));
    up.end();
    assert.strictEqual(await call, 10_000);
  });

  it('should go plain with one side on and the other off, and break nothing', async (t) => {
    const { server, url } = await bootServer(t, { router: router() });
    const world = createFakeWt();
    const acceptor = acceptSessions(server, world.sessions, { onError: (error) => t.diagnostic(String(error)) });
    t.after(() => acceptor.stop());
    const spy = spied(world);
    const client = await connectClient(t, url, {
      transport: ClientWtTransport,
      wt: { WebTransport: spy.WebTransport },
      compression: true,
    });
    await client.load('data');
    const rows = await client.api.data.big({ rows: 300 });
    assert.strictEqual(rows.length, 300);
    const echoed = await client.api.data.echo({ text: 'y'.repeat(50_000) });
    assert.strictEqual(echoed.text.length, 50_000);
    assert.ok(!spy.kinds.includes(KIND_TEXT_COMPRESSED), 'the server named no codec, so nothing left compressed');
  });

  it('should send plain when a server codec throws, the server saying so once', async (t) => {
    const { recorder } = require('../helpers/recorder.js');
    const log = recorder();
    const broken = {
      id: DEFLATE,
      encode: () => {
        throw new Error('deflate broke');
      },
      decode: (bytes, max) => require('node:zlib').inflateRawSync(bytes, { maxOutputLength: max }),
    };
    const { server, url } = await bootServer(t, { router: router(), logger: log.writer });
    const world = createFakeWt();
    const acceptor = acceptSessions(server, world.sessions, { compression: { codec: broken } });
    t.after(() => acceptor.stop());
    const spy = spied(world);
    const client = await connectClient(t, url, {
      transport: ClientWtTransport,
      wt: { WebTransport: spy.WebTransport },
      compression: true,
    });
    await client.load('data');
    assert.strictEqual((await client.api.data.big({ rows: 300 })).length, 300);
    assert.strictEqual((await client.api.data.big({ rows: 300 })).length, 300);
    const lines = log.all('compression.failed');
    assert.strictEqual(lines.length, 1);
    assert.deepStrictEqual(
      [lines[0].carrier, lines[0].direction, lines[0].codec, lines[0].err.message],
      ['wt', 'encode', DEFLATE, 'deflate broke'],
    );
  });

  it('should take the option in attachSession too', async (t) => {
    const { server, url } = await bootServer(t, { router: router() });
    const world = createFakeWt();
    const pending = (async () => {
      const session = await world.next();
      return attachSession(server, session, { compression: true });
    })();
    const spy = spied(world);
    const client = await connectClient(t, url, {
      transport: ClientWtTransport,
      wt: { WebTransport: spy.WebTransport },
      compression: true,
    });
    const attachedClient = await pending;
    assert.ok(attachedClient);
    await client.load('data');
    assert.strictEqual((await client.api.data.big({ rows: 200 })).length, 200);
    const echoed = await client.api.data.echo({ text: 'y'.repeat(50_000) });
    assert.strictEqual(echoed.text.length, 50_000);
    assert.ok(spy.kinds.includes(KIND_TEXT_COMPRESSED));
  });
});
