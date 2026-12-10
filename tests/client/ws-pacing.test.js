'use strict';

// The ws transport paces its writers. A WebSocket takes whatever it is
// sent: `ClientWsTransport.write` answered nothing, which every writer above
// it — WrpcWritable, writeAll(), the Blob uploader — read as "accepted", so
// a large upload sat in `bufferedAmount` in one piece (63.5 of 64 MiB,
// measured). It answers false above `ws.highWaterMark` now, and 'drain'
// follows at `ws.lowWaterMark` — asked of the socket on a timer, a WebSocket
// having no event for it.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const NativeSocket = globalThis.WebSocket;

// A socket whose `bufferedAmount` is the test's to move: what it is sent
// stays unsent until the test says the network took it.
class FakeSocket {
  static opened = [];
  buffered = 0;
  // How often the transport asked: each read of `bufferedAmount`.
  asked = 0;
  sent = [];
  protocol = 'wrpc.v2';
  closed = false;
  listeners = new Map();

  constructor(url) {
    this.url = url;
    FakeSocket.opened.push(this);
    queueMicrotask(() => this.emit('open'));
  }

  get bufferedAmount() {
    this.asked++;
    return this.buffered;
  }

  addEventListener(type, fn) {
    if (!this.listeners.has(type)) this.listeners.set(type, []);
    this.listeners.get(type).push(fn);
  }

  emit(type, payload) {
    for (const fn of this.listeners.get(type) ?? []) fn(payload);
  }

  send(data) {
    this.sent.push(data);
    this.buffered += data.length;
  }

  close() {
    if (this.closed) return;
    this.closed = true;
    queueMicrotask(() => this.emit('close'));
  }
}

// The real one, looked at after every send: the most it ever held.
class WatchedSocket extends NativeSocket {
  static peak = 0;

  send(data) {
    super.send(data);
    if (this.bufferedAmount > WatchedSocket.peak) WatchedSocket.peak = this.bufferedAmount;
  }
}

// The transport reads the global constructor when it is loaded: one that
// builds whichever socket the test at hand asked for.
let Socket = FakeSocket;
globalThis.WebSocket = class {
  constructor(...args) {
    return new Socket(...args);
  }
};

const { WrpcClient, defineRouter, procedure } = require('../../index.js');
const { bootServer, connectClient } = require('../helpers/server.js');
const { KIB, MIB } = require('../helpers/streams.js');

const WsTransport = WrpcClient.transport.ws;
const URL = 'ws://page.test/api';
const turn = () => new Promise((resolve) => setImmediate(resolve));

// An open transport over a FakeSocket, its drains counted, under mocked
// timers and a mocked clock: `late()` is a tick that fires a second past
// its time, which is what a hidden tab's timers do.
const opened = async (t, ws, options = {}) => {
  Socket = FakeSocket;
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'] });
  const transport = new WsTransport(URL);
  const state = { transport, socket: null, drains: 0 };
  transport.on('drain', () => state.drains++);
  await transport.open({ ws, ...options });
  state.socket = FakeSocket.opened.at(-1);
  t.after(() => transport.terminate());
  return state;
};

const late = (t) => {
  t.mock.timers.setTime(Date.now() + 1000);
  t.mock.timers.tick(1);
};

describe('ClientWsTransport: write() paces on bufferedAmount', () => {
  it('should answer false above the high-water mark and announce one drain at the low one', async (t) => {
    const state = await opened(t, { highWaterMark: 100, lowWaterMark: 40 });
    const { transport, socket } = state;
    assert.strictEqual(transport.write(new Uint8Array(60)), true);
    assert.strictEqual(transport.write(new Uint8Array(60)), false, '120 unsent bytes passed a mark of 100');
    assert.strictEqual(transport.write(new Uint8Array(10)), false);
    assert.strictEqual(socket.sent.length, 3, 'a refused write is sent all the same');
    t.mock.timers.tick(1);
    assert.strictEqual(state.drains, 0, 'the socket still holds 130 bytes');
    socket.buffered = 41;
    t.mock.timers.tick(2);
    assert.strictEqual(state.drains, 0, 'a byte above the low mark');
    socket.buffered = 40;
    t.mock.timers.tick(4);
    assert.strictEqual(state.drains, 1);
    t.mock.timers.tick(1000);
    assert.strictEqual(state.drains, 1, 'one drain for every write that was refused');
    assert.strictEqual(transport.write(new Uint8Array(10)), true);
  });

  it('should ask on one timer that backs off, and only while a write is owed its drain', async (t) => {
    const { transport, socket } = await opened(t, { highWaterMark: 100, lowWaterMark: 40 });
    transport.write(new Uint8Array(50));
    const idle = socket.asked;
    t.mock.timers.tick(1000);
    assert.strictEqual(socket.asked, idle, 'nothing is owed, so nothing asks');
    transport.write(new Uint8Array(60));
    transport.write(new Uint8Array(60));
    let asked = socket.asked;
    // A millisecond after the refusal, then twice as late each time, and
    // every 64 ms from there for as long as the socket stays full. (A mocked
    // tick runs what is due and no timer armed meanwhile: one step each.)
    for (const delay of [1, 2, 4, 8, 16, 32, 64, 64, 64]) {
      t.mock.timers.tick(delay - 1);
      assert.strictEqual(socket.asked, asked, `asked before its ${delay} ms were up`);
      t.mock.timers.tick(1);
      assert.strictEqual(socket.asked, ++asked, `not asked ${delay} ms after the tick before`);
    }
  });

  it('should look at the socket when a message arrives, without waiting for its timer', async (t) => {
    const state = await opened(t, { highWaterMark: 100, lowWaterMark: 40 });
    state.transport.on('message', () => {});
    state.transport.write(new Uint8Array(150));
    state.socket.buffered = 0;
    state.socket.emit('message', { data: '{"type":"pong"}' });
    assert.strictEqual(state.drains, 1);
    const asked = state.socket.asked;
    t.mock.timers.tick(1000);
    assert.strictEqual(state.socket.asked, asked, 'its timer went with the drain');
  });

  // `undefined + 0` is NaN, and NaN is under no mark: every write was a
  // refusal, and a timer asked a socket that had nothing to say.
  it('should take a socket that reports no bufferedAmount for one that holds nothing', async (t) => {
    const state = await opened(t, { highWaterMark: 100, lowWaterMark: 40 });
    Object.defineProperty(state.socket, 'bufferedAmount', { value: undefined });
    assert.strictEqual(state.transport.write(new Uint8Array(150)), true);
    assert.strictEqual(state.transport.write(new Uint8Array(150)), true);
  });

  it('should take its timer with the connection: a close, a terminate, and a clean slate on reopen', async (t) => {
    const state = await opened(t, { highWaterMark: 100, lowWaterMark: 40 });
    const { transport } = state;
    transport.write(new Uint8Array(150));
    const first = state.socket;
    first.close();
    await turn();
    const asked = first.asked;
    t.mock.timers.tick(1000);
    assert.strictEqual(first.asked, asked, 'a closed socket was asked again');
    assert.strictEqual(state.drains, 0, "a closed connection's writers hear 'close', not 'drain'");

    await transport.open({ ws: { highWaterMark: 100, lowWaterMark: 40 } });
    const second = FakeSocket.opened.at(-1);
    assert.strictEqual(transport.write(new Uint8Array(60)), true, 'the refusal outlived its connection');
    assert.strictEqual(transport.write(new Uint8Array(60)), false);
    transport.terminate();
    const left = second.asked;
    assert.doesNotThrow(() => t.mock.timers.tick(1000));
    assert.strictEqual(second.asked, left, 'a socket that was let go of was asked again');
  });
});

describe('ClientWsTransport: the mark grows behind a late tick, up to ws.maxHighWaterMark', () => {
  const marks = { highWaterMark: 100, lowWaterMark: 40, maxHighWaterMark: 400 };

  // Fills the socket past the mark, lets the network take it all, and has
  // the next tick fire on time or a second late.
  const cycle = (t, state, bytes, isLate) => {
    assert.strictEqual(state.transport.write(new Uint8Array(bytes)), false);
    state.socket.buffered = 0;
    if (isLate) late(t);
    else t.mock.timers.tick(1);
  };

  it('should double the mark when the socket ran dry behind a late tick, and stop at the ceiling', async (t) => {
    const state = await opened(t, marks);
    cycle(t, state, 150, true);
    assert.strictEqual(state.drains, 1);
    assert.strictEqual(state.transport.write(new Uint8Array(200)), true, 'the mark did not grow to 200');
    cycle(t, state, 10, true);
    assert.strictEqual(state.transport.write(new Uint8Array(400)), true, 'the mark did not grow to 400');
    cycle(t, state, 10, true);
    assert.strictEqual(state.transport.write(new Uint8Array(400)), true);
    assert.strictEqual(state.transport.write(new Uint8Array(1)), false, 'the mark went past its ceiling');
  });

  it('should leave the mark alone behind a tick that came on time', async (t) => {
    const state = await opened(t, marks);
    cycle(t, state, 150, false);
    assert.strictEqual(state.drains, 1);
    assert.strictEqual(state.transport.write(new Uint8Array(101)), false);
  });

  it('should leave the mark alone when a late tick finds the socket still full', async (t) => {
    const state = await opened(t, marks);
    state.transport.write(new Uint8Array(150));
    late(t);
    assert.strictEqual(state.drains, 0);
    state.socket.buffered = 0;
    t.mock.timers.tick(2);
    assert.strictEqual(state.drains, 1);
    assert.strictEqual(state.transport.write(new Uint8Array(101)), false, 'a slow link is no reason to hold more');
  });

  it('should never grow a mark whose ceiling is the mark itself', async (t) => {
    const state = await opened(t, { highWaterMark: 100, lowWaterMark: 40, maxHighWaterMark: 100 });
    cycle(t, state, 150, true);
    assert.strictEqual(state.transport.write(new Uint8Array(101)), false);
  });

  it('should keep the default ceiling at or above a high-water mark set past it', async (t) => {
    const state = await opened(t, { highWaterMark: 32 * MIB });
    assert.strictEqual(state.transport.write({ length: 33 * MIB }), false);
    state.socket.buffered = 0;
    late(t);
    assert.strictEqual(state.transport.write({ length: 33 * MIB }), false, 'the mark grew past its own ceiling');
  });

  // The marks a transport said it moved to (`ws.mark`), in order.
  const moves = (state) => {
    const said = [];
    state.transport.log = { debug: (entry) => said.push(entry.mark), warn() {} };
    return said;
  };

  // One late tick — a long task, a laptop lid, a tab hidden once — raised
  // the mark for the life of the connection: 16 MiB a day later, and ten
  // thousand drains on time in between.
  it('should halve the mark back towards ws.highWaterMark once its ticks come on time again', async (t) => {
    const state = await opened(t, marks);
    const said = moves(state);
    cycle(t, state, 150, true);
    cycle(t, state, 250, true);
    assert.deepStrictEqual(said, [200, 400]);
    for (let i = 0; i < 7; i++) cycle(t, state, 450, false);
    assert.deepStrictEqual(said, [200, 400], 'seven ticks on time are not eight');
    cycle(t, state, 450, false);
    assert.deepStrictEqual(said, [200, 400, 200]);
    for (let i = 0; i < 8; i++) cycle(t, state, 450, false);
    assert.deepStrictEqual(said, [200, 400, 200, 100]);
    // At the mark it was opened with: no further.
    for (let i = 0; i < 24; i++) cycle(t, state, 450, false);
    assert.deepStrictEqual(said, [200, 400, 200, 100]);
    assert.strictEqual(state.transport.write(new Uint8Array(101)), false);
  });

  it('should not come back on ticks on time between late ones', async (t) => {
    const state = await opened(t, marks);
    const said = moves(state);
    cycle(t, state, 150, true);
    for (let round = 0; round < 4; round++) {
      for (let i = 0; i < 7; i++) cycle(t, state, 450, false);
      cycle(t, state, 450, true);
    }
    // A page whose timers are held back: every late tick starts the count over.
    assert.deepStrictEqual(said, [200, 400]);
  });

  it('should leave the mark alone on a drain a message announced', async (t) => {
    const state = await opened(t, marks);
    const said = moves(state);
    state.transport.on('message', () => {});
    cycle(t, state, 150, true);
    for (let i = 0; i < 20; i++) {
      assert.strictEqual(state.transport.write(new Uint8Array(250)), false);
      state.socket.buffered = 0;
      state.socket.emit('message', { data: '{"type":"pong"}' });
    }
    assert.strictEqual(state.drains, 21);
    assert.deepStrictEqual(said, [200]);
  });

  it('should start the next connection from ws.highWaterMark again', async (t) => {
    const state = await opened(t, marks);
    cycle(t, state, 150, true);
    state.transport.terminate();
    await state.transport.open({ ws: marks });
    assert.strictEqual(state.transport.write(new Uint8Array(101)), false);
  });
});

describe('ClientWsTransport: the ws option', () => {
  const refused = [
    ['a high-water mark of zero', { highWaterMark: 0 }],
    ['a high-water mark that is no number', { highWaterMark: '1mb' }],
    ['a low mark above the high one', { highWaterMark: 100, lowWaterMark: 101 }],
    ['a ceiling below the mark', { highWaterMark: 100, maxHighWaterMark: 99 }],
    ['a ceiling that is no integer', { maxHighWaterMark: MIB + 0.5 }],
  ];
  for (const [title, ws] of refused) {
    it(`should refuse ${title} with a ConfigError, before a socket is opened`, async () => {
      Socket = FakeSocket;
      const before = FakeSocket.opened.length;
      const transport = new WsTransport(URL);
      await assert.rejects(transport.open({ ws }), { name: 'ConfigError', code: 'ALX_ERR_CONFIG' });
      assert.strictEqual(FakeSocket.opened.length, before);
    });
  }
});

describe('ClientWsTransport: an encrypted connection counts what is still being sealed', () => {
  // A sealer that answers later, as crypto.subtle does: until it has, none
  // of what it was handed is in `bufferedAmount` — and a writer that never
  // yields (writeAll) used to be answered "accepted" for a whole upload.
  it('should answer false for bytes the sealer has not written yet, and drain once they left', async (t) => {
    const sealing = [];
    const encryption = {
      param: 'enc',
      secure: ({ write }) => ({
        ready: Promise.resolve({ pattern: 'test' }),
        send: (data) => sealing.push(() => write(data)),
        receive() {},
        cancel() {},
      }),
    };
    const state = await opened(t, { highWaterMark: 100, lowWaterMark: 40 }, { encryption });
    const { transport, socket } = state;
    assert.strictEqual(transport.write(new Uint8Array(60)), true);
    assert.strictEqual(transport.write(new Uint8Array(60)), false, 'what is being sealed was not counted');
    assert.strictEqual(socket.buffered, 0, 'nothing reached the socket yet');
    t.mock.timers.tick(1);
    assert.strictEqual(state.drains, 0, 'the sealer still holds 120 bytes');
    for (const seal of sealing) seal();
    assert.strictEqual(socket.buffered, 120);
    socket.buffered = 0;
    t.mock.timers.tick(2);
    assert.strictEqual(state.drains, 1);
    assert.strictEqual(transport.write(new Uint8Array(60)), true, 'bytes the sealer wrote were counted twice');
  });
});

describe('ClientWsTransport: an upload over a real socket', () => {
  it('should hold no more than the mark and a chunk unsent, and deliver every byte', async (t) => {
    Socket = WatchedSocket;
    WatchedSocket.peak = 0;
    const router = defineRouter({
      files: {
        store: procedure({
          access: 'public',
          handler: async (context, { id }) => {
            let stored = 0;
            for await (const chunk of context.client.getStream(id)) stored += chunk.length;
            return stored;
          },
        }),
      },
    });
    const { url } = await bootServer(t, { router });
    const ws = { highWaterMark: 256 * KIB, lowWaterMark: 64 * KIB, maxHighWaterMark: 256 * KIB };
    const client = await connectClient(t, url, { ws });
    await client.load('files');
    const size = 16 * MIB;
    const upload = client.createStream('paced', size);
    const answer = client.api.files.store({ id: upload.id });
    assert.strictEqual(await upload.writeAll(new Uint8Array(size)), true);
    upload.end();
    assert.strictEqual(await answer, size);
    // The mark, the chunk that crossed it, and its frame's own few bytes.
    assert.ok(WatchedSocket.peak <= 256 * KIB + 65 * KIB, `${WatchedSocket.peak} bytes sat in the socket`);
  });
});
